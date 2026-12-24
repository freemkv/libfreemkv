//! Presentation timestamps for VC-1 read from a Matroska VfW-compatibility track.
//!
//! A `V_MS/VFW/FOURCC` track stores decode-order timestamps, the AVI convention: FFmpeg
//! (`matroskadec` `ms_compat`, `matroskaenc` `write_dts`), VLC (`b_dts_only`), GStreamer
//! and mkvmerge (`m_use_dts` for VC-1) all write and read DTS there, and so does
//! [`super::mkv::MkvMuxer`]. A [`PesFrame`] carries a PTS, so the reader rebuilds it.
//!
//! VC-1 reorders by one anchor: B and BI pictures are never referenced (SMPTE 421M
//! §7.1.1.4), so a B picture is presented as it is decoded (PTS = DTS) and an I or P
//! anchor is presented when the next anchor is decoded (PTS = that anchor's DTS). An
//! anchor waits for the next one; frames of every track leave in read order, so a
//! frame read after a waiting anchor waits with it.

use crate::mux::codec::vc1;
use crate::pes::PesFrame;
use std::collections::VecDeque;

// Frames held behind one waiting anchor before it is placed from the frame period: high
// enough for multi-track TrueHD (~50 AUs/frame) across a B-run, bounded on stalled video.
const MAX_HELD: usize = 4096;
// Companion byte cap, as `MAX_PENDING_BYTES` is for the writer: one MKV frame may hold
// 64 MiB, so a frame count alone bounds nothing. Far above any real run between anchors.
const MAX_HELD_BYTES: usize = 64 << 20;

// Steps shorter than this (200 pictures a second) are no frame period: two decode timestamps
// that fell in one Matroska tick are written one tick apart.
const MIN_PERIOD_NS: i64 = 5_000_000;

// Frame period assumed before one is measured (23.976 fps, the film rate of a disc).
const FALLBACK_PERIOD_NS: i64 = 1_001_000_000_000 / 24_000;

/// Rebuilds the PTS of every VC-1 VfW track's frames; passes other tracks through.
pub(crate) struct VfwPts {
    /// Per track index: `Some` for a VC-1 VfW track.
    tracks: Vec<Option<Track>>,
    /// Frames in read order, with whether their PTS is final.
    queue: VecDeque<(PesFrame, bool)>,
    /// Payload bytes in `queue`.
    held_bytes: usize,
    /// Read-order index of `queue[0]`.
    base: u64,
}

struct Track {
    /// Active sequence header (`00 00 01 0F …`): its INTERLACE flag decides how a
    /// picture header codes its type.
    seq_header: Option<Vec<u8>>,
    /// Read-order index of the anchor waiting for the next one.
    open_anchor: Option<u64>,
    /// The DTS of the latest picture read (ns), not the largest: a damaged timestamp far
    /// ahead must not place the anchors after it.
    last_dts: Option<i64>,
    /// Smallest DTS step seen that can be a frame (ns).
    period: Option<i64>,
    /// A picture whose type could not be read was reported.
    untyped_reported: bool,
}

impl Track {
    // Where the waiting anchor is presented when no next anchor comes: one frame after
    // the latest picture decoded behind it.
    fn tail_pts(&self) -> Option<i64> {
        Some(
            self.last_dts?
                .saturating_add(self.period.unwrap_or(FALLBACK_PERIOD_NS)),
        )
    }
}

impl VfwPts {
    /// A rebuilder for the VC-1 VfW tracks `vc1`: `(track index, codec private)`.
    /// `None` when there are none.
    pub(crate) fn new(vc1: impl IntoIterator<Item = (usize, Option<Vec<u8>>)>) -> Option<Self> {
        let mut tracks: Vec<Option<Track>> = Vec::new();
        for (idx, cp) in vc1 {
            if tracks.len() <= idx {
                tracks.resize_with(idx + 1, || None);
            }
            tracks[idx] = Some(Track {
                seq_header: cp
                    .as_deref()
                    .and_then(vc1::seq_header_in)
                    .map(<[u8]>::to_vec),
                open_anchor: None,
                last_dts: None,
                period: None,
                untyped_reported: false,
            });
        }
        tracks.iter().any(Option::is_some).then(|| Self {
            tracks,
            queue: VecDeque::new(),
            held_bytes: 0,
            base: 0,
        })
    }

    /// Take one frame in read order (its `pts` is the block timestamp).
    pub(crate) fn push(&mut self, mut frame: PesFrame) {
        let Self {
            tracks,
            queue,
            held_bytes,
            base,
        } = &mut *self;
        *held_bytes += frame.data.len();
        let index = *base + queue.len() as u64;
        if let Some(t) = tracks.get_mut(frame.track).and_then(Option::as_mut) {
            let dts = frame.pts;
            if let Some(last) = t.last_dts
                && let Some(step) = dts.checked_sub(last)
                && step >= MIN_PERIOD_NS
                && t.period.is_none_or(|p| step < p)
            {
                t.period = Some(step);
            }
            t.last_dts = Some(dts);
            match vc1::au_is_reference(&frame.data, &mut t.seq_header) {
                Some(true) => {
                    if let Some(i) = t.open_anchor.replace(index) {
                        place(queue, *base, i, dts);
                    }
                    queue.push_back((frame, false));
                }
                // B / BI: presented as decoded. Unreadable type: kept as read, which is
                // wrong for an anchor, so it is reported.
                reference => {
                    if reference.is_none() && !std::mem::replace(&mut t.untyped_reported, true) {
                        tracing::warn!(
                            target: "mux",
                            track = frame.track,
                            "mkv read-back: a VC-1 picture's type could not be read; such pictures keep their decode timestamp as PTS"
                        );
                    }
                    frame.pts = dts;
                    queue.push_back((frame, true));
                }
            }
        } else {
            queue.push_back((frame, true));
        }
        if self.over_bound() {
            self.place_front();
        }
    }

    fn over_bound(&self) -> bool {
        self.queue.len() > MAX_HELD || self.held_bytes > MAX_HELD_BYTES
    }

    /// The next frame whose PTS is final, in read order.
    pub(crate) fn pop(&mut self) -> Option<PesFrame> {
        // Another VC-1 track's anchor may wait next in line with the run still too long.
        if !self.queue.front()?.1 && self.over_bound() {
            self.place_front();
        }
        if !self.queue.front()?.1 {
            return None;
        }
        let (frame, _) = self.queue.pop_front()?;
        self.base += 1;
        self.held_bytes -= frame.data.len();
        Some(frame)
    }

    /// End of input: place every waiting anchor, so [`pop`](Self::pop) drains the rest.
    pub(crate) fn finish(&mut self) {
        let Self {
            tracks,
            queue,
            base,
            ..
        } = self;
        for t in tracks.iter_mut().flatten() {
            if let (Some(i), Some(pts)) = (t.open_anchor.take(), t.tail_pts()) {
                place(queue, *base, i, pts);
            }
        }
    }

    // The held run outgrew its bound: place the anchor at the front from its track's
    // frame period, so the run can leave.
    fn place_front(&mut self) {
        let Some((front, false)) = self.queue.front() else {
            return;
        };
        let Some(t) = self.tracks.get_mut(front.track).and_then(Option::as_mut) else {
            return;
        };
        if t.open_anchor == Some(self.base)
            && let Some(pts) = t.tail_pts()
        {
            t.open_anchor = None;
            place(&mut self.queue, self.base, self.base, pts);
        }
    }
}

// Give the waiting anchor at read-order index `i` its PTS. Never before its own DTS.
fn place(queue: &mut VecDeque<(PesFrame, bool)>, base: u64, i: u64, pts: i64) {
    if let Some((f, done)) = usize::try_from(i - base)
        .ok()
        .and_then(|k| queue.get_mut(k))
    {
        f.pts = f.pts.max(pts);
        *done = true;
    }
}

#[cfg(test)]
#[path = "vfw_pts_tests.rs"]
mod tests;
