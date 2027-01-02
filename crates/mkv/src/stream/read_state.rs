//! What the read side holds between blocks, and its loss accounting.

use super::block::{Undone, block_is_malformed, parse_block_counted};
use super::ebml_read::{Counted, is_bad_lace};
use super::probe::{MkvProbe, parse_freemkv_version};
use super::track::TrackTable;
use super::{MAX_PENDING_BYTES, MAX_PENDING_FRAMES};
use crate::ebml;
use std::io::{self, Read};
use titles::DiscTitle;

pub(super) struct ReadState {
    pub(super) reader: Counted<Box<dyn Read + Send>>,
    /// Whether an error of `reader` is a stop: it ends a read at once and is never held back.
    pub(super) is_stop: fn(&io::Error) -> bool,
    /// Furthest end a sized Segment or Cluster declares, in bytes from the start; `None` when
    /// unknown.
    pub(super) declared_end: Option<u64>,
    /// End of the sized Segment, and of the sized Cluster being read, in bytes from the start.
    pub(super) segment_end: Option<u64>,
    pub(super) cluster_end: Option<u64>,
    /// The sized Segment was read to its end; what follows is not Matroska.
    pub(super) past_segment: bool,
    /// A whole element after the Segment was skipped.
    pub(super) skipped_past_end: bool,
    /// The sized element being read.
    pub(super) element: Option<Element>,
    /// A frame that can start an output was parsed: a main video keyframe, or any frame when
    /// there is no main video. A source cut before it is invalid, not short.
    pub(super) delivered: bool,
    /// Current cluster timestamp in TimestampScale *ticks* (not ms). Combined
    /// with each block's relative tick offset and scaled to nanoseconds via
    /// `ts_scale_ns`. `None` until this Cluster states it.
    pub(super) cluster_ts_ticks: Option<i64>,
    /// A Cluster has stated its time.
    pub(super) timed: bool,
    /// Blocks ahead of their Cluster's Timestamp, each with its size.
    pub(super) untimed: Vec<(u64, Vec<packetizer::Frame>)>,
    /// Frames and payload bytes in `untimed`.
    pub(super) untimed_load: (usize, usize),
    /// TimestampScale in nanoseconds per tick (Matroska INFO/TimestampScale,
    /// default 1_000_000 = 1 ms). Foreign MKVs may use a different scale; the
    /// frame PTS must honour it, not assume milliseconds.
    pub(super) ts_scale_ns: i64,
    /// Codec private data per track (track_number, hvcC/avcC bytes).
    pub(super) codec_privates: Vec<(u16, Vec<u8>)>,
    /// TrackNumber → stream-index map (and per-track DefaultDuration). MKV
    /// TrackNumbers are not required to be `1..=N` in TrackEntry order, so this
    /// is the only permitted translation between the two spaces.
    pub(super) tracks: TrackTable,
    /// Frames decoded from a LACED Block that have not been handed out yet. One
    /// Block can carry many frames (RFC 9559 §10.3) while `FrameSource::read` yields
    /// one at a time, so the surplus waits here.
    pub(super) pending: std::collections::VecDeque<packetizer::Frame>,
    /// Units dropped on read-back: `BlockAdditions` of a track with a known codec (a 3D rip's
    /// dependent view, which `Frame` cannot carry), BlockGroups without a Block, malformed or
    /// unusable blocks, frames that do not inflate, and a missing end of file. See `errors()`.
    pub(super) lost_units: u64,
    /// Bytes of the units in `lost_units`. Reported by `lost_bytes()`.
    pub(super) lost_unit_bytes: u64,
    /// Read-back losses already logged.
    pub(super) warned: WarnedOnce,
    /// A frame was parsed.
    pub(super) parsed: bool,
    /// The input was cut, or a damaged block was dropped. With no frame at all, a read says so.
    pub(super) damaged: bool,
    /// A damaged block was dropped and no good one was read since: its size may be wrong too.
    pub(super) recheck: bool,
    /// Bytes this file may still inflate and then throw away.
    pub(super) refused_left: usize,
    // A read-ahead at open met this: `read` returns it after the frames ahead of it.
    pub(super) held_fault: Option<io::Error>,
    /// PTS rebuild for VC-1 VfW-compatibility tracks, whose block timestamps are
    /// decode-order (see `vfw_pts`); `None` when the file has none, or was written by a
    /// freemkv that stamped VC-1 blocks with PTS.
    pub(super) vfw_pts: Option<crate::vfw_pts::VfwPts>,
}

// The sized element being read: where its header and its body begin, and where it ends.
#[derive(Clone, Copy)]
pub(super) struct Element {
    pub(super) start: u64,
    pub(super) body: u64,
    pub(super) end: u64,
    /// Its ID is one a Segment or Cluster holds. Any other may be payload read as a header.
    pub(super) known: bool,
}

// RFC 9559 Appendix A: a deprecated Cluster child.
pub(super) const SILENT_TRACKS: u32 = 0x5854;

// An element a Segment or a Cluster holds, `Cluster` itself aside.
pub(super) fn is_segment_or_cluster_child(id: u32) -> bool {
    matches!(
        id,
        ebml::SIMPLE_BLOCK
            | ebml::BLOCK_GROUP
            | ebml::CLUSTER_TIMESTAMP
            | ebml::POSITION
            | ebml::PREV_SIZE
            | ebml::CRC_32
            | ebml::VOID
            | ebml::CUES
            | ebml::TAGS
            | ebml::CHAPTERS
            | ebml::SEEK_HEAD
            | ebml::INFO
            | ebml::TRACKS
            | ebml::ATTACHMENTS
    )
}

// Read-back losses already logged: each kind is warned about once.
#[derive(Default)]
pub(super) struct WarnedOnce {
    pub(super) additions: bool,
    pub(super) blockless: bool,
    pub(super) inflate: bool,
    pub(super) unusable: bool,
    pub(super) unknown_additions: bool,
    pub(super) inflate_budget: bool,
    pub(super) laced: bool,
    pub(super) untimed: bool,
    pub(super) unknown_element: bool,
    pub(super) late_chapters: bool,
}

// True the first time only.
pub(super) fn first_time(flag: &mut bool) -> bool {
    !std::mem::replace(flag, true)
}

// The last freemkv release that stamped VC-1 (`V_MS/VFW/FOURCC`) blocks with PTS; later
// releases stamp DTS, as every other VfW writer does.
const LAST_PTS_STAMPED_VFW: (u32, u32, u32) = (1, 8, 11);

// The PTS rebuild for `title`'s VC-1 VfW tracks, unless the file is a freemkv one whose
// VC-1 blocks already carry PTS (a release up to `LAST_PTS_STAMPED_VFW`, or the bare
// `"freemkv"` app string of older builds).
pub(super) fn vfw_pts_for(
    title: &DiscTitle,
    codec_privates: &[(u16, Vec<u8>)],
    tracks: &TrackTable,
    probe: &MkvProbe,
) -> Option<crate::vfw_pts::VfwPts> {
    let apps = [probe.muxing_app.as_deref(), probe.writing_app.as_deref()];
    let pts_stamped = apps.into_iter().flatten().any(|app| {
        app.trim() == "freemkv"
            || parse_freemkv_version(app).is_some_and(|v| v <= LAST_PTS_STAMPED_VFW)
    });
    if pts_stamped {
        return None;
    }
    let vc1 = title
        .streams
        .iter()
        .enumerate()
        .filter(|(_, s)| matches!(s, titles::Stream::Video(v) if v.codec == titles::Codec::Vc1))
        .map(|(idx, _)| {
            let num = tracks.num_of(idx);
            let cp = codec_privates
                .iter()
                .find(|(n, _)| Some(*n) == num)
                .map(|(_, cp)| cp.clone());
            (idx, cp)
        });
    crate::vfw_pts::VfwPts::new(vc1)
}

impl ReadState {
    // Count a block that is malformed, or of a track that is undeclared or was dropped.
    pub(super) fn count_unusable(&mut self, bytes: u64) {
        if first_time(&mut self.warned.unusable) {
            tracing::warn!(
                target: "mkv",
                error = %crate::Error::Invalid,
                bytes,
                "mkv read-back: a block is malformed, or its track is undeclared or was \
                 dropped; counted in lost_bytes/errors"
            );
        }
        self.count_lost(bytes);
    }

    // At end of input: whether it came before the end the file declares, or inside an element
    // header begun at `header_start`. Counted once, as one loss of the bytes known missing.
    pub(super) fn count_truncation(&mut self, header_start: u64) -> bool {
        let pos = self.reader.pos;
        let partial = (pos != header_start).then(|| pos.saturating_add(1));
        let end = self.declared_end.take().max(partial);
        let Some(missing) = end.and_then(|e| e.checked_sub(pos)).filter(|&n| n > 0) else {
            return false;
        };
        self.count_missing(missing);
        true
    }

    // The input ended inside an element. False when its size or its ID is corrupt: the file
    // need not be cut.
    pub(super) fn count_cut_element(&mut self) -> bool {
        let Some(el) = self.element.take() else {
            return false;
        };
        let in_cluster = self.cluster_end.is_some_and(|end| el.start < end);
        let bounded = self.segment_end.is_some() || in_cluster;
        if self.overruns_parent(&el) || !(bounded || el.known) {
            return false;
        }
        let end = self.declared_end.take().map_or(el.end, |d| d.max(el.end));
        self.count_missing(end.saturating_sub(el.body));
        true
    }

    // Whether `el` runs past the sized Segment or Cluster that holds it: its size is corrupt.
    pub(super) fn overruns_parent(&self, el: &Element) -> bool {
        let past = |end: Option<u64>| end.is_some_and(|end| el.end > end);
        let in_cluster = self.cluster_end.is_some_and(|end| el.start < end);
        past(self.segment_end) || (in_cluster && past(self.cluster_end))
    }

    // Whether the element being read, if it has a size, fits its parent.
    pub(super) fn element_fits(&self) -> bool {
        self.element.is_none_or(|el| !self.overruns_parent(&el))
    }

    // A block damaged inside a size that fits: dropped, and what follows is checked.
    pub(super) fn drop_damaged(&mut self, bytes: u64) {
        self.count_unusable(bytes);
        self.damaged = true;
        self.recheck = true;
    }

    // What a `bytes`-long block holds, or `None` for an unusable one, counted here.
    pub(super) fn accept(
        &mut self,
        block: Vec<u8>,
        bytes: u64,
        duration_ns: Option<u64>,
    ) -> io::Result<Option<Undone>> {
        if self.tracks.is_lost(&block) || block_is_malformed(&block) {
            self.count_unusable(bytes);
            return Ok(None);
        }
        let parsed = parse_block_counted(
            block,
            self.cluster_ts_ticks.unwrap_or(0),
            self.ts_scale_ns,
            &self.tracks,
            duration_ns,
            &mut self.refused_left,
            &mut self.warned.laced,
        );
        if parsed.as_ref().is_err_and(is_bad_lace) && self.element_fits() {
            self.drop_damaged(bytes);
            return Ok(None);
        }
        parsed.map(Some)
    }

    // The title ends with its Segment; whatever follows is left unread.
    pub(super) fn end_at_segment(&mut self) {
        self.past_segment = true;
        tracing::warn!(
            target: "mkv",
            "the MKV source holds bytes after its Segment that are not part of it; not read"
        );
    }

    // Count the part of the title a cut source does not hold.
    fn count_missing(&mut self, missing: u64) {
        tracing::warn!(
            target: "mkv",
            error = %crate::Error::Invalid,
            missing,
            "the MKV source ends before its declared end; the rest of the title is missing. \
             Counted in lost_bytes/errors"
        );
        self.count_lost(missing);
    }

    // Queue a block's frames, or hold them until their Cluster states its time.
    pub(super) fn deliver(&mut self, bytes: u64, frames: Vec<packetizer::Frame>) {
        if frames.is_empty() {
            return;
        }
        self.recheck = false;
        // Before any Cluster stated a time there is none to inherit: count from 0.
        if self.cluster_ts_ticks.is_some() || !self.timed {
            self.pending.extend(frames);
            return;
        }
        self.untimed_load.0 += frames.len();
        self.untimed_load.1 += frames.iter().map(|f| f.data.len()).sum::<usize>();
        self.untimed.push((bytes, frames));
        if self.untimed_load.0 > MAX_PENDING_FRAMES || self.untimed_load.1 > MAX_PENDING_BYTES {
            self.lose_untimed();
        }
    }

    // The Cluster's time will not come: its blocks have no known time and are lost.
    pub(super) fn lose_untimed(&mut self) {
        let held = std::mem::take(&mut self.untimed);
        self.untimed_load = (0, 0);
        if held.is_empty() {
            return;
        }
        if first_time(&mut self.warned.untimed) {
            tracing::warn!(
                target: "mkv",
                error = %crate::Error::Invalid,
                blocks = held.len(),
                "mkv read-back: a Cluster states no time; its blocks are left out. Counted in \
                 lost_bytes/errors"
            );
        }
        for (bytes, _) in held {
            self.count_lost(bytes);
        }
        self.damaged = true;
    }

    // Count one lost unit in errors()/lost_bytes().
    pub(super) fn count_lost(&mut self, bytes: u64) {
        self.lost_units = self.lost_units.saturating_add(1);
        self.lost_unit_bytes = self.lost_unit_bytes.saturating_add(bytes);
    }

    // Count frames whose ContentEncoding could not be undone (see `parse_block_counted`).
    pub(super) fn count_undecoded(&mut self, lost: &[u64]) {
        if self.refused_left == 0 && first_time(&mut self.warned.inflate_budget) {
            tracing::warn!(
                target: "mkv",
                error = %crate::Error::Invalid,
                "mkv read-back: too much compressed data was inflated for nothing; further \
                 compressed frames are not inflated. Counted in lost_bytes/errors"
            );
        }
        if !lost.is_empty() && first_time(&mut self.warned.inflate) {
            tracing::warn!(
                target: "mkv",
                error = %crate::Error::Invalid,
                "mkv read-back: a compressed frame could not be inflated; dropped and \
                 counted in lost_bytes/errors"
            );
        }
        for &bytes in lost {
            self.count_lost(bytes);
        }
    }
}
