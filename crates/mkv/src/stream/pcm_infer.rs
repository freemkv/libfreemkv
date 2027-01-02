//! Read-ahead at open: infer each PCM depth and DTS variant from the first blocks.

use super::{MkvStream, Mode};
use packetizer::codec::dts_core::{dts_hd_codec, parse_dts};
use std::io;
use titles::Codec;

// open() read-ahead cap while inferring PCM depths (plus at most one block).
pub(super) const PCM_PROBE_BYTES: usize = 64 << 20;
// open() read-ahead cap while looking at each DTS track's first frames (plus one block).
pub(super) const DTS_PROBE_BYTES: usize = 16 << 20;
// Frames looked at per DTS track: one alone may have lost its DTS-HD part.
const DTS_PROBE_FRAMES: usize = 8;

// A PCM track that declares no BitDepth: the depth is inferred from the first
// blocks' byte counts over their duration (see `MkvStream::resolve_pcm_depths`).
#[derive(Clone, Copy, Debug)]
pub(super) struct PcmInfer {
    pub(super) le: bool,
    pub(super) rate: f64,
    pub(super) channels: u8,
}

// Frames of one PCM track a depth probe may buffer before settling on a default.
const PCM_PROBE_FRAMES: usize = 512;
// Frames of all tracks a read-ahead at open (PCM depth, DTS variant) may buffer; empty
// blocks cost no payload bytes.
pub(super) const PROBE_MAX_FRAMES: usize = 1 << 16;

#[derive(Clone, Copy, PartialEq, Eq)]
enum ProbeEnd {
    Reading,
    Capped,
    Eof,
}

#[derive(Debug, PartialEq, Eq)]
enum PcmFit {
    One(u64),
    Both,
    // Both fit only because no span could be measured: no evidence.
    Unmeasured,
    Neither,
}

// Which of 2/3 bytes per sample fits every block's size and the bytes over the
// measured span, allowing two timestamp ticks of quantisation error.
fn pcm_depth_fit(frames: &[&packetizer::Frame], info: PcmInfer, tick_ns: i64) -> PcmFit {
    let ch = u64::from(info.channels.max(1));
    let mut fits = [2u64, 3].map(|w| {
        frames
            .iter()
            .all(|f| (f.data.len() as u64).is_multiple_of(ch * w))
    });
    let err = tick_ns.max(1).saturating_mul(2);
    let per_ns = info.rate * ch as f64 / 1e9;
    let span = pcm_span(frames, per_ns * 2.0, err);
    if let Some((bytes, span_ns)) = span {
        for (fit, w) in fits.iter_mut().zip([2.0f64, 3.0]) {
            let lo = span_ns.saturating_sub(err).max(0) as f64 * per_ns * w * 0.99;
            let hi = span_ns.saturating_add(err) as f64 * per_ns * w * 1.01;
            *fit &= (lo..=hi).contains(&(bytes as f64));
        }
    }
    match fits {
        [true, false] => PcmFit::One(2),
        [false, true] => PcmFit::One(3),
        [true, true] if span.is_some_and(|(_, ns)| ns > err) => PcmFit::Both,
        [true, true] => PcmFit::Unmeasured,
        [false, false] => PcmFit::Neither,
    }
}

// `(bytes, ns)` of the longest run without a gap whose end time is known: a later frame's
// timestamp, or the last frame's plus its duration. A step longer than the frames before it
// last at 16 bits (`slowest` bytes per ns, `err` ns of rounding) is a gap.
fn pcm_span(frames: &[&packetizer::Frame], slowest: f64, err: i64) -> Option<(u64, i64)> {
    let mut start = frames.first()?.pts;
    let mut prev = start;
    // Bytes of the run, and of its frames since the last timestamp step.
    let (mut bytes, mut step) = (0u64, 0u64);
    let mut best: Option<(u64, i64)> = None;
    let longer = |best: Option<(u64, i64)>, ns: i64| ns > best.map_or(0, |(_, b)| b);
    for f in frames {
        if f.pts != prev {
            let delta = f.pts.saturating_sub(prev);
            if delta < 0 || delta as f64 > step as f64 / slowest * 1.01 + err as f64 {
                (start, bytes) = (f.pts, 0);
            } else if longer(best, f.pts.saturating_sub(start)) {
                best = Some((bytes, f.pts.saturating_sub(start)));
            }
            (prev, step) = (f.pts, 0);
        }
        let len = f.data.len() as u64;
        (bytes, step) = (bytes.saturating_add(len), step.saturating_add(len));
    }
    let last = frames.last()?;
    if let Some(d) = last.duration_ns.and_then(|d| i64::try_from(d).ok()) {
        let ns = last.pts.saturating_add(d).saturating_sub(start);
        if longer(best, ns) {
            best = Some((bytes, ns));
        }
    }
    best
}

// Source layout of a PCM track whose samples are rewritten to the 24-bit
// big-endian form every LPCM consumer expects. `None` = already 24-bit BE.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(super) enum PcmIn {
    Be16,
    Le16,
    Le24,
}

impl PcmIn {
    // Layout for a PCM codec ID + BitDepth: `Ok(None)` = already 24-bit BE,
    // `Err(())` = not representable as LPCM.
    pub(super) fn for_track(le: bool, bit_depth: u64) -> Result<Option<Self>, ()> {
        match (le, bit_depth) {
            (false, 16) => Ok(Some(PcmIn::Be16)),
            (false, 24) => Ok(None),
            (true, 16) => Ok(Some(PcmIn::Le16)),
            (true, 24) => Ok(Some(PcmIn::Le24)),
            _ => Err(()),
        }
    }

    // Rewrite samples to 24-bit big-endian; a trailing partial sample is dropped.
    pub(super) fn to_be24(self, data: &[u8]) -> Vec<u8> {
        let width = if self == PcmIn::Le24 { 3 } else { 2 };
        let mut out = Vec::with_capacity(data.len() / width * 3);
        for s in data.chunks_exact(width) {
            match self {
                PcmIn::Be16 => out.extend_from_slice(&[s[0], s[1], 0]),
                PcmIn::Le16 => out.extend_from_slice(&[s[1], s[0], 0]),
                PcmIn::Le24 => out.extend_from_slice(&[s[2], s[1], s[0]]),
            }
        }
        out
    }
}

impl MkvStream {
    // `A_DTS` does not say which DTS it is: take the richest that the track's first frames
    // show. A name that says it is believed in a file of our own (`own_names`).
    pub(super) fn resolve_dts_variants(&mut self, own_names: bool) -> io::Result<()> {
        if !matches!(self.mode, Mode::Read(_)) {
            return Ok(());
        }
        let asks = |c: Codec| match c {
            Codec::Dts => true,
            Codec::DtsHdMa | Codec::DtsHdHr => !own_names,
            _ => false,
        };
        let rank = |c: Option<Codec>| match c {
            Some(Codec::DtsHdMa) => 3,
            Some(Codec::DtsHdHr) => 2,
            Some(_) => 1,
            None => 0,
        };
        // Frames still to look at per track, and the richest variant so far.
        let mut open: Vec<(usize, Option<Codec>)> = (self.disc_title.streams.iter())
            .map(|s| matches!(s, titles::Stream::Audio(a) if asks(a.codec)))
            .map(|asked| (if asked { DTS_PROBE_FRAMES } else { 0 }, None))
            .collect();
        let mut buffered: Vec<packetizer::Frame> = Vec::new();
        let mut bytes = 0usize;
        while open.iter().any(|&(left, _)| left > 0)
            && bytes < DTS_PROBE_BYTES
            && buffered.len() < PROBE_MAX_FRAMES
        {
            let Some(f) = self.read_ahead()? else { break };
            bytes = bytes.saturating_add(f.data.len());
            if !f.data.is_empty()
                && let Some((left, best)) = open.get_mut(f.track)
                && *left > 0
            {
                let core = || parse_dts(&f.data).map(|_| Codec::Dts);
                let shown = dts_hd_codec(&f.data).or_else(core);
                if rank(shown) > rank(*best) {
                    *best = shown;
                }
                *left = if rank(*best) == 3 { 0 } else { *left - 1 };
            }
            buffered.push(f);
        }
        for (stream, (_, best)) in self.disc_title.streams.iter_mut().zip(open) {
            if let (titles::Stream::Audio(a), Some(codec)) = (stream, best) {
                // The name of DTS Express, the one that says "secondary", was wrong too.
                (a.codec, a.secondary) = (codec, false);
            }
        }
        if let Mode::Read(rs) = &mut self.mode {
            for f in buffered.into_iter().rev() {
                rs.pending.push_front(f);
            }
        }
        Ok(())
    }

    // Decide the depth of each PCM track without BitDepth from its first blocks. Read-ahead
    // stops at PCM_PROBE_BYTES, PROBE_MAX_FRAMES in all, or PCM_PROBE_FRAMES of the track.
    pub(super) fn resolve_pcm_depths(&mut self) -> io::Result<()> {
        let mut buffered: Vec<packetizer::Frame> = Vec::new();
        // Indices into `buffered` per track, so a probe step never rescans every frame.
        let mut by_track: Vec<Vec<usize>> = Vec::new();
        // Track of the last frame read; `None` = consider every track.
        let mut focus: Option<usize> = None;
        let mut bytes = 0usize;
        loop {
            let (open, lace) = match &self.mode {
                Mode::Read(rs) => (
                    rs.tracks.rows.iter().any(|t| t.pcm_infer.is_some()),
                    rs.pending.iter().map(|f| f.data.len()).sum::<usize>(),
                ),
                Mode::Write(_) => (false, 0),
            };
            if !open {
                break;
            }
            let end = if bytes.saturating_add(lace) >= PCM_PROBE_BYTES
                || buffered.len() >= PROBE_MAX_FRAMES
            {
                ProbeEnd::Capped
            } else {
                ProbeEnd::Reading
            };
            let only = focus.filter(|_| end == ProbeEnd::Reading);
            let decided = self.try_infer_pcm(&buffered, &by_track, end, only);
            if !decided.is_empty() {
                self.apply_pcm_decisions(&decided, &mut buffered);
                continue;
            }
            match self.read_ahead()? {
                Some(f) => {
                    bytes = bytes.saturating_add(f.data.len());
                    if by_track.len() <= f.track {
                        by_track.resize_with(f.track + 1, Vec::new);
                    }
                    by_track[f.track].push(buffered.len());
                    focus = Some(f.track);
                    buffered.push(f);
                }
                None => {
                    let decided = self.try_infer_pcm(&buffered, &by_track, ProbeEnd::Eof, None);
                    self.apply_pcm_decisions(&decided, &mut buffered);
                }
            }
        }
        if let Mode::Read(rs) = &mut self.mode {
            for f in buffered.into_iter().rev() {
                rs.pending.push_front(f);
            }
        }
        Ok(())
    }

    // `(track, Some(depth) | None=undecidable)` for tracks decidable from `frames` (only
    // track `only` when set). Past the budget, an ambiguous span takes the common 16-bit default.
    fn try_infer_pcm(
        &self,
        frames: &[packetizer::Frame],
        by_track: &[Vec<usize>],
        end: ProbeEnd,
        only: Option<usize>,
    ) -> Vec<(usize, Option<u64>)> {
        let Mode::Read(rs) = &self.mode else {
            return Vec::new();
        };
        let mut out = Vec::new();
        for (idx, row) in rs.tracks.rows.iter().enumerate() {
            let Some(info) = row.pcm_infer else { continue };
            if only.is_some_and(|t| t != idx) {
                continue;
            }
            let mine: Vec<_> = by_track
                .get(idx)
                .map_or(&[][..], Vec::as_slice)
                .iter()
                .filter_map(|&i| frames.get(i))
                .collect();
            let depth = match pcm_depth_fit(&mine, info, rs.ts_scale_ns) {
                PcmFit::One(w) => Some(w * 8),
                PcmFit::Both | PcmFit::Unmeasured | PcmFit::Neither
                    if end == ProbeEnd::Reading && mine.len() < PCM_PROBE_FRAMES =>
                {
                    continue;
                }
                PcmFit::Unmeasured | PcmFit::Neither => None,
                PcmFit::Both => {
                    tracing::warn!(
                        target: "mkv",
                        error = %crate::Error::Invalid,
                        track = idx,
                        "mkv read-back: PCM depth ambiguous, assuming 16-bit"
                    );
                    Some(16)
                }
            };
            out.push((idx, depth));
        }
        out
    }

    // Record inferred depths, convert already-read frames, or demote the track.
    fn apply_pcm_decisions(
        &mut self,
        decided: &[(usize, Option<u64>)],
        buffered: &mut [packetizer::Frame],
    ) {
        let Mode::Read(rs) = &mut self.mode else {
            return;
        };
        for &(idx, depth) in decided {
            let row = rs.tracks.rows.get_mut(idx);
            let Some(info) = row.and_then(|t| t.pcm_infer.take()) else {
                continue;
            };
            match depth.map(|d| PcmIn::for_track(info.le, d)) {
                Some(Ok(layout)) => {
                    rs.tracks.rows[idx].pcm = layout;
                    if let Some(layout) = layout {
                        let pending = rs.pending.iter_mut();
                        for f in buffered
                            .iter_mut()
                            .chain(pending)
                            .filter(|f| f.track == idx)
                        {
                            f.data = layout.to_be24(&f.data);
                        }
                    }
                }
                _ => {
                    tracing::warn!(
                        target: "mkv",
                        error = %crate::Error::Invalid,
                        track = idx,
                        "mkv read-back: PCM track has no BitDepth and none can be inferred"
                    );
                    if let Some(titles::Stream::Audio(a)) = self.disc_title.streams.get_mut(idx) {
                        a.codec = Codec::Unknown(0);
                    }
                }
            }
        }
    }
}
