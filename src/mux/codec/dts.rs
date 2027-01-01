//! DTS / DTS-HD elementary stream parser.
//!
//! DTS core syncword: 0x7FFE8001 (32 bits).
//! DTS-HD MA/HRA extension syncword: 0x64582025 (32 bits), appears after the core frame.
//! Buffers across PES boundaries so frames spanning two PES packets
//! are emitted complete.

use super::startcode::BitReader;
use super::{CodecParser, Frame, PesPacket};

const DTS_CORE_SYNC: [u8; 4] = [0x7F, 0xFE, 0x80, 0x01];
// DTS-HD extension syncword.
pub(crate) const DTS_HD_EXT_SYNC: [u8; 4] = [0x64, 0x58, 0x20, 0x25];

// What the wait for the next core has settled about the unit at the front of `acc`.
#[derive(Clone, Copy, Default)]
struct BoundaryScan {
    /// `from..to` was searched and no core starts in it.
    from: usize,
    to: usize,
    /// No core starts inside the front core.
    inside_clear: bool,
}

/// DTS / DTS-HD elementary-stream parser. Buffers DTS across PES boundaries so
/// a core frame plus all of its trailing DTS-HD extension substreams are
/// emitted together as one access unit, delimited by the next valid core sync.
/// This preserves the lossless extension data instead of downgrading to lossy
/// core (the lossy-core downgrade bug).
pub struct DtsParser {
    /// Bytes assembled across PES packets, each attributable to the packet
    /// that carried it. An emitted unit takes the facts of the packet covering
    /// its FIRST byte, so an AU whose core arrived in an earlier PES keeps that
    /// core's timestamp and source offset when its extensions arrive later.
    acc: super::pesbuf::PesBuf,
    /// PTS of the access unit currently being assembled in `acc` (the unit
    /// starting at the first buffered core sync). Captured when that core
    /// frame's PES first arrived; the trailing extension-substream PES
    /// packets carry their own (later) PTS which must NOT override it.
    /// `PTS_UNSET` after a gap or a forced flush; `front_pts` falls back to it
    /// only when the front packet carries no timestamp.
    pending_pts: i64,
    /// The `front_pts` of the PREVIOUS emitted access unit. When the current
    /// AU's `front_pts` differs, it began a new PES → re-base to it. When it is
    /// unchanged, this AU shares the previous AU's PES → advance one frame
    /// duration. This per-PES re-base (rather than a global running clock) is
    /// what keeps a feature-long DVD DTS track from drifting past its real
    /// length. `PTS_UNSET` = no AU emitted yet.
    last_front_pts: i64,
    /// The PTS for the NEXT AU *if it shares the current PES* (the within-PES
    /// running cursor: previous emit + its duration). Only consulted when
    /// `front_pts` is unchanged from `last_front_pts`. `PTS_UNSET` = no base yet.
    next_pts_ns: i64,
    /// Keep/drop bookkeeping for the decodability gate: counts, per-drop and
    /// aggregate logging, and the whole-track poison fallback. A dropped AU is
    /// NEVER emitted, but the PTS clock is still advanced across it (see
    /// [`Self::stamp_pts`] usage) so every SURVIVING AU keeps the exact timestamp it
    /// would have had — a drop becomes a silence gap, never a shift.
    tally: super::dropgate::DropTally,
    /// Bytes came for this track.
    fed: bool,
    /// Bytes discarded outside any access unit.
    unframed: usize,
    /// Access units lost to the buffer limit, by the track's core size; at least one each time.
    evicted: u64,
    /// Bytes discarded since the last core of a core-only track.
    stray: usize,
    /// No core since the last gap: what is discarded is the fragment it left.
    behind_gap: bool,
    /// A core sync has been framed, so extension-only PES are DTS-HD extensions.
    core_seen: bool,
    /// Core-less DTS Express (EXSS only): frames are chained EXSS substreams.
    exss_only: bool,
    /// Last `(samples, rate)` read from EXSS static fields, for frames that omit them.
    exss_timing: Option<(u64, u64)>,
    /// Duration of the last kept core: what a damaged one is timed by.
    good_dur_ns: Option<i64>,
    /// Access units kept as their lossy core because the extension data was damaged.
    core_only: u64,
    /// The part of `core_only` cut by a gap or the end.
    core_only_edge: u64,
    /// Bytes at the front of `acc` already searched and holding no core candidate.
    no_core_below: usize,
    /// What earlier calls searched while waiting for the next core.
    boundary: BoundaryScan,
    /// Size of the last kept core that another unit followed directly.
    core_bytes: Option<usize>,
    /// An extension substream has been seen: the track is not core-only.
    has_exss: bool,
}

impl Default for DtsParser {
    fn default() -> Self {
        Self::new()
    }
}

impl DtsParser {
    pub fn new() -> Self {
        Self {
            acc: super::pesbuf::PesBuf::with_capacity(32768),
            pending_pts: 0,
            last_front_pts: PTS_UNSET,
            next_pts_ns: PTS_UNSET,
            tally: super::dropgate::DropTally::new("dts"),
            fed: false,
            unframed: 0,
            evicted: 0,
            stray: 0,
            behind_gap: false,
            core_seen: false,
            exss_only: false,
            exss_timing: None,
            good_dur_ns: None,
            core_only: 0,
            core_only_edge: 0,
            no_core_below: 0,
            boundary: BoundaryScan::default(),
            core_bytes: None,
            has_exss: false,
        }
    }

    /// Number of access units dropped as undecodable so far. Only the tally's
    /// end-of-stream summary logs it; no mux or CLI consumer reads this accessor.
    pub fn dropped_frames(&self) -> u64 {
        self.tally.dropped_frames()
    }

    /// Total decoded duration (ns) of all dropped access units — the length of
    /// audio silence introduced by dropping undecodable frames.
    pub fn dropped_duration_ns(&self) -> u64 {
        self.tally.dropped_duration_ns()
    }

    fn emit_or_drop(
        &mut self,
        au: Vec<u8>,
        au_pts: i64,
        dur_ns: i64,
        src: Option<crate::pes::SourcePos>,
        out: &mut Vec<Frame>,
    ) {
        let verdict = if self.tally.is_poisoned() {
            Err(DropReason::TrackPoisoned)
        } else {
            core_header_drop_reason(&au).map_or(Ok(()), Err)
        };
        match verdict {
            Ok(()) => {
                self.tally.record_kept();
                self.good_dur_ns = Some(dur_ns);
                out.push(Frame {
                    discontinuity: false,
                    coding: None,
                    // From the SAME packet as `au_pts` — both are the facts of
                    // the PES covering this unit's first byte.
                    source: src,
                    pts_ns: au_pts,
                    keyframe: true,
                    data: au,
                    duration_ns: Some(dur_ns as u64),
                });
            }
            Err(reason) => {
                self.tally
                    .record_drop(au_pts, dur_ns, au.len(), reason.as_str());
            }
        }
    }

    // Duration of the core at the front of `core`. A header that fails its check is not
    // believed: the last kept core's duration stands in.
    fn core_dur_ns(&self, core: &[u8]) -> i64 {
        let own = dts_core_duration_ns(core) as i64;
        match core_header_drop_reason(core) {
            Some(_) => self.good_dur_ns.unwrap_or(own),
            None => own,
        }
    }

    fn stamp_pts(&mut self, front: i64, dur_ns: i64) -> i64 {
        let base = if front != PTS_UNSET && front != self.last_front_pts {
            // New PES (or the first AU): trust its own timestamp — no drift.
            front
        } else if self.next_pts_ns != PTS_UNSET {
            // Same PES as the previous AU (front unchanged) → advance one frame.
            self.next_pts_ns
        } else if front != PTS_UNSET {
            front
        } else {
            0
        };
        self.last_front_pts = front;
        self.next_pts_ns = base + dur_ns;
        base
    }

    /// Best "most recent known base" (ns) for a PES that carries no PTS. Never
    /// resets the timeline to 0 while any prior base survives: prefer the
    /// current AU's captured base, then the projected next-AU start, then the
    /// last PES front. `pending_pts` going `PTS_UNSET` (e.g. after a forced
    /// flush) used to fall straight to 0, jumping the timeline backwards.
    fn continuation_base_ns(&self) -> i64 {
        if self.pending_pts >= 0 {
            self.pending_pts
        } else if self.next_pts_ns != PTS_UNSET {
            self.next_pts_ns
        } else if self.last_front_pts != PTS_UNSET {
            self.last_front_pts
        } else {
            0
        }
    }

    /// No core in the buffer: latch EXSS-only mode once `EXSS_ONLY_MIN_CHAIN` EXSS
    /// frames chain at their declared sizes with no core; a shorter run (a DTS-HD
    /// stream starting mid-AU or missing its first cores) is held, then dropped.
    fn probe_exss_only(&mut self) -> Step {
        let Some(p) = find_sync(self.acc.as_slice(), &DTS_HD_EXT_SYNC) else {
            return Step::NotExss;
        };
        if p > 0 {
            self.unframed += p;
            self.drain_front(p);
        }
        let buf = self.acc.as_slice();
        let (mut pos, mut chained) = (0, 0);
        while chained < EXSS_ONLY_MIN_CHAIN {
            if buf.len() < pos + SYNCWORD_BYTES {
                return Step::Break; // can't see what follows yet
            }
            if !buf[pos..].starts_with(&DTS_HD_EXT_SYNC) {
                break;
            }
            let Some(sz) = exss_frame_size(&buf[pos..]) else {
                return Step::Break; // header not fully buffered
            };
            if !(SYNCWORD_BYTES..=MAX_AU_BYTES).contains(&sz) {
                break;
            }
            if buf.len() < pos + sz {
                return Step::Break;
            }
            pos += sz;
            chained += 1;
        }
        if chained == EXSS_ONLY_MIN_CHAIN {
            self.exss_only = true;
        } else {
            // Chain broken: drop the leading extension (or bogus sync) and rescan.
            let first = exss_frame_size(buf)
                .filter(|sz| (SYNCWORD_BYTES..=MAX_AU_BYTES).contains(sz))
                .unwrap_or(SYNCWORD_BYTES);
            self.unframed += first;
            self.drain_front(first);
        }
        Step::Continue
    }

    /// EXSS-only mode: drop `n` resync bytes, counted as a (collateral) drop.
    fn drop_exss_junk(&mut self, n: usize) {
        if n > 0 {
            let pts = self.front_pts();
            self.tally.record_collateral_drop(pts, 0, n, "exss-resync");
            self.drain_front(n);
        }
    }

    /// EXSS frame duration; frames without static fields reuse the last parsed timing.
    fn exss_duration_ns(&mut self, au: &[u8]) -> u64 {
        if let Some(t) = exss_timing(au) {
            self.exss_timing = Some(t);
        }
        self.known_exss_dur_ns()
    }

    fn known_exss_dur_ns(&self) -> u64 {
        let (samples, rate) = self.exss_timing.unwrap_or((512, 48_000));
        (samples * 1_000_000_000 + rate / 2) / rate
    }

    // The front extension frame's size is false: it is one lost unit, and `next` starts another.
    // Its header is damaged, so its duration is the stream's.
    fn drop_false_exss(&mut self, next: usize) {
        let dur_ns = self.known_exss_dur_ns() as i64;
        let pts = self.stamp_pts(self.front_pts(), dur_ns);
        self.tally
            .record_collateral_drop(pts, dur_ns, next, DropReason::FrameSize.as_str());
        self.advance_to(next);
    }

    /// Emit one frame per EXSS substream (core-less DTS Express).
    /// A valid core sync at or before the next EXSS leaves EXSS-only mode for good.
    fn frame_exss(&mut self, eos: bool, out: &mut Vec<Frame>) -> Step {
        let exss = find_sync(self.acc.as_slice(), &DTS_HD_EXT_SYNC);
        let core = self.next_core();
        if let Some(q) = core.filter(|&q| exss.is_none_or(|p| q <= p)) {
            if self.acc.len() - q < CORE_HEADER_MIN_BYTES {
                return Step::Break; // decide once the core header is buffered
            }
            self.exss_only = false;
            return Step::Continue;
        }
        let Some(p) = exss else {
            let tail = self.acc.len().saturating_sub(SYNCWORD_BYTES - 1);
            self.drop_exss_junk(tail);
            return Step::Break;
        };
        self.drop_exss_junk(p);
        let Some(sz) = exss_frame_size(self.acc.as_slice()) else {
            return Step::Break;
        };
        if !(SYNCWORD_BYTES..=MAX_AU_BYTES).contains(&sz) {
            self.drop_exss_junk(SYNCWORD_BYTES);
            return Step::Continue;
        }
        if self.acc.len() < sz && !eos {
            return Step::Break;
        }
        if let Some(q) = exss_inside(self.acc.as_slice(), sz) {
            self.drop_false_exss(q);
            return Step::Continue;
        }
        if self.acc.len() < sz {
            return Step::Break; // cut by the gap or the end
        }
        let au = self.acc.as_slice()[..sz].to_vec();
        let dur_ns = self.exss_duration_ns(&au) as i64;
        let pts = self.stamp_pts(self.front_pts(), dur_ns);
        let src = self.front_source();
        self.tally.record_kept();
        out.push(Frame {
            discontinuity: false,
            coding: None,
            source: src,
            pts_ns: pts,
            keyframe: true,
            data: au,
            duration_ns: Some(dur_ns as u64),
        });
        self.drain_front(sz);
        self.pending_pts = if self.acc.is_empty() {
            PTS_UNSET
        } else {
            self.front_pts()
        };
        Step::Continue
    }

    /// Drop `n` bytes from the front, rebasing attribution onto the new front.
    fn drain_front(&mut self, n: usize) {
        #[cfg(test)]
        DRAIN_CALLS.with(|c| c.set(c.get() + 1));
        self.acc.drain(n);
        self.no_core_below = self.no_core_below.saturating_sub(n);
        if n > 0 {
            self.boundary = BoundaryScan::default();
        }
    }

    // First core candidate in `acc`, searching only bytes no earlier call ruled out.
    fn next_core(&mut self) -> Option<usize> {
        let found = first_core_candidate(self.acc.as_slice(), self.no_core_below);
        self.no_core_below =
            found.unwrap_or_else(|| self.acc.len().saturating_sub(SYNCWORD_BYTES - 1));
        found
    }

    fn clear_acc(&mut self) {
        self.acc.clear();
        self.no_core_below = 0;
        self.boundary = BoundaryScan::default();
    }

    fn note_core_only(&mut self, pts_ns: i64) {
        if self.core_only == 0 {
            tracing::warn!(target: "mux", pts_ns, "dts: damaged extension data; keeping only the lossy core of this access unit");
        }
        self.core_only += 1;
    }

    // Emit `acc[..emit_end]` as one access unit, then drain to `next`, where the next one starts.
    fn emit_front(&mut self, core_size: usize, emit_end: usize, next: usize, out: &mut Vec<Frame>) {
        let au = self.acc.as_slice()[..emit_end].to_vec();
        let behind = &self.acc.as_slice()[core_size..next];
        let has_exss = find_sync(behind, &DTS_HD_EXT_SYNC).is_some();
        let lost_ext = emit_end == core_size
            && (has_exss || self.core_only_bytes().is_none())
            && is_lost_extension(behind);
        let dur_ns = self.core_dur_ns(&au);
        // Advance the clock BEFORE the decodability gate: a dropped AU is a gap, not a shift.
        let pts = self.stamp_pts(self.front_pts(), dur_ns);
        // Read BEFORE draining: afterwards the front is the NEXT unit's packet.
        let src = self.front_source();
        let kept = out.len();
        self.emit_or_drop(au, pts, dur_ns, src, out);
        self.has_exss |= has_exss;
        self.skip_lost(emit_end, next, dur_ns);
        if out.len() > kept && lost_ext {
            self.note_core_only(pts);
        }
        if out.len() > kept && next - emit_end < SYNCWORD_BYTES {
            self.core_bytes = Some(core_size);
        }
        self.advance_to(next);
    }

    // The core size of a track known to have no extensions: what its lost bytes are measured in.
    fn core_only_bytes(&self) -> Option<usize> {
        self.core_bytes.filter(|_| !self.has_exss)
    }

    // Where a later core starts inside the front core's declared size, which is then false.
    fn core_inside(&self, core_size: usize, eos: bool) -> Option<usize> {
        let buf = self.acc.as_slice();
        if size_vouched(buf, core_size, eos) {
            return None;
        }
        let end = buf.len().min(core_size + CORE_HEADER_MIN_BYTES - 1);
        first_core_candidate(&buf[..end], SYNCWORD_BYTES).filter(|&q| q < core_size)
    }

    // On a core-only track: whether the front core declares less than the track's core size while
    // what follows it ends where whole cores of that size do. Its size is then false.
    fn is_short_core(&self, core_size: usize, next: usize) -> bool {
        let buf = self.acc.as_slice();
        self.core_only_bytes().is_some_and(|n| {
            core_size < n
                && next > core_size
                && (next.is_multiple_of(n) || next.is_multiple_of(n.next_multiple_of(4)))
                && !size_vouched(buf, core_size, true)
                && is_lost_extension(&buf[core_size..next])
        })
    }

    // Where a core sync of implausible size starts a damaged unit of its own before `end`: behind
    // the front unit's exactly sized extensions, or behind the core of a core-only track.
    fn damaged_core_at(&self, core_size: usize, end: usize) -> Option<usize> {
        let buf = self.acc.as_slice();
        let mut at = exss_start(buf, core_size);
        for _ in 0..MAX_EXSS_PER_AU {
            match buf
                .get(at..)
                .filter(|t| t.starts_with(&DTS_HD_EXT_SYNC))
                .and_then(exss_frame_size)
            {
                Some(n) if (SYNCWORD_BYTES..=MAX_AU_BYTES).contains(&n) => at += n,
                _ => break,
            }
        }
        (end > at
            && (at > core_size || self.core_only_bytes().is_some())
            && buf.get(at..).is_some_and(|t| t.starts_with(&DTS_CORE_SYNC)))
        .then_some(at)
    }

    fn note_stray(&mut self, bytes: usize) {
        self.unframed += bytes;
        if self.core_only_bytes().is_some() && !self.behind_gap {
            self.stray += bytes;
        }
    }

    // Count the whole units the discarded bytes held.
    fn settle_stray(&mut self) {
        let bytes = std::mem::take(&mut self.stray);
        let (Some(n), Some(dur_ns)) = (self.core_only_bytes(), self.good_dur_ns) else {
            return;
        };
        let lost = bytes / n;
        if lost > 0 && self.next_pts_ns != PTS_UNSET {
            self.count_lost(lost, dur_ns, bytes);
        }
    }

    fn count_lost(&mut self, lost: usize, dur_ns: i64, bytes: usize) {
        for _ in 0..lost {
            self.tally
                .record_collateral_drop(self.next_pts_ns, dur_ns, bytes / lost, "header");
            self.next_pts_ns += dur_ns;
        }
    }

    // Count the units lost in `acc[from..next]`, behind the unit just stamped: by the track's
    // core size, or with extensions by the sets past that unit's own.
    fn skip_lost(&mut self, from: usize, next: usize, dur_ns: i64) {
        if from == next {
            return;
        }
        let left = &self.acc.as_slice()[from..next];
        let bytes = left.len();
        let core_only = self.core_only_bytes();
        let lost = match core_only {
            // A damaged core may have lost bytes too: half of one is still a lost core.
            Some(n) => (bytes / n).max(usize::from(bytes >= n.div_ceil(2))),
            None if left.starts_with(&DTS_CORE_SYNC) => first_exss_count(left).max(1),
            None => first_exss_count(left).saturating_sub(1),
        };
        self.count_lost(lost, dur_ns, bytes);
        // A later PES's timestamp names the first unit starting in it, which may be a lost one.
        let mark = self.acc.mark_at(next);
        if let (Some(n), Some((at, facts))) = (core_only, mark)
            && let Some(p) = facts
                .presentation_ns()
                .filter(|&p| p != self.last_front_pts)
        {
            let inside = (next - at.max(from)) / n;
            if inside > 0 {
                self.last_front_pts = p;
                self.next_pts_ns = p + inside as i64 * dur_ns;
            }
        }
    }

    // The front core's declared size is false: it is one lost unit, and `next` starts another.
    fn drop_false_core(&mut self, next: usize) {
        let dur_ns = self
            .good_dur_ns
            .unwrap_or_else(|| dts_core_duration_ns(self.acc.as_slice()) as i64);
        let pts = self.stamp_pts(self.front_pts(), dur_ns);
        let own = self.core_only_bytes().map_or(next, |n| n.min(next));
        self.tally
            .record_drop(pts, dur_ns, own, DropReason::FrameSize.as_str());
        self.skip_lost(own, next, dur_ns);
        self.advance_to(next);
    }

    fn advance_to(&mut self, next: usize) {
        self.drain_front(next);
        // The mark over the new front carries the next AU's PTS; `pending_pts` is the fallback.
        // A drained buffer's offset-0 mark is still the emitted AU's: invalidate it, or a later
        // PTS-less PES would reuse that stale PTS.
        self.pending_pts = if self.acc.is_empty() {
            PTS_UNSET
        } else {
            self.front_pts()
        };
    }

    /// PTS for the access unit at the front of the buffer: the facts of the
    /// packet covering offset 0, falling back to the unit's captured base.
    fn front_pts(&self) -> i64 {
        self.acc
            .front()
            .presentation_ns()
            .unwrap_or(self.pending_pts)
    }

    /// Source offset for that same unit — from the SAME packet as its PTS,
    /// which is the property the shared buffer exists to guarantee.
    fn front_source(&self) -> Option<crate::pes::SourcePos> {
        self.acc.front().source
    }
}

// Whether what follows a core vouches for its declared size: a sync where it ends, or at the
// four-byte boundary behind it. `!eos`: too few bytes to tell count as yes, more are coming.
fn size_vouched(buf: &[u8], core_size: usize, eos: bool) -> bool {
    if !eos && buf.len() < core_size.next_multiple_of(4) + SYNCWORD_BYTES {
        return true;
    }
    [exss_start(buf, core_size), core_size.next_multiple_of(4)]
        .into_iter()
        .filter_map(|at| buf.get(at..))
        .any(|t| {
            [DTS_CORE_SYNC, DTS_HD_EXT_SYNC]
                .iter()
                .any(|s| t.starts_with(s) || s.starts_with(t))
        })
}

// Where another extension frame starts inside the `sz` bytes the front one declares: its size
// is then false. Without a doubt about the end, only a frame chained to a sync counts.
fn exss_inside(buf: &[u8], sz: usize) -> Option<usize> {
    let syncs = [DTS_HD_EXT_SYNC, DTS_CORE_SYNC];
    let whole = |t: &[u8]| syncs.iter().any(|s| t.starts_with(s));
    let maybe = |t: &[u8]| whole(t) || syncs.iter().any(|s| s.starts_with(t));
    let behind = buf.get(sz..);
    if behind.is_some_and(whole) {
        return None;
    }
    let doubt = !behind.is_some_and(maybe);
    let end = buf.len().min(sz + SYNCWORD_BYTES - 1);
    let mut from = SYNCWORD_BYTES;
    while let Some(rel) = find_sync(buf.get(from..end)?, &DTS_HD_EXT_SYNC) {
        let q = from + rel;
        let plausible =
            exss_frame_size(&buf[q..]).filter(|n| (SYNCWORD_BYTES..=MAX_AU_BYTES).contains(n));
        if let Some(n) = plausible {
            match buf.get(q + n..).filter(|t| t.len() >= SYNCWORD_BYTES) {
                Some(t) if whole(t) => return Some(q),
                None if doubt => return Some(q),
                _ => {}
            }
        }
        from = q + SYNCWORD_BYTES;
    }
    None
}

// Extension substreams that open a unit's set (nExtSSIndex 0) in `data`.
fn first_exss_count(data: &[u8]) -> usize {
    let (mut n, mut from) = (0, 0);
    while let Some(rel) = find_sync(&data[from..], &DTS_HD_EXT_SYNC) {
        let at = from + rel;
        n += usize::from(data.get(at + 5).is_some_and(|b| b >> 6 == 0));
        from = at + SYNCWORD_BYTES;
    }
    n
}

// Whether the bytes left out behind a core are extension data: not alignment padding, nor the
// first bytes of the next core's syncword.
fn is_lost_extension(skipped: &[u8]) -> bool {
    skipped.iter().any(|&b| b != 0) && !DTS_CORE_SYNC.starts_with(skipped)
}

/// Loop control for the EXSS-only helpers; `NotExss` = no EXSS present.
enum Step {
    Continue,
    Break,
    NotExss,
}

// Test-only count of `drain_front` calls, proving a bogus-sync resync is one drain.
#[cfg(test)]
thread_local! {
    static DRAIN_CALLS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Hard cap on a buffered access unit (core + all its extension substreams).
/// A DTS-HD MA frame is at most a few tens of KB; if the buffer grows past
/// this without a clean boundary we resync rather than stall or balloon.
const MAX_AU_BYTES: usize = 65536;
// Access units one call may return, as for TrueHD and AC-3.
const MAX_UNITS_PER_CALL: usize = 65_536;

// Most EXSS headers walked for one unit: nExtSSIndex is 2 bits, so a real one has at most 4.
const MAX_EXSS_PER_AU: usize = 16;

// Chained core-less EXSS frames needed to enter EXSS-only mode, so the orphan
// extensions of one or two lost leading cores in a DTS-HD MA/HRA stream can't.
const EXSS_ONLY_MIN_CHAIN: usize = 3;

// "Enough bytes to read the fsize field" — a HEADER-LAYOUT minimum, distinct from
// MIN_CORE_FRAME_BYTES (the decoded-size validity floor).
const CORE_HEADER_MIN_BYTES: usize = 10;

// ETSI TS 102 114 on-wire FSIZE floor is 95, so a real core frame is at least 96 bytes; a
// smaller decoded size means a false/corrupt sync, so we resync rather than close an AU at a
// junk boundary.
const MIN_CORE_FRAME_BYTES: usize = 96;

// Sentinel for "no valid PTS base captured yet": real PTS-in-ns values are
// non-negative, so this can never collide. Marks the base invalid after a
// forced flush so the next PES sets it regardless of buffer state.
const PTS_UNSET: i64 = -1;

impl CodecParser for DtsParser {
    fn parse(&mut self, pes: &PesPacket) -> Vec<Frame> {
        let mut frames = Vec::new();
        let mut gap_carry = 0;
        // B1: packets were lost before this PES. A complete unit still held is emitted; a
        // truncated one is dropped, never joined to post-gap bytes.
        if pes.discontinuity {
            frames = self.flush_tail();
            self.behind_gap = true;
            // A PTS-less PES after a gap continues from the pre-gap projection, not 0: early by
            // the gap's length, which is unknown.
            gap_carry = if self.next_pts_ns != PTS_UNSET {
                self.next_pts_ns
            } else {
                self.continuation_base_ns()
            };
            self.pending_pts = PTS_UNSET;
            self.next_pts_ns = PTS_UNSET;
            self.last_front_pts = PTS_UNSET;
        }
        if pes.data.is_empty() {
            return frames;
        }
        self.fed = true;
        // A PES with no PTS (rare for audio, but legal) must NOT reset the
        // timeline to 0 — continue from the most recent known base.
        let pts_ns = super::pesbuf::PesFacts::of(pes)
            .presentation_ns()
            .unwrap_or_else(|| {
                if pes.discontinuity {
                    gap_carry
                } else {
                    // The newest timestamp buffered, else the running base.
                    self.acc
                        .last_pts_at(self.acc.len())
                        .filter(|_| self.pending_pts != PTS_UNSET)
                        .unwrap_or_else(|| self.continuation_base_ns())
                }
            });

        // Blu-ray DTS-HD MA/HRA: core frame + extension substreams (lossless data)
        // arrive in SEPARATE, later PES packets, so assemble core-to-next-core
        // (else extensions get dropped = lossy core) and capture PTS base fresh.
        if self.acc.is_empty() || self.pending_pts == PTS_UNSET {
            self.pending_pts = pts_ns;
        }
        // Mark where THIS PES's bytes begin, with its PTS: the emitted AU takes
        // the PTS of the PES covering its first byte (see `front_pts`), so an AU
        // whose core arrived earlier keeps that timestamp over later extensions.
        let held = self.acc.len();
        let evicted = self.acc.push_with(
            &pes.data,
            super::pesbuf::PesFacts::of(pes).with_pts_ns(pts_ns),
        );
        // `PesBuf` dropped its oldest bytes: the offset no longer fits.
        if evicted > 0 {
            self.no_core_below = 0;
            self.boundary = BoundaryScan::default();
            self.unframed += evicted;
            let units = self.core_only_bytes().map_or(1, |n| (evicted / n).max(1));
            self.evicted += units as u64;
            tracing::warn!(target: "mux", bytes = evicted, "dts: the buffer limit was reached; the oldest bytes were discarded");
            // The packet's own front went: its time names a lost unit, as in `skip_lost`.
            if evicted > held
                && pts_ns != self.last_front_pts
                && let (Some(n), Some(dur_ns)) = (self.core_only_bytes(), self.good_dur_ns)
            {
                // The held core's own rest comes first in the packet.
                let rest = held.next_multiple_of(n) - held;
                let lost = (evicted - held).saturating_sub(rest).div_ceil(n) as i64;
                self.last_front_pts = pts_ns;
                self.next_pts_ns = pts_ns.saturating_add(lost.saturating_mul(dur_ns));
            }
        }

        loop {
            // The rest stays buffered (bounded by PesBuf) for the next call.
            if frames.len() >= MAX_UNITS_PER_CALL {
                break;
            }
            if self.exss_only {
                match self.frame_exss(false, &mut frames) {
                    Step::Continue => continue,
                    _ => break,
                }
            }
            // Resync to the first candidate core sync; drop leading junk and any run of
            // bogus (implausibly sized) syncs in ONE drain rather than 4 bytes at a time.
            let Some(start) = self.next_core() else {
                if !self.core_seen {
                    match self.probe_exss_only() {
                        Step::Continue => continue,
                        Step::Break => break,
                        Step::NotExss => {}
                    }
                }
                // No candidate core sync yet — keep at most a 3-byte tail so a
                // sync split across PES packets can still be found next time.
                if self.acc.len() > SYNCWORD_BYTES - 1 {
                    let tail = self.acc.len() - (SYNCWORD_BYTES - 1);
                    self.note_stray(tail);
                    self.drain_front(tail);
                }
                break;
            };
            self.core_seen = true;
            if start > 0 {
                self.note_stray(start);
                self.drain_front(start);
                // The sync `find_sync` located at offset `start` is now at
                // offset 0 by construction, so a re-scan would be a redundant
                // O(buf_len) walk per iteration; assert the invariant instead.
                debug_assert_eq!(
                    find_sync(self.acc.as_slice(), &DTS_CORE_SYNC),
                    Some(0),
                    "drain_front(start) must leave the core sync at offset 0"
                );
            }
            self.settle_stray();
            self.behind_gap = false;

            // Need the core header to size the core frame.
            if self.acc.len() < CORE_HEADER_MIN_BYTES {
                break;
            }
            // Plausible by construction: `first_core_candidate` skipped bogus sizes.
            let core_size = dts_core_frame_size(self.acc.as_slice());
            if self.acc.len() < core_size {
                break; // core frame not fully buffered yet — wait
            }
            if !self.boundary.inside_clear {
                if let Some(q) = self.core_inside(core_size, false) {
                    self.drop_false_core(q);
                    continue;
                }
                // Final once the bytes that decide it are here.
                self.boundary.inside_clear = self.acc.len()
                    >= (core_size + CORE_HEADER_MIN_BYTES - 1)
                        .max(core_size.next_multiple_of(4) + SYNCWORD_BYTES);
            }

            // The AU ends at the next *valid* core sync; extension bytes can contain
            // false syncword matches, so `next_core_boundary` validates decoded size.
            // `forced` marks a safety-valve flush whose PTS must NOT become the base.
            let mut forced = false;
            let boundary = next_core_boundary(self.acc.as_slice(), core_size, &mut self.boundary);
            let (au_end, ext_clean) = match boundary {
                NextCore::Found { end, ext_clean } => (end, ext_clean),
                NextCore::NeedMore if self.acc.len() <= MAX_AU_BYTES => break,
                NextCore::NeedMore => {
                    // Past the AU cap the declared size is not believed: end at the next core in
                    // the buffer, even a cut one, or else flush, so crafted input can't grow `acc`.
                    match first_core_candidate(self.acc.as_slice(), core_size) {
                        Some(q) => (q, false),
                        None => {
                            forced = true;
                            (self.acc.len(), false)
                        }
                    }
                }
                NextCore::None => {
                    // No next core sync yet: trailing extension PES packets may
                    // still arrive, so WAIT rather than emit a lossy core-only
                    // frame, unless the buffer has grown unreasonably large.
                    if self.acc.len() <= MAX_AU_BYTES {
                        break;
                    }
                    forced = true;
                    // Damage behind the core is not passed off as its extension: same rule as EOS.
                    let end = self.acc.len();
                    (end, final_au_end(self.acc.as_slice(), core_size) == end)
                }
            };

            if !forced && !ext_clean && self.is_short_core(core_size, au_end) {
                self.drop_false_core(au_end);
                continue;
            }
            // When the extension boundary is GARBAGE (`ext_clean == false`), emit
            // the clean core ALONE (lossy) and drain past it to the next core; an
            // unsizeable-but-recognized extension is kept in full (lossless).
            let emit_end = if ext_clean {
                self.damaged_core_at(core_size, au_end).unwrap_or(au_end)
            } else {
                core_size
            };
            self.emit_front(core_size, emit_end, au_end, &mut frames);
            if forced {
                // Safety-valve flush: the next AU's real core PES hasn't arrived,
                // so invalidate the PTS rather than inherit this non-core PES's.
                self.pending_pts = PTS_UNSET;
            }
        }

        // An empty buffer holds no bytes for a mark to attribute, so drop the
        // marks with them. `drain` deliberately keeps the mark covering the new
        // front — correct while bytes remain, stale once none do.
        if self.acc.is_empty() {
            self.clear_acc();
        }

        frames
    }

    fn flush(&mut self) -> Vec<Frame> {
        let out = self.flush_tail();
        // Data came, and never a frame or a fault: say so rather than end silently.
        if self.fed && self.tally.is_untouched() {
            let pts = self.continuation_base_ns();
            self.tally
                .record_collateral_drop(pts, 0, self.unframed, "no-frame");
        } else if self.unframed > MAX_AU_BYTES {
            tracing::warn!(target: "mux", bytes = self.unframed, "dts: data outside any access unit was discarded");
        }
        if self.core_only > 0 {
            tracing::warn!(target: "mux", "dts: {} access unit(s) kept as lossy core only: extension data damaged", self.core_only);
        }
        // Aggregate drop report at end-of-stream (warn-level, always visible).
        self.tally.log_summary();
        out
    }

    fn codec_private(&self) -> Option<Vec<u8>> {
        None
    }

    fn lost_units(&self) -> u64 {
        self.tally.lost_units() + self.core_only - self.core_only_edge + self.evicted
    }
}

impl DtsParser {
    // Emits the buffered access units at end of stream or before a gap. Usually one; more when
    // a damaged extension size had the parser waiting over later cores.
    fn flush_tail(&mut self) -> Vec<Frame> {
        self.settle_stray();
        let mut out = Vec::new();
        while out.len() < MAX_UNITS_PER_CALL
            && self.exss_only
            && matches!(self.frame_exss(true, &mut out), Step::Continue)
        {}
        while out.len() < MAX_UNITS_PER_CALL && self.acc.as_slice().starts_with(&DTS_CORE_SYNC) {
            // 0 for a header that is not fully buffered; a truncated core is never emitted.
            let core_size = dts_core_frame_size(self.acc.as_slice());
            if core_size < MIN_CORE_FRAME_BYTES {
                break;
            }
            if let Some(q) = self.core_inside(core_size, true) {
                self.drop_false_core(q);
                continue;
            }
            if self.acc.len() < core_size {
                break;
            }
            let au_end = final_au_end(self.acc.as_slice(), core_size);
            let emit_end = self.damaged_core_at(core_size, au_end).unwrap_or(au_end);
            let next =
                first_core_candidate(self.acc.as_slice(), emit_end).unwrap_or(self.acc.len());
            if emit_end == core_size && self.is_short_core(core_size, next) {
                self.drop_false_core(next);
                continue;
            }
            // With nothing behind it, the gap or the end cut this unit's extension.
            let last = next == self.acc.len();
            let before = self.core_only;
            self.emit_front(core_size, emit_end, next, &mut out);
            if last {
                self.core_only_edge += self.core_only - before;
            }
        }
        if out.len() >= MAX_UNITS_PER_CALL && !self.acc.is_empty() {
            let bytes = self.acc.len();
            tracing::warn!(target: "mux", bytes, "dts: too many access units at once; the rest is discarded");
            let pts = self.front_pts();
            self.tally
                .record_collateral_drop(pts, 0, bytes, "unit-limit");
            self.clear_acc();
            return out;
        }
        // What is left starts with a core that is cut, or whose size is false with no good
        // core behind it: whole units of it were lost.
        let left = self.acc.as_slice();
        if left.starts_with(&DTS_CORE_SYNC) {
            let bytes = left.len();
            let dur_ns = self.core_dur_ns(left);
            let lost = self
                .core_only_bytes()
                .map_or_else(|| first_exss_count(left), |n| bytes / n);
            if lost > 0 {
                self.stamp_pts(self.front_pts(), 0);
                self.count_lost(lost, dur_ns, bytes);
            }
        } else if self.exss_only && !left.is_empty() {
            // DTS Express: the last extension frame never completed.
            let bytes = left.len();
            let pts = self.front_pts();
            self.tally.record_edge_drop(pts, 0, bytes, "truncated");
        }
        self.clear_acc();
        out
    }
}

/// Offset where the FINAL access unit ends at end of stream, a gap or a forced flush,
/// mirroring `next_core_boundary`.
/// Complete extension substreams are kept; a plausible or truncated trailing core begins a
/// NEW AU that never closed, so the AU ends there; garbage or a truncated extension leaves
/// the core alone.
fn final_au_end(buf: &[u8], core_size: usize) -> usize {
    let mut pos = exss_start(buf, core_size);
    let mut hops = 0;
    loop {
        let tail = &buf[pos..];
        if tail.is_empty() {
            return buf.len();
        }
        if tail.len() < SYNCWORD_BYTES {
            // A core-sync prefix is a truncated new AU (dropped); anything else is a
            // truncated extension or garbage, which leaves the core alone.
            return if DTS_CORE_SYNC.starts_with(tail) {
                pos
            } else {
                core_size
            };
        }
        if buf[pos..].starts_with(&DTS_HD_EXT_SYNC) {
            match exss_frame_size(&buf[pos..]) {
                // A fully-buffered extension substream belongs to this AU.
                Some(sz) if sz >= SYNCWORD_BYTES && buf.len() >= pos + sz => {
                    pos += sz;
                    hops += 1;
                    // Crafted headers can chain far: keep the core alone, as in
                    // `next_core_boundary`.
                    if hops > MAX_EXSS_PER_AU {
                        return core_size;
                    }
                }
                // Sized but truncated at EOS: a decoder would read past it; core only.
                Some(sz) if sz >= SYNCWORD_BYTES => return core_size,
                // Unsizeable: scan for the next core, as parse() does.
                _ => return first_core_candidate(buf, pos).unwrap_or(buf.len()),
            }
        } else if buf[pos..].starts_with(&DTS_CORE_SYNC) {
            // The next core starts a new AU: this one ends here. Plausibility as in
            // next_core_boundary: a false sync stays with this AU.
            return first_core_candidate(buf, pos).unwrap_or(buf.len());
        } else {
            // Garbage at the extension boundary: parse() emits the core alone.
            return core_size;
        }
    }
}

// Where extensions after a core begin: an EXSS is 4-byte aligned after a core whose size is
// not a multiple of 4, so skip up to 3 padding bytes to it.
fn exss_start(buf: &[u8], core_size: usize) -> usize {
    let aligned = core_size.next_multiple_of(4);
    let padded_exss = buf
        .get(aligned..)
        .is_some_and(|t| t.starts_with(&DTS_HD_EXT_SYNC));
    let direct = buf
        .get(core_size..)
        .is_some_and(|t| t.starts_with(&DTS_CORE_SYNC) || t.starts_with(&DTS_HD_EXT_SYNC));
    if padded_exss && !direct {
        aligned
    } else {
        core_size
    }
}

// First core sync at or after `from` whose header is truncated (undecidable) or whose size is
// plausible; bogus syncs before it are skipped in one pass.
fn first_core_candidate(buf: &[u8], from: usize) -> Option<usize> {
    let mut from = from;
    while let Some(rel) = find_sync(&buf[from..], &DTS_CORE_SYNC) {
        let pos = from + rel;
        if buf.len() - pos < CORE_HEADER_MIN_BYTES
            || (MIN_CORE_FRAME_BYTES..=MAX_AU_BYTES).contains(&dts_core_frame_size(&buf[pos..]))
        {
            return Some(pos);
        }
        from = pos + SYNCWORD_BYTES;
    }
    None
}

// Test-only count of bytes `find_sync` searched, pinning the resync work bound.
#[cfg(test)]
thread_local! {
    static SCANNED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

fn find_sync(data: &[u8], pattern: &[u8; 4]) -> Option<usize> {
    if data.len() < 4 {
        return None;
    }
    let found = (0..=data.len() - 4).find(|&i| data[i..i + 4] == *pattern);
    #[cfg(test)]
    SCANNED.with(|c| c.set(c.get() + found.map_or(data.len(), |i| i + 1)));
    found
}

/// Result of scanning for the next valid core sync that closes an access unit.
enum NextCore {
    /// A valid next core sync was found; the access unit ends at this offset.
    /// `ext_clean` is `false` only when the byte at the extension boundary was
    /// GARBAGE — neither a core sync nor a DTS-HD extension sync — meaning the
    /// extension region is corrupt (damaged source encoding). The caller then
    /// emits the clean DTS core alone and drops the garbage, instead of shipping
    /// a corrupt AU that makes the decoder cascade DSYNC / "Read past end of XLL".
    /// It stays `true` when the region is a real (if unsizeable) extension sync —
    /// that path is load-bearing for valid streams and must NOT be dropped.
    Found { end: usize, ext_clean: bool },
    /// A candidate core sync was found but its header isn't fully buffered yet,
    /// so its validity can't be decided — wait for more data.
    NeedMore,
    /// No (further) core sync found in the buffer.
    None,
}

// Byte length shared by both 32-bit DTS syncwords (core and EXSS).
const SYNCWORD_BYTES: usize = DTS_CORE_SYNC.len();

// EXSS header field bit widths (ETSI TS 102 114). `bHeaderSizeType` selects short form
// (`nuExtSSHeaderSize` 8b, `nuExtSSFsize` 16b) or long (12/20b).
const EXSS_USER_DEFINED_BITS: u32 = 8;
const EXSS_INDEX_BITS: u32 = 2;
const EXSS_HEADER_SIZE_TYPE_BITS: u32 = 1;
const EXSS_HDRSIZE_BITS_SHORT: u32 = 8;
const EXSS_FSIZE_BITS_SHORT: u32 = 16;
const EXSS_HDRSIZE_BITS_LONG: u32 = 12;
const EXSS_FSIZE_BITS_LONG: u32 = 20;
/// `bHeaderSizeType == 1` selects the long-form field widths.
const EXSS_HEADER_SIZE_TYPE_LONG: u32 = 1;
/// Bytes that must be buffered to read the EXSS size fields in the worst case
/// (long form): the 4-byte sync plus the bits up through `nuExtSSFsize`.
const EXSS_HEADER_MIN_BYTES: usize = SYNCWORD_BYTES
    + (EXSS_USER_DEFINED_BITS
        + EXSS_INDEX_BITS
        + EXSS_HEADER_SIZE_TYPE_BITS
        + EXSS_HDRSIZE_BITS_LONG
        + EXSS_FSIZE_BITS_LONG)
        .div_ceil(u8::BITS) as usize;

// EXSS total byte size (including the sync), read precisely from its header; `buf` must begin
// with DTS_HD_EXT_SYNC. Lets the AU framer skip the extension exactly rather than scanning its
// payload.
fn exss_frame_size(buf: &[u8]) -> Option<usize> {
    if buf.len() < EXSS_HEADER_MIN_BYTES {
        return None;
    }
    let mut r = BitReader::new(&buf[SYNCWORD_BYTES..]);
    let _user = r.read_bits(EXSS_USER_DEFINED_BITS)?; // nUserDefinedBits
    let _idx = r.read_bits(EXSS_INDEX_BITS)?; // nExtSSIndex
    let large = r.read_bits(EXSS_HEADER_SIZE_TYPE_BITS)? == EXSS_HEADER_SIZE_TYPE_LONG;
    let (hbits, fbits) = if large {
        (EXSS_HDRSIZE_BITS_LONG, EXSS_FSIZE_BITS_LONG)
    } else {
        (EXSS_HDRSIZE_BITS_SHORT, EXSS_FSIZE_BITS_SHORT)
    };
    let _hdr = r.read_bits(hbits)?; // nuExtSSHeaderSize (not needed for framing)
    let fsize_minus_one = r.read_bits(fbits)?; // nuExtSSFsize = total bytes - 1
    Some(fsize_minus_one as usize + 1)
}

// `(samples, rate)` of one EXSS frame: `512 * (nuExSSFrameDurationCode + 1)` samples at the
// `nuRefClockCode` rate (32/44.1/48 kHz). `None` without static fields.
fn exss_timing(buf: &[u8]) -> Option<(u64, u64)> {
    let mut r = BitReader::new(buf.get(SYNCWORD_BYTES..)?);
    r.skip_bits(EXSS_USER_DEFINED_BITS + EXSS_INDEX_BITS)?;
    let (hbits, fbits) = if r.read_bits(EXSS_HEADER_SIZE_TYPE_BITS)? == EXSS_HEADER_SIZE_TYPE_LONG {
        (EXSS_HDRSIZE_BITS_LONG, EXSS_FSIZE_BITS_LONG)
    } else {
        (EXSS_HDRSIZE_BITS_SHORT, EXSS_FSIZE_BITS_SHORT)
    };
    r.skip_bits(hbits + fbits)?;
    if r.read_bit()? == 0 {
        return None;
    }
    let rate = match r.read_bits(2)? {
        0 => 32_000u64,
        1 => 44_100,
        _ => 48_000,
    };
    Some((512 * (r.read_bits(3)? as u64 + 1), rate))
}

// Test-only count of the EXSS headers `next_core_boundary` walked, pinning its work bound.
#[cfg(test)]
thread_local! {
    static HEADER_HOPS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

// Offset where the current AU ends (start of the next core frame): trailing extensions are
// skipped PRECISELY by declared size, so a false core sync in XLL payload can't be mistaken for
// the boundary.
fn next_core_boundary(buf: &[u8], core_size: usize, seen: &mut BoundaryScan) -> NextCore {
    // Up to 3 alignment bytes may precede the EXSS; decide only once they are buffered.
    if buf.len() < core_size.next_multiple_of(4) + SYNCWORD_BYTES {
        return NextCore::NeedMore;
    }
    let mut pos = exss_start(buf, core_size);
    let ext = pos;
    let mut hops = 0;
    loop {
        if buf.len() < pos + SYNCWORD_BYTES {
            return NextCore::NeedMore; // need a syncword to identify the next chunk
        }
        if buf[pos..].starts_with(&DTS_HD_EXT_SYNC) {
            #[cfg(test)]
            HEADER_HOPS.with(|c| c.set(c.get() + 1));
            match exss_frame_size(&buf[pos..]) {
                Some(sz) if (SYNCWORD_BYTES..=MAX_AU_BYTES).contains(&sz) => {
                    if buf.len() < pos + sz {
                        return NextCore::NeedMore; // extension not fully buffered
                    }
                    pos += sz; // skip the whole extension substream precisely
                    hops += 1;
                    // Crafted headers can chain far: not walked again for every unit.
                    if hops > MAX_EXSS_PER_AU {
                        return scan_for_next_core(buf, ext, false, seen);
                    }
                }
                // No access unit is that large: the header is damaged, and so is the region.
                Some(sz) if sz > MAX_AU_BYTES => return scan_for_next_core(buf, ext, false, seen),
                // A real extension sync we couldn't size (truncated/unsupported):
                // heuristic fallback, but the region IS recognized, so keep it.
                _ => return scan_for_next_core(buf, pos, true, seen),
            }
        } else if buf[pos..].starts_with(&DTS_CORE_SYNC) {
            // The bytes right after the precisely-skipped extensions are the next
            // core frame — the AU boundary.
            if buf.len() - pos < CORE_HEADER_MIN_BYTES {
                return NextCore::NeedMore;
            }
            let sz = dts_core_frame_size(&buf[pos..]);
            if (MIN_CORE_FRAME_BYTES..=MAX_AU_BYTES).contains(&sz) {
                return NextCore::Found {
                    end: pos,
                    ext_clean: true,
                };
            }
            return scan_for_next_core(buf, pos, true, seen); // implausible core — recognized sync, keep
        } else {
            // GARBAGE where a declared extension ends: its size may be the damaged part, so
            // look for the next core from the first extension on, and emit the clean core alone.
            return scan_for_next_core(buf, ext, false, seen);
        }
    }
}

// Fallback when the extensions cannot be skipped by size: scan for the next core syncword whose
// decoded size is plausible.
fn scan_for_next_core(
    buf: &[u8],
    from: usize,
    ext_clean: bool,
    seen: &mut BoundaryScan,
) -> NextCore {
    // Resume behind what an earlier call searched, when that covers `from`.
    let mut at = if (seen.from..=seen.to).contains(&from) {
        seen.to
    } else {
        seen.from = from;
        from
    };
    let found = loop {
        let Some(rel) = find_sync(&buf[at..], &DTS_CORE_SYNC) else {
            at = at.max(buf.len().saturating_sub(SYNCWORD_BYTES - 1));
            break NextCore::None;
        };
        at += rel;
        if buf.len() - at < CORE_HEADER_MIN_BYTES {
            break NextCore::NeedMore;
        }
        let sz = dts_core_frame_size(&buf[at..]);
        if (MIN_CORE_FRAME_BYTES..=MAX_AU_BYTES).contains(&sz) {
            break NextCore::Found { end: at, ext_clean };
        }
        at += SYNCWORD_BYTES;
    };
    seen.to = at;
    found
}

// `fsize` (14 bits, header bits 46-59) is length-minus-one on the wire; returns `fsize + 1`,
// the core length in bytes. `0` if `data` is short — every caller rejects that via the MIN
// floor.
fn dts_core_frame_size(data: &[u8]) -> usize {
    if data.len() < CORE_HEADER_MIN_BYTES {
        return 0;
    }
    // fsize field: 14 bits starting at bit 46
    // byte 5 bits 1-0, byte 6 all 8, byte 7 bits 7-4
    let fsize =
        ((data[5] as usize & 0x03) << 12) | ((data[6] as usize) << 4) | ((data[7] as usize) >> 4);
    fsize + 1
}

// Samples per DTS core frame: `(NBLKS + 1) * 32`. NBLKS (7 bits, ETSI TS 102 114) = byte4 bit0
// + byte5 bits7-2, after FTYPE/SHORT/CPF.
fn dts_core_samples(data: &[u8]) -> u32 {
    if data.len() < CORE_HEADER_MIN_BYTES {
        return 512; // typical; only reached on a truncated header
    }
    let nblks = ((data[4] as u32 & 0x01) << 6) | (data[5] as u32 >> 2);
    (nblks + 1) * 32
}

/// DTS core sample rate (Hz) from `SFREQ` (4 bits: byte8 bits5-2); reserved
/// indices fall back to 48 kHz so the rate is never zero.
fn dts_core_sample_rate(data: &[u8]) -> u32 {
    if data.len() < CORE_HEADER_MIN_BYTES {
        return 48_000;
    }
    let sfreq = (data[8] as usize >> 2) & 0x0F;
    match DTS_CORE_SR_VALID[sfreq] {
        0 => 48_000,
        r => r,
    }
}

/// Duration of one DTS core access unit in nanoseconds: `samples / rate`,
/// rounded to nearest. This is what lets consecutive core frames packed in a
/// single DVD PES advance monotonically instead of colliding on one PES PTS.
fn dts_core_duration_ns(data: &[u8]) -> u64 {
    let samples = dts_core_samples(data) as u64;
    let rate = dts_core_sample_rate(data) as u64;
    (samples * 1_000_000_000 + rate / 2) / rate
}

// DTS core-header validity constants (ETSI TS 102 114): a NORMAL frame's `deficit_samples` must
// equal this; `npcmblocks` a multiple of DTS_SUBBAND_SAMPLES.
const DTS_PCMBLOCK_SAMPLES: u32 = 32;
const DTS_SUBBAND_SAMPLES: u32 = 8;
// Number of LEGAL 6-bit AMODE codes (ETSI TS 102 114 §5.3.1): 0-15 are defined channel
// arrangements (10-15 are 6/7/8-ch), only 16-63 are reserved.
const DTS_AMODE_COUNT: u32 = 16;
const DTS_LFE_FLAG_INVALID: u32 = 3;

// Sample rate (Hz) per core SFREQ code (ETSI TS 102 114 Table 6-4); `0` marks a reserved code
// (fails validation). Reserved: {0, 4, 5, 9, 10}.
const DTS_CORE_SR_VALID: [u32; 16] = [
    0, 8_000, 16_000, 32_000, 0, 0, 11_025, 22_050, 44_100, 0, 0, 12_000, 24_000, 48_000, 96_000,
    192_000,
];

/// Bits per sample per core `PCMR` code (ETSI TS 102 114); a `0` entry marks a
/// reserved `PCMR` code that fails header validation as an invalid PCM
/// resolution; reserved codes are {4, 7}.
const DTS_CORE_PCMR_BITS: [u8; 8] = [16, 16, 20, 20, 0, 24, 24, 0];

/// Why an access unit was judged undecodable. Each core-header variant is a
/// condition under which the DTS core-frame header (ETSI TS 102 114) is invalid
/// and a decoder would reject the frame; `TrackPoisoned` is our whole-track drop.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DropReason {
    DeficitSamples,
    PcmBlocks,
    FrameSize,
    Amode,
    SampleRate,
    LfeFlag,
    PcmRes,
    TrackPoisoned,
}

impl DropReason {
    /// Short static label for the drop log (the shared tally logs `&str`).
    fn as_str(&self) -> &'static str {
        match self {
            DropReason::DeficitSamples => "deficit-samples",
            DropReason::PcmBlocks => "pcm-blocks",
            DropReason::FrameSize => "frame-size",
            DropReason::Amode => "audio-mode",
            DropReason::SampleRate => "sample-rate",
            DropReason::LfeFlag => "lfe-flag",
            DropReason::PcmRes => "pcm-resolution",
            DropReason::TrackPoisoned => "track-poisoned",
        }
    }
}

// Decodability gate: ETSI TS 102 114 core-header validity checks. `Some` means genuinely
// undecodable; `None` also covers a truncated header (never false-drop our own buffer
// underrun).
fn core_header_drop_reason(au: &[u8]) -> Option<DropReason> {
    let mut r = BitReader::new(au.get(SYNCWORD_BYTES..)?);

    // FTYPE: 1 = NORMAL frame, 0 = TERMINATION frame. Per ETSI TS 102 114 the
    // deficit-sample field must equal 32 ONLY for a normal frame; gating a
    // termination frame on it would silence the last frame of every stream.
    let normal_frame = r.read_bit()? == 1;
    let deficit_samples = r.read_bits(5)? + 1;
    if normal_frame && deficit_samples != DTS_PCMBLOCK_SAMPLES {
        return Some(DropReason::DeficitSamples);
    }
    let crc_present = r.read_bit()? == 1;
    let npcmblocks = r.read_bits(7)? + 1;
    if npcmblocks & (DTS_SUBBAND_SAMPLES - 1) != 0 {
        return Some(DropReason::PcmBlocks);
    }
    let frame_size = r.read_bits(14)? + 1;
    if frame_size < MIN_CORE_FRAME_BYTES as u32 {
        return Some(DropReason::FrameSize);
    }
    let audio_mode = r.read_bits(6)?;
    if audio_mode >= DTS_AMODE_COUNT {
        return Some(DropReason::Amode);
    }
    let sr_code = r.read_bits(4)? as usize;
    if DTS_CORE_SR_VALID[sr_code] == 0 {
        return Some(DropReason::SampleRate);
    }
    let _br_code = r.read_bits(5)?;
    // Reserved bit (ETSI TS 102 114): both reference decoders SKIP it rather
    // than reject on it, so read past without gating — a frame setting it is
    // still fully decodable.
    let _reserved = r.read_bit()?;
    // drc, ts, aux, hdcd (1 each) → ext_audio_type (3) → ext_present, aspf (1 each).
    r.skip_bits(4)?;
    r.skip_bits(3)?;
    r.skip_bits(2)?;
    let lfe_present = r.read_bits(2)?;
    if lfe_present == DTS_LFE_FLAG_INVALID {
        return Some(DropReason::LfeFlag);
    }
    let _predictor_history = r.read_bit()?;
    if crc_present {
        // Skip past the 16-bit header CRC here — it is not verified.
        r.skip_bits(16)?;
    }
    let _filter_perfect = r.read_bit()?;
    let _encoder_rev = r.read_bits(4)?;
    let _copy_hist = r.read_bits(2)?;
    let pcmr_code = r.read_bits(3)? as usize;
    if DTS_CORE_PCMR_BITS[pcmr_code] == 0 {
        return Some(DropReason::PcmRes);
    }
    None
}

// Channels per core AMODE, before the LFE (ETSI TS 102 114 Table 5-4).
pub(crate) const DTS_AMODE_CHANNELS: [u8; DTS_AMODE_COUNT as usize] =
    [1, 2, 2, 2, 2, 3, 3, 4, 4, 5, 6, 6, 6, 7, 8, 8];
// Core EXT_AUDIO_ID of the XCh extension: one discrete rear-centre channel (DTS-ES 6.1).
const DTS_EXT_AUDIO_XCH: u32 = 0;

// Channel count of one access unit, for Matroska Channels: the first EXSS asset's
// `nuTotalNumChs` when present (DTS-HD 7.1 carries a 5.1 core), else the core header.
// `None` when neither can be read. See also `lacks_channel_total`.
pub(crate) fn au_channels(au: &[u8]) -> Option<u8> {
    if au.starts_with(&DTS_HD_EXT_SYNC) {
        return exss_total_channels(au);
    }
    if !au.starts_with(&DTS_CORE_SYNC) {
        return None;
    }
    exss_behind_core(au)
        .and_then(exss_total_channels)
        .or_else(|| core_channels(au))
}

// The extension substream of an access unit that opens with a core, if it has one.
fn exss_behind_core(au: &[u8]) -> Option<&[u8]> {
    au.get(exss_start(au, dts_core_frame_size(au))..)
        .filter(|ext| ext.starts_with(&DTS_HD_EXT_SYNC))
}

/// Whether `au` has an extension substream behind its core whose channel total cannot be
/// read: `au_channels` then gives the core's count, which may not be the stream's.
pub(crate) fn lacks_channel_total(au: &[u8]) -> bool {
    au.starts_with(&DTS_CORE_SYNC)
        && exss_behind_core(au).is_some_and(|ext| exss_total_channels(ext).is_none())
}

// Core count: AMODE channels, plus the LFE (LFF) and an XCh rear centre.
fn core_channels(au: &[u8]) -> Option<u8> {
    let mut r = BitReader::new(au.get(SYNCWORD_BYTES..)?);
    r.skip_bits(1 + 5 + 1 + 7 + 14)?; // FTYPE, SHORT, CPF, NBLKS, FSIZE
    let amode = r.read_bits(6)? as usize;
    r.skip_bits(4 + 5 + 1 + 4)?; // SFREQ, RATE, reserved, DYNF/TIMEF/AUXF/HDCD
    let ext_audio_id = r.read_bits(3)?;
    let ext_audio = r.read_bit()? == 1;
    r.skip_bits(1)?; // ASPF
    let lff = r.read_bits(2)?;
    if lff == DTS_LFE_FLAG_INVALID {
        return None;
    }
    let xch = ext_audio && ext_audio_id == DTS_EXT_AUDIO_XCH;
    Some(DTS_AMODE_CHANNELS.get(amode)? + u8::from(lff != 0) + u8::from(xch))
}

// `nuTotalNumChs` of the first asset of an EXSS (`buf` begins with DTS_HD_EXT_SYNC), walking
// the ExSS header and asset descriptor as ETSI TS 102 114 lays them out. `None` without static fields.
fn exss_total_channels(buf: &[u8]) -> Option<u8> {
    let mut r = BitReader::new(buf.get(SYNCWORD_BYTES..)?);
    r.skip_bits(EXSS_USER_DEFINED_BITS)?;
    let exss_index = r.read_bits(EXSS_INDEX_BITS)?;
    let (hbits, fbits) = if r.read_bits(EXSS_HEADER_SIZE_TYPE_BITS)? == EXSS_HEADER_SIZE_TYPE_LONG {
        (EXSS_HDRSIZE_BITS_LONG, EXSS_FSIZE_BITS_LONG)
    } else {
        (EXSS_HDRSIZE_BITS_SHORT, EXSS_FSIZE_BITS_SHORT)
    };
    r.skip_bits(hbits + fbits)?;
    if r.read_bit()? == 0 {
        return None; // bStaticFieldsPresent
    }
    r.skip_bits(2 + 3)?; // nuRefClockCode, nuExSSFrameDurationCode
    if r.read_bit()? == 1 {
        r.skip_bits(36)?; // nuTimeStamp, nLSB
    }
    let presentations = r.read_bits(3)? + 1;
    let assets = r.read_bits(3)? + 1;
    // One 8-bit nuActiveAssetMask per EXSS set in each presentation's nuActiveExSSMask.
    let mut active_masks = 0;
    for _ in 0..presentations {
        active_masks += r.read_bits(exss_index + 1)?.count_ones();
    }
    r.skip_bits(active_masks * 8)?;
    if r.read_bit()? == 1 {
        // Mixing metadata: adjustment level, speaker-mask width, configs and their masks.
        r.skip_bits(2)?;
        let mask_bits = (r.read_bits(2)? + 1) * 4;
        let configs = r.read_bits(2)? + 1;
        r.skip_bits(configs * mask_bits)?;
    }
    r.skip_bits(assets * fbits)?; // nuAssetFsize
    r.skip_bits(9 + 3)?; // first descriptor: nuAssetDescriptFsize, nuAssetIndex
    if r.read_bit()? == 1 {
        r.skip_bits(4)?; // nuAssetTypeDescriptor
    }
    if r.read_bit()? == 1 {
        r.skip_bits(24)?; // LanguageDescriptor
    }
    if r.read_bit()? == 1 {
        let text_bytes = r.read_bits(10)? + 1;
        r.skip_bits(text_bytes * 8)?; // nuInfoTextString
    }
    r.skip_bits(5 + 4)?; // nuBitResolution, nuMaxSampleRate
    u8::try_from(r.read_bits(8)? + 1).ok()
}

#[cfg(test)]
#[path = "dts_tests.rs"]
pub(crate) mod tests;
