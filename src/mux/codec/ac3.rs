//! AC3 (Dolby Digital) / EAC3 (Dolby Digital Plus) frame parser.
//!
//! Every (E-)AC-3 syncframe starts with syncword 0x0B77. An E-AC-3 access unit
//! (ETSI TS 102 366 / ATSC A/52 Annex E) is a whole FRAME SET: the mandatory
//! independent substream (`substreamid` 0) plus every dependent and additional
//! substream that follows it, all covering the SAME time period, so this parser
//! groups syncframes into access units at each `substreamid`-0 independent
//! substream rather than at every syncframe. Buffers across PES boundaries so
//! access units that span two PES packets are emitted complete, never split.

use super::crc::crc16_ansi;
use super::pesbuf::{MAX_BUFFERED_BYTES, PesBuf};
use super::{CodecParser, Frame, PesPacket, pts_to_ns};

// Sample rates by fscod (0=48kHz, 1=44.1kHz, 2=32kHz). fscod=3 is reserved in AC-3 / signals
// E-AC-3 "fscod2".
const SAMPLE_RATES: [u32; 4] = [48_000, 44_100, 32_000, 48_000];

/// E-AC-3 reduced sample rates indexed by fscod2 (byte-4 bits `[5:4]`), used when
/// fscod==3. Index 3 is reserved; we fall back to 48 kHz for it.
pub(crate) const EAC3_REDUCED_RATES: [u32; 4] = [24_000, 22_050, 16_000, 48_000];

// Minimum byte length of a valid (E-)AC-3 frame: syncword (2) + BSI header
// (~4). Rejects the frmsiz=0/1 sub-header junk `eac3_frame_size` could
// otherwise report as a 2/4-byte "frame".
const MIN_FRAME_BYTES: usize = 6;
// Largest (E-)AC-3 frame accepted.
const MAX_FRAME_BYTES: usize = 8192;

/// AC-3 (legacy) always carries 6 audio blocks × 256 samples = 1536 samples.
const AC3_SAMPLES_PER_FRAME: u32 = 1536;

// Test-only counts of the bytes CRC-checked, for inner candidates and for whole outer frames,
// pinning those work bounds.
#[cfg(test)]
thread_local! {
    static INNER_CRC_BYTES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static OUTER_CRC_BYTES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

// Most syncwords tried inside one failed frame: bounds the CRC work on crafted input.
const MAX_INNER_SYNCS: usize = 8;

// Header bits a stream keeps from frame to frame: byte 4 without its lowest bit (AC-3: the
// 44.1 kHz padding code; E-AC-3: lfeon, so the key does not tell the LFE apart) and the bsid.
fn head_key(d: &[u8]) -> [u8; 2] {
    [d[4] & 0xFE, d[5] & 0xF8]
}

/// Why a syncframe, and with it its access unit, is dropped.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DropReason {
    TrackPoisoned,
    Bsid,
    Crc,
    Size,
}

impl DropReason {
    /// The label in the drop log.
    fn as_str(self) -> &'static str {
        match self {
            DropReason::TrackPoisoned => "track-poisoned",
            DropReason::Bsid => "bsid",
            DropReason::Crc => "crc",
            DropReason::Size => "size",
        }
    }
}

fn syncframe_size(d: &[u8], bsid: u8) -> usize {
    if bsid >= 11 {
        eac3_frame_size(d)
    } else {
        ac3_frame_size(d)
    }
}

// Hard cap on the carry-over buffer: one worst-case straddling frame set (72 × 8192-byte
// syncframes, Annex E) plus slack.
const MAX_AC3_BUF: usize = 1024 * 1024;
// Access units one call may return, as for TrueHD. In a full buffer that allows 256 bytes each.
const MAX_UNITS_PER_CALL: usize = 65_536;

pub struct Ac3Parser {
    /// Leftover bytes from previous PES (incomplete frame at end), each still
    /// attributable to the packet that carried it — so an access unit that
    /// began in an earlier packet takes THAT packet's source offset, not the
    /// one that happened to complete it.
    acc: PesBuf,
    /// PTS (ns) to stamp on the frame that begins the carry-over `acc` — i.e.
    /// the running per-frame PTS at the point the partial tail was retained.
    /// Used by `flush()` to time the final buffered frame at EOS.
    flush_pts_ns: i64,
    /// Keep/drop bookkeeping for the CRC decodability gate. A frame that fails
    /// its native CRC is dropped rather than shipped as a decoder-choking glitch;
    /// the running PTS is advanced across it (see the emit loop) so the drop is a
    /// silence gap, never a shift of the following audio.
    tally: super::dropgate::DropTally,
    /// Access units kept without the extension substreams they lost.
    core_only: u64,
    /// The part of `core_only` cut by a gap or the end.
    core_only_edge: u64,
    /// No unit has been closed since the start or the last gap: what fails first may be a false
    /// syncword in the tail of a frame cut there.
    behind_gap: bool,
    /// Set once a syncframe that EXTENDS an access unit (a dependent substream, or
    /// `substreamid` != 0) has passed its check, attached to an open unit or not. Until then a
    /// trailing LEGACY AC-3 syncframe is emitted in-call; afterwards it is held across the
    /// PES boundary, as it may be the core of a frame set whose rest is in the next PES.
    saw_extension: bool,
    /// The access unit held open across the last PES boundary, ALREADY scanned. The
    /// carry-over begins at its first byte, so the next call resumes after it instead of
    /// sizing and CRC-checking it again.
    held: Option<HeldAu>,
    /// `head_key` of the last good frame that began an access unit.
    head: Option<[u8; 2]>,
    /// The last good access unit: what lost bytes are measured in.
    last_good: Option<GoodUnit>,
    /// The last PES's timestamp while no unit has started in that PES's bytes.
    anchor: Option<PtsAnchor>,
    /// Bytes discarded since the last access unit in earlier packets.
    skipped: usize,
    /// The cut frame kept at the front of `acc` began its PES.
    lead_cut: bool,
    /// Test-only: syncframes examined (sized + CRC-gated) by
    /// `scan_access_units`. Pins the resume above — the property it exists for
    /// is a WORK bound, which no frame-level assertion can observe.
    #[cfg(test)]
    frames_scanned: u64,
}

impl Default for Ac3Parser {
    fn default() -> Self {
        Self::new()
    }
}

impl Ac3Parser {
    pub fn new() -> Self {
        Self {
            acc: PesBuf::with_capacity(4096),
            flush_pts_ns: 0,
            tally: super::dropgate::DropTally::new("ac3"),
            core_only: 0,
            core_only_edge: 0,
            behind_gap: true,
            saw_extension: false,
            held: None,
            head: None,
            last_good: None,
            anchor: None,
            skipped: 0,
            lead_cut: false,
            #[cfg(test)]
            frames_scanned: 0,
        }
    }

    /// Access units dropped as undecodable so far. `lost_units` is what reaches the run result.
    pub fn dropped_frames(&self) -> u64 {
        self.tally.dropped_frames()
    }

    /// Total decoded duration (ns) of dropped access units.
    pub fn dropped_duration_ns(&self) -> u64 {
        self.tally.dropped_duration_ns()
    }

    // A frame that fails its check with no syncword at its end was cut or mis-sized, so a good
    // one may start inside it: its offset. A candidate must pass its CRC, or, when it runs past
    // the buffer, look like the stream's own frames. `budget` is the CRC work left to the call.
    fn resync_inside(
        &self,
        data: &[u8],
        start: usize,
        frame_size: usize,
        budget: &mut usize,
    ) -> Option<usize> {
        let end = (start + frame_size).min(data.len());
        // A frame that runs past the data (at the end) gives way only to a whole good frame.
        let cut = start + frame_size > data.len();
        if data[end..].starts_with(&[0x0B, 0x77]) {
            return None;
        }
        let key = self.head.unwrap_or_else(|| head_key(&data[start..]));
        let limit = (end + 1).min(data.len());
        let mut at = start + 2;
        for _ in 0..MAX_INNER_SYNCS {
            at += find_ac3_sync(data.get(at..limit)?)?;
            let cand = &data[at..];
            if cand.len() < MIN_FRAME_BYTES {
                return (!cut).then_some(at);
            }
            let bsid = get_bsid(cand);
            let size = syncframe_size(cand, bsid);
            let good = (MIN_FRAME_BYTES..=MAX_FRAME_BYTES).contains(&size)
                && match cand.get(..size) {
                    Some(f) => {
                        *budget = budget.checked_sub(f.len())?;
                        #[cfg(test)]
                        INNER_CRC_BYTES.with(|c| c.set(c.get() + f.len()));
                        bsid <= 16 && frame_crc_ok(f)
                    }
                    None => !cut && head_key(cand) == key,
                };
            if good {
                return Some(at);
            }
            at += 2;
        }
        None
    }

    // Whether the stream's frames may differ in size by a word: not at 48 or 32 kHz (fscod 0, 2).
    fn uneven_frames(&self) -> bool {
        self.head.is_none_or(|h| matches!(h[0] >> 6, 1 | 3))
    }

    // Clock for the unit that starts after `skipped` bytes no unit owns. Whole units' worth of
    // them were lost: they are counted and take their time. `own` is this PES's timestamp and
    // the skipped bytes inside it, when the unit is the first to start in the PES.
    fn clock_at(
        &mut self,
        skipped: usize,
        unit: Option<usize>,
        dur_ns: i64,
        own: Option<(i64, usize)>,
        clock: i64,
    ) -> i64 {
        let uneven = self.uneven_frames();
        let units = |n: usize| unit.map_or(0, |u| lost_units(n, u, uneven));
        let lost = units(skipped);
        let pts = match own {
            Some((p, inside)) => p + units(inside) * dur_ns,
            None => clock + lost * dur_ns,
        };
        for k in (1..=lost).rev() {
            self.tally.record_collateral_drop(
                pts - k * dur_ns,
                dur_ns,
                unit.unwrap_or(0),
                "header",
            );
        }
        pts
    }

    // `behind`: bytes no unit owns follow this one.
    fn close(&mut self, acc: &PesBuf, au: &PendingAu, behind: bool, out: &mut Vec<Frame>) {
        // A unit cut short by lost bytes does not replace the measure.
        let short = behind && self.last_good.is_some_and(|g| au.exts < g.exts);
        if !short {
            if au.drop_reason.is_none() {
                self.last_good = Some(GoodUnit::of(au));
            }
        } else if au.drop_reason.is_none() {
            if self.core_only == 0 {
                tracing::warn!(target: "mux", pts_ns = au.pts_ns, "ac3: an access unit lost its extension substreams");
            } else {
                tracing::debug!(target: "mux", pts_ns = au.pts_ns, "ac3: an access unit lost its extension substreams");
            }
            self.core_only += 1;
        }
        close_access_unit(&mut self.tally, acc, au, out);
        if std::mem::take(&mut self.behind_gap)
            && matches!(
                au.drop_reason,
                Some(DropReason::Crc | DropReason::Bsid | DropReason::Size)
            )
        {
            self.tally.excuse_last();
        }
    }

    // Whether a frame that failed its check and claims to extend the open unit does so. Its
    // header may be the damage, so the last good unit decides; before one, its size does
    // (`lands`: a syncword, or the end of the data, where it says it ends).
    fn expects_extension(&self, open: Option<&PendingAu>, lands: bool) -> bool {
        match self.last_good {
            Some(g) => open.map_or(g.exts > 0, |au| au.exts < g.exts),
            None => lands,
        }
    }

    // Scan `acc` for (E-)AC-3 syncframes and group them into access units, closing each only
    // at the next `substreamid`-0 independent substream.
    fn scan_access_units(
        &mut self,
        acc: &PesBuf,
        base_pts_ns: i64,
        mut anchors: [Option<PtsAnchor>; 2],
        at_eos: bool,
        held: Option<HeldAu>,
    ) -> ScanOut {
        let data = acc.as_slice();
        let mut frames = Vec::new();
        let mut pos = 0usize;
        // Running PTS for the next access unit to emit in this call.
        let mut frame_pts_ns = base_pts_ns;
        let mut pending: Option<PendingAu> = None;
        // How far this call has proved there is no further syncframe to process.
        let mut scanned_to = 0usize;
        // End of the last access unit in `data`, and the bytes skipped since it before `data`.
        let mut unit_end = 0usize;
        let mut skipped = self.skipped;
        let lead_cut = std::mem::take(&mut self.lead_cut);
        // Bytes that may be CRC-checked for inner candidates, so crafted input stays linear.
        let mut crc_budget = 4 * data.len() + 64 * 1024;
        // The same bound for frames that fail: a good one never costs more than its own bytes.
        let mut failed_budget = crc_budget;

        // Resume a held access unit instead of re-deriving it: it starts at 0 of this buffer,
        // and every frame in it was sized and CRC-gated on the call that built it.
        if let Some(h) = held {
            // The one verdict that can have changed since: the track may be poisoned now.
            let drop_reason = h.drop_reason.or(self
                .tally
                .is_poisoned()
                .then_some(DropReason::TrackPoisoned));
            pending = Some(PendingAu {
                start: 0,
                end: h.end,
                pts_ns: base_pts_ns,
                duration_ns: h.duration_ns,
                drop_reason,
                bsid: h.bsid,
                exts: h.exts,
            });
            frame_pts_ns = base_pts_ns + h.duration_ns as i64;
            (pos, scanned_to, unit_end, skipped) = (h.end, h.end, h.end, 0);
        }
        // The frame the scan stopped on is cut, and claims to extend the open unit.
        let mut ext_ahead = false;

        while pos < data.len() {
            if frames.len() >= MAX_UNITS_PER_CALL {
                // The open unit goes with the rest.
                let (from, pts) = pending
                    .take()
                    .map_or((pos, frame_pts_ns), |au| (au.start, au.pts_ns));
                let bytes = data.len() - from;
                tracing::warn!(target: "mux", bytes, "ac3: too many access units in one packet; the rest of it is discarded");
                self.tally
                    .record_collateral_drop(pts, 0, bytes, "unit-limit");
                self.behind_gap = true;
                frame_pts_ns = pts;
                (pos, unit_end, skipped) = (data.len(), data.len(), 0);
                break;
            }
            let Some(offset) = find_ac3_sync(&data[pos..]) else {
                // Every byte but the last is proved sync-free (a syncword is two bytes and the
                // second may still arrive).
                scanned_to = data.len().saturating_sub(1).max(pos);
                break;
            };
            let start = pos + offset;
            scanned_to = start;
            let remaining = &data[start..];
            if remaining.len() < MIN_FRAME_BYTES {
                break; // too short to size: keep for the next PES
            }
            let bsid = get_bsid(remaining);
            let frame_size = syncframe_size(remaining, bsid);
            if !(MIN_FRAME_BYTES..=MAX_FRAME_BYTES).contains(&frame_size) {
                // Invalid or sub-header size: skip this syncword. The bytes count as skipped.
                pos = start + 2;
                scanned_to = pos;
                continue;
            }
            let says_extends = substream_role(remaining, bsid) == SubstreamRole::Extends;
            let end = start + frame_size;
            let whole = end <= data.len();
            // Decodability gate: an out-of-range bsid (> 16) or a failed native CRC poisons the
            // whole access unit: it is dropped as one silence gap.
            let mut reason = None;
            if whole {
                #[cfg(test)]
                {
                    self.frames_scanned += 1;
                }
                reason = match failed_budget.checked_sub(frame_size) {
                    // Budget spent: not checked, so not trusted.
                    None => Some(DropReason::Crc),
                    Some(left) => {
                        #[cfg(test)]
                        OUTER_CRC_BYTES.with(|c| c.set(c.get() + frame_size));
                        let r = ac3_drop_reason(&self.tally, &data[start..end], bsid);
                        if r == Some(DropReason::Crc) {
                            failed_budget = left;
                        }
                        r
                    }
                };
            }
            let inner = if matches!(reason, Some(DropReason::Crc | DropReason::Bsid))
                || (!whole && at_eos)
            {
                self.resync_inside(data, start, frame_size, &mut crc_budget)
            } else {
                None
            };
            // A frame that runs past the data is cut, unless a good one starts inside it.
            let cut = !whole && inner.is_none();
            if !whole && inner.is_some() {
                reason = Some(DropReason::Size);
            }
            let frame_end = inner.unwrap_or(end);
            // Role, size and duration are only the header's word until the frame passes.
            let failed = matches!(
                reason,
                Some(DropReason::Crc | DropReason::Bsid | DropReason::Size)
            );
            let lands = data
                .get(end..)
                .is_some_and(|d| d.is_empty() || d.starts_with(&[0x0B, 0x77]));
            // The open unit still lacks a substream the last good one had, and this frame
            // follows it directly.
            let short = pending.as_ref().is_some_and(|au| {
                au.end == start && self.last_good.is_some_and(|g| au.exts < g.exts)
            });
            // A damaged frame there is that substream, whatever its header says.
            let extends = (short && failed && lands)
                || (says_extends && (!failed || self.expects_extension(pending.as_ref(), lands)));
            // Cut there, it cannot be checked yet: the unit stays open until it is whole.
            let undecided = cut && !at_eos && short && !extends;
            // An open unit with fewer substreams than the last good one has lost some: no measure.
            let good = match &pending {
                Some(au)
                    if au.drop_reason.is_none()
                        && self.last_good.is_none_or(|g| au.exts >= g.exts) =>
                {
                    Some(GoodUnit::of(au))
                }
                _ => self.last_good,
            };
            let dur_ns = match good {
                Some(g) if failed => g.dur_ns,
                _ => frame_duration_ns(remaining, bsid) as i64,
            };
            // In the fragment a gap or the start left: with nothing vouching for the frame it is
            // not a unit. Its bytes count as skipped, and the timestamp waits for a real frame.
            let leads = (lead_cut && start == 0)
                || anchors
                    .iter()
                    .flatten()
                    .any(|a| a.at == start && a.skipped == 0);
            if self.behind_gap && failed && !lands && !leads && pending.is_none() {
                if self.last_good.is_none() {
                    self.tally.record_drop(
                        frame_pts_ns,
                        0,
                        frame_end - start,
                        reason.map_or("", DropReason::as_str),
                    );
                }
                pos = frame_end;
                scanned_to = pos;
                continue;
            }
            if !extends && !undecided {
                // The first unit starting in this PES's own bytes takes its timestamp, complete
                // or not, so a genuine PTS jump is followed, not drifted past.
                let own = anchors
                    .iter_mut()
                    .find_map(|a| a.take_if(|a| (a.at..a.until).contains(&start)))
                    .map(|a| (a.pts_ns, a.skipped + start - unit_end.max(a.at)));
                let lost = skipped + start - unit_end;
                let unit = good.map(|g| g.bytes);
                frame_pts_ns = self.clock_at(lost, unit, dur_ns, own, frame_pts_ns);
                (skipped, unit_end) = (0, start);
            }
            if cut {
                self.lead_cut = leads && !at_eos;
                // Incomplete: keep for the next PES. A new unit's header settles the one before
                // it, so that one is not held and this unit keeps the timestamp it was given.
                ext_ahead = extends || undecided;
                if !extends
                    && !undecided
                    && let Some(au) = pending.take()
                {
                    self.close(acc, &au, at_eos || start > au.end, &mut frames);
                }
                break;
            }

            if extends {
                if reason.is_none() {
                    self.saw_extension = true;
                }
                match pending.as_mut() {
                    // Extends the frame set it directly follows; byte contiguity is required
                    // to keep skipped junk out of the AU.
                    Some(au) if au.end == start => {
                        au.end = frame_end;
                        au.exts += 1;
                        au.drop_reason = au.drop_reason.or(reason);
                        unit_end = frame_end;
                    }
                    // No open access unit: a mid-frame-set resync, or a core that already left.
                    // Neither decodable alone nor timeable, so skip it with no PTS advance.
                    _ => {
                        tracing::debug!(
                            target: "mux",
                            "ac3: substream with no open access unit (frame set joined mid-set); skipped"
                        );
                        // Right behind the last unit it belonged to that one: not a lost unit.
                        if skipped == 0 && start == unit_end {
                            unit_end = frame_end;
                        }
                    }
                }
            } else {
                if let Some(au) = pending.take() {
                    self.close(acc, &au, start > au.end, &mut frames);
                }
                if reason.is_none() {
                    self.head = Some(head_key(remaining));
                }
                pending = Some(PendingAu {
                    start,
                    end: frame_end,
                    pts_ns: frame_pts_ns,
                    duration_ns: dur_ns as u64,
                    drop_reason: reason,
                    bsid,
                    exts: 0,
                });
                // Only the `substreamid`-0 independent substream advances the timeline: the
                // others of the set cover the same time period (Annex E).
                frame_pts_ns += dur_ns;
                unit_end = frame_end;
            }
            pos = frame_end;
            scanned_to = pos;
        }

        // Close or HOLD the trailing access unit. It is held only on a track that has shown
        // extending substreams, and only while one can still attach: a substream must follow
        // it directly, so any byte examined past its end settles it.
        let mut hold_from = None;
        let mut held_out = None;
        if let Some(au) = pending {
            let growable = au.bsid >= 11 || self.saw_extension || ext_ahead;
            if !at_eos && growable && scanned_to <= au.end {
                frame_pts_ns = au.pts_ns;
                hold_from = Some(au.start);
                held_out = Some(HeldAu {
                    end: au.end - au.start,
                    duration_ns: au.duration_ns,
                    drop_reason: au.drop_reason,
                    bsid: au.bsid,
                    exts: au.exts,
                });
            } else {
                self.close(acc, &au, at_eos || data.len() > au.end, &mut frames);
            }
        }

        // Keep unconsumed data for the next call: re-scan from `pos`, not a
        // recomputed sync, to avoid dropping the partial frame kept across the
        // PES boundary. Held AU wins (its start is before `pos`).
        let keep_from = match hold_from {
            Some(h) => h,
            None if pos < data.len() => {
                // A syncword at/after `pos` marks the carry-over start. With no full
                // sync, retain the whole tail, including a lone trailing 0x0B that
                // may be the first half of a syncword split across the boundary.
                match find_ac3_sync(&data[pos..]) {
                    Some(o) => pos + o,
                    None if data.last() == Some(&0x0B) => data.len() - 1,
                    None => data.len(),
                }
            }
            None => data.len(),
        };

        // A timestamp no unit took yet goes on with the bytes kept from its PES.
        let anchor = anchors
            .into_iter()
            .flatten()
            .find(|a| pos.max(keep_from) < a.until.min(data.len()))
            .map(|a| PtsAnchor {
                at: a.at.saturating_sub(keep_from),
                until: a.until.min(data.len()) - keep_from,
                skipped: a.skipped + keep_from.saturating_sub(unit_end.max(a.at)),
                pts_ns: a.pts_ns,
            });

        // Bounded: the count is a lower bound after a megabyte with no unit in it.
        self.skipped = match hold_from {
            Some(_) => 0,
            None => (skipped + keep_from - unit_end).min(MAX_AC3_BUF),
        };

        ScanOut {
            frames,
            keep_from,
            frame_pts_ns,
            held: held_out,
            anchor,
        }
    }

    // Emit what the carry-over holds complete (at EOS, or before a gap) and discard the rest: a
    // partial frame there is never spliced onto later bytes.
    fn drain_tail(&mut self) -> Vec<Frame> {
        let acc = std::mem::replace(&mut self.acc, PesBuf::with_capacity(4096));
        let held = self.held.take();
        let anchors = [self.anchor.take(), None];
        let cut_before = self.core_only;
        let out = self.scan_access_units(&acc, self.flush_pts_ns, anchors, true, held);
        // A unit short of substreams here was cut by the gap or the end.
        self.core_only_edge += self.core_only - cut_before;
        self.flush_pts_ns = out.frame_pts_ns;
        // Bytes no unit owned, the cut frame included: whole units of them were lost. With no
        // good unit to measure by, more than any frame holds is at least one.
        let unowned = std::mem::take(&mut self.skipped) + acc.len() - out.keep_from;
        let uneven = self.uneven_frames();
        let (lost, dur_ns, bytes) = match self.last_good {
            // Less than one unit is the frame the gap or the end cut.
            Some(g) if unowned < g.bytes => (0, g.dur_ns, g.bytes),
            Some(g) => (lost_units(unowned, g.bytes, uneven), g.dur_ns, g.bytes),
            None => (
                i64::from(unowned > MAX_FRAME_BYTES && self.tally.is_untouched()),
                0,
                unowned,
            ),
        };
        for _ in 0..lost {
            self.tally
                .record_collateral_drop(self.flush_pts_ns, dur_ns, bytes, "header");
            self.flush_pts_ns += dur_ns;
        }
        out.frames
    }
}

// Whole units of `unit` bytes in `n` lost ones. `uneven`: 44.1 kHz frames alternate between two
// sizes one word apart, so allow two bytes a unit, and never more than 1/64.
fn lost_units(n: usize, unit: usize, uneven: bool) -> i64 {
    let slack = if uneven {
        (n / 64).min(2 * (n / unit + 1))
    } else {
        0
    };
    ((n + slack) / unit) as i64
}

// A PES timestamp, for the first access unit starting in that PES's bytes (`at..until`).
struct PtsAnchor {
    at: usize,
    until: usize,
    /// Bytes of that PES an earlier call skipped.
    skipped: usize,
    pts_ns: i64,
}

// What the last good access unit looked like: the measure for lost bytes and damaged headers.
#[derive(Clone, Copy)]
struct GoodUnit {
    bytes: usize,
    dur_ns: i64,
    /// Substreams that extended it.
    exts: usize,
}

impl GoodUnit {
    fn of(au: &PendingAu) -> Self {
        Self {
            bytes: au.end - au.start,
            dur_ns: au.duration_ns as i64,
            exts: au.exts,
        }
    }
}

// What one `scan_access_units` pass produced: emitted frames, the carry-over
// offset + PTS for the next call, and the HeldAu state to resume from (if any).
struct ScanOut {
    frames: Vec<Frame>,
    keep_from: usize,
    frame_pts_ns: i64,
    held: Option<HeldAu>,
    anchor: Option<PtsAnchor>,
}

/// A trailing access unit held across the PES boundary, already scanned.
/// Offsets are relative to the carry-over, which begins at the access unit's
/// first byte — so the access unit occupies `0..end`.
#[derive(Clone, Copy)]
struct HeldAu {
    /// End of the access unit's bytes.
    end: usize,
    /// Duration contributed by the access unit's `substreamid`-0 substream.
    duration_ns: u64,
    /// Decodability verdict reached for it so far.
    drop_reason: Option<DropReason>,
    /// bsid of the substream that opened it.
    bsid: u8,
    /// Substreams that extended it so far.
    exts: usize,
}

// An access unit (frame set) under construction: `data[start..end]` is the
// `substreamid`-0 independent substream plus every substream appended so far.
struct PendingAu {
    start: usize,
    end: usize,
    /// PTS of the `substreamid`-0 independent substream — the PTS the whole frame
    /// set carries.
    pts_ns: i64,
    /// Duration of the `substreamid`-0 independent substream; the frame set's other
    /// substreams cover the same time period and add none.
    duration_ns: u64,
    /// First decodability failure among the access unit's substreams, if any.
    drop_reason: Option<DropReason>,
    /// bsid of the substream that opened the access unit (< 11 = legacy AC-3 core).
    bsid: u8,
    /// Substreams that extended it so far.
    exts: usize,
}

// Emit a finished access unit, or record it as a drop (still counting the
// full duration, so it reads as a silence gap, never a shift of later audio).
fn close_access_unit(
    tally: &mut super::dropgate::DropTally,
    acc: &PesBuf,
    au: &PendingAu,
    out: &mut Vec<Frame>,
) {
    let data = acc.as_slice();
    if let Some(reason) = au.drop_reason {
        tally.record_drop(
            au.pts_ns,
            au.duration_ns as i64,
            au.end - au.start,
            reason.as_str(),
        );
        return;
    }
    tally.record_kept();
    out.push(Frame {
        discontinuity: false,
        coding: None,
        // The packet covering this unit's FIRST byte — which is the packet its
        // PTS came from too, when the unit began in an earlier PES.
        source: acc.facts_at(au.start).source,
        pts_ns: au.pts_ns,
        keyframe: true,
        data: data[au.start..au.end].to_vec(),
        duration_ns: Some(au.duration_ns),
    });
}

/// What a syncframe does to the access unit (frame set) being assembled.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum SubstreamRole {
    /// Begins a new access unit.
    Starts,
    /// Belongs to the access unit already open — it covers the same time period
    /// and must not close it or advance the timeline.
    Extends,
}

// Classify a syncframe for access-unit assembly: byte 2's strmtyp/substreamid (ETSI TS 102 366
// Annex E BSI) decide Starts vs Extends.
fn substream_role(data: &[u8], bsid: u8) -> SubstreamRole {
    if bsid < 11 || data.len() < 3 {
        return SubstreamRole::Starts;
    }
    let strmtyp = (data[2] >> 6) & 0x03;
    let substreamid = (data[2] >> 3) & 0x07;
    match strmtyp {
        // Dependent substream: always part of the open frame set.
        1 => SubstreamRole::Extends,
        // Independent substream: only id 0 begins a frame set.
        0 | 2 if substreamid != 0 => SubstreamRole::Extends,
        _ => SubstreamRole::Starts,
    }
}

// Whether a fully-buffered (E-)AC-3 frame passes its native CRC-16/ANSI over the bytes after
// the syncword. `frame` must be exactly syncword..frame_size.
pub(crate) fn frame_crc_ok(frame: &[u8]) -> bool {
    // Need the syncword (2) plus at least one covered byte; the caller only
    // invokes this on a fully-sized frame, so this is defensive.
    if frame.len() < 4 {
        return true;
    }
    crc16_ansi(&frame[2..]) == 0
}

// Decodability verdict for a fully-sized frame: poisoned track, out-of-range
// bsid (> 16, undefined by ETSI TS 102 366), or a failed native CRC, in order.
fn ac3_drop_reason(
    tally: &super::dropgate::DropTally,
    frame: &[u8],
    bsid: u8,
) -> Option<DropReason> {
    if tally.is_poisoned() {
        Some(DropReason::TrackPoisoned)
    } else if bsid > 16 {
        Some(DropReason::Bsid)
    } else if !frame_crc_ok(frame) {
        Some(DropReason::Crc)
    } else {
        None
    }
}

impl CodecParser for Ac3Parser {
    fn parse(&mut self, pes: &PesPacket) -> Vec<Frame> {
        // B1: packets were lost before this PES. A complete unit still held is emitted; a
        // truncated one is dropped, never joined to post-gap bytes.
        let mut frames = if pes.discontinuity {
            let tail = self.drain_tail();
            self.behind_gap = true;
            tail
        } else {
            Vec::new()
        };
        if pes.data.is_empty() {
            return frames;
        }

        // `PesBuf` would evict its oldest bytes, a held unit among them: emit that one first.
        if self.acc.len() + pes.data.len() > MAX_BUFFERED_BYTES {
            frames.extend(self.drain_tail());
        }
        // This PES's timestamp applies to the first AU that STARTS in its own bytes;
        // later AUs advance by the previous one's duration (avoiding A/V drift). A
        // PES with no PTS must NOT reset the timeline: `flush_pts_ns` just continues.
        let carry_len = self.acc.len();
        self.acc.push(pes);
        let evicted = carry_len + pes.data.len() - self.acc.len();
        if evicted > 0 {
            tracing::warn!(target: "mux", bytes = evicted, "ac3: a packet larger than the buffer; its first bytes are lost");
            self.skipped += evicted;
        }
        let own = pes.pts.map(|p| PtsAnchor {
            at: carry_len,
            until: usize::MAX,
            skipped: evicted,
            pts_ns: pts_to_ns(p),
        });
        let anchors = [self.anchor.take(), own];

        // Out of `self` while the scanner borrows it; put back below. No early return between.
        let mut acc = std::mem::replace(&mut self.acc, PesBuf::with_capacity(0));
        let held = self.held.take();
        let out = self.scan_access_units(&acc, self.flush_pts_ns, anchors, false, held);
        // Carried bytes are timed at the PTS the scanner reached (a HELD unit at its own), and
        // the cadence is kept when nothing is carried, for a following PES with no PTS.
        self.flush_pts_ns = out.frame_pts_ns;
        self.anchor = out.anchor;
        let tail = acc.len() - out.keep_from;
        if tail > MAX_AC3_BUF {
            // No frame could be parsed out of a buffer this large: this is not valid AC-3
            // here. Drop it and resync on the next PES rather than grow without bound.
            tracing::debug!(
                target: "mux",
                "ac3: carry-over buffer exceeded {} bytes without a frame; dropping and resyncing",
                MAX_AC3_BUF
            );
            if let Some(h) = &out.held {
                self.tally.record_collateral_drop(
                    self.flush_pts_ns,
                    h.duration_ns as i64,
                    tail,
                    "oversized",
                );
                self.flush_pts_ns += h.duration_ns as i64;
            }
            acc.clear();
            self.skipped = 0;
            self.lead_cut = false;
            self.anchor = None;
        } else if tail == 0 {
            acc.clear();
        } else {
            acc.drain(out.keep_from);
            self.held = out.held;
        }
        self.acc = acc;
        frames.extend(out.frames);
        frames
    }

    fn flush(&mut self) -> Vec<Frame> {
        let out = self.drain_tail();
        if self.core_only > 0 {
            tracing::warn!(target: "mux", "ac3: {} access unit(s) kept without their extension substreams: the data was damaged", self.core_only);
        }
        // Aggregate drop report at end-of-stream (warn-level, always visible).
        self.tally.log_summary();
        out
    }

    fn codec_private(&self) -> Option<Vec<u8>> {
        None
    }

    fn lost_units(&self) -> u64 {
        self.tally.lost_units() + self.core_only - self.core_only_edge
    }
}

/// Number of samples per E-AC-3 frame from numblkscod (audio blocks × 256).
fn eac3_samples_per_frame(data: &[u8]) -> u32 {
    if data.len() < 5 {
        return AC3_SAMPLES_PER_FRAME;
    }
    // E-AC-3 byte 4: fscod(2) | numblkscod(2) | ... — but only when fscod != 3.
    // When fscod == 3 (fscod2 / reduced rate), numblks is fixed at 6.
    let fscod = (data[4] >> 6) & 0x03;
    if fscod == 0x03 {
        return 6 * 256;
    }
    let numblkscod = (data[4] >> 4) & 0x03;
    let numblks = match numblkscod {
        0 => 1,
        1 => 2,
        2 => 3,
        _ => 6,
    };
    numblks * 256
}

// Sample rate (Hz) from fscod (byte 4 bits 7-6); E-AC-3 fscod==3 selects a
// reduced rate via fscod2 (byte 4 bits [5:4]) to keep frame duration correct.
fn frame_sample_rate(data: &[u8], bsid: u8) -> u32 {
    if data.len() < 5 {
        return SAMPLE_RATES[0];
    }
    let fscod = (data[4] >> 6) & 0x03;
    if fscod == 0x03 && bsid >= 11 {
        let fscod2 = (data[4] >> 4) & 0x03;
        return EAC3_REDUCED_RATES[fscod2 as usize];
    }
    SAMPLE_RATES[fscod as usize]
}

/// Duration of one AC-3/E-AC-3 frame in nanoseconds: samples_per_frame /
/// sample_rate. AC-3 is always 1536 samples; E-AC-3 derives from numblkscod.
fn frame_duration_ns(data: &[u8], bsid: u8) -> u64 {
    let samples = if bsid >= 11 {
        eac3_samples_per_frame(data)
    } else {
        AC3_SAMPLES_PER_FRAME
    } as u64;
    let rate = frame_sample_rate(data, bsid) as u64;
    // samples / rate seconds → ns, rounded to nearest.
    (samples * 1_000_000_000 + rate / 2) / rate
}

// Base channel count per AC-3 `acmod` (A/52 Table 5.8), BEFORE the LFE; add 1 when `lfeon` is
// set.
pub(crate) const ACMOD_CHANNELS: [u8; 8] = [2, 1, 2, 3, 3, 4, 4, 5];

// Decode the channel count of an (E-)AC-3 frame from its bitstream `acmod` + `lfeon` (A/52
// §5.3.2 BSI) — the AUTHORITATIVE count over the unreliable DVD IFO nibble.
pub(crate) fn acmod_channels(data: &[u8]) -> Option<u8> {
    // Need at least bytes 0..=6 to read acmod (byte 6) and its trailing
    // optional fields + lfeon (which never spills past byte 7 for any acmod).
    if data.len() < 8 {
        return None;
    }
    let bsid = get_bsid(data);
    // E-AC-3 (bsid >= 11, Annex E) uses a different BSI layout. DVD audio is
    // always legacy AC-3 (bsid <= 8); for E-AC-3 we don't decode acmod here
    // and let the caller fall back to the passed channel count.
    if bsid >= 11 {
        return None;
    }
    // Bit cursor over `data`, MSB-first, starting at byte 6 bit 7 (= bit 48).
    let mut bit = 6 * 8;
    let read = |n: usize, bit: &mut usize| -> u32 {
        let mut v = 0u32;
        for _ in 0..n {
            let byte = data[*bit / 8];
            let shift = 7 - (*bit % 8);
            v = (v << 1) | ((byte >> shift) & 1) as u32;
            *bit += 1;
        }
        v
    };
    let acmod = read(3, &mut bit) as usize;
    // cmixlev: present when acmod has a centre channel AND is not the 1/0
    // (centre-only) mode — i.e. acmod & 0x1 != 0 && acmod != 0x1.
    if (acmod & 0x1) != 0 && acmod != 0x1 {
        let _cmixlev = read(2, &mut bit);
    }
    // surmixlev: present when acmod has a surround channel (acmod & 0x4).
    if (acmod & 0x4) != 0 {
        let _surmixlev = read(2, &mut bit);
    }
    // dsurmod: present only for the 2/0 (stereo) mode.
    if acmod == 0x2 {
        let _dsurmod = read(2, &mut bit);
    }
    let lfeon = read(1, &mut bit);
    Some(ACMOD_CHANNELS[acmod] + lfeon as u8)
}

/// Find AC3/E-AC-3 syncword (0x0B77) in data.
pub(crate) fn find_ac3_sync(data: &[u8]) -> Option<usize> {
    (0..data.len().saturating_sub(1)).find(|&i| data[i] == 0x0B && data[i + 1] == 0x77)
}

/// Extract bsid from an AC-3/E-AC-3 frame starting at the syncword.
/// bsid is at byte 5, bits 7..3.
fn get_bsid(data: &[u8]) -> u8 {
    if data.len() < 6 {
        return 0;
    }
    (data[5] >> 3) & 0x1F
}

/// Calculate E-AC-3 frame size in bytes from the frmsiz field.
pub(crate) fn eac3_frame_size(data: &[u8]) -> usize {
    if data.len() < 4 {
        return 0;
    }
    let frmsiz = ((data[2] as usize & 0x07) << 8) | data[3] as usize;
    (frmsiz + 1) * 2
}

// Calculate AC-3 frame size in bytes from fscod and frmsizecod (0 if
// unmappable). pub(crate) so the TrueHD parser can reuse it rather than
// duplicating the size table when skipping interleaved AC-3 frames.
pub(crate) fn ac3_frame_size(data: &[u8]) -> usize {
    if data.len() < 5 {
        return 0;
    }
    let fscod = (data[4] >> 6) & 0x03;
    let frmsizecod = (data[4] & 0x3F) as usize;
    if frmsizecod >= AC3_FRAME_SIZES.len() {
        return 0;
    }
    let words = AC3_FRAME_SIZES[frmsizecod];
    match fscod {
        0 => words[0] * 2,
        1 => words[1] * 2,
        2 => words[2] * 2,
        _ => 0,
    }
}

/// AC-3 frame size table: `[frmsizecod]` -> `[48kHz words, 44.1kHz words, 32kHz words]`
const AC3_FRAME_SIZES: [[usize; 3]; 38] = [
    [64, 69, 96],
    [64, 70, 96],
    [80, 87, 120],
    [80, 88, 120],
    [96, 104, 144],
    [96, 105, 144],
    [112, 121, 168],
    [112, 122, 168],
    [128, 139, 192],
    [128, 140, 192],
    [160, 174, 240],
    [160, 175, 240],
    [192, 208, 288],
    [192, 209, 288],
    [224, 243, 336],
    [224, 244, 336],
    [256, 278, 384],
    [256, 279, 384],
    [320, 348, 480],
    [320, 349, 480],
    [384, 417, 576],
    [384, 418, 576],
    [448, 487, 672],
    [448, 488, 672],
    [512, 557, 768],
    [512, 558, 768],
    [640, 696, 960],
    [640, 697, 960],
    [768, 835, 1152],
    [768, 836, 1152],
    [896, 975, 1344],
    [896, 976, 1344],
    [1024, 1114, 1536],
    [1024, 1115, 1536],
    [1152, 1253, 1728],
    [1152, 1254, 1728],
    [1280, 1393, 1920],
    [1280, 1394, 1920],
];

#[cfg(test)]
#[path = "ac3_tests.rs"]
mod tests;
