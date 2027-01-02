//! Dolby TrueHD / Atmos elementary stream parser.
//!
//! BD-TS TrueHD PES packets contain interleaved AC-3 + TrueHD access units,
//! which span PES boundaries — must buffer and reassemble.
//!
//! TrueHD AU header (4 bytes): bytes 0-1 top nibble = MLP check/AU nibble,
//! lower 12 bits = AU length in 2-byte words; bytes 2-3 timing value; bytes
//! 4.. substream data (major sync 0xF8726FBA may appear at offset 4).
//!
//! AC-3 frames (interleaved, same PID) start with sync 0x0B77; skipped —
//! only TrueHD access units are emitted.

use super::ac3::MAX_UNITS_PER_CALL;
use super::crc::crc16_mlp;
use super::dropgate::DropTally;
use super::{AccessUnit, CodecParser, Packet, pts_to_ns};
use crate::bytes::{be16, be32, le16};
use crate::timeline::DISCONTINUITY_BACKSTEP_NS;

/// The TrueHD major sync as it sits in the stream.
pub const MAJOR_SYNC: [u8; 4] = 0xF872_6FBAu32.to_be_bytes();

// The sync of an interleaved AC-3 frame.
const AC3_SYNC: [u8; 2] = [0x0B, 0x77];

// Whether `b` starts with an MLP-family major sync (24-bit sig 0xF8726F; last byte 0xBA TrueHD or
// 0xBB MLP) — a decoder re-init point. Both count as restart.
fn is_mlp_major_sync(b: &[u8]) -> bool {
    matches!(b, [0xF8, 0x72, 0x6F, 0xBA | 0xBB, ..])
}

// The length (in 2-byte words) a unit header declares: its low 12 bits.
fn au_words(header: &[u8]) -> usize {
    usize::from(be16(header, 0) & 0xFFF)
}

// AU duration (ns), 48 kHz family (48/96/192 kHz): 40/48000 = 1/1200 s,
// exact for the whole family since the ratebits shift cancels. Default
// until a major sync reveals the actual rate.
const AU_DURATION_NS: i64 = 833_333;

// AU duration (ns), 44.1 kHz family: 40/44100 = 907_029.478.. ns. The 48
// kHz constant would run ~8.95% fast on these (rare) streams.
const AU_DURATION_NS_441: i64 = 907_029;

// Backstop on the reassembly buffer, parity with the AC-3/DTS/PGS caps. The parse loop can
// wait with a run of zero headers still buffered, so the residue may pass one AU.
const MAX_TRUEHD_BUF: usize = 256 * 1024;

// Units held while no valid major sync has come: twice the 128 units that two of them lie apart
// at most. Their bytes are held to `MAX_TRUEHD_BUF`.
const MAX_HELD_UNITS: usize = 256;

/// One tick of the 90 kHz clock, rounded up: the least step between two units.
const TICK_NS: i64 = 11_112;

/// Cuts a TrueHD track into access units and takes out the AC-3 frames between them.
pub struct TrueHdParser {
    /// Bytes assembled across PES packets, each attributable to the packet
    /// that carried it, so an access unit takes the timestamp AND the source
    /// offset of the packet covering its first byte.
    acc: super::pesbuf::PesBuf,
    next_pts_ns: i64,
    /// Time of the PES that began at an empty buffer, and whether a gap was flagged on it. It
    /// waits here until the buffer front proves to be a TrueHD unit or an AC-3 frame.
    anchor: Option<(i64, bool)>,
    /// Whether the last PES to set the clock opened with a TrueHD unit, not an AC-3 frame.
    /// `None` at the start and behind a gap.
    clock_by_unit: Option<bool>,
    /// The last PES time that could set the clock lay more than one unit behind it.
    pts_behind: bool,
    /// Time of the last unit that went out. The next one is later, even where the clock steps
    /// back; a gap or a clip that starts at an earlier time is free of this.
    sent_ns: i64,
    /// Units that went out later than the clock for that reason, and the most of it in ns.
    closed_up: (u64, i64),
    /// Per-AU PTS increment. Defaults to the 48 kHz-family value (833_333) and
    /// is refined to the 44.1 kHz-family value once the first major sync reveals
    /// the actual rate. Stays at the default for streams whose major sync is not
    /// yet seen (head of stream) — preserving byte-identical timing for the
    /// common 48 kHz case.
    au_duration_ns: i64,
    /// Keep/drop bookkeeping for the decodability gate.
    tally: DropTally,
    /// `num_substreams` from the most recent major sync — needed to size the
    /// substream directory for the per-AU parity check. `None` until the first
    /// major sync is seen (before which no AU can be parity-checked).
    num_substreams: Option<u8>,
    /// True while dropping forward to the next clean resync point. MLP/TrueHD
    /// carries filter/predictor + restart state ACROSS access units, so a corrupt
    /// AU cannot be excised in place — it poisons decoding until the next major
    /// sync re-initialises state. On corruption we set this and drop every AU
    /// until a major sync whose header CRC validates, which we then emit.
    resync_pending: bool,
    /// Framing was lost: a major sync lay inside a declared unit, so the clock ran over false
    /// lengths. Set until a major sync begins in a packet that has a timestamp.
    misframed: bool,
    /// The clock when the current drop-forward began: the lock is never before it.
    resync_from: i64,
    /// The current drop-forward began at a gap, not at a corrupt unit.
    gap_run: bool,
    /// Bytes of zero headers drained since the last unit.
    zero_run: usize,
    /// Bytes of zero headers drained before that, since a PES last set the clock.
    zeros_between: usize,
    /// Units before the first valid major sync: dropped when it comes, sent on when it does not.
    held: Vec<AccessUnit>,
    held_bytes: usize,
    /// Any data came at all.
    fed: bool,
    /// Test-only: how many `PesBuf::drain` calls the zero-length-AU-header path
    /// made. Pins a WORK bound (one drain per contiguous zero-word run, not one
    /// per 4-byte word), which no frame-level assertion can observe.
    #[cfg(test)]
    zero_run_drains: u64,
}

impl Default for TrueHdParser {
    fn default() -> Self {
        Self::new()
    }
}

impl TrueHdParser {
    /// A parser at the start of a track.
    pub fn new() -> Self {
        Self {
            acc: super::pesbuf::PesBuf::with_capacity(32768),
            next_pts_ns: 0,
            anchor: None,
            clock_by_unit: None,
            pts_behind: false,
            sent_ns: i64::MIN,
            closed_up: (0, 0),
            au_duration_ns: AU_DURATION_NS,
            tally: DropTally::new("truehd"),
            num_substreams: None,
            resync_pending: false,
            misframed: false,
            resync_from: 0,
            gap_run: false,
            zero_run: 0,
            zeros_between: 0,
            held: Vec::new(),
            held_bytes: 0,
            fed: false,
            #[cfg(test)]
            zero_run_drains: 0,
        }
    }

    // Decide whether an AU is corrupt, updating `num_substreams` from a valid major sync.
    fn au_check(&mut self, au: &[u8], is_major_sync: bool) -> AuCheck {
        let mut header_size = 4;
        let mut format_info = None;
        if is_major_sync {
            let ms = &au[4..];
            let mshdr = match mlp_major_sync_header_size(ms) {
                Some(n) if mlp_major_sync_crc_ok(ms, n) => n,
                // Trusted only against a baseline (num_substreams from a prior clean major sync):
                // before one, arming drop-forward risks silently dropping the whole track.
                _ if self.num_substreams.is_none() => return AuCheck::Ok,
                // Too short to hold its own header: no resync point, its length is damaged.
                None => return AuCheck::Corrupt(DropReason::Length),
                Some(_) => return AuCheck::Corrupt(DropReason::MajorSyncCrc),
            };
            self.num_substreams = mlp_num_substreams(ms);
            header_size += mshdr;
            // format_info is only trustworthy once the major sync's CRC has
            // validated (above), and only for stream type 0xBA: an MLP (0xBB)
            // major sync's next word isn't the TrueHD layout, so leave it `None` there.
            format_info = ms.starts_with(&MAJOR_SYNC).then(|| be32(ms, 4));
        }
        let Some(nss) = self.num_substreams else {
            return AuCheck::Ok; // no major sync seen yet — can't check parity
        };
        let Some(shs) = mlp_substr_header_size(au, header_size, nss) else {
            // Baseline proven by a CRC-validated major sync: an overrunning directory is corruption.
            return AuCheck::Corrupt(DropReason::DirectoryOverrun);
        };
        if !mlp_parity_ok(au, header_size, shs) {
            return AuCheck::Corrupt(DropReason::Parity);
        }
        if is_major_sync {
            AuCheck::ValidMajorSync { format_info }
        } else {
            AuCheck::Ok
        }
    }

    // Size of the AC-3 frame at the buffer head: `None` until it is all buffered, `Some(0)` for
    // a reserved fscod or frmsizecod, which maps to no size.
    fn ac3_frame_at_head(&self) -> Option<usize> {
        if self.acc.len() < 6 {
            return None;
        }
        let frame_bytes = super::ac3::ac3_frame_size(self.acc.as_slice());
        (self.acc.len() >= frame_bytes).then_some(frame_bytes)
    }

    // Whether the bytes at `off` read as a TrueHD unit: a major sync, or a header whose parity
    // holds against the last one. `None`: not enough bytes to tell.
    fn truehd_at(&self, off: usize) -> Option<bool> {
        let buf = self.acc.as_slice().get(off..)?;
        let s = buf.get(4..8)?;
        if is_mlp_major_sync(s) {
            return Some(true);
        }
        let Some(nss) = self.num_substreams else {
            return Some(false);
        };
        if buf.len() < 4 + 4 * usize::from(nss) {
            return None;
        }
        Some(mlp_substr_header_size(buf, 4, nss).is_some_and(|n| mlp_parity_ok(buf, 4, n)))
    }

    // Look for a major-sync access unit starting inside the `unit_bytes` declared at the front:
    // real framing never holds one there, so a hit proves the declared length false.
    fn major_sync_inside(&self, unit_bytes: usize) -> SyncInside {
        let buf = self.acc.as_slice();
        for i in 1..unit_bytes.min(buf.len().saturating_sub(4)) {
            let ms = &buf[i + 4..];
            let possible = if ms.len() < 4 {
                MAJOR_SYNC.starts_with(ms)
            } else {
                is_mlp_major_sync(ms)
            };
            if !possible {
                continue;
            }
            match mlp_major_sync_header_size(ms) {
                None => return SyncInside::Wait,
                Some(n) if mlp_major_sync_crc_ok(ms, n) => return SyncInside::At(i),
                Some(_) => {}
            }
        }
        SyncInside::No
    }

    // A unit dropped while running forward to a major sync; behind a gap it is no loss of its
    // own.
    fn record_resync_drop(&mut self, pts_ns: i64, bytes: usize) {
        let record = if self.gap_run {
            DropTally::record_edge_drop
        } else {
            DropTally::record_collateral_drop
        };
        let (dur_ns, reason) = (self.au_duration_ns, DropReason::Resync.as_str());
        record(&mut self.tally, pts_ns, dur_ns, bytes, reason);
    }

    // `bytes` were discarded, and the cut falls inside a unit: run forward to the next major sync.
    fn cut_run(&mut self, bytes: usize, reason: DropReason) {
        self.tally
            .record_collateral_drop(self.next_pts_ns, 0, bytes, reason.as_str());
        if self.num_substreams.is_some() {
            self.resync_pending = true;
            self.gap_run = false;
            self.misframed = true;
            self.resync_from = self.next_pts_ns;
        }
    }

    // Set the clock from the PES that began at an empty buffer, now that its front is known to be
    // a TrueHD unit (`by_unit`) or an AC-3 frame.
    #[inline]
    fn set_clock(&mut self, by_unit: bool) {
        if let Some((new, gap)) = self.anchor.take() {
            self.take_anchor(new, gap, by_unit);
        }
    }

    // Out of line: `set_clock` runs for every unit, this once for each PES.
    #[inline(never)]
    fn take_anchor(&mut self, new: i64, gap: bool, by_unit: bool) {
        // The time of an interleaved AC-3 frame is its own: only a stand-in until units run.
        if !by_unit && self.clock_by_unit == Some(true) && self.num_substreams.is_some() {
            return;
        }
        let stand_in = by_unit && self.clock_by_unit == Some(false);
        self.clock_by_unit = Some(by_unit);

        let before = self.next_pts_ns;
        let behind = before - new;
        let far_behind = behind > self.au_duration_ns;
        if gap || stand_in || behind > DISCONTINUITY_BACKSTEP_NS || (far_behind && self.pts_behind)
        {
            // A flagged gap or join, a clip-boundary reset, or a second time in a row that says
            // the clock is ahead: take the raw PTS. Behind a second time or a stand-in the units go
            // out a tick apart until the clock is past the last one sent.
            self.next_pts_ns = new;
            self.pts_behind = false;
            if gap || behind > DISCONTINUITY_BACKSTEP_NS {
                self.sent_ns = i64::MIN;
            }
            self.resync_from = if gap { new } else { self.resync_from.min(new) };
        } else {
            // Within-clip jitter (or forward progression): stay monotonic.
            self.next_pts_ns = before.max(new);
            self.pts_behind = far_behind;
        }

        // Time passed over zeroed bytes that could hold the missing units: they were units.
        let zeros = std::mem::take(&mut self.zero_run);
        let all_zeros = zeros + std::mem::take(&mut self.zeros_between);
        let missed = self.next_pts_ns - before;
        if self.tally.is_poisoned() || missed < self.au_duration_ns / 2 {
            return;
        }
        let units = missed / self.au_duration_ns;
        let could_hold = |bytes: usize| bytes > 0 && units <= (bytes / 4) as i64;
        if could_hold(zeros) {
            self.cut_run(zeros, DropReason::Zeros);
        } else if could_hold(all_zeros) {
            // Good units came since, and went out: count the loss only.
            self.tally.record_collateral_drop(
                before,
                missed,
                all_zeros,
                DropReason::Zeros.as_str(),
            );
        }
    }

    // Make room to hold a unit of `bytes` that no valid major sync precedes; at the bound the
    // held ones go out.
    #[cold]
    fn make_room(&mut self, bytes: usize, frames: &mut Vec<AccessUnit>) {
        if self.held.len() >= MAX_HELD_UNITS || self.held_bytes + bytes > MAX_TRUEHD_BUF {
            self.release_held(frames);
        }
        self.held_bytes += bytes;
    }

    // No valid major sync came for the held units: nothing proves them bad, so they are kept.
    fn release_held(&mut self, frames: &mut Vec<AccessUnit>) {
        for _ in &self.held {
            self.tally.record_kept();
        }
        frames.append(&mut self.held);
        self.held_bytes = 0;
    }

    // The first valid major sync came: no decoder can start at the units before it.
    fn drop_held(&mut self) {
        let (units, bytes) = (self.held.len(), self.held_bytes);
        tracing::debug!(target: "packetizer", units, bytes, "truehd: dropped the access units before the first major sync");
        for unit in std::mem::take(&mut self.held) {
            self.tally.record_edge_drop(
                unit.pts_ns,
                self.au_duration_ns,
                unit.data.len(),
                DropReason::Resync.as_str(),
            );
        }
        self.sent_ns = i64::MIN;
        self.held_bytes = 0;
    }

    // Emit or drop every unit at the buffer front. `eos`: no more data is coming for it.
    fn take_units(&mut self, eos: bool, frames: &mut Vec<AccessUnit>) {
        let most = frames.len() + MAX_UNITS_PER_CALL;
        loop {
            if self.acc.len() < 4 {
                break;
            }
            if frames.len() >= most {
                let bytes = self.acc.len();
                tracing::warn!(target: "packetizer", bytes, "truehd: too many access units in one packet; the rest of it is discarded");
                self.acc.clear();
                self.cut_run(bytes, DropReason::UnitLimit);
                break;
            }

            // AC-3 frame (interleaved): starts with sync 0x0B77, which is also a
            // legal TrueHD AU header. To avoid stealing a real TrueHD AU, an AC-3
            // frame is accepted only when its end is corroborated by what follows.
            if self.acc.as_slice().starts_with(&AC3_SYNC) {
                match self.ac3_frame_at_head() {
                    // Not AC-3: a TrueHD unit may start with these bytes. Otherwise drop
                    // the two and resync.
                    Some(0) => match self.truehd_at(0) {
                        Some(true) => {}
                        None if !eos => break,
                        _ => {
                            self.acc.drain(2);
                            continue;
                        }
                    },
                    None => break, // wait for the rest of the frame
                    Some(skip) => {
                        let buf = self.acc.as_slice();
                        let ac3_next = buf[skip..].starts_with(&AC3_SYNC);
                        let unit_next = self.truehd_at(skip);
                        let damaged_or_unit = || {
                            self.truehd_at(0) == Some(true)
                                && !super::ac3::frame_crc_ok(&buf[..skip])
                        };
                        // Too few bytes behind it yet to tell a damaged frame from a unit.
                        if !eos && !ac3_next && unit_next.is_none() && damaged_or_unit() {
                            break;
                        }
                        // A frame with a bad CRC stays AC-3 if a real unit follows it.
                        let next_ok = ac3_next || unit_next != Some(false);
                        let is_ac3 = if ac3_boundary_corroborated(buf, skip) {
                            next_ok || !damaged_or_unit()
                        } else {
                            // Zeros follow: its CRC decides. That of an all-zero body always
                            // holds and proves nothing.
                            buf[6..skip].iter().any(|&b| b != 0)
                                && super::ac3::frame_crc_ok(&buf[..skip])
                        };
                        if is_ac3 {
                            self.acc.drain(skip);
                            self.set_clock(false);
                            continue;
                        }
                        // Not corroborated — fall through and interpret the
                        // 0x0B77 bytes as a TrueHD access unit instead.
                    }
                }
            }

            // TrueHD access unit: lower 12 bits of first 2 bytes = length in words
            let unit_words = au_words(self.acc.as_slice());
            if unit_words == 0 {
                // Zero-length AU (malformed/padding). Draining 4 bytes per header
                // is O(run_len^2) (PesBuf::drain shifts the tail each call), so
                // scan the whole zero-header run first and drain it in one call.
                let headers = self.acc.as_slice().as_chunks::<4>().0.iter();
                let mut skip = 4 * headers.take_while(|h| au_words(*h) == 0).count();
                // Padding ahead of an AC-3 frame: the packet's time is that frame's.
                let ac3_next = self.acc.as_slice()[skip..].starts_with(&AC3_SYNC);
                self.set_clock(!ac3_next);
                // Framing is not proven here, so the run may end inside a major sync: stop at it.
                if (self.resync_pending || self.num_substreams.is_none())
                    && !self.tally.is_poisoned()
                {
                    match self.major_sync_inside(skip) {
                        SyncInside::At(i) => {
                            if !self.resync_pending {
                                self.resync_from = self.next_pts_ns;
                            }
                            self.misframed = true;
                            self.acc.drain(i);
                            continue;
                        }
                        SyncInside::Wait if !eos => break,
                        SyncInside::Wait | SyncInside::No => {}
                    }
                }
                // A run of 2 mod 4 bytes takes the length word of the unit behind it: give it back.
                if self.acc.as_slice()[skip - 2..skip] != [0, 0]
                    && self.truehd_at(skip - 2) == Some(true)
                    && self.truehd_at(skip) != Some(true)
                {
                    skip -= 2;
                }
                if self.num_substreams.is_some() && !self.resync_pending {
                    self.zero_run += skip;
                }
                self.acc.drain(skip);
                #[cfg(test)]
                {
                    self.zero_run_drains += 1;
                }
                continue;
            }
            self.set_clock(true);
            // One word cannot hold the unit's own 4-byte header: noise before the first major
            // sync. With a baseline it is corruption, which `au_check` finds.
            if unit_words == 1 && self.num_substreams.is_none() {
                self.acc.drain(2);
                continue;
            }
            // unit_words is masked to 12 bits, so unit_bytes <= 4095 * 2 = 8190;
            // no separate oversize-resync guard is reachable.
            let unit_bytes = unit_words * 2;
            // Dropping forward, a declared length may be garbage: stop at a real major sync.
            if self.resync_pending && !self.tally.is_poisoned() {
                match self.major_sync_inside(unit_bytes) {
                    SyncInside::At(i) => {
                        self.record_resync_drop(self.next_pts_ns, i);
                        self.next_pts_ns += self.au_duration_ns;
                        self.acc.drain(i);
                        self.misframed = true;
                        continue;
                    }
                    SyncInside::Wait if !eos => break,
                    SyncInside::Wait | SyncInside::No => {}
                }
            }
            if self.acc.len() < unit_bytes {
                // With no more data, a major sync inside the unit proves its length false.
                if eos
                    && !self.resync_pending
                    && !self.tally.is_poisoned()
                    && let SyncInside::At(i) = self.major_sync_inside(unit_bytes)
                {
                    self.tally.record_drop(
                        self.next_pts_ns,
                        self.au_duration_ns,
                        i,
                        DropReason::Length.as_str(),
                    );
                    self.next_pts_ns += self.au_duration_ns;
                    self.resync_from = self.next_pts_ns;
                    self.resync_pending = true;
                    self.gap_run = false;
                    self.misframed = true;
                    self.acc.drain(i);
                    continue;
                }
                break; // incomplete access unit, wait for more data
            }

            // Joined mid-unit: before the first major sync nothing proves a length, so one with a
            // major sync inside it is a fragment, not a unit.
            if self.num_substreams.is_none() && !self.resync_pending && !self.tally.is_poisoned() {
                match self.major_sync_inside(unit_bytes) {
                    SyncInside::At(i) => {
                        tracing::debug!(target: "packetizer", bytes = i, "truehd: skipped a partial access unit before the first major sync");
                        self.resync_from = self.next_pts_ns;
                        self.misframed = true;
                        self.acc.drain(i);
                        continue;
                    }
                    SyncInside::Wait if !eos => break,
                    SyncInside::Wait | SyncInside::No => {}
                }
            }

            // Restart-point question: either stream type (0xBA TrueHD, 0xBB MLP)
            // is a decoder re-init point, so both count as major sync here.
            // Decoding format_info with the TrueHD layout is gated on 0xBA alone.
            let is_major_sync = unit_bytes >= 8 && is_mlp_major_sync(&self.acc.as_slice()[4..]);

            // Decodability gate: MLP/TrueHD decode state persists across AUs, so
            // a corrupt AU is dropped FORWARD to the next validated major sync
            // rather than excised in place: a drop is a silence gap, never a shift.
            let au = self.acc.as_slice()[..unit_bytes].to_vec();
            let mut pts = self.next_pts_ns;
            let mut step = unit_bytes;
            // Read BEFORE the drain below: this unit's source is the packet
            // covering the CURRENT front, not the next unit's.
            let au_src = self.acc.front().source;
            // Whether the unit is a keyframe, or why it is dropped.
            let verdict = if self.tally.is_poisoned() {
                // Whole track already judged dead — collateral drop (does not
                // re-feed the poison verdict).
                Err(DropReason::TrackPoisoned)
            } else {
                match self.au_check(&au, is_major_sync) {
                    AuCheck::ValidMajorSync { format_info } => {
                        // The rate nibble is trustworthy only now that the major
                        // sync's CRC has validated. Refine the per-AU PTS
                        // increment (48 kHz family stays the 833_333 default).
                        if let Some(fi) = format_info {
                            self.au_duration_ns = truehd_au_duration_ns(fi);
                        }
                        if !self.held.is_empty() {
                            self.drop_held();
                        }
                        // A validated major sync is the ONLY clean resync point.
                        let relock = std::mem::take(&mut self.resync_pending);
                        // Re-seed from the packet this unit starts in: early by the units before
                        // it there, never before the drop-forward began, nor before units that
                        // went out since a lock in a packet without a time.
                        if self.misframed
                            && let Some(p) = self.acc.front().pts_ns
                        {
                            self.misframed = false;
                            let floor = if relock { self.resync_from } else { pts };
                            let reset = p < floor - DISCONTINUITY_BACKSTEP_NS;
                            pts = if reset { p } else { p.max(floor) };
                            if reset {
                                self.sent_ns = i64::MIN;
                            }
                            self.next_pts_ns = pts;
                        }
                        Ok(true)
                    }
                    AuCheck::Corrupt(r) if !self.resync_pending => {
                        // The length itself may be the damage. A major sync whose header is
                        // not all here decides: look again with more data.
                        let inside = self.major_sync_inside(unit_bytes);
                        if matches!(inside, SyncInside::Wait) && !eos {
                            break;
                        }
                        // The trigger: one verified corruption that starts the
                        // drop-forward. Only this counts toward poison.
                        self.resync_pending = true;
                        self.gap_run = false;
                        self.resync_from = pts + self.au_duration_ns;
                        if let SyncInside::At(i) = inside {
                            step = i;
                            self.misframed = true;
                        }
                        Err(r)
                    }
                    // Decode state is invalid until the next validated major sync, so every
                    // other unit of a drop-forward run is undecodable, parity-OK or not.
                    check if self.resync_pending => {
                        // A major sync that is here and fails is damage, not the gap's cut.
                        if is_major_sync && matches!(check, AuCheck::Corrupt(_)) {
                            self.gap_run = false;
                        }
                        Err(DropReason::Resync)
                    }
                    // Never drop what we cannot verify.
                    _ => Ok(is_major_sync),
                }
            };

            let (dur, bytes) = (self.au_duration_ns, au.len());
            match verdict {
                Ok(keyframe) => {
                    let earliest = self.sent_ns.saturating_add(TICK_NS);
                    if pts < earliest {
                        let (units, most) = self.closed_up;
                        self.closed_up = (units + 1, most.max(earliest - pts));
                        pts = earliest;
                    }
                    self.sent_ns = pts;
                    let out = if self.num_substreams.is_some() {
                        self.tally.record_kept();
                        &mut *frames
                    } else {
                        self.make_room(bytes, frames);
                        &mut self.held
                    };
                    out.push(AccessUnit {
                        source: au_src,
                        pts_ns: pts,
                        keyframe,
                        data: au,
                        ..AccessUnit::default()
                    });
                }
                Err(DropReason::Resync) => self.record_resync_drop(pts, bytes),
                Err(reason @ DropReason::TrackPoisoned) => {
                    self.tally
                        .record_collateral_drop(pts, dur, bytes, reason.as_str());
                }
                // Verified against the unit itself: it counts toward poison.
                Err(reason) => self.tally.record_drop(pts, dur, bytes, reason.as_str()),
            }
            self.acc.drain(step);
            if self.zero_run > 0 {
                self.zeros_between += std::mem::take(&mut self.zero_run);
            }
            self.next_pts_ns += self.au_duration_ns;
        }

        // Bound memory on malformed input: a stream that never yields a
        // complete frame must not grow the buffer without limit.
        let bytes = self.acc.len();
        if bytes > MAX_TRUEHD_BUF {
            tracing::warn!(target: "packetizer", bytes, "truehd: no access unit in a full buffer; its bytes are discarded");
            self.acc.clear();
            self.cut_run(bytes, DropReason::BufferLimit);
        }
    }
}

/// What lies inside the unit declared at the buffer front.
enum SyncInside {
    No,
    /// A CRC-valid major-sync access unit starts at this offset.
    At(usize),
    /// A possible major sync whose header is not fully buffered.
    Wait,
}

// Secondary validation: is the AC-3 frame's computed end a plausible boundary?
fn ac3_boundary_corroborated(buf: &[u8], frame_bytes: usize) -> bool {
    // With fewer than two bytes behind it there is not enough to judge: accept. Else another AC-3
    // sync or a TrueHD AU header must follow, whose 12-bit length is only known to be non-zero
    // (that of an AC-3 sync is too).
    buf.get(frame_bytes..)
        .is_none_or(|tail| tail.len() < 2 || au_words(tail) != 0)
}

/// Why an access unit is dropped.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DropReason {
    MajorSyncCrc,
    DirectoryOverrun,
    Parity,
    Length,
    Resync,
    TrackPoisoned,
    UnitLimit,
    BufferLimit,
    Truncated,
    Zeros,
    NoFrame,
}

impl DropReason {
    /// The label in the drop log.
    fn as_str(self) -> &'static str {
        match self {
            DropReason::MajorSyncCrc => "major-sync-crc",
            DropReason::DirectoryOverrun => "directory-overrun",
            DropReason::Parity => "parity",
            DropReason::Length => "length",
            DropReason::Resync => "resync",
            DropReason::TrackPoisoned => "track-poisoned",
            DropReason::UnitLimit => "unit-limit",
            DropReason::BufferLimit => "buffer-limit",
            DropReason::Truncated => "truncated",
            DropReason::Zeros => "zeros",
            DropReason::NoFrame => "no-frame",
        }
    }
}

/// Decodability verdict for one TrueHD/MLP access unit.
enum AuCheck {
    /// Verified undecodable: a major-sync CRC that fails once a valid one was seen, a substream
    /// directory that overruns the unit, or a failed parity. Carries the drop reason.
    Corrupt(DropReason),
    /// A CRC-validated major sync — a safe re-init / resync point. `format_info`
    /// (AU bytes 8..12, present when the AU is long enough) is trustworthy here,
    /// so the caller refines the PTS cadence ONLY from this validated path.
    ValidMajorSync { format_info: Option<u32> },
    /// A parity-OK non-major-sync access unit, or one that cannot be judged: any unit before the
    /// first valid major sync (one too short to check or with a failed CRC included). Never
    /// dropped on its own (`held` until that sync comes), and no resync point.
    Ok,
}

// --- MLP/TrueHD access-unit integrity (per the MLP/TrueHD bitstream spec) ---

// Major-sync header size: base 28, plus `2 + extensions*2` when a TrueHD sync sets the
// extension flag. An MLP sync has no such flag.
fn mlp_major_sync_header_size(ms: &[u8]) -> Option<usize> {
    if ms.len() < 28 {
        return None;
    }
    let mut size = 28;
    if ms.starts_with(&MAJOR_SYNC) && ms[25] & 1 != 0 {
        size += 2 + ((ms[26] >> 4) as usize) * 2;
    }
    (ms.len() >= size).then_some(size)
}

// Validate the major-sync header checksum (CRC-16, poly 0x002D, byte- reversed vs standard).
fn mlp_major_sync_crc_ok(ms: &[u8], mshdr: usize) -> bool {
    if mshdr < 4 || ms.len() < mshdr {
        return false;
    }
    // checksum16(buf,n) = crc16_2D(buf,n-2) ^ read_le16(buf+n-2), evaluated with
    // n=mshdr-2 against read_le16(buf+mshdr-2). `crc16_mlp` yields bytes in the
    // opposite order to a standard LE CRC, so swap_bytes() before XOR/compare.
    let checksum = crc16_mlp(&ms[..mshdr - 4]).swap_bytes() ^ le16(ms, mshdr - 4);
    checksum == le16(ms, mshdr - 2)
}

/// `num_substreams` from a major-sync header: it sits at bit 128 (byte 16, top
/// nibble) for both MLP (0xbb) and TrueHD (0xba) — the fields before it total
/// the same 128 bits in either layout.
fn mlp_num_substreams(ms: &[u8]) -> Option<u8> {
    ms.get(16).map(|&b| b >> 4)
}

/// Size in bytes of the substream directory that follows the AU header: each of
/// the `num_substreams` entries is 2 bytes, plus 2 more when its extraword flag
/// (entry's top bit) is set. `None` if the directory runs past the AU.
fn mlp_substr_header_size(au: &[u8], header_size: usize, num_substreams: u8) -> Option<usize> {
    let mut off = header_size;
    for _ in 0..num_substreams {
        let extraword = au.get(off..off + 2)?[0] & 0x80 != 0;
        off += if extraword { 4 } else { 2 };
    }
    Some(off - header_size)
}

/// MLP/TrueHD AU-header parity check: the XOR of the 4-byte AU header with the
/// substream directory, folded, must have its two nibbles XOR to 0xF.
fn mlp_parity_ok(au: &[u8], header_size: usize, substr_header_size: usize) -> bool {
    let end = header_size + substr_header_size;
    if end > au.len() {
        return false;
    }
    let xor_fold = |d: &[u8]| d.iter().fold(0u8, |a, &b| a ^ b);
    let p = xor_fold(&au[0..4]) ^ xor_fold(&au[header_size..end]);
    ((p >> 4) ^ p) & 0xF == 0xF
}

impl CodecParser for TrueHdParser {
    fn parse(&mut self, pes: &Packet) -> Vec<AccessUnit> {
        super::parse_cloned(self, pes)
    }

    fn parse_into(&mut self, mut pes: Packet, frames: &mut Vec<AccessUnit>) {
        // A concealed/lost gap means the buffered TrueHD AU is TRUNCATED.
        // Splicing post-gap bytes onto it corrupts framing; drop the partial so
        // PTS re-seeds from the post-gap PES. Handled before the empty-data guard (defensive).
        if pes.discontinuity {
            self.take_units(true, frames);
            self.acc.clear();
            self.anchor = None;
            self.clock_by_unit = None;
            self.misframed = false;
            self.zero_run = 0;
            self.zeros_between = 0;
            // Unlike AC-3/DTS, MLP/TrueHD carries state across AUs, so resuming
            // stale state after a gap desyncs a decoder. Arm drop-forward to the
            // next CRC-valid major sync, only once a baseline exists (see au_check).
            if self.num_substreams.is_some() {
                self.resync_pending = true;
                self.gap_run = true;
            }
        }
        if pes.data.is_empty() {
            return;
        }

        self.fed = true;

        // Capture the PTS base only at an AU boundary (buf empty): a PES that
        // merely continues an AU in progress carries a later PTS that must not
        // override the running timestamp, or it breaks the monotonic +AU_DURATION_NS cadence.
        if self.acc.is_empty()
            && let Some(pts) = pes.pts
        {
            self.anchor = Some((pts_to_ns(pts), pes.discontinuity));
        }

        if pes.discontinuity {
            self.resync_from = self.next_pts_ns;
        }

        // The time of a packet that opens with an AC-3 frame is no unit's.
        if self.clock_by_unit == Some(true) && matches!(pes.data[0], 0 | 0x0B) {
            let headers = pes.data.as_chunks::<4>().0.iter();
            let padding = 4 * headers.take_while(|h| **h == [0; 4]).count();
            if pes.data[padding..].starts_with(&AC3_SYNC) {
                (pes.pts, pes.dts) = (None, None);
            }
        }
        let evicted = self.acc.push(&pes);
        if evicted > 0 {
            tracing::warn!(target: "packetizer", bytes = evicted, "truehd: the buffer limit was reached; the oldest bytes were discarded");
            self.cut_run(evicted, DropReason::BufferLimit);
        }

        self.take_units(false, frames);
    }

    fn flush(&mut self) -> Vec<AccessUnit> {
        let mut frames = Vec::new();
        self.take_units(true, &mut frames);
        self.release_held(&mut frames);
        let (units, most_ns) = self.closed_up;
        if units > 0 {
            tracing::debug!(target: "packetizer", units, most_ns, "truehd: access units moved closer together where the source clock stepped back");
        }
        // A unit that never completed: cut short, or with a false length over others.
        if self.acc.len() >= 4 && !self.acc.as_slice().starts_with(&AC3_SYNC) {
            self.tally.record_edge_drop(
                self.next_pts_ns,
                self.au_duration_ns,
                self.acc.len(),
                DropReason::Truncated.as_str(),
            );
        }
        // Data came, and never a unit or a fault: say so rather than end silently.
        if self.fed && self.tally.is_untouched() {
            let reason = DropReason::NoFrame.as_str();
            self.tally
                .record_collateral_drop(self.next_pts_ns, 0, 0, reason);
        }
        self.acc.clear();
        self.anchor = None;
        self.tally.log_summary();
        frames
    }

    fn lost_units(&self) -> u64 {
        self.tally.lost_units()
    }
}

/// Per-bit channel counts for the TrueHD 8-channel and 6-channel presentation
/// channel-assignment masks (per the MLP/TrueHD bitstream spec). Some
/// bits denote a stereo pair (2), others a single channel (1). The 6-channel mask's five bits
/// mean what the first five of the 8-channel one do.
const THD_8CH: [u8; 13] = [2, 1, 1, 2, 2, 2, 2, 1, 1, 2, 2, 1, 1];

// The channel mask of the richest presentation: the 8-channel one (13 bits), else the
// 6-channel one (5 bits).
fn presentation(format_info: u32) -> Option<u32> {
    let (ch8, ch6) = (format_info & 0x1FFF, (format_info >> 15) & 0x1F);
    Some(if ch8 != 0 { ch8 } else { ch6 }).filter(|&mask| mask != 0)
}

/// Decode the true channel count from a TrueHD major-sync `format_info` word
/// (the 32 bits immediately after the 0xF8726FBA sync). Returns the richest
/// presentation's channel count — the 8-channel (e.g. 7.1) presentation when
/// present, else the 6-channel (5.1) one. This is the real layout that the MPLS
/// `audio_format` base field (often 5.1 even on a 7.1/Atmos track) understates.
pub fn truehd_channels(format_info: u32) -> Option<u8> {
    let mask = presentation(format_info)?;
    let counted = THD_8CH
        .iter()
        .enumerate()
        .filter(|(i, _)| mask & (1 << i) != 0);
    Some(counted.map(|(_, &c)| c).sum())
}

/// LFE channels (bit 2 LFE, 8ch bit 12 LFE2) within the presentation
/// `truehd_channels` counts, so the caller can split `N.M`.
pub fn truehd_lfe(format_info: u32) -> u8 {
    presentation(format_info).map_or(0, |mask| {
        u8::from(mask & (1 << 2) != 0) + u8::from(mask & (1 << 12) != 0)
    })
}

/// Real sample rate (Hz) from a TrueHD major-sync `format_info` word.
///
/// The 4-bit `ratebits` nibble sits in `format_info` bits 31..28, the same word
/// `truehd_channels` reads for the channel masks. This is a **strict whitelist** of the six
/// rates that occur on real BD/UHD TrueHD; every other code returns `None` so a malformed field
/// can never produce a wrong `SamplingFrequency` — the caller falls back to its
/// container-derived rate.
pub fn truehd_sample_rate_hz(format_info: u32) -> Option<u32> {
    match (format_info >> 28) & 0xF {
        0x0 => Some(48000),
        0x1 => Some(96000),
        0x2 => Some(192000),
        0x8 => Some(44100),
        0x9 => Some(88200),
        0xA => Some(176400),
        _ => None,
    }
}

/// Per-AU PTS increment (ns) for the rate family encoded in `format_info`.
///
/// Derived from the same whitelisted rate as [`truehd_sample_rate_hz`]: the
/// 44.1 kHz family (44.1 / 88.2 / 176.4 kHz) is `907_029` ns; everything else —
/// the entire 48 kHz family AND any unrecognised rate — is the `833_333` default.
pub fn truehd_au_duration_ns(format_info: u32) -> i64 {
    match truehd_sample_rate_hz(format_info) {
        Some(44100) | Some(88200) | Some(176400) => AU_DURATION_NS_441,
        _ => AU_DURATION_NS,
    }
}

/// First TrueHD major sync found in a demuxed elementary-stream chunk: the `format_info`
/// word plus the Atmos signal, so one scan answers channels, sample rate and Atmos.
pub struct TrueHdSyncInfo {
    /// The 32-bit word immediately after the 0xF8726FBA sync (channel masks +
    /// rate nibble). Feed to `truehd_channels` / `truehd_sample_rate_hz`.
    pub format_info: u32,
    /// `num_substreams >= 4` ⟺ a 4th (Atmos object/OAMD) substream is present.
    /// `num_substreams = msync[16] >> 4`, where `msync[0]` is the sync's 0xF8.
    /// `None` when the AU is too short to reach that byte — never guess Atmos.
    pub is_atmos: Option<bool>,
}

/// Scan a demuxed TrueHD chunk for the first major sync and return its
/// `format_info` and Atmos signal. The stream may interleave AC-3; the scan
/// advances one byte at a time and matches the sync word anywhere.
pub fn truehd_sync_info_from_stream(data: &[u8]) -> Option<TrueHdSyncInfo> {
    // 0xBA only: `format_info` (and the num_substreams/Atmos nibble) are the
    // TrueHD layout, not MLP's.
    let at = data.windows(8).position(|w| w.starts_with(&MAJOR_SYNC))?;
    let ms = &data[at..];
    Some(TrueHdSyncInfo {
        format_info: be32(ms, 4),
        // None, not a false Atmos, when the AU is cut before num_substreams.
        is_atmos: mlp_num_substreams(ms).map(|n| n >= 4),
    })
}

#[cfg(test)]
#[path = "truehd_tests.rs"]
mod tests;
