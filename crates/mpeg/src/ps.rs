//! MPEG-2 Program Stream (PS) demuxer.
//!
//! DVDs use MPEG-2 Program Stream, which has:
//! - Pack headers (00 00 01 BA) with SCR timestamps, system headers (00 00 01 BB)
//! - PES packets (00 00 01 `[stream_id]`) with variable length
//! - Program end code (00 00 01 B9)
//!
//! Stream IDs: 0xE0-0xEF video (usually 0xE0), 0xC0-0xDF MPEG audio, 0xBD
//! private stream 1 (AC3, DTS, LPCM, subtitles via sub-stream ID)

use crate::bytes::{be16_at, be32_at};
use crate::consts::pes_stream_id::{
    PADDING_STREAM, PRIVATE_STREAM_1, PRIVATE_STREAM_2, PROGRAM_STREAM_MAP, SYSTEM_HEADER,
};
use crate::mpg::pack::crc32;
use memchr::memmem::Finder;
use packetizer::codec::startcode::find_start_code;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock};
use titles::dvd_streams::{
    dvd_audio_pid, dvd_mpeg_audio_extension_pid, dvd_mpeg_audio_pid, dvd_subtitle_pid,
};

/// Pack header start code suffix.
const PACK_HEADER_ID: u8 = 0xBA;

/// Program end start code suffix.
const PROGRAM_END_ID: u8 = 0xB9;

/// Extended stream id (0xFD) — H.222.0 escape: real id is the `stream_id_extension` in the PES
/// extension. HD-DVD `.evo` VC-1/HD audio.
pub const EXTENDED_STREAM_ID: u8 = 0xFD;

// Bytes in a sector of a DVD, and in a pack.
const SECTOR_BYTES: u64 = 2048;

// Hard cap on the demuxer's reassembly buffer, so a corrupt unbounded PES can't drive unbounded
// allocation.
const MAX_PS_BUFFER: usize = 4 * 1024 * 1024;

/// A demuxed PES packet from the Program Stream.
#[derive(Debug, Clone)]
pub struct PsPacket {
    /// PES stream ID (0xE0 for video, 0xC0 for audio, 0xBD for private, etc.).
    pub stream_id: u8,
    /// Sub-stream ID for private stream 1 (AC3: 0x80-0x87, DTS: 0x88-0x8F,
    /// LPCM: 0xA0-0xA7, E-AC-3: 0xC0-0xCF, subtitles: 0x20-0x3F); for extended stream
    /// id 0xFD, the PES `stream_id_extension`.
    pub sub_stream_id: Option<u8>,
    /// Presentation timestamp in 90kHz ticks.
    pub pts: Option<u64>,
    /// Decode timestamp in 90kHz ticks.
    pub dts: Option<u64>,
    /// Elementary stream payload data.
    pub data: Vec<u8>,
    /// Source position of this PES's start code, stamped at the demux seam
    /// from the producer's known stream offset. `None` when the demuxer was fed
    /// without a base offset.
    pub source: Option<packetizer::SourcePos>,
}

/// Canonical DVD video PID. DVD-Video carries a single MPEG-2 video elementary stream; both
/// the scanner and the muxer use this PID. An HD DVD title's video PID is its main video's
/// own `stream_id` (0xE0-0xEF), or `0xFD00 | stream_id_extension`.
pub const DVD_VIDEO_PID: u16 = 0xE0;

/// The base MPEG audio PID (`0xC0|n`) an extension PID (`0xD0|n`) belongs to.
pub fn dvd_mpeg_audio_extension_base(ext_pid: u16) -> Option<u16> {
    let id = u8::try_from(ext_pid).ok()?;
    dvd_mpeg_audio_extension_pid(id).map(|_| ext_pid & !0x0010)
}

/// PS packets dropped for want of a track, per `(stream_id, sub_stream_id)`. A deselected
/// or undeclared DVD stream drops every packet, so each id warns once at first sight and
/// its count is reported at end of stream.
#[derive(Debug, Default)]
pub struct DroppedPs {
    seen: Vec<((u8, Option<u8>), u64)>,
}

impl DroppedPs {
    /// Count one dropped packet; `pid` is its DVD PID (`None`: no DVD mapping at all).
    #[inline]
    pub fn drop_packet(&mut self, ps: &PsPacket, pid: Option<u16>) {
        let key = (ps.stream_id, ps.sub_stream_id);
        if let Some((_, n)) = self.seen.iter_mut().find(|(k, _)| *k == key) {
            *n += 1;
            return;
        }
        self.seen.push((key, 1));
        match pid {
            Some(pid) => tracing::warn!(
                target: "mpeg",
                "dropping PS packets for unmapped PID {pid:#06x} (stream_id={:#04x}, sub_stream_id={:?}); counted until EOF",
                ps.stream_id,
                ps.sub_stream_id,
            ),
            None => tracing::warn!(
                target: "mpeg",
                "dropping unmappable PS packets (stream_id={:#04x}, sub_stream_id={:?}); counted until EOF",
                ps.stream_id,
                ps.sub_stream_id,
            ),
        }
    }

    /// The per-id drop counts, once at end of stream; `warn` when the title's streams
    /// were chosen from a head scan, so a dropped one is content left out.
    pub fn report(&self, warn: bool) {
        for ((stream_id, sub_stream_id), n) in &self.seen {
            if warn {
                tracing::warn!(
                    target: "mpeg",
                    packets = n,
                    "left out: PS stream_id={stream_id:#04x} sub_stream_id={sub_stream_id:?} is not a selected track of the title",
                );
                continue;
            }
            tracing::debug!(
                target: "mpeg",
                "dropped PS stream_id={stream_id:#04x} sub_stream_id={sub_stream_id:?} packets={n}",
            );
        }
    }
}

/// Reads a DVD title the way its navigation packs say to play it.
///
/// A DVD cell is a sector range, and in an interleaved block that range also holds the units of
/// another program (a second language version, say). Every VOBU opens with a navigation pack
/// naming its VOB and cell; a cell's first sector is its own first VOBU, so the first one read
/// in each extent names the cell, and any later VOBU naming another belongs to the other program.
///
/// The same pack gives the VOBU's start and end time. Each VOB runs its own clock, so where a
/// kept VOBU does not start where the last one ended, every later packet is shifted to close
/// the jump: the title plays as one timeline, on every track at once.
#[derive(Debug, Default)]
pub struct VobuNav {
    // Feed byte offset at which each extent ends, in read order.
    ends: Vec<u64>,
    extent: usize,
    cell: Option<(u16, u8)>,
    keep: bool,
    // The current VOBU's start/end time from its PCI packet, until its DSI decides it is kept.
    pci: Option<(i64, i64)>,
    // Where the last kept VOBU ended, in shifted time, and the shift in force (90 kHz).
    end: Option<i64>,
    shift: i64,
    /// VOBUs of another program that were left out.
    pub dropped_vobus: u64,
    pub(crate) joins: u64,
    // Sector where the next navigation pack must be, whether one was missed since the last
    // kept VOBU, and that VOBU's VOB, cell and extent.
    due: Option<u64>,
    lost: bool,
    last: Option<(u16, u8, usize)>,
    // While an extent's cell is unknown: another program's id and where its next unit starts.
    other: Option<((u16, u8), Option<u64>)>,
    // In an interleaved block: the sector behind the title's own unit, and where its next starts.
    own: Option<(u64, Option<u64>)>,
    // Whether content left out because nothing names its program has been reported.
    unowned_logged: bool,
    // Whether a missing first navigation pack has been reported.
    first_lost_logged: bool,
    // Whether each extent starts away from where the one before it ended.
    skips: Vec<bool>,
    // Content was skipped since the last kept VOBU.
    skipped: bool,
    // A clock jump after a skip was closed and no video packet has carried it yet.
    joined: bool,
    /// Joins over skipped content so far; each audio and subtitle track reads the change.
    pub skip_joins: u64,
}

// A jump smaller than this (1 ms) is rounding, not a new clock.
const JOIN_SLACK_TICKS: i64 = 90;
// The largest clock shift, 141 days: no title plays that long, and every shifted time still fits
// in nanoseconds.
const MAX_SHIFT_TICKS: i64 = 1 << 40;

impl VobuNav {
    /// Navigation for a title read as `extents`, back to back.
    pub fn new(extents: &[titles::Extent]) -> Self {
        let mut end = 0u64;
        let ends = extents
            .iter()
            .map(|e| {
                end += e.sector_count as u64 * SECTOR_BYTES;
                end
            })
            .collect();
        let mut next = None;
        let skips = extents
            .iter()
            .map(|e| {
                let start = u64::from(e.start_lba);
                let skip = next.is_some_and(|n| n != start);
                next = Some(start + u64::from(e.sector_count));
                skip
            })
            .collect();
        VobuNav {
            ends,
            skips,
            keep: true,
            due: Some(0),
            ..Default::default()
        }
    }

    /// Whether `ps` belongs to the cell being read; a kept packet is moved onto the title's
    /// timeline. Packets without a source position pass untouched.
    #[inline]
    pub fn admit(&mut self, ps: &mut PsPacket) -> bool {
        let Some(at) = ps.source.map(|s| s.byte) else {
            return true;
        };
        while let Some(&end) = self.ends.get(self.extent)
            && at >= end
        {
            let end = end / SECTOR_BYTES;
            self.lost |= self.due.is_some_and(|due| due != end);
            self.due = Some(end);
            self.extent += 1;
            self.skipped |= self.skips.get(self.extent) == Some(&true);
            self.cell = None;
            self.other = None;
            self.own = None;
            self.keep = true;
        }
        if ps.is_nav() {
            match ps.data.first() {
                Some(0x00) => self.pci = pci_times(&ps.data),
                Some(0x01) => self.on_dsi(&ps.data, at / SECTOR_BYTES),
                _ => {}
            }
            return self.keep;
        }
        if self.due.is_some_and(|due| at / SECTOR_BYTES >= due) {
            self.overdue(at / SECTOR_BYTES);
        }
        if self.keep && self.shift != 0 {
            let moved = |t: u64| (t as i64).saturating_add(self.shift).max(0) as u64;
            ps.pts = ps.pts.map(moved);
            ps.dts = ps.dts.map(moved);
        }
        self.keep
    }

    /// Whether a join over skipped content precedes the video packet now being read; true once
    /// per join.
    #[inline]
    pub fn take_join(&mut self) -> bool {
        std::mem::take(&mut self.joined)
    }

    // The VOBU is over and the navigation pack due is missing: who owns `sector` is told by where
    // the title's own units lie. `due` becomes the sector where that changes.
    #[cold]
    fn overdue(&mut self, sector: u64) {
        self.lost = true;
        (self.keep, self.due) = match self.own {
            Some((end, _)) if sector < end => (true, Some(end)),
            Some((_, Some(next))) if sector < next => (false, Some(next)),
            Some((_, next)) => (next.is_some(), None),
            // Nothing is interleaved, or nothing is known yet: the cell goes on.
            None => (self.cell.is_some() || self.other.is_none(), None),
        };
        if self.keep {
            return;
        }
        self.skipped = true;
        if self.due.is_some() {
            self.dropped_vobus += 1;
        } else if !std::mem::replace(&mut self.unowned_logged, true) {
            tracing::warn!(target: "mpeg", sector, "dvd: a navigation pack is missing and nothing names the program behind it; left out up to the next one");
        }
    }

    fn on_dsi(&mut self, dsi: &[u8], sector: u64) {
        let Some(Dsi { id, vobu_ea, unit }) = parse_dsi(dsi) else {
            return;
        };
        self.lost |= self.due.is_some_and(|due| due != sector);
        self.due = (vobu_ea != 0).then(|| sector + u64::from(vobu_ea) + 1);
        self.keep = match self.cell {
            Some(cell) => id == cell,
            None => self.names_cell(id, unit, sector),
        };
        if !self.keep {
            self.dropped_vobus += 1;
            self.pci = None;
            self.skipped = true;
            return;
        }
        self.own = match unit {
            Some(u) if u.interleaved() && u.ilvu_ea != 0 => match self.own {
                // The unit's first VOBU has placed it.
                Some((end, next)) if !u.unit_start() && sector < end => Some((end, next)),
                _ => Some((sector + u64::from(u.ilvu_ea) + 1, u.next(sector))),
            },
            _ => None,
        };
        let Some((start, end)) = self.pci.take() else {
            // Kept but untimed: `end` lacks its time, as after a lost pack.
            self.lost = true;
            return;
        };
        if let Some(prev) = self.end
            && (start + self.shift - prev).abs() > JOIN_SLACK_TICKS
        {
            // Time missing with a lost pack, on the same VOB clock, is a gap to keep, unless the
            // title left cells out there: more cells passed than extents read.
            let gap = self.lost
                && self.last.is_some_and(|(vob, cell, extent)| {
                    vob == id.0
                        && (!self.skipped
                            || usize::from(id.1.saturating_sub(cell)) <= self.extent - extent)
                })
                && start + self.shift > prev;
            if !gap {
                self.shift = (prev - start).min(MAX_SHIFT_TICKS);
                self.joins += 1;
                self.joined |= self.skipped;
                self.skip_joins += u64::from(self.skipped);
            }
        }
        self.skipped = false;
        self.end = Some(end + self.shift);
        self.lost = false;
        self.last = Some((id.0, id.1, self.extent));
    }

    // Whether this pack, the first readable of its extent's cell or not, names the cell. An
    // extent opens with its own program, so an interleaved unit starting further in, with
    // something between it and its next unit, is another's.
    fn names_cell(&mut self, id: (u16, u8), unit: Option<Unit>, sector: u64) -> bool {
        let first = match self.extent.checked_sub(1) {
            Some(before) => self.ends.get(before).copied().unwrap_or(0),
            None => 0,
        } / SECTOR_BYTES;
        let next = unit.and_then(|u| u.next(sector));
        let latch = match self.other {
            None => {
                if sector != first && !self.first_lost_logged {
                    self.first_lost_logged = true;
                    tracing::warn!(target: "mpeg", sector, "dvd: a cell's first navigation pack is missing; its program is inferred");
                }
                let foreign = sector != first
                    && unit.is_some_and(|u| {
                        u.interleaved()
                            && u.unit_start()
                            && next.is_some_and(|n| n > sector + u64::from(u.ilvu_ea) + 1)
                    });
                if foreign {
                    self.other = Some((id, next));
                }
                !foreign
            }
            Some((other, ref mut other_next)) if other == id => {
                if unit.is_some_and(Unit::unit_start) {
                    *other_next = next;
                }
                false
            }
            // Ours if not interleaved, or if this unit ends where the other's next begins.
            Some((_, other_next)) => unit.is_none_or(|u| {
                !u.interleaved()
                    || other_next
                        .is_none_or(|n| u.unit_start() && sector + u64::from(u.ilvu_ea) + 1 == n)
            }),
        };
        if latch {
            self.cell = Some(id);
        }
        latch
    }
}

// The VOBU start and end presentation times a PCI packet gives (90 kHz).
fn pci_times(payload: &[u8]) -> Option<(i64, i64)> {
    // Substream 0x00, then PCI_GI: LBN (4), category (2), reserved (2), UOP control (4),
    // start time (4), end time (4).
    let word = |o| be32_at(payload, o).map(i64::from);
    let (start, end) = (word(13)?, word(17)?);
    (end > start).then_some((start, end))
}

// What a DSI packet's general information says of its VOBU.
struct Dsi {
    /// (VOB id, cell id).
    id: (u16, u8),
    /// Last sector of the VOBU, relative to its pack; 0 when not given.
    vobu_ea: u32,
    /// Interleave fields, when the payload reaches them.
    unit: Option<Unit>,
}

// SML_PBI's interleaving: sectors relative to this pack.
#[derive(Clone, Copy)]
struct Unit {
    category: u16,
    ilvu_ea: u32,
    next_ilvu_sa: u32,
}

impl Unit {
    fn interleaved(self) -> bool {
        self.category & 0x4000 != 0
    }

    // Whether this VOBU is the first of its interleaved unit.
    fn unit_start(self) -> bool {
        self.category & 0x2000 != 0
    }

    // Sector where the program's next unit starts.
    fn next(self, sector: u64) -> Option<u64> {
        (1..0x7FFF_FFFF)
            .contains(&self.next_ilvu_sa)
            .then(|| sector + u64::from(self.next_ilvu_sa))
    }
}

fn parse_dsi(payload: &[u8]) -> Option<Dsi> {
    // Substream 0x01, then DSI_GI: SCR, LBN, VOBU end and three reference ends (4 bytes each),
    // VOB id (2), a reserved byte and the cell id.
    if payload.first() != Some(&0x01) || payload.len() < 29 {
        return None;
    }
    let word = |at| be32_at(payload, at);
    // SML_PBI follows at 33: category (2), unit end (4), next unit start (4).
    let unit = || {
        Some(Unit {
            category: be16_at(payload, 33)?,
            ilvu_ea: word(35)?,
            next_ilvu_sa: word(39)?,
        })
    };
    Some(Dsi {
        id: (u16::from_be_bytes([payload[25], payload[26]]), payload[28]),
        vobu_ea: word(9)?,
        unit: unit(),
    })
}

/// Reports, once at end of stream, MPEG-2 audio extension packets (`0xD0|n`, index `n`) that
/// had no declared extension track (the IFO did not say coding mode 3) and were left out.
pub fn warn_undeclared_extensions(packets: &[u64; 8]) {
    for (n, &count) in packets.iter().enumerate().filter(|(_, c)| **c > 0) {
        tracing::warn!(
            target: "mpeg",
            "tag=mp2.extension stream_id={:#04x} packets={count}: MPEG-2 audio extension \
             packets with no declared extension track (IFO coding mode 3) were left out; an \
             ISO or raw copy keeps them",
            0xD0 | n,
        );
    }
}

/// Canonical PID for an HD-DVD extended-stream-id (`0xFD`) stream, keyed by its
/// `stream_id_extension`: `0xFD00 | ext`. Disjoint from the DVD video (`0xE0`) and
/// `private_stream_1` (`0xBD00..`) PID spaces, so several elementary streams
/// multiplexed on `0xFD` (VC-1 video, MLP/TrueHD audio) never collide. The
/// scanner's head probe and `PsPacket::dvd_pid` derive the same PID from the same
/// `stream_id_extension`, so demux output routes through the title's
/// `pid_to_track`.
pub fn hddvd_extended_pid(stream_id_extension: u8) -> u16 {
    0xFD00 | stream_id_extension as u16
}

impl PsPacket {
    /// Map this packet to the canonical DVD PID assigned by
    /// the title scan (`crates/titles/src/dvd.rs`), so demux output can be
    /// looked up in the title's `pid_to_track` map.
    ///
    /// Routes by the REAL on-wire `(stream_id, sub_stream_id)` via the
    /// shared [`dvd_audio_pid`] / [`dvd_mpeg_audio_pid`] / [`dvd_subtitle_pid`] tables the scanner
    /// also uses.
    ///
    /// Returns `None` for combinations the DVD title scanner does not assign a PID to; the
    /// caller should WARN-and-drop.
    #[inline]
    pub fn dvd_pid(&self) -> Option<u16> {
        match self.stream_id {
            crate::consts::pes_stream_id::VIDEO..=0xEF => Some(DVD_VIDEO_PID),
            0xC0..=0xDF => dvd_mpeg_audio_pid(self.stream_id)
                .or_else(|| dvd_mpeg_audio_extension_pid(self.stream_id)),
            PRIVATE_STREAM_1 => {
                let sub = self.sub_stream_id?;
                dvd_audio_pid(sub).or_else(|| dvd_subtitle_pid(sub))
            }
            // HD-DVD extended-stream-id (0xFD): route by stream_id_extension (in
            // `sub_stream_id`) to a distinct `0xFD00 | ext` PID so several elementary
            // streams on 0xFD stay apart. Routing key only — scanner's probe picks codec.
            EXTENDED_STREAM_ID => self.sub_stream_id.map(hddvd_extended_pid),
            _ => None,
        }
    }

    /// Whether this is a DVD navigation packet (private_stream_2, 0xBF —
    /// PCI/DSI). These carry no muxable elementary stream and are EXPECTED to
    /// be dropped on every DVD, so a per-packet WARN is noise: the mux loops
    /// count them and emit one finalize summary instead. A `dvd_pid()` of
    /// `None` for any OTHER stream_id is unexpected (a possibly-dropped real
    /// stream) and stays an individual WARN.
    #[inline]
    pub fn is_nav(&self) -> bool {
        self.stream_id == PRIVATE_STREAM_2
    }
}

/// MPEG-2 Program Stream demuxer.
///
/// Accepts raw PS bytes via `feed()` and produces demuxed PES packets.
/// Handles non-aligned input by buffering leftover bytes between calls.
#[derive(Default)]
pub struct PsDemuxer {
    buffer: Vec<u8>,
    /// Absolute source byte offset of `buffer[0]`, advanced as the buffer drains, which turns
    /// a unit's position into a [`packetizer::SourcePos`]; `None` stamps nothing.
    buffer_base: Option<u64>,
    /// For an unbounded (length-0) PES still waiting for the unit that ends it: `(offset of its
    /// start code, offset up to which no boundary is)` in `buffer`, so no feed searches twice.
    pending_scan: Option<(usize, usize)>,
    /// Test-only: total bytes examined by `find_ps_boundary`. Pins the cursor
    /// above — the property it exists for is a WORK bound, which no
    /// packet-level assertion can observe.
    #[cfg(test)]
    boundary_bytes_scanned: u64,
    /// The current pack is an ISO/IEC 11172-1 (MPEG-1) pack: its packets use the MPEG-1
    /// header form (mpg-output-design v5 §4 step 1, chosen per pack, J6).
    mpeg1: bool,
    /// The first program stream map (0xBC) seen whose CRC_32 is right, else the first, for the
    /// `mpg://` stream scan.
    psm: Option<Vec<u8>>,
    /// The CRC_32 of `psm` is right.
    psm_sound: bool,
    /// PES packets lost to damage: dropped as unparsable, or cut short.
    malformed: Arc<AtomicU64>,
    /// The first dropped packet has been logged.
    malformed_warned: bool,
    /// The last unit was whole, so bytes between it and the next one are a loss.
    synced: bool,
    /// Such bytes have been passed over.
    junk: bool,
}

impl PsDemuxer {
    /// Create a new Program Stream demuxer.
    pub fn new() -> Self {
        Self {
            buffer: Vec::with_capacity(64 * 1024),
            ..Self::default()
        }
    }

    /// The count of PES packets lost to damage, shared with the reader.
    pub fn lost_packets(&self) -> Arc<AtomicU64> {
        self.malformed.clone()
    }

    /// The program stream map, start code included: the first whose CRC_32 is right, else the first.
    pub(crate) fn psm(&self) -> Option<&[u8]> {
        self.psm.as_deref()
    }

    /// Like [`feed`](Self::feed) but records the absolute source byte offset of
    /// `data[0]`, so every PES this call completes is stamped with a
    /// [`packetizer::SourcePos`]. The provenance-stamping entry point; the
    /// highway calls this with each batch's known source offset.
    pub fn feed_at(&mut self, base_offset: u64, data: &[u8]) -> Vec<PsPacket> {
        // First base seen: data[0] lands at buffer[buffer.len()], so buffer[0] is base_offset
        // minus the bytes already buffered.
        self.buffer_base
            .get_or_insert(base_offset.saturating_sub(self.buffer.len() as u64));
        self.feed(data)
    }

    /// Flush remaining buffered data, returning any final PES packets.
    pub fn flush(&mut self) -> Vec<PsPacket> {
        // At EOF, an unbounded (length 0) PES with no trailing start code is a
        // complete-but-unterminated final packet — emit it rather than dropping the last
        // frame's tail. Length-bounded PES short of its declared size is still discarded.
        let mut packets = Vec::new();
        self.extract_buffered(true, &mut packets);
        // The mux (`feed_at`) reads to the title's end, so a packet still open there is lost
        // content. A probe (`feed`) stops anywhere: nothing to report.
        if self.buffer_base.is_some()
            && let Some(sc) = find_start_code(&self.buffer, 0)
            && let Some(&id) = self.buffer.get(sc + 3)
        {
            let bytes = self.buffer.len() - sc;
            if is_lost_packet(id) {
                self.malformed.fetch_add(1, Ordering::Relaxed);
                tracing::warn!(target: "mpeg", stream_id = id, bytes, "ps: the last PES packet is cut short; it is left out");
            } else if matches!(id, SYSTEM_HEADER | PROGRAM_STREAM_MAP | PADDING_STREAM)
                && packet_follows(&self.buffer, sc + 4)
            {
                self.malformed.fetch_add(1, Ordering::Relaxed);
                tracing::warn!(target: "mpeg", stream_id = id, bytes, "ps: an unfinished header hides the packets after it; they are left out");
            }
        }
        if self.junk {
            tracing::debug!(target: "mpeg", "ps: bytes behind the last packet belong to none; they are left out");
        }
        self.buffer.clear();
        // The buffer the cursor indexes into is gone.
        self.pending_scan = None;
        (self.synced, self.junk) = (false, false);
        let malformed = self.malformed.load(Ordering::Relaxed);
        if malformed > 0 {
            tracing::warn!(target: "mpeg", packets = malformed, "ps: PES packets were lost to damage");
        }
        packets
    }

    /// Feed raw MPEG-2 PS bytes, returning any completely parsed PES packets.
    pub fn feed(&mut self, data: &[u8]) -> Vec<PsPacket> {
        // Units carried in `buffer` are completed by appending `data` a step at a time; once
        // nothing carried is left, the rest of `data` is parsed where it lies and only its
        // unconsumed tail is kept. Same units as one buffer.
        let mut packets = Vec::with_capacity(4);
        let mut rest = data;
        while !self.buffer.is_empty() && !rest.is_empty() {
            // An unbounded PES awaiting its end takes the whole feed, so the buffer cap that
            // truncates a runaway one sees all of it.
            let take = match self.pending_scan {
                Some(_) => rest.len(),
                None => rest.len().min(CARRY_STEP),
            };
            self.buffer.extend_from_slice(&rest[..take]);
            self.extract_buffered(false, &mut packets);
            let left = self.buffer.len();
            if left <= take {
                // Whatever is left came from `data` alone: parse it in place below.
                rest = &rest[take - left..];
                self.buffer.clear();
                break;
            }
            rest = &rest[take..];
        }
        if !rest.is_empty() {
            let pos = self.extract_from(rest, false, &mut packets);
            self.buffer.extend_from_slice(&rest[pos..]);
            self.settle(pos);
        }
        packets
    }

    // `extract_from` over `buffer`, dropping what it consumed.
    fn extract_buffered(&mut self, flushing: bool, packets: &mut Vec<PsPacket>) {
        let buf = std::mem::take(&mut self.buffer);
        let pos = self.extract_from(&buf, flushing, packets);
        self.buffer = buf;
        self.buffer.drain(..pos);
        self.settle(pos);
    }

    // Scan `buf` (the logical buffer: `buffer_base` and `pending_scan` refer to it) for
    // complete start-code-delimited units and parse them; returns the bytes consumed. When
    // `flushing`, a trailing unbounded PES runs to the end of `buf` (EOF terminates it).
    fn extract_from(&mut self, buf: &[u8], flushing: bool, packets: &mut Vec<PsPacket>) -> usize {
        let mut pos = 0;
        let mut pack_at = (1, 0);

        while let Some(sc) = find_start_code(buf, pos) {
            if sc > pos {
                // Zeros are stuffing.
                self.junk = self.junk || (self.synced && buf[pos..sc].iter().any(|&b| b != 0));
                pos = sc;
            }
            if sc + 3 >= buf.len() {
                // Not enough bytes to read the start code ID.
                break;
            }

            let code = buf[sc + 3];
            // Every id of the pack layer is from here on; the ones below are a video's.
            if code >= PROGRAM_END_ID {
                if self.junk {
                    if !std::mem::replace(&mut self.malformed_warned, true) {
                        tracing::warn!(target: "mpeg", "ps: bytes between two packets belong to none, so a packet is damaged; counted until EOF");
                    }
                    self.count_loss();
                }
                // A Video CD image has sector headers between its packs.
                self.synced = !self.mpeg1;
            }

            match code {
                PROGRAM_END_ID => {
                    // 00 00 01 B9 — 4 bytes, no payload.
                    pos = sc + 4;
                }
                PACK_HEADER_ID => {
                    // The marker picks the layout per pack (design §4 step 1); another one is a
                    // lost sync.
                    match pack_len(&buf[sc..]) {
                        Some(0) => pos = sc + 4,
                        Some(n) if sc + n <= buf.len() => {
                            self.mpeg1 = n == 12;
                            self.synced &= !self.mpeg1;
                            pos = sc + n;
                        }
                        _ => break, // wait for more data
                    }
                }
                PROGRAM_STREAM_MAP | SYSTEM_HEADER => {
                    // Both are length-prefixed (MS-8): 00 00 01 [id] [length:2] ...
                    let Some(&[hi, lo]) = buf.get(sc + 4..sc + 6) else {
                        break;
                    };
                    let total = 6 + usize::from(u16::from_be_bytes([hi, lo]));
                    let Some(body) = buf.get(sc + 6..sc + total) else {
                        break;
                    };
                    let is_map = code == PROGRAM_STREAM_MAP;
                    if (is_map && holds_pack(body)) || (!is_map && packet_follows(body, 0)) {
                        self.note_hidden(code, total);
                    }
                    // The map is kept once, never parsed as packets. A damaged one gives way to
                    // a good one.
                    let map = &buf[sc..sc + total];
                    if is_map && !self.psm_sound {
                        self.psm_sound = crc32(map) == 0;
                        if self.psm_sound || self.psm.is_none() {
                            self.psm = Some(map.to_vec());
                        }
                    }
                    pos = sc + total;
                }
                id if is_pes_stream_id(id) => {
                    // PES packet: 00 00 01 [stream_id] [length:2] ...
                    if sc + 6 > buf.len() {
                        break;
                    }
                    let pes_packet_len = ((buf[sc + 4] as usize) << 8) | buf[sc + 5] as usize;

                    // Length 0 means unbounded (video): the packet runs to the next PS-LAYER
                    // boundary (pack / system header / program end / next PES), NOT the next
                    // raw start code — the video ES payload is full of 00 00 01 xx codes.
                    let end = if pes_packet_len == 0 && !self.mpeg1 {
                        // Resume where the last call stopped searching for
                        // THIS PES's terminating unit; anything before that is
                        // already proved boundary-free.
                        let from = match self.pending_scan {
                            Some((pes_at, searched_to)) if pes_at == sc => searched_to,
                            _ => sc + 4,
                        };
                        let (found, searched_to) = find_ps_boundary(buf, from);
                        #[cfg(test)]
                        {
                            self.boundary_bytes_scanned += searched_to.saturating_sub(from) as u64;
                        }
                        let end = match found {
                            Some(next) => next,
                            // At EOF the rest of the buffer is this PES's
                            // payload — emit it.
                            None if flushing => buf.len(),
                            // No boundary buffered yet — normally wait for more data, but
                            // a corrupt unbounded PES could stream endless non-boundary
                            // bytes; cap the buffer to stop unbounded alloc, then flush.
                            None if buf.len() - sc > MAX_PS_BUFFER => {
                                tracing::warn!(
                                    target: "mpeg",
                                    stream_id = id,
                                    "ps: unbounded PES passed the buffer cap; emitted truncated"
                                );
                                // What is past the cap is lost.
                                self.count_loss();
                                buf.len()
                            }
                            None => {
                                self.pending_scan = Some((sc, searched_to));
                                break; // wait for more data
                            }
                        };
                        self.pending_scan = None;
                        end
                    } else {
                        let e = sc + 6 + pes_packet_len;
                        if e > buf.len() && !flushing {
                            break; // wait for more data
                        }
                        e
                    };

                    let Some(next) = own_end(buf, sc, end, self.mpeg1, flushing, &mut pack_at)
                    else {
                        break; // wait for more data
                    };
                    if next > buf.len() {
                        break; // nothing behind it to give back: `flush` reports it as cut short
                    }
                    let parsed = if self.mpeg1 {
                        parse_mpeg1_packet(&buf[sc..next])
                    } else {
                        parse_pes_packet(&buf[sc..next])
                    };
                    if let Some(mut pkt) = parsed {
                        if next != end {
                            self.note_hidden(id, end - sc);
                        }
                        pkt.source = self
                            .buffer_base
                            .map(|base| packetizer::SourcePos::at_byte(base + sc as u64));
                        packets.push(pkt);
                    } else if id != PADDING_STREAM {
                        if !std::mem::replace(&mut self.malformed_warned, true) {
                            tracing::warn!(target: "mpeg", stream_id = id, "ps: malformed PES packet dropped; counted until EOF");
                        }
                        self.count_loss();
                    } else if buf.get(sc + 6..end).is_some_and(holds_pack) {
                        self.note_hidden(id, end - sc);
                    }
                    pos = next;
                }
                _ => {
                    // Unknown start code — skip past it. From 0xF0 on it is a packet of a kind
                    // not carried here: its body is no loss.
                    if code >= 0xF0 {
                        self.synced = false;
                    }
                    pos = sc + 3;
                }
            }
        }

        pos
    }

    // A header with a damaged length took the packets behind it with it: one loss.
    fn note_hidden(&mut self, id: u8, bytes: usize) {
        if !std::mem::replace(&mut self.malformed_warned, true) {
            tracing::warn!(target: "mpeg", stream_id = id, bytes, "ps: a header with a damaged length hid the packets after it; counted until EOF");
        }
        self.count_loss();
    }

    // One loss; what is passed over up to the next unit belongs to it.
    fn count_loss(&mut self) {
        self.malformed.fetch_add(1, Ordering::Relaxed);
        (self.synced, self.junk) = (false, false);
    }

    // `pos` bytes of the logical buffer were consumed and `buffer` now holds the rest.
    fn settle(&mut self, pos: usize) {
        if pos > 0 {
            // Advance the absolute base past the drained bytes so subsequent
            // units stamp from the correct offset.
            if let Some(base) = &mut self.buffer_base {
                *base += pos as u64;
            }
            // The cursor is a BUFFER offset, so it moves with the drain. A pending PES
            // always starts at or after `pos` (the loop broke on it, having consumed
            // everything before it), so neither component can underflow.
            self.pending_scan = self
                .pending_scan
                .map(|(pes_at, searched_to)| (pes_at - pos, searched_to - pos));
        }

        // Trim a start-code-free tail: a buffer holding no `00 00 01` never drains, so
        // zero-filled VOB or AACS ciphertext would grow it to whole-title size. Only a
        // 2-byte `00 00` prefix straddling the feed boundary can start a unit — keep it.
        if self.buffer.len() > START_CODE_PREFIX_KEEP && find_start_code(&self.buffer, 0).is_none()
        {
            let drop = self.buffer.len() - START_CODE_PREFIX_KEEP;
            self.junk = self.junk || (self.synced && self.buffer[..drop].iter().any(|&b| b != 0));
            self.buffer.drain(..drop);
            if let Some(base) = &mut self.buffer_base {
                *base += drop as u64;
            }
            // A pending PES implies a start code IS in the buffer, so this
            // branch cannot run while one is open; drop the cursor anyway
            // rather than leave a stale offset behind this drain.
            self.pending_scan = None;
        }
    }
}

/// Bytes of a feed copied into the carry buffer per step while completing a unit that
/// straddles the previous feed; once the carried bytes are consumed the rest is parsed in place.
const CARRY_STEP: usize = 64 * 1024;

/// Bytes retained when the buffer holds no start code: a `00 00 01` prefix can
/// straddle a feed boundary by at most its first two bytes.
const START_CODE_PREFIX_KEEP: usize = 2;

// Each start code at or after `from`, and the byte that names it (`None`: past the end).
fn start_codes(buf: &[u8], from: usize) -> impl Iterator<Item = (usize, Option<u8>)> {
    let mut pos = from;
    std::iter::from_fn(move || {
        let sc = find_start_code(buf, pos)?;
        pos = sc + 3;
        Some((sc, buf.get(pos).copied()))
    })
}

// Next PS-layer unit boundary at/after `from` — NOT the next raw `00 00 01`, which the video ES
// payload is full of. Returns `(boundary, searched_to)`.
fn find_ps_boundary(data: &[u8], from: usize) -> (Option<usize>, usize) {
    for (sc, id) in start_codes(data, from) {
        match id {
            // A start code whose ID byte has not arrived yet: undecided, so
            // the next scan must look at it again.
            None => return (None, sc),
            Some(PACK_HEADER_ID | SYSTEM_HEADER | PROGRAM_STREAM_MAP | PROGRAM_END_ID) => {
                return (Some(sc), sc);
            }
            Some(id) if is_pes_stream_id(id) => return (Some(sc), sc),
            Some(_) => {}
        }
    }
    (None, data.len().saturating_sub(2).max(from))
}

/// Check whether a start code byte is a valid PES stream ID that carries payload.
fn is_pes_stream_id(id: u8) -> bool {
    // 0xBD-0xEF: private streams 1 and 2, padding, MPEG audio and video; plus the extended
    // stream id (0xFD: HD DVD VC-1 video). ECM/EMM (0xF0/0xF1) are not accepted.
    crate::consts::pes_stream_id::PAYLOAD_RANGE.contains(&id) || id == EXTENDED_STREAM_ID
}

// A packet whose loss is lost content: padding carries none.
fn is_lost_packet(id: u8) -> bool {
    is_pes_stream_id(id) && id != PADDING_STREAM
}

// Whether a packet with content starts at or after `from`.
fn packet_follows(buf: &[u8], from: usize) -> bool {
    start_codes(buf, from).any(|(_, id)| id.is_some_and(is_lost_packet))
}

// Length of the pack header at the start of `head`: 14 bytes and stuffing ('01', H.222.0) or 12
// ('0010', 11172-1). 0: another marker, no pack header. `None`: more bytes are needed.
fn pack_len(head: &[u8]) -> Option<usize> {
    let marker = *head.get(4)?;
    Some(if marker >> 6 == 0b01 {
        14 + usize::from(*head.get(13)? & 0x07)
    } else if marker >> 4 == 0b0010 {
        12
    } else {
        0
    })
}

// Each pack header inside `body`: its offset, and what follows it (empty when it is cut).
fn packs(body: &[u8]) -> impl Iterator<Item = (usize, &[u8])> {
    // Nearly every packet is searched and holds none: one search, for all four bytes.
    static PACK: LazyLock<Finder<'static>> =
        LazyLock::new(|| Finder::new(&[0, 0, 1, PACK_HEADER_ID]));
    PACK.find_iter(body).filter_map(move |sc| {
        // `None`: nothing behind the code, or no pack header's marker.
        match (body.len() > sc + 4).then(|| pack_len(&body[sc..]))? {
            Some(0) => None,
            Some(n) => Some((sc, body.get(sc + n..).unwrap_or(&[]))),
            None => Some((sc, &[][..])),
        }
    })
}

// Whether `body`, the inside of one packet, holds a pack header with (the beginning of) a start
// code right behind it: the packet's length was damaged and it swallowed what follows.
fn holds_pack(body: &[u8]) -> bool {
    packs(body)
        .any(|(_, rest)| !rest.is_empty() && rest.iter().zip(&[0, 0, 1]).all(|(a, b)| a == b))
}

// Most pack headers tried inside one packet: bounds the work on crafted input.
const MAX_SWALLOW_CHECKS: usize = 8;

// Whether units run end to end from the pack header at `at` to or past `end`, a packet with
// content among them. `None`: more bytes are needed.
fn packets_run_over(buf: &[u8], at: usize, end: usize) -> Option<bool> {
    let (mut pos, mut content) = (at, false);
    while pos < end {
        // Zeros up to the end or the next start code are stuffing or a blanked sector.
        let zeros = buf[pos..end].iter().take_while(|&&b| b == 0).count();
        if pos + zeros == end {
            break;
        }
        if buf[pos + zeros] == 1 {
            pos += zeros.saturating_sub(2);
        }
        let head = &buf[pos..];
        if head.iter().zip(&[0, 0, 1]).any(|(a, b)| a != b) {
            return Some(false);
        }
        let id = *head.get(3)?;
        pos += match id {
            PROGRAM_END_ID => 4,
            PACK_HEADER_ID => match pack_len(head)? {
                0 => return Some(false),
                n => n,
            },
            _ if id == SYSTEM_HEADER || id == PROGRAM_STREAM_MAP || is_pes_stream_id(id) => {
                let len = usize::from(u16::from_be_bytes([*head.get(4)?, *head.get(5)?]));
                if len == 0 {
                    return Some(false);
                }
                content |= is_lost_packet(id);
                6 + len
            }
            _ => return Some(false),
        };
    }
    Some(content)
}

// Where the packet at `sc` really ends: before the packs its damaged length took in, else `end`
// (past `buf` only when flushing). A pack header is proof in video only; elsewhere packets must
// run from it over the end. `None`: more bytes are needed.
fn own_end(
    buf: &[u8],
    sc: usize,
    end: usize,
    mpeg1: bool,
    flushing: bool,
    // The offset a pack header was last looked for from, and where it is.
    pack_at: &mut (usize, usize),
) -> Option<usize> {
    let id = buf[sc + 3];
    if !is_lost_packet(id) {
        return Some(end);
    }
    let nav = id == PRIVATE_STREAM_2;
    let head = if mpeg1 || nav {
        6
    } else {
        9 + buf.get(sc + 8).map_or(0, |&n| usize::from(n))
    };
    let from = sc + head;
    let stop = end.min(buf.len());
    let Some(body) = buf.get(from..stop) else {
        return Some(end);
    };
    if (0xE0..=0xEF).contains(&id) {
        // Many short packets can lie ahead of one pack header: it is looked for once.
        if !(pack_at.0..=pack_at.1).contains(&from) {
            let next = packs(&buf[from..]).next();
            *pack_at = (from, next.map_or(buf.len(), |(i, _)| from + i));
        }
        // One is in the packet when its marker, the byte behind the start code, is.
        if pack_at.1 + 4 >= stop {
            return Some(end);
        }
        return Some(find_ps_boundary(body, 0).0.map_or(end, |i| from + i));
    }
    for (i, _) in packs(body).take(MAX_SWALLOW_CHECKS) {
        match packets_run_over(buf, from + i, stop) {
            Some(true) => {}
            None if !flushing => return None,
            _ => continue,
        }
        if nav {
            // One that ends at a start code may be whole.
            match buf.get(end..end + 3) {
                Some(next) if next != [0, 0, 1] => {}
                None if !flushing => return None,
                None if end > buf.len() => {}
                _ => continue,
            }
        }
        return Some(from + padding_before(&body[..i]).unwrap_or(i));
    }
    Some(end)
}

// Where a padding packet that ends exactly at the end of `body` begins.
fn padding_before(body: &[u8]) -> Option<usize> {
    start_codes(body, 0).map(|(sc, _)| sc).find(|&sc| {
        matches!(body.get(sc + 3..sc + 6), Some(&[id, hi, lo])
            if id == PADDING_STREAM
                && sc + 6 + usize::from(u16::from_be_bytes([hi, lo])) == body.len())
    })
}

// For an extended-stream-id (0xFD) PES, walk the optional PES-header fields to
// the PES extension and read the 7-bit stream_id_extension — the real stream
// id. `data` starts at the start code; fields are bounds-checked against `header_end`.
pub(super) fn parse_stream_id_extension(data: &[u8], flags2: u8, header_end: usize) -> Option<u8> {
    let header = &data[..header_end.min(data.len())];
    let get = |p: usize| header.get(p).copied();
    let mut pos = 9usize;
    let pts_dts = (flags2 >> 6) & 0x03;
    if pts_dts & 0x02 != 0 {
        pos += 5; // PTS
    }
    if pts_dts == 0x03 {
        pos += 5; // DTS
    }
    if flags2 & 0x20 != 0 {
        pos += 6; // ESCR
    }
    if flags2 & 0x10 != 0 {
        pos += 3; // ES_rate
    }
    if flags2 & 0x08 != 0 {
        pos += 1; // DSM_trick_mode
    }
    if flags2 & 0x04 != 0 {
        pos += 1; // additional_copy_info
    }
    if flags2 & 0x02 != 0 {
        pos += 2; // PES_CRC
    }
    if flags2 & 0x01 == 0 {
        return None; // no PES_extension
    }
    let ext_flags = get(pos)?;
    pos += 1;
    if ext_flags & 0x80 != 0 {
        pos += 16; // PES_private_data
    }
    if ext_flags & 0x40 != 0 {
        // pack_header_field: 1-byte length + that many bytes.
        pos += 1 + get(pos)? as usize;
    }
    if ext_flags & 0x20 != 0 {
        pos += 2; // program_packet_sequence_counter
    }
    if ext_flags & 0x10 != 0 {
        pos += 2; // P-STD_buffer
    }
    if ext_flags & 0x01 == 0 {
        return None; // no PES_extension_flag_2
    }
    // PES_extension_field_length (7 bits, marker in the top bit), then the
    // stream_id_extension byte: present when its top bit (the extension flag) is 0.
    let b = get(pos + 1)?;
    (b & 0x80 == 0).then_some(b & 0x7F)
}

/// Parse an ISO/IEC 11172-1 packet (design §4 step 1, cited: 11172-1 §2.4.3.3, F4): up to 16
/// `0xFF` stuffing bytes, an optional `'01'` STD buffer field, then `'0010'` + PTS, `'0011'` +
/// PTS + `'0001'` + DTS, or `0000 1111`; the sub-stream handling is the MPEG-2 path's.
fn parse_mpeg1_packet(data: &[u8]) -> Option<PsPacket> {
    if data.len() < 7 || data[..3] != [0, 0, 1] {
        return None;
    }
    let stream_id = data[3];
    if stream_id == PADDING_STREAM {
        return None;
    }
    if stream_id == PRIVATE_STREAM_2 {
        return parse_pes_packet(data);
    }
    let mut q = 6;
    while q < data.len() && q < 6 + 16 && data[q] == 0xFF {
        q += 1;
    }
    if data.get(q).is_some_and(|b| b & 0xC0 == 0x40) {
        q += 2;
    }
    let (mut pts, mut dts) = (None, None);
    match data.get(q).map(|b| b >> 4)? {
        0b0010 if data.len() >= q + 5 => {
            pts = parse_pts(&data[q..q + 5]);
            q += 5;
        }
        0b0011 if data.len() >= q + 10 => {
            pts = parse_pts(&data[q..q + 5]);
            dts = parse_pts(&data[q + 5..q + 10]);
            q += 10;
        }
        _ if data[q] == 0x0F => q += 1,
        _ => return None,
    }
    finish_packet(stream_id, pts, dts, data, q)
}

/// Parse a single PES packet from a byte slice that starts at the start code.
fn parse_pes_packet(data: &[u8]) -> Option<PsPacket> {
    // Minimum: 00 00 01 [id] [len:2] = 6 bytes
    if data.len() < 6 {
        return None;
    }
    if data[..3] != [0, 0, 1] {
        return None;
    }

    let stream_id = data[3];

    // Padding stream — skip entirely.
    if stream_id == PADDING_STREAM {
        return None;
    }

    // Streams without standard PES header extension.
    if stream_id == PRIVATE_STREAM_2 {
        return Some(PsPacket {
            stream_id,
            sub_stream_id: None,
            pts: None,
            dts: None,
            data: data[6..].to_vec(),
            // Stamped by the demuxer (extract_from) when a source base is
            // threaded; the free function has no absolute offset of its own.
            source: None,
        });
    }

    // Standard PES header: [6]=flags1, [7]=flags2, [8]=header_data_length
    if data.len() < 9 {
        return None;
    }

    let header_end = 9 + data[8] as usize;

    if header_end > data.len() {
        return None;
    }

    let (pts, dts) = super::ts::pes_times(data);
    let (pts, dts) = (pts.map(|t| t as u64), dts.map(|t| t as u64));

    let flags2 = data[7];
    let mut pkt = finish_packet(stream_id, pts, dts, data, header_end)?;
    if stream_id == EXTENDED_STREAM_ID {
        pkt.sub_stream_id = parse_stream_id_extension(data, flags2, header_end);
    }
    Some(pkt)
}

// The payload after a (MPEG-1 or MPEG-2) packet header ending at `header_end`: the
// private_stream_1 sub-stream header stripped, the ES kept.
fn finish_packet(
    stream_id: u8,
    pts: Option<u64>,
    dts: Option<u64>,
    data: &[u8],
    header_end: usize,
) -> Option<PsPacket> {
    let payload = &data[header_end..];

    // For private stream 1, the first payload byte is the sub-stream ID,
    // followed by a sub-header whose length depends on the sub-stream type.
    let (sub_stream_id, es_data) = if stream_id == PRIVATE_STREAM_1 && !payload.is_empty() {
        let sub_id = payload[0];
        let skip = match sub_id {
            // sub_id + frame_count + access_unit_ptr(2). E-AC-3 (G17: 0xC0..=0xCF) has it like
            // DVD AC-3, verified on a real HD-DVD EVO. LPCM's 3-byte audio header is left for
            // `LpcmParser`, which needs it to unpack 20/24-bit samples.
            0x80..=0x8F | 0xA0..=0xA7 | 0xC0..=0xCF => 4,
            _ => 1,
        };
        let start = skip.min(payload.len());
        (Some(sub_id), payload[start..].to_vec())
    } else {
        // 0xFD included: its ES is the payload, and the caller reads its stream_id_extension.
        (None, payload.to_vec())
    };

    Some(PsPacket {
        stream_id,
        sub_stream_id,
        pts,
        dts,
        data: es_data,
        // Stamped by the demuxer (extract_from) when a source base is threaded.
        source: None,
    })
}

// Parse a 5-byte PTS/DTS timestamp field (33 bits at 90kHz), layout per ISO/IEC 13818-1 Table
// 2-17.
fn parse_pts(buf: &[u8]) -> Option<u64> {
    debug_assert!(buf.len() >= 5);
    super::ts::parse_timestamp(buf).map(|t| t as u64)
}

#[cfg(test)]
#[path = "ps_tests.rs"]
mod tests;
