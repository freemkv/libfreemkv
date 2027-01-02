//! BD Transport Stream demuxer.
//!
//! Blu-ray uses 192-byte TS packets (not standard 188):
//! - 4-byte TP_extra_header (arrival timestamp + copy permission)
//! - 188-byte standard MPEG-TS packet
//!
//! This demuxer extracts PES packets from selected PIDs, with PTS/DTS timestamps.

use crate::consts::BD_SOURCE_PACKET_BYTES;

use crate::consts::TS_PACKET_BYTES;
use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
};

/// TS sync byte.
const SYNC_BYTE: u8 = 0x47;
// MPEG-TS null-packet PID (0x1FFF); carries no elementary stream. A 0x1FFF
// packet with adaptation-field discontinuity_indicator is treated as a
// concealed-gap signal; only externally-authored markers reach this now.
const NULL_PID: u16 = 0x1FFF;
/// BD-ROM secondary (picture-in-picture) video PIDs.
pub(crate) const PIP_VIDEO_PIDS: std::ops::RangeInclusive<u16> = 0x1B00..=0x1B1F;
// A continuity_counter repeats every 16 packets (4 bits).
const CC_CYCLE: usize = 16;

/// A reassembled PES packet with timestamp info.
#[derive(Debug, Clone)]
pub(crate) struct PesPacket {
    /// MPEG-TS PID this packet belongs to.
    pub pid: u16,
    /// Presentation timestamp in 90kHz ticks (if present).
    pub pts: Option<i64>,
    /// Decode timestamp in 90kHz ticks (if present).
    pub dts: Option<i64>,
    /// Elementary stream data (video frame, audio frame, subtitle segment, etc.).
    pub data: Vec<u8>,
    /// Source position of this PES's first ES byte, stamped at the demux seam
    /// from the producer's known stream offset. `None` when the demuxer was fed
    /// without a base offset (callers that don't need provenance).
    pub source: Option<crate::pes::SourcePos>,
    /// True when one or more packets for this stream were lost before this PES —
    /// a continuity break (CC gap, zeroed stretch or short PES) on a tracked PID,
    /// or an externally-authored NULL-TS concealment marker (the mux itself no
    /// longer emits such markers). This PES is the FIRST whose data is entirely
    /// after the gap: a mid-frame loss drops the truncated partial and flags the
    /// next complete PES; a loss on a PES boundary flags the PES starting after
    /// it. Inter-coded video may reference lost data up to the next IRAP/IDR;
    /// codec-parse consumers should drop forward to the next keyframe.
    pub discontinuity: bool,
}

/// Per-PID PES reassembly state.
struct PesAssembler {
    pid: u16,
    /// This PID's PES-reassembly ceiling: its share of [`MAX_PES_BUFFER_TOTAL`],
    /// clamped to [`MAX_PES_BUFFER`]. Resolved once by `TsDemuxer::new` so the
    /// per-PID caps sum to a bounded total no matter how many streams the disc
    /// declares.
    cap: usize,
    buffer: Vec<u8>,
    /// Decaying peak of this PID's completed PES sizes, for the next buffer's capacity.
    peak_len: usize,
    pts: Option<i64>,
    dts: Option<i64>,
    active: bool,
    /// PES-header bytes still to be skipped on the next continuation
    /// packet(s). A PES header (9 + PES_header_data_length, up to 264
    /// bytes) can exceed a single 184-byte TS payload, spilling into the
    /// following continuation packet. Those spillover bytes are NOT
    /// elementary-stream data and must be skipped, or the PES start code
    /// (`00 00 01 …`) and timestamp bytes get injected into the ES — for
    /// HEVC/H264 that reads as a spurious start code / corrupt slice
    /// payload. Tracks how many header bytes remain across packets.
    header_remaining: usize,
    /// Payload bytes since the PUSI while the PES header is still incomplete: h222 lets it span
    /// packets. Complete means the fixed part and any PTS/DTS; for the extended stream_id with
    /// its extension flag, the whole header (`is_vc1_head` reads it). Empty otherwise.
    head: Vec<u8>,
    /// Pass a PES on as soon as it has the length it declares, not when the next one starts
    /// ([`TsDemuxer::complete_by_length`]).
    by_length: bool,
    /// ES bytes the open PES declares; 0 = unbounded.
    declared_len: usize,
    /// The last PES header was a video one or declared no length: a hole can have cut it.
    picture: bool,
    // The last PES header was a video one.
    video: bool,
    /// The last packet was stuffed, so the PES ended there.
    ended: bool,
    /// Packets lost since this PID's last packet, whatever their PID.
    hole: usize,
    /// The open PES continued across a hole of `CC_CYCLE` or more.
    spliced: bool,
    /// 4-bit continuity_counter of the last payload-bearing TS packet seen
    /// on this PID. A non-PUSI continuation whose CC is not `(prev + 1) & 0xf`
    /// means one or more TS packets for this PID were dropped; splicing the new payload onto the
    /// partial PES would inject corrupt bytes. The partial PES is dropped and
    /// the assembler resyncs on the next PUSI. `None` until the first packet.
    last_cc: Option<u8>,
    /// PUSI bit and payload of that packet: a same-CC packet is a duplicate (h222 2.4.3.3)
    /// only if it repeats them; otherwise it is new data after a gap (e.g. a clip join).
    last_pusi: bool,
    last_payload: LastPayload,
    /// Absolute source byte offset of the in-progress PES's first byte (the
    /// PUSI packet that began it), or `None` when no source base is threaded.
    /// Stamped at PES start, emitted on the completed packet — provenance is
    /// carried, never reconstructed downstream.
    pes_source: Option<crate::pes::SourcePos>,
    /// Sticky "a gap occurred on this PID" flag. Set by a CC gap, a dropped
    /// partial PES, or the concealment marker; consumed by the NEXT
    /// PES this assembler completes — the first whose data is entirely post-gap —
    /// then cleared. A gap detected on a PUSI sets it AFTER `start()` so it rides
    /// the new PES, not the one just flushed. Drives B1 drop-to-keyframe.
    pending_discontinuity: bool,
}

// Initial PES buffer cap: covers common audio/subtitle PES outright (~16 KB);
// video PES grows via Vec doubling, hitting allocator slab caches instead of
// the 64-page first-touch faults the old with_capacity(256 KiB) caused per PES.
const PES_BUFFER_INIT_CAP: usize = 16 * 1024;
// Floor and ceiling of the per-PID size hint (`PesAssembler::next_capacity`). A PES past
// the ceiling (a large UHD I-frame) still grows by doubling from it.
const PES_BUFFER_MIN_CAP: usize = 1024;
const PES_BUFFER_HINT_MAX: usize = 8 * 1024 * 1024;

// Hard cap on a single PID's PES buffer: an HEVC/UHD AU is ~1-3 MiB, so 64 MiB
// is a wide margin. Guards against a corrupt/crafted stream that never sends a
// PUSI; push() drops the partial PES and resyncs on the next PUSI past this cap.
const MAX_PES_BUFFER: usize = 64 * 1024 * 1024; // 64 MiB

// Aggregate ceiling across every tracked PID; each PID's share (`pes_cap`) is derived from this
// so a crafted MPLS declaring many streams can't multiply MAX_PES_BUFFER by the stream count.
const MAX_PES_BUFFER_TOTAL: usize = 512 * 1024 * 1024; // 512 MiB

impl PesAssembler {
    /// `cap` is this PID's SHARE of [`MAX_PES_BUFFER_TOTAL`], resolved by
    /// `TsDemuxer::new` from the tracked-PID count.
    fn new(pid: u16, cap: usize) -> Self {
        Self {
            pid,
            cap,
            buffer: Vec::with_capacity(PES_BUFFER_INIT_CAP),
            peak_len: 0,
            pts: None,
            dts: None,
            active: false,
            header_remaining: 0,
            head: Vec::new(),
            by_length: false,
            declared_len: 0,
            picture: false,
            video: false,
            ended: false,
            hole: 0,
            spliced: false,
            last_cc: None,
            last_pusi: false,
            last_payload: LastPayload::None,
            pes_source: None,
            pending_discontinuity: false,
        }
    }

    /// Start a new PES packet. Returns the completed previous packet (if any).
    /// `source` is the absolute source position of the new PES's first byte
    /// (carried onto the completed packet at the next start / flush).
    fn start(
        &mut self,
        pts: Option<i64>,
        dts: Option<i64>,
        source: Option<crate::pes::SourcePos>,
    ) -> Option<PesPacket> {
        let completed = if self.active && !self.buffer.is_empty() {
            let discontinuity = self.pending_discontinuity;
            self.pending_discontinuity = false;
            let next = Vec::with_capacity(self.next_capacity(self.buffer.len()));
            Some(PesPacket {
                pid: self.pid,
                pts: self.pts,
                dts: self.dts,
                data: std::mem::replace(&mut self.buffer, next),
                source: self.pes_source,
                discontinuity,
            })
        } else {
            self.buffer.clear();
            None
        };
        self.pts = pts;
        self.dts = dts;
        self.active = true;
        self.pes_source = source;
        self.declared_len = 0;
        self.spliced = false;
        completed
    }

    // Capacity for this PID's next PES: 5/4 of a slowly decaying peak of its recent PES
    // sizes, so a video AU fits its first allocation (no doubling copies) while an audio
    // or subtitle PID allocates near its own size. Bounded by the PID's cap.
    fn next_capacity(&mut self, len: usize) -> usize {
        self.peak_len = len.max(self.peak_len - self.peak_len / 8);
        let limit = self.cap.min(PES_BUFFER_HINT_MAX);
        (self.peak_len + self.peak_len / 4)
            .max(PES_BUFFER_MIN_CAP)
            .min(limit)
    }

    // Append payload data. If the buffer would exceed this PID's `cap` (its share of
    // MAX_PES_BUFFER_TOTAL, at most MAX_PES_BUFFER) the partial PES is dropped and the
    // assembler resyncs on the next PUSI — bounds allocation per-PID and in aggregate.
    fn push(&mut self, data: &[u8]) {
        if self.active {
            if self.buffer.len().saturating_add(data.len()) > self.cap {
                tracing::trace!(
                    target: "mux",
                    pid = self.pid,
                    bytes = self.buffer.len(),
                    "PES buffer cap exceeded; dropping partial PES and resyncing on next PUSI",
                );
                self.drop_partial();
                return;
            }
            // Grow by doubling but never past `cap`, so the allocation honours the share too.
            let need = self.buffer.len() + data.len();
            if need > self.buffer.capacity() {
                let target = need.max(self.buffer.capacity() * 2).min(self.cap);
                self.buffer.reserve_exact(target - self.buffer.len());
            }
            self.buffer.extend_from_slice(data);
        }
    }

    // The open PES if it is proven whole: it holds the length it declares, or, with none, its last
    // packet was stuffed. A loss seen now is not in it. The PES left open is for `drop_partial`.
    fn take_whole(&mut self, ended: bool) -> Option<PesPacket> {
        let whole = match self.declared_len {
            0 => ended,
            n => self.buffer.len() == n,
        };
        if !self.active || self.buffer.is_empty() || self.header_remaining > 0 || !whole {
            return None;
        }
        self.start(None, None, None)
    }

    // Drop the open PES (its data has a hole) and flag the next one; resyncs on the next PUSI.
    fn drop_partial(&mut self) {
        self.buffer.clear();
        self.active = false;
        self.header_remaining = 0;
        self.head.clear();
        self.declared_len = 0;
        self.spliced = false;
        self.pending_discontinuity = true;
    }

    // The open PES lost bytes: a picture short of its length, or unbounded with a hole
    // before its end; or any PES joined across a hole to the wrong length.
    fn cut_short(&self, hole: usize, gap: bool, ended: bool) -> bool {
        self.active
            && !self.buffer.is_empty()
            && match self.declared_len {
                0 => hole > 0 && gap && !ended,
                n if self.spliced => self.buffer.len() != n,
                n => self.picture && (gap || hole > 0) && self.buffer.len() < n,
            }
    }

    // Take PUSI payload bytes into the PES header; once `pes_header_complete` has what it needs,
    // set the timestamps and pass the rest on as ES. A payload that is not a PES start opens no
    // PES and flags the loss.
    fn take_head(&mut self, bytes: &[u8]) {
        self.head.extend_from_slice(bytes);
        let Some((pts, dts, header_len)) = pes_header_complete(&self.head) else {
            return;
        };
        let head = std::mem::take(&mut self.head);
        if header_len == 0 {
            self.drop_partial();
        } else {
            // PES_packet_length counts from the byte after it (offset 6).
            let len = usize::from(u16::from_be_bytes([head[4], head[5]]));
            self.video = (0xE0..=0xEF).contains(&head[3]) || is_vc1_head(&head, header_len);
            self.picture = len == 0 || self.video;
            self.declared_len = match len {
                0 => 0,
                n => (n + 6).saturating_sub(header_len),
            };
            self.pts = pts;
            self.dts = dts;
            if header_len < head.len() {
                self.push(&head[header_len..]);
            } else {
                self.header_remaining = header_len - head.len();
            }
        }
        self.head = head;
        self.head.clear();
    }

    // The open PES once it holds exactly the bytes it declares. It stays open without a
    // timestamp, so bytes past a wrong length still follow with the next one.
    fn take_complete(&mut self) -> Option<PesPacket> {
        if !self.by_length || self.declared_len == 0 || self.buffer.len() != self.declared_len {
            return None;
        }
        self.start(None, None, self.pes_source)
    }

    // At the end of the input: the open PES states more bytes than came. One with a hole is left
    // to `cut_short`, and one of no stated length may just end here.
    fn short_at_end(&self) -> bool {
        self.active && self.hole == 0 && !self.spliced && self.buffer.len() < self.declared_len
    }

    /// Flush remaining data as a PES packet. `short`: it is cut by the end of a file.
    fn flush(&mut self, short: bool) -> Option<PesPacket> {
        self.head.clear();
        if short {
            tracing::warn!(target: "mux", pid = self.pid, have = self.buffer.len(), declared = self.declared_len, kept = !self.video, "bd-ts: the last PES lost its tail");
            if self.video {
                self.drop_partial();
                return None;
            }
        }
        // A non-video PES of no stated length can hold whole frames: the hole does not judge it.
        if (self.video || self.declared_len > 0)
            && self.cut_short(self.hole, self.hole > 0, self.ended)
        {
            tracing::warn!(target: "mux", pid = self.pid, have = self.buffer.len(), declared = self.declared_len, "bd-ts: the last PES lost its tail; it is left out");
            self.drop_partial();
            return None;
        }
        if self.active && !self.buffer.is_empty() {
            self.active = false;
            let discontinuity = self.pending_discontinuity;
            self.pending_discontinuity = false;
            Some(PesPacket {
                pid: self.pid,
                pts: self.pts,
                dts: self.dts,
                data: std::mem::take(&mut self.buffer),
                source: self.pes_source,
                discontinuity,
            })
        } else {
            None
        }
    }
}

/// The previous payload-bearing packet's payload on one PID, kept for duplicate detection.
/// While its feed buffer is live it is only a reference into that buffer (no per-packet
/// copy); `TsDemuxer::own_last_payloads` copies it out once, when the feed call ends.
#[derive(Clone, Copy)]
enum LastPayload {
    None,
    /// `len` bytes at `off` in the current feed buffer.
    InFeed {
        off: usize,
        len: u8,
    },
    /// Copied out of a feed that has ended, or from the stack-built boundary packet.
    Owned {
        buf: [u8; 184],
        len: u8,
    },
}

impl LastPayload {
    fn owned(payload: &[u8]) -> Self {
        let mut buf = [0u8; 184];
        buf[..payload.len()].copy_from_slice(payload);
        Self::Owned {
            buf,
            len: payload.len() as u8,
        }
    }

    fn matches(&self, feed: &[u8], payload: &[u8]) -> bool {
        match *self {
            Self::None => false,
            Self::InFeed { off, len } => feed[off..off + len as usize] == *payload,
            Self::Owned { ref buf, len } => buf[..len as usize] == *payload,
        }
    }
}

/// BD Transport Stream demuxer.
pub(crate) struct TsDemuxer {
    assemblers: Vec<PesAssembler>,
    pid_index: Vec<i32>, // PID → index into assemblers, -1 = not tracked
    remainder: Vec<u8>,  // leftover bytes from previous feed() call
    /// Absolute source byte offset of the NEXT byte to be fed — the running
    /// base that turns an in-buffer packet offset into a source position.
    /// Advanced by each `feed` by the bytes consumed; `feed` (no base) leaves
    /// it at 0 so non-provenance callers stamp `None`.
    feed_base: u64,
    /// True once a caller has threaded a source base via [`Self::feed_at`]. Until
    /// then no `SourcePos` is stamped (keeps existing callers byte-identical).
    has_base: bool,
    /// Set once sync loss has been logged, so a damaged input warns only once.
    sync_lost_logged: bool,
    /// Bytes stepped over without a sync byte since the last packet.
    skipped: usize,
    /// 1 once the input proved cut at its end (in a packet, a PES header or a PES of stated
    /// length), shared with the reader.
    lost: Arc<AtomicU64>,
    /// The input is one whole file, so its end is no clip's or title's end.
    file_end: bool,
}

impl TsDemuxer {
    /// Create a new demuxer tracking the given PIDs.
    ///
    /// Allocates a flat lookup table of `i32` slots covering the 13-bit PID space (8192). It is
    /// larger only if a caller passes a PID past 0x1FFF, at most `u16::MAX × 4 bytes ≈ 256 KB`.
    /// Empty `pids` still produces a valid, unused table.
    pub fn new(pids: &[u16]) -> Self {
        // PID→assembler index is i32 (-1 = untracked); both PID count and index are
        // far below i32::MAX, so `i as i32` can never wrap negative and be misread as untracked.
        let max_pid = pids.iter().copied().max().unwrap_or(0) as usize;
        let table_size = (max_pid + 1).max(8192);
        let mut pid_index = vec![-1i32; table_size];
        let mut assemblers = Vec::with_capacity(pids.len());
        // Per-PID cap = this PID's share of the AGGREGATE ceiling. Without this the
        // caps were per-PID only and never saw the total, so a disc-declared stream
        // list could multiply 64 MiB by its own length.
        let pes_cap = (MAX_PES_BUFFER_TOTAL / pids.len().max(1)).min(MAX_PES_BUFFER);
        for (i, &pid) in pids.iter().enumerate() {
            pid_index[pid as usize] = i as i32;
            assemblers.push(PesAssembler::new(pid, pes_cap));
        }
        Self {
            assemblers,
            pid_index,
            remainder: Vec::new(),
            feed_base: 0,
            has_base: false,
            sync_lost_logged: false,
            skipped: 0,
            lost: Arc::default(),
            file_end: false,
        }
    }

    /// The count of losses at a cut end, shared with the reader. Losses before it are the read
    /// stage's to count.
    pub(crate) fn lost_packets(&self) -> Arc<AtomicU64> {
        self.lost.clone()
    }

    /// Pass each PES of `pid` on with its last packet when it declares its length. For a
    /// sparse stream (subtitles): the next PES may be minutes away.
    pub(crate) fn complete_by_length(&mut self, pid: u16) {
        for a in self.assemblers.iter_mut().filter(|a| a.pid == pid) {
            a.by_length = true;
        }
    }

    /// Feed a chunk of BD transport stream data. Handles non-192-byte-
    /// aligned input by buffering leftover bytes between calls. Returns
    /// completed PES packets.
    ///
    /// An ISO batch (510 sectors) is a whole number of 192-byte packets, but a read cut
    /// short, an extent tail or another source's chunk need not be. Such a remainder is not
    /// joined with the next input into a combined Vec: one boundary packet is spliced from
    /// a stack buffer, then the rest of `data` is processed in place.
    pub fn feed(&mut self, data: &[u8]) -> Vec<PesPacket> {
        // Reset any base a prior `feed_at` left behind, so mixing the two entry
        // points is safe and a stale running base can't leak into the next packet.
        self.feed_base = 0;
        self.has_base = false;
        self.feed_inner(data)
    }

    /// Like [`feed`](Self::feed) but records the absolute source byte offset of
    /// `data[0]` first, so every PES this batch completes is stamped with a
    /// [`crate::pes::SourcePos`]. The single provenance-stamping entry point;
    /// the highway calls this with each batch's known source offset.
    pub(crate) fn feed_at(&mut self, base_offset: u64, data: &[u8]) -> Vec<PesPacket> {
        self.feed_base = base_offset;
        self.has_base = true;
        self.feed_inner(data)
    }

    /// Source position for a packet whose first byte is at `buf_offset` within
    /// the current feed buffer — `None` until a base has been threaded.
    fn pkt_source(&self, buf_offset: usize) -> Option<crate::pes::SourcePos> {
        self.has_base
            .then(|| crate::pes::SourcePos::at_byte(self.feed_base + buf_offset as u64))
    }

    fn feed_inner(&mut self, data: &[u8]) -> Vec<PesPacket> {
        let mut completed = Vec::with_capacity(4);
        let mut offset = 0;

        // Boundary packet: if a partial packet was left from the last
        // call, complete it from the head of `data` without touching
        // the rest of `data`.
        if !self.remainder.is_empty() {
            let need = BD_SOURCE_PACKET_BYTES - self.remainder.len();
            if data.len() < need {
                // Still not a full packet — accumulate and wait.
                self.remainder.extend_from_slice(data);
                return completed;
            }
            // Capture the remainder length before clearing — it's how many of
            // the boundary packet's bytes lived in the PREVIOUS feed buffer,
            // and `feed_base` currently points at the FIRST byte of THIS buffer.
            let rem_len = self.remainder.len();
            let mut boundary = [0u8; BD_SOURCE_PACKET_BYTES];
            boundary[..rem_len].copy_from_slice(&self.remainder);
            boundary[rem_len..].copy_from_slice(&data[..need]);
            self.remainder.clear();
            // The boundary packet's first byte sat `rem_len` bytes before the
            // current feed_base (in the previous buffer). Stamp it there — not
            // at `feed_base - 1`, which would be wrong by `rem_len - 1` bytes.
            let src = self.has_base.then(|| {
                crate::pes::SourcePos::at_byte(self.feed_base.saturating_sub(rem_len as u64))
            });
            self.process_packet(&boundary, None, data, src, &mut completed);
            offset = need;
        }

        // Aligned-packets fast path — reads directly out of `data`.
        while offset + BD_SOURCE_PACKET_BYTES <= data.len() {
            if data[offset + 4] != SYNC_BYTE {
                // No sync byte: a zero-filled gap or a byte slip. Packets lost in a slip
                // surface as CC gaps on their PIDs.
                let next = self.resync(data, offset);
                self.skipped += next - offset;
                offset = next;
                continue;
            }
            let packet = &data[offset..offset + BD_SOURCE_PACKET_BYTES];
            let src = self.pkt_source(offset);
            self.process_packet(packet, Some(offset), data, src, &mut completed);
            offset += BD_SOURCE_PACKET_BYTES;
        }
        self.own_last_payloads(data);
        // Advance the running base past every byte consumed this feed so the
        // next batch stamps from the correct absolute offset.
        if self.has_base {
            self.feed_base += offset as u64;
        }

        // Save leftover bytes for next call (cap at one packet to
        // prevent unbounded growth on a desynchronised stream).
        if offset < data.len() {
            let leftover = &data[offset..];
            if leftover.len() < BD_SOURCE_PACKET_BYTES {
                self.remainder.extend_from_slice(leftover);
            } else {
                self.remainder.clear();
            }
        }

        completed
    }

    // `data` is about to be released: copy each PID's last payload out of it (at most one
    // 184-byte copy per tracked PID per feed, instead of one per packet).
    fn own_last_payloads(&mut self, data: &[u8]) {
        for asm in &mut self.assemblers {
            if let LastPayload::InFeed { off, len } = asm.last_payload {
                asm.last_payload = LastPayload::owned(&data[off..off + len as usize]);
            }
        }
    }

    // Next packet start after the unsynced `offset`: the next grid slot if it has a sync byte,
    // else the first grid slot with one or an off-grid point confirmed 192 bytes on (a slip).
    // With neither, the last grid slot, so alignment carries over.
    fn resync(&mut self, data: &[u8], offset: usize) -> usize {
        let step = BD_SOURCE_PACKET_BYTES;
        if data.get(offset + step + 4) == Some(&SYNC_BYTE) {
            return offset + step;
        }
        for p in offset + 1..data.len().saturating_sub(4) {
            if (p - offset).is_multiple_of(step) {
                if data[p + 4] == SYNC_BYTE {
                    return p;
                }
            } else if data[p + 4] == SYNC_BYTE && data.get(p + step + 4) == Some(&SYNC_BYTE) {
                if !self.sync_lost_logged {
                    self.sync_lost_logged = true;
                    tracing::warn!(target: "mux", offset = p, "bd-ts: packet sync slipped; resynced");
                }
                return p;
            }
        }
        offset + (data.len() - offset) / step * step
    }

    // The stretch without sync is a hole in every PID already seen.
    fn spread_hole(&mut self) {
        if self.skipped > 0 {
            let lost = std::mem::take(&mut self.skipped).div_ceil(BD_SOURCE_PACKET_BYTES);
            for a in self.assemblers.iter_mut().filter(|a| a.last_cc.is_some()) {
                a.hole = a.hole.saturating_add(lost);
            }
        }
    }

    // Demux a single 192-byte BD-TS packet (4-byte TP_extra_header + 188-byte
    // TS). Routes payload bytes into the per-PID `PesAssembler`; completed PES packets go
    // to `completed`. `at` is the packet's offset in `feed`, `None` for the boundary packet.
    fn process_packet(
        &mut self,
        packet: &[u8],
        at: Option<usize>,
        feed: &[u8],
        source: Option<crate::pes::SourcePos>,
        completed: &mut Vec<PesPacket>,
    ) {
        // Sync byte check skips malformed packets.
        if packet[4] != SYNC_BYTE {
            self.skipped += BD_SOURCE_PACKET_BYTES;
            return;
        }
        self.spread_hole();
        let ts = &packet[4..]; // 188-byte standard TS packet

        let pid = (((ts[1] & 0x1F) as u16) << 8) | ts[2] as u16;
        let pusi = ts[1] & 0x40 != 0; // Payload Unit Start Indicator
        let adaptation = (ts[3] >> 4) & 0x03;

        // P3/B1 concealment marker: NULL-TS (0x1FFF) with a discontinuity indicator.
        // Only fires on externally-authored markers now (in-tree writer removed with
        // pure-decrypt passthrough). Lost unit's PID is unknowable, so force pending discontinuity on every assembler.
        if pid == NULL_PID
            && (adaptation == 0x02 || adaptation == 0x03)
            && (ts[4] as usize) > 0
            && (ts[5] & 0x80) != 0
        {
            for a in &mut self.assemblers {
                // A concealed unit may have dropped packets from any open PES, leaving a
                // hole mid-access-unit. Drop it like a mid-PES continuity break and flag
                // pending so the next completed PES resyncs (mirrors the non-PUSI cc_gap path).
                let ended = a.ended;
                completed.extend(a.take_whole(ended));
                a.drop_partial();
            }
            return;
        }

        let idx = if (pid as usize) < self.pid_index.len() {
            self.pid_index[pid as usize]
        } else {
            -1
        };
        if idx < 0 {
            return;
        }
        // transport_error_indicator: the packet is damaged, so its payload and CC are not
        // trusted. Drop the open PES like a continuity break; the next PUSI resyncs.
        if ts[1] & 0x80 != 0 {
            let asm = &mut self.assemblers[idx as usize];
            let ended = asm.ended;
            completed.extend(asm.take_whole(ended));
            asm.drop_partial();
            return;
        }
        // adaptation_field_control == 0b00 is reserved (ISO 13818-1) and
        // carries no payload; discard so a corrupt/desynced packet can't
        // inject its 184 bytes into the PES assembler.
        if adaptation == 0x00 {
            return;
        }

        let asm = &mut self.assemblers[idx as usize];

        let payload_start = if adaptation == 0x03 || adaptation == 0x02 {
            let af_len = ts[4] as usize;
            if af_len > 183 {
                return; // Malformed: AF length exceeds TS payload
            }
            5 + af_len
        } else {
            4
        };

        if payload_start >= TS_PACKET_BYTES {
            return;
        }
        // adaptation == 0x02 → AF only, no payload.
        if adaptation == 0x02 {
            return;
        }

        let payload = &ts[payload_start..];

        // Continuity check: the 4-bit CC increments per payload packet, so a gap means
        // dropped packets. On a discontinuous non-PUSI continuation the partial PES has
        // a hole, so splicing would corrupt the ES — drop it and resync on the next PUSI.
        let cc = ts[3] & 0x0f;
        // A duplicate repeats the previous packet (same CC and payload; the adaptation field,
        // e.g. PCR, may differ): nothing new. A same-CC packet with other data is a gap.
        let same_cc = asm.last_cc == Some(cc);
        if same_cc && asm.last_pusi == pusi && asm.last_payload.matches(feed, payload) {
            return;
        }
        // Stuffing with no optional field means the PES had no more bytes to send. A field of
        // only a flags byte is stuffing when no flag is set.
        let stuffed =
            adaptation == 0x03 && (ts[4] == 0 || ts[5] == 0 || (ts[4] > 1 && ts[5] & 0x1F == 0));
        let ended = std::mem::replace(&mut asm.ended, stuffed);
        let hole = std::mem::take(&mut asm.hole);
        // A hole of a whole counter cycle can hide in step.
        let in_step = hole >= CC_CYCLE && asm.picture && (pusi || asm.declared_len == 0);
        // Packets for this PID were lost: sticky, so at the first post-gap PES the consumer
        // drops to the next keyframe (B1). So is a jump discontinuity_indicator announces: the
        // next PES can fill the open one to exactly its length, which then proves nothing.
        let gap = same_cc || cc_is_gap(asm.last_cc, cc) || in_step;
        asm.last_cc = Some(cc);
        asm.last_pusi = pusi;
        asm.last_payload = match at {
            Some(off) => LastPayload::InFeed {
                off: off + 4 + payload_start,
                len: payload.len() as u8,
            },
            None => LastPayload::owned(payload),
        };

        if pusi {
            // Flush the previous PES first — a gap on this PUSI packet belongs to the PES
            // starting now (as does a lost PES whose header never completed). Set
            // `pending_discontinuity` after start(), else it stamps the pre-gap frame.
            let lost_head = !asm.head.is_empty();
            let short = hole > 0 && asm.active && asm.buffer.len() < asm.declared_len;
            if asm.cut_short(hole, gap, ended) {
                tracing::trace!(
                    target: "mux",
                    pid = asm.pid,
                    "PES lost its tail; dropping it",
                );
                asm.drop_partial();
            }
            if let Some(prev) = asm.start(None, None, source) {
                completed.push(prev);
            }
            if gap || lost_head || short {
                asm.pending_discontinuity = true;
            }
            asm.head.clear();
            asm.header_remaining = 0;
            asm.take_head(payload);
        } else {
            // Non-PUSI continuation.
            if gap {
                completed.extend(asm.take_whole(ended));
                // Mid-PES hole: splicing this payload would corrupt the ES. Flag
                // pending (consumed at the next completed PES) and drop the partial.
                asm.pending_discontinuity = true;
                if asm.active {
                    tracing::trace!(
                        target: "mux",
                        pid = asm.pid,
                        "TS continuity break on non-PUSI continuation; dropping partial PES",
                    );
                    asm.drop_partial();
                    return;
                }
            }
            if hole >= CC_CYCLE && asm.active {
                asm.spliced = true;
            }
            if !asm.head.is_empty() {
                // The PES header is still arriving.
                asm.take_head(payload);
            } else if asm.header_remaining > 0 {
                // Continuation packet still inside a PES header that spanned
                // the boundary — consume header bytes before any ES data.
                let skip = asm.header_remaining.min(payload.len());
                asm.header_remaining -= skip;
                if skip < payload.len() {
                    asm.push(&payload[skip..]);
                }
            } else {
                asm.push(payload);
            }
        }
        completed.extend(asm.take_complete());
    }

    /// The input is one whole file, so its end is no clip's or title's end.
    pub(crate) fn ends_with_file(&mut self) {
        self.file_end = true;
    }

    /// Flush all assemblers, returning any remaining PES packets.
    pub fn flush(&mut self) -> Vec<PesPacket> {
        // The mux (`feed_at`) reads to the end, so an input that ends inside a packet lost that
        // one. Left-over bytes without a sync byte are padding. A probe (`feed`) stops anywhere.
        let cut = self.has_base && self.remainder.get(4) == Some(&SYNC_BYTE);
        if cut {
            self.skipped += self.remainder.len();
        }
        self.remainder.clear();
        self.spread_hole();
        let judge = self.has_base && self.file_end;
        let short = judge && self.assemblers.iter().any(PesAssembler::short_at_end);
        let mut headless = false;
        for a in &self.assemblers {
            if self.has_base && (!a.head.is_empty() || a.header_remaining > 0) {
                headless = true;
                tracing::warn!(target: "mux", pid = a.pid, "bd-ts: the last PES was cut in its header; it is left out");
            }
        }
        if cut || headless || short {
            self.lost.fetch_add(1, Ordering::Relaxed);
        }
        let mut completed = Vec::new();
        for asm in &mut self.assemblers {
            if let Some(pkt) = asm.flush(judge && asm.short_at_end()) {
                completed.push(pkt);
            }
        }
        completed
    }
}

// Stream ids whose PES has no header extension (ISO 13818-1 Table 2-22: program_stream_map,
// padding, private_stream_2, ECM, EMM, DSMCC, H.222.1 type E, program_stream_directory).
fn no_pes_extension(stream_id: u8) -> bool {
    matches!(
        stream_id,
        0xBC | 0xBE | 0xBF | 0xF0 | 0xF1 | 0xF2 | 0xF8 | 0xFF
    )
}

// `parse_pes_header` of `data` once it holds the fixed header, any flagged PTS/DTS and, for the
// extended stream_id, the whole header; `None` while more bytes are needed (and what arrived
// still matches a start code).
fn pes_header_complete(data: &[u8]) -> Option<(Option<i64>, Option<i64>, usize)> {
    let need = match data {
        [_, _, _, id, _, _, _, flags, hdl, ..] if !no_pes_extension(*id) => {
            let (f, hdl) = (flags >> 6, *hdl as usize);
            if *id == super::ps::EXTENDED_STREAM_ID && flags & 1 != 0 {
                // The stream_id_extension, behind the PTS/DTS, says what the stream is.
                9 + hdl
            } else {
                9 + if f >= 2 && hdl >= 5 { 5 } else { 0 } + if f == 3 && hdl >= 10 { 5 } else { 0 }
            }
        }
        _ => 9,
    };
    let prefix = data.len().min(3);
    if data.len() < need && data[..prefix] == [0, 0, 1][..prefix] {
        return None;
    }
    Some(parse_pes_header(data))
}

// Parse a PES header, extracting PTS/DTS. Returns `(pts, dts, header_len)` where
// `header_len` is the FULL uncapped header length (9 + data_length, or 6 without
// the extension; 0 = not a valid PES start) — caller skips it, carrying remainder.
fn parse_pes_header(data: &[u8]) -> (Option<i64>, Option<i64>, usize) {
    // PES packet: 00 00 01 [stream_id] [length:2] [flags...]
    if data.len() < 9 || data[0] != 0x00 || data[1] != 0x00 || data[2] != 0x01 {
        return (None, None, 0);
    }

    let stream_id = data[3];

    if no_pes_extension(stream_id) {
        return (None, None, 6);
    }

    // Standard PES header: [6] = flags1, [7] = flags2, [8] = header_data_length.
    // The `data.len() < 9` precondition was already checked at the top of
    // this function and nothing shrinks `data` since, so no re-check here.
    let pts_dts_flags = (data[7] >> 6) & 0x03;
    let header_data_len = data[8] as usize;
    // Full, uncapped header length. `pes_header_complete` gathers the PTS/DTS
    // before parsing; only the *skip* length may extend into later packets.
    let header_len = 9 + header_data_len;

    let mut pts = None;
    let mut dts = None;

    if pts_dts_flags >= 2 && header_data_len >= 5 && data.len() >= 14 {
        pts = parse_timestamp(&data[9..14]);
    }
    if pts_dts_flags == 3 && header_data_len >= 10 && data.len() >= 19 {
        dts = parse_timestamp(&data[14..19]);
    }

    (pts, dts, header_len)
}

// A PES of VC-1 video: the extended stream_id with VC-1's extension. Dolby TrueHD and DTS-HD
// audio use the same stream_id with other extensions.
fn is_vc1_head(head: &[u8], header_len: usize) -> bool {
    use super::ps::{EXTENDED_STREAM_ID, parse_stream_id_extension};
    head[3] == EXTENDED_STREAM_ID
        && parse_stream_id_extension(head, head[7], header_len)
            == Some(super::tsmux::VC1_STREAM_ID_EXTENSION)
}

/// Parse a 5-byte PTS/DTS timestamp (33 bits in 90kHz).
/// Validates marker bits per MPEG-2 spec. Returns None on invalid encoding.
pub(super) fn parse_timestamp(data: &[u8]) -> Option<i64> {
    if data.len() < 5 {
        return None;
    }
    // Validate marker bits: per MPEG-2 Systems (Table 2-17) bit 0 of
    // bytes 0, 2 and 4 of the 5-byte PTS/DTS field must all be 1.
    if (data[0] & 0x01) == 0 || (data[2] & 0x01) == 0 || (data[4] & 0x01) == 0 {
        return None;
    }
    let b0 = data[0] as i64;
    let b1 = data[1] as i64;
    let b2 = data[2] as i64;
    let b3 = data[3] as i64;
    let b4 = data[4] as i64;

    Some(((b0 >> 1) & 0x07) << 30 | b1 << 22 | (b2 >> 1) << 15 | b3 << 7 | b4 >> 1)
}

// Canonical continuity-counter gap test (ISO/IEC 13818-1 S2.4.3.3), shared by the PES assembler
// and the PSI section reassembler so they can't drift; a legal duplicate CC repeat is not a
// gap.
fn cc_is_gap(last_cc: Option<u8>, cc: u8) -> bool {
    match last_cc {
        Some(prev) => cc != ((prev + 1) & 0x0f) && cc != prev,
        None => false,
    }
}

// Stream scanning (PAT/PMT → stream list): whether `offset` is a credible
// BD-TS packet boundary in the PSI scanner. Requires the sync byte at
// data[offset+4] AND a sync byte 192 bytes on (rejects a stray 0x47 inside).
fn is_resync_point(data: &[u8], offset: usize) -> bool {
    if data.get(offset + 4) != Some(&SYNC_BYTE) {
        return false;
    }
    match data.get(offset + BD_SOURCE_PACKET_BYTES + 4) {
        Some(&b) => b == SYNC_BYTE,
        None => true, // last packet in the buffer — no follower to corroborate
    }
}

// Byte offset of the PSI payload (pointer_field) for a BD-TS packet at `pkt`.
// `None` when the packet carries no payload (AFC 0b10 = AF only, or reserved
// 0b00) or the adaptation field runs past the packet. `pkt` >= BD_SOURCE_PACKET_BYTES.
fn ts_payload_base(pkt: &[u8]) -> Option<usize> {
    // TS header is pkt[4..]; byte pkt[7] holds AFC in bits 5:4.
    let afc = (pkt[7] >> 4) & 0x03;
    match afc {
        0x01 => Some(8), // payload only: 4 (TP_extra) + 4 (TS header)
        0x03 => {
            // Adaptation field present + payload. AF length byte is pkt[8];
            // payload starts after it.
            let af_len = pkt[8] as usize;
            let base = 9 + af_len; // 4 + 4 + 1(length byte) + af_len
            if base < BD_SOURCE_PACKET_BYTES {
                Some(base)
            } else {
                None // AF overruns the packet
            }
        }
        // 0x02 = AF only (no payload), 0x00 = reserved.
        _ => None,
    }
}

// The audio sync at the head of a PES's ES: ADTS (13818-7 layer '00') or MPEG audio Layer 1-3.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum AudioSync {
    Adts,
    Layer(u8),
}

// Per PID, the stream_id and audio sync opening its first PES in `data` (`None` when that
// PES has no PES/sync header), found in one walk over `data`.
fn first_pes_heads(data: &[u8]) -> std::collections::HashMap<u16, Option<(u8, Option<AudioSync>)>> {
    let mut heads = std::collections::HashMap::new();
    let mut offset = 0;
    while offset + BD_SOURCE_PACKET_BYTES <= data.len() {
        if !is_resync_point(data, offset) {
            offset += 1;
            continue;
        }
        let pkt = &data[offset..offset + BD_SOURCE_PACKET_BYTES];
        let pkt_pid = (((pkt[5] & 0x1F) as u16) << 8) | pkt[6] as u16;
        if pkt[5] & 0x40 != 0 {
            heads.entry(pkt_pid).or_insert_with(|| first_pes_head(pkt));
        }
        offset += BD_SOURCE_PACKET_BYTES;
    }
    heads
}

// stream_id and audio sync of the PES that starts in `pkt`.
fn first_pes_head(pkt: &[u8]) -> Option<(u8, Option<AudioSync>)> {
    let pes = &pkt[ts_payload_base(pkt)?..];
    if pes.get(..3)? != [0, 0, 1] {
        return None;
    }
    let id = *pes.get(3)?;
    let es = pes.get(9 + *pes.get(8)? as usize..);
    let sync = es.and_then(|es| {
        let (b0, b1) = (*es.first()?, *es.get(1)?);
        if b0 != 0xFF || b1 & 0xE0 != 0xE0 {
            return None;
        }
        match (b1 >> 1) & 0x03 {
            0 if b1 & 0xF0 == 0xF0 => Some(AudioSync::Adts),
            0 => None,
            l => Some(AudioSync::Layer(4 - l)),
        }
    });
    Some((id, sync))
}

// A section failing its CRC_32 is still better than no streams, but never silent.
fn unchecked_section(section: Option<Vec<u8>>, pid: u16, table_id: u8) -> Option<Vec<u8>> {
    if section.is_some() {
        tracing::warn!(target: "mux", pid, table_id, "bd-ts: no PSI section passes its CRC_32; using the first copy");
    }
    section
}

enum PsiStop {
    // The section does not complete before a gap or the next section start.
    Broken,
    // The data ends first.
    Truncated,
}

// The section bytes that follow one PUSI packet: its payload, then its continuations'.
struct PsiUnit<'a> {
    data: &'a [u8],
    pid: u16,
    scan: usize,
    last_cc: Option<u8>,
    buf: Vec<u8>,
    ended: bool,
}

impl PsiUnit<'_> {
    // The total size of the section at `at`, once all of it is in `buf`.
    fn section(&mut self, at: usize) -> Result<usize, PsiStop> {
        self.fill(at + 3)?;
        let len = (usize::from(self.buf[at + 1] & 0x0F) << 8) | usize::from(self.buf[at + 2]);
        let total = 3 + len; // table_id + 2 length bytes + body
        self.fill(at + total)?;
        Ok(total)
    }

    // `cc_is_gap` (§2.4.3.3) as in `process_packet`: a repeated CC is a duplicate, and a
    // packet with no payload does not count.
    fn fill(&mut self, need: usize) -> Result<(), PsiStop> {
        while self.buf.len() < need {
            if self.ended {
                return Err(PsiStop::Broken);
            }
            let at = self.scan;
            let Some(pkt) = self.data.get(at..at + BD_SOURCE_PACKET_BYTES) else {
                return Err(PsiStop::Truncated);
            };
            // A stray 0x47 in corrupt payload must not be read as a header.
            if !is_resync_point(self.data, at) {
                self.scan += 1;
                continue;
            }
            self.scan += BD_SOURCE_PACKET_BYTES;
            if ((u16::from(pkt[5] & 0x1F) << 8) | u16::from(pkt[6])) != self.pid {
                continue;
            }
            let Some(base) = ts_payload_base(pkt) else {
                continue;
            };
            let cc = pkt[7] & 0x0F;
            if cc_is_gap(self.last_cc, cc) {
                return Err(PsiStop::Broken);
            }
            let payload = &pkt[base..];
            let start = pkt[5] & 0x40 != 0;
            if self.last_cc.replace(cc) == Some(cc) {
                // A repeat of the opening packet is a duplicate; another section start is not.
                if !start || self.buf == payload {
                    continue;
                }
                return Err(PsiStop::Broken);
            }
            if start {
                // The bytes before the pointed-to section are the tail of this one.
                let end = payload.len().min(1 + usize::from(payload[0]));
                self.buf.extend_from_slice(&payload[1..end]);
                self.ended = true;
            } else {
                self.buf.extend_from_slice(payload);
            }
        }
        Ok(())
    }
}

// Reassemble a single PSI section (PAT/PMT) for `target_pid`/`table_id` across TS-packet
// boundaries. Returns the section bytes (from table_id) or None.
fn collect_psi_section(data: &[u8], target_pid: u16, table_id: u8) -> Option<Vec<u8>> {
    let mut offset = 0;
    // First complete copy, used only if no copy passes `psi_section_ok`.
    let mut fallback = None;
    while offset + BD_SOURCE_PACKET_BYTES <= data.len() {
        if !is_resync_point(data, offset) {
            offset += 1;
            continue;
        }
        let pid = (((data[offset + 5] & 0x1F) as u16) << 8) | data[offset + 6] as u16;
        let pusi = data[offset + 5] & 0x40 != 0;

        if pid == target_pid && pusi {
            // Locate the payload (pointer_field) accounting for any
            // adaptation field. A packet with no payload (AF only) or an
            // AF that overruns the packet is skipped.
            let Some(payload_off) = ts_payload_base(&data[offset..offset + BD_SOURCE_PACKET_BYTES])
            else {
                offset += BD_SOURCE_PACKET_BYTES;
                continue;
            };
            let payload = &data[offset + payload_off..offset + BD_SOURCE_PACKET_BYTES];
            // pointer_field is the first payload byte; a pointer past this packet's payload
            // is malformed.
            let mut at = 1 + usize::from(payload[0]);
            let mut unit = PsiUnit {
                data,
                pid: target_pid,
                scan: offset + BD_SOURCE_PACKET_BYTES,
                last_cc: Some(data[offset + 7] & 0x0F),
                buf: payload.to_vec(),
                ended: false,
            };
            // Every section starting in this packet; 0xFF is stuffing to its end.
            while at < payload.len() && unit.buf[at] != 0xFF {
                let total = match unit.section(at) {
                    Ok(total) => total,
                    Err(PsiStop::Broken) => break,
                    Err(PsiStop::Truncated) => {
                        return unchecked_section(fallback, target_pid, table_id);
                    }
                };
                if unit.buf[at] == table_id {
                    let section = unit.buf[at..at + total].to_vec();
                    if psi_section_ok(&section) {
                        return Some(section);
                    }
                    // 12 bytes: the header and CRC of an empty table. Less is stuffing
                    // read as a section.
                    if section.len() >= 12 {
                        fallback.get_or_insert(section);
                    }
                }
                at += total;
            }
        }
        offset += BD_SOURCE_PACKET_BYTES;
    }
    unchecked_section(fallback, target_pid, table_id)
}

// A long-form PSI section that is current (current_next_indicator 1) and passes its
// CRC_32 (H.222.0 Annex A: over the whole section including the CRC, the register ends at 0).
fn psi_section_ok(section: &[u8]) -> bool {
    section.len() >= 12 && section[5] & 0x01 == 1 && super::mpg::pack::crc32(section) == 0
}

/// Scan BD-TS data for streams by parsing PAT and PMT tables.
/// Returns None if no valid program is found.
pub(crate) fn scan_streams(data: &[u8]) -> Option<Vec<crate::disc::Stream>> {
    use super::tsmux::{STREAM_TYPE_AAC_ADTS, STREAM_TYPE_MPEG1_AUDIO, STREAM_TYPE_MPEG2_AUDIO};
    use crate::consts::coding_type as c;
    use crate::disc::*;

    // Pass 1: find PMT PID from PAT (table_id 0x00 on PID 0).
    let pat = collect_psi_section(data, 0, 0x00)?;
    let pat_section_len = (((pat[1] & 0x0F) as usize) << 8) | pat[2] as usize;
    if pat_section_len < 4 {
        return None;
    }
    let mut pat_pmt_pid: Option<u16> = None;
    {
        let entries_start = 8;
        // section_length counts bytes after the length field, incl. the
        // 4-byte CRC; the program loop stops before the CRC.
        let entries_end = (3 + pat_section_len - 4).min(pat.len());
        let mut e = entries_start;
        while e + 4 <= entries_end {
            let prog_num = ((pat[e] as u16) << 8) | pat[e + 1] as u16;
            let p = (((pat[e + 2] & 0x1F) as u16) << 8) | pat[e + 3] as u16;
            if prog_num != 0 {
                pat_pmt_pid = Some(p);
                break;
            }
            e += 4;
        }
    }

    let pmt_pid = pat_pmt_pid?;

    // Pass 2: parse PMT for stream entries (table_id 0x02 on pmt_pid).
    let mut streams = Vec::new();
    let pmt = collect_psi_section(data, pmt_pid, 0x02)?;
    if pmt.len() >= 12 {
        let section_len = (((pmt[1] & 0x0F) as usize) << 8) | pmt[2] as usize;
        // section_length counts the bytes after this field, including the
        // trailing 4-byte CRC; `< 4` would underflow `end` below.
        if section_len < 4 {
            return None;
        }
        // Clamp the section end to the reassembled bytes; a malformed
        // section_len must never drive reads past `pmt`.
        let end = (3 + section_len - 4).min(pmt.len());
        // Clamp prog_info_len so it can't push `pos` past `end`: a crafted value
        // larger than the remaining section would skip all ES entries or mis-index.
        let prog_info_len =
            ((((pmt[10] & 0x0F) as usize) << 8) | pmt[11] as usize).min(end.saturating_sub(12));
        let mut pos = 12 + prog_info_len;
        let mut heads = None;
        let mut has_base = false;
        let mut mvc_pids: Vec<u16> = Vec::new();

        while pos + 5 <= end {
            let stream_type = pmt[pos];
            let es_pid = (((pmt[pos + 1] & 0x1F) as u16) << 8) | pmt[pos + 2] as u16;
            let es_info_len = (((pmt[pos + 3] & 0x0F) as usize) << 8) | pmt[pos + 4] as usize;
            match stream_type {
                c::H264 => has_base = true,
                c::H264_MVC => mvc_pids.push(es_pid),
                _ => {}
            }

            // PMTs may also carry ISO/IEC 13818-1 audio stream types that are
            // absent from Blu-ray's STN table. Keep that distinction local to TS.
            let mut head = || {
                heads
                    .get_or_insert_with(|| first_pes_heads(data))
                    .get(&es_pid)
                    .copied()
                    .flatten()
            };
            let codec = match stream_type {
                0x01 => Codec::Mpeg1,
                // MPEG-1/2 audio covers Layers I-III; only the ES says which.
                STREAM_TYPE_MPEG1_AUDIO | STREAM_TYPE_MPEG2_AUDIO
                    if head().and_then(|h| h.1) == Some(AudioSync::Layer(3)) =>
                {
                    Codec::Mp3
                }
                STREAM_TYPE_MPEG1_AUDIO | STREAM_TYPE_MPEG2_AUDIO => Codec::Mp2,
                // PES private data (as other m2ts muxers write it): an MPEG-audio stream_id plus the ES
                // sync names AAC/MP2/MP3 (13818-1 Table 2-22); anything else stays unknown.
                0x06 => match head() {
                    Some((0xC0..=0xDF, Some(AudioSync::Adts))) => Codec::Aac,
                    Some((0xC0..=0xDF, Some(AudioSync::Layer(3)))) => Codec::Mp3,
                    Some((0xC0..=0xDF, Some(AudioSync::Layer(_)))) => Codec::Mp2,
                    _ => Codec::Unknown(stream_type),
                },
                STREAM_TYPE_AAC_ADTS => Codec::Aac,
                0x87 => Codec::Ac3Plus,
                _ => Codec::from_coding_type(stream_type),
            };
            let stream = match codec.kind() {
                CodecKind::Video => {
                    // Default resolution by codec generation (HEVC →
                    // UHD, MPEG-2 → 1080i, else 1080p); refined later
                    // from the actual elementary stream.
                    let resolution = match codec {
                        Codec::Hevc => Resolution::R2160p,
                        Codec::Mpeg2 => Resolution::R1080i,
                        Codec::Mpeg1 => Resolution::Unknown,
                        _ => Resolution::R1080p,
                    };
                    Some(Stream::Video(VideoStream {
                        pid: es_pid,
                        codec,
                        resolution,
                        frame_rate: FrameRate::Unknown,
                        hdr: HdrFormat::Sdr,
                        color_space: ColorSpace::Bt709,
                        // TS is a passthrough container — aspect stays in the ES.
                        display_aspect: None,
                        secondary: false,
                        label: Default::default(),
                        measured_cicp: None,
                    }))
                }
                CodecKind::Audio => Some(Stream::Audio(AudioStream {
                    pid: es_pid,
                    codec,
                    channels: AudioChannels::Surround51,
                    language: "und".into(),
                    sample_rate: SampleRate::S48,
                    // BD-ROM's secondary audio stream types.
                    secondary: matches!(stream_type, c::AC3_PLUS_SECONDARY | c::DTS_HD_SECONDARY),
                    purpose: crate::disc::LabelPurpose::Normal,
                    label: Default::default(),
                })),
                CodecKind::Subtitle => Some(Stream::Subtitle(SubtitleStream {
                    pid: es_pid,
                    codec,
                    language: "und".into(),
                    forced: false,
                    qualifier: crate::disc::LabelQualifier::None,
                    codec_data: None,
                })),
                CodecKind::Unknown => {
                    tracing::warn!(
                        target: "mux",
                        "dropping PMT stream entry with unknown stream_type {:#04x} (PID {:#06x})",
                        stream_type,
                        es_pid,
                    );
                    None
                }
            };

            if let Some(s) = stream {
                streams.push(s);
            }
            pos += 5 + es_info_len;
        }
        // stream_type 0x20 beside an H.264 base is its MVC dependent view.
        if has_base {
            for s in &mut streams {
                if let Stream::Video(v) = s
                    && mvc_pids.contains(&v.pid)
                {
                    v.secondary = true;
                    v.label = MVC_DEPENDENT_LABEL.into();
                }
            }
        }
        // Picture-in-picture video is secondary. Alone it is the only picture, so it stays
        // primary.
        let has_primary = streams.iter().any(
            |s| matches!(s, Stream::Video(v) if !v.secondary && !PIP_VIDEO_PIDS.contains(&v.pid)),
        );
        if has_primary {
            for s in &mut streams {
                if let Stream::Video(v) = s
                    && PIP_VIDEO_PIDS.contains(&v.pid)
                {
                    v.secondary = true;
                }
            }
        }
    }

    if streams.is_empty() {
        None
    } else {
        Some(streams)
    }
}

#[cfg(test)]
#[path = "ts_tests.rs"]
mod tests;
