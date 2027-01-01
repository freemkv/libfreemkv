//! One accumulation buffer for parsers that assemble access units across PES
//! packets.
//!
//! The buffer owns the bytes and the marks together, so a unit's timestamp and source offset
//! always come from the PES that carried its first byte, never taken from two different
//! packets.

use super::PesPacket;
use super::pts_to_ns;
use crate::pes::SourcePos;

// What a PES contributes to the bytes it carried, returned as a unit so a caller cannot mix
// fields from different packets. The time is in nanoseconds, already converted.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub(crate) struct PesFacts {
    /// Presentation time in NANOSECONDS, already derived (see `of`). Stored
    /// derived rather than raw so there is one derivation and no caller can
    /// pick a different one.
    pub pts_ns: Option<i64>,
    /// Byte offset of this PES's first ES byte within the title's feed — what
    /// identifies the clip a frame came from. `None` when the demuxer was fed
    /// without a base offset.
    pub source: Option<SourcePos>,
    /// Packets for this stream were lost before this PES.
    pub discontinuity: bool,
}

impl PesFacts {
    // The facts a PES packet carries, read straight off it. A parser that buffers through
    // `PesBuf` takes a unit's facts from here, so they never mix two packets. Parsers that
    // read `PesPacket` themselves (all video, some PTS anchors) keep their own derivation.
    pub(crate) fn of(pes: &PesPacket) -> Self {
        Self {
            pts_ns: pes.pts.or(pes.dts).map(pts_to_ns),
            source: pes.source,
            discontinuity: pes.discontinuity,
        }
    }

    // Same facts with the presentation time replaced by one the parser resolved
    // itself, for a packet with no timestamp continuing an earlier base.
    // Attribution is unchanged: still this packet's bytes and source offset.
    pub(crate) fn with_pts_ns(self, pts_ns: i64) -> Self {
        Self {
            pts_ns: Some(pts_ns),
            ..self
        }
    }

    // This unit's presentation time in nanoseconds — the ONE derivation. PTS and DTS differ for
    // reordering (B-frame) streams, so video derives display order itself.
    pub(crate) fn presentation_ns(&self) -> Option<i64> {
        self.pts_ns
    }
}

// Test-only count of the marks visited or copied, pinning the work bounds of its users.
#[cfg(test)]
thread_local! {
    pub(crate) static MARK_WORK: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Internal hard cap on buffered bytes — defense-in-depth, mirroring
/// reorder.rs's `MAX_GOP_BYTES`/`MAX_GOP_FRAMES`. Even a caller that never
/// drains (a misbehaving or crafted-input codec) cannot grow this buffer
/// without bound: a push past the cap first drops the OLDEST bytes, so attribution
/// of the surviving bytes stays correct. Real
/// callers cap their own access units far below this (DTS at 64 KiB), so this only ever
/// fires on pathological input. Bounding the bytes also bounds the mark count, since
/// every mark is anchored to at least one byte.
pub(super) const MAX_BUFFERED_BYTES: usize = 16 * 1024 * 1024;

/// Bytes accumulated across PES packets, each byte attributable to the packet
/// that carried it.
pub(crate) struct PesBuf {
    buf: Vec<u8>,
    /// Read cursor: `buf[..head]` is consumed. `drain` advances it instead of moving the
    /// rest of the buffer per access unit; the dead prefix is compacted away in bulk.
    head: usize,
    /// Bytes drained so far: the absolute offset of the front.
    base: u64,
    /// `(absolute offset of this PES's first byte, its facts)`, ascending. The first covers
    /// the front of the buffer.
    marks: std::collections::VecDeque<(u64, PesFacts)>,
    /// The marks that carry a timestamp: `(absolute offset, ns)`.
    timed: std::collections::VecDeque<(u64, i64)>,
}

/// Consumed bytes `PesBuf` lets build up before one compacting move, once they are also
/// at least half the buffer: each live byte then moves O(1) times, not once per AU.
const COMPACT_AFTER: usize = 64 * 1024;

/// Capacity kept when the buffer empties or compacts: one oversized packet must not pin its
/// memory for the rest of the stream.
const KEEP_CAPACITY: usize = 1024 * 1024;

impl PesBuf {
    pub(crate) fn with_capacity(n: usize) -> Self {
        Self {
            buf: Vec::with_capacity(n),
            head: 0,
            base: 0,
            marks: std::collections::VecDeque::new(),
            timed: std::collections::VecDeque::new(),
        }
    }

    /// Append a PES's payload, recording where its bytes begin. A PES with no payload records
    /// nothing, so a zero-length mark can never shadow the packet that actually carried the
    /// byte at a given offset. Returns the oldest bytes discarded to stay under the cap.
    pub(crate) fn push(&mut self, pes: &PesPacket) -> usize {
        if pes.data.is_empty() {
            return 0;
        }
        self.append(&pes.data, PesFacts::of(pes))
    }

    /// Append a payload under facts the caller resolved — for a parser that
    /// carries a timestamp forward across a packet that omitted one. Same
    /// attribution rule; only the timestamp differs from what the packet said.
    pub(crate) fn push_with(&mut self, data: &[u8], facts: PesFacts) -> usize {
        if data.is_empty() {
            return 0;
        }
        self.append(data, facts)
    }

    // Append `data` under `facts`, first dropping the oldest bytes that would pass the cap, so
    // live bytes never pass it. Returns how many were dropped.
    fn append(&mut self, data: &[u8], facts: PesFacts) -> usize {
        let over = (self.len() + data.len()).saturating_sub(MAX_BUFFERED_BYTES);
        let old = over.min(self.len());
        self.drain(old);
        if over > 0 && self.is_empty() {
            self.marks.clear();
            self.timed.clear();
        }
        self.add_mark(facts);
        self.buf.extend_from_slice(&data[over - old..]);
        over
    }

    fn add_mark(&mut self, facts: PesFacts) {
        let at = self.base + self.len() as u64;
        self.marks.push_back((at, facts));
        if let Some(ns) = facts.presentation_ns() {
            self.timed.push_back((at, ns));
        }
    }

    // Offset from the front (0 if it began before it) and facts of the PES covering `off`.
    pub(crate) fn mark_at(&self, off: usize) -> Option<(usize, PesFacts)> {
        #[cfg(test)]
        MARK_WORK.with(|c| c.set(c.get() + 1));
        let abs = self.base + off as u64;
        let i = self.marks.partition_point(|m| m.0 <= abs).checked_sub(1)?;
        let (at, facts) = self.marks[i];
        Some((at.saturating_sub(self.base) as usize, facts))
    }

    // The last timestamp of a PES beginning at or before `off`.
    pub(crate) fn last_pts_at(&self, off: usize) -> Option<i64> {
        #[cfg(test)]
        MARK_WORK.with(|c| c.set(c.get() + 1));
        let abs = self.base + off as u64;
        let i = self.timed.partition_point(|m| m.0 <= abs).checked_sub(1)?;
        Some(self.timed[i].1)
    }

    // The first timestamp of a PES beginning after `off`, and where that PES begins.
    pub(crate) fn next_pts_after(&self, off: usize) -> Option<(usize, i64)> {
        #[cfg(test)]
        MARK_WORK.with(|c| c.set(c.get() + 1));
        let abs = self.base + off as u64;
        let &(at, ns) = self.timed.get(self.timed.partition_point(|m| m.0 <= abs))?;
        Some(((at - self.base) as usize, ns))
    }

    // The facts of the PES that carried the byte at `off`: the last mark at or
    // before it. Defaults when the buffer holds bytes that predate any mark
    // (a parser that seeded it directly).
    pub(crate) fn facts_at(&self, off: usize) -> PesFacts {
        self.mark_at(off).map(|m| m.1).unwrap_or_default()
    }

    /// The facts of the PES that carried the byte at the FRONT of the buffer —
    /// the first byte of the access unit a parser is about to emit, which is
    /// the whole point of this type.
    pub(crate) fn front(&self) -> PesFacts {
        self.facts_at(0)
    }

    pub(crate) fn as_slice(&self) -> &[u8] {
        &self.buf[self.head..]
    }

    pub(crate) fn len(&self) -> usize {
        self.buf.len() - self.head
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.len() == 0
    }

    // Consume `n` bytes from the front. The mark covering the new byte at offset 0 is
    // retained even though its packet started earlier.
    pub(crate) fn drain(&mut self, n: usize) {
        let n = n.min(self.len());
        if n == 0 {
            return;
        }
        self.head += n;
        if self.head == self.buf.len() {
            self.buf.clear();
            self.buf.shrink_to(KEEP_CAPACITY);
            self.head = 0;
        } else if self.head >= COMPACT_AFTER && self.head * 2 >= self.buf.len() {
            self.buf.drain(..self.head);
            self.buf.shrink_to(KEEP_CAPACITY);
            self.head = 0;
        }
        self.base += n as u64;
        // Keep the mark covering the new front, though its packet started earlier.
        while self.marks.get(1).is_some_and(|m| m.0 <= self.base) {
            #[cfg(test)]
            MARK_WORK.with(|c| c.set(c.get() + 1));
            self.marks.pop_front();
        }
        let first = self.marks.front().map_or(self.base, |m| m.0);
        while self.timed.front().is_some_and(|m| m.0 < first) {
            self.timed.pop_front();
        }
    }

    // Seed the buffer directly with bytes carrying no packet attribution, for
    // tests driving a parser's scanner without a demuxer. Facts for these bytes
    // default to absent, which is what an unattributed byte honestly is.
    #[cfg(test)]
    pub(crate) fn seed(&mut self, data: &[u8]) {
        self.buf.clear();
        self.head = 0;
        self.base = 0;
        self.marks.clear();
        self.timed.clear();
        self.buf.extend_from_slice(data);
    }

    /// Append unattributed bytes, keeping existing content and marks.
    #[cfg(test)]
    pub(crate) fn append_unattributed(&mut self, data: &[u8]) {
        self.buf.extend_from_slice(data);
    }

    /// How many packet marks are held — a test hook for the bound on marks.
    #[cfg(test)]
    pub(crate) fn mark_count(&self) -> usize {
        self.marks.len()
    }

    /// Record a mark at the current end without appending bytes — a test hook
    /// for exercising mark bookkeeping directly.
    #[cfg(test)]
    pub(crate) fn mark_here(&mut self, facts: PesFacts) {
        self.add_mark(facts);
    }

    pub(crate) fn clear(&mut self) {
        self.buf.clear();
        self.buf.shrink_to(KEEP_CAPACITY);
        self.head = 0;
        self.base = 0;
        self.marks.clear();
        self.timed.clear();
    }
}

#[cfg(test)]
#[path = "pesbuf_tests.rs"]
mod tests;
