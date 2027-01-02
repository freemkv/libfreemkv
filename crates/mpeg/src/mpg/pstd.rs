//! The pack scheduler (mpg-output-design v5 §2.4): earliest-deadline-first over a P-STD
//! model the sink keeps, one buffer per stream_id (`0xBD` shared by its sub-streams),
//! per-pack `program_mux_rate`, SCR spacing ≤ 0.7 s, and whole PES packets inside
//! fixed 2048-byte packs.
//!
//! Times are 27 MHz (`…27`); PTS/DTS are 90 kHz ticks. An access unit's decoding time is
//! its DTS, else its PTS (MS-16).

use super::pack::{self, PesFields};
use std::cmp::Reverse;
use std::collections::{BTreeMap, BinaryHeap, VecDeque};
use std::io::{self, Write};

/// 27 MHz ticks per second.
pub(crate) const HZ27: u64 = 27_000_000;
/// A chunk that commences an AU may go when that AU decodes within 0.95 s (design §2.4
/// step 3), under MS-16's "less than or equal to one second" delay bound.
const LEAD27: u64 = HZ27 * 95 / 100;
/// 0.7 s in 90 kHz ticks: a PTS step over it is counted as a content gap.
pub(crate) const MAX_PTS_GAP_TICKS: u64 = 63_000;
/// MS-17: SCR fields in successive packs ≤ 0.7 s apart.
pub(crate) const MAX_SCR_GAP27: u64 = HZ27 * 7 / 10;
/// Widest timestamp gap bridged with padding packs; a wider one is re-based away. Above
/// the longest finite DVD cell still (254 s); a narrower gap is re-based only when the
/// padding budget runs out (under about 183 B of input per second of gap).
const MAX_PAD_GAP27: u64 = 300 * HZ27;
/// Padding allowed beyond `PAD_RATIO` × the input bytes pushed, so amplification stays
/// bounded while sparse low-bitrate stills are still padded.
const PAD_FLOOR_BYTES: u64 = 256 * 1024;
const PAD_RATIO: u64 = 16;
/// Per-track lookahead before the clock may pass `t` (design §2.4 step 1).
const LOOKAHEAD27: u64 = HZ27;
/// Max-interleave cap: a track this far behind the others is treated as sparse.
const INTERLEAVE_CAP27: u64 = 10 * HZ27;
const INTERLEAVE_CAP_BYTES: usize = 256 * 1024 * 1024;
/// Held AUs that prove a jump real.
const FAR_RUN: usize = 64;
/// ES bytes assumed per pack when sizing the rate (2048 less pack and PES headers).
const EST_PAYLOAD: u64 = 1_990;
/// 27 MHz ticks per byte at one `program_mux_rate` unit (50 B/s).
const TICKS_PER_BYTE_UNIT: u128 = (HZ27 / 50) as u128;

/// `ceil(bytes / (units × 50 B/s))` in 27 MHz ticks.
pub(crate) fn dur27(bytes: u64, units: u32) -> u64 {
    let n = u128::from(bytes) * TICKS_PER_BYTE_UNIT;
    n.div_ceil(u128::from(units)) as u64
}

/// How a stream's PES payload starts (the private_stream_1 sub-stream header, MS-29).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Payload {
    /// Video or MPEG audio: the ES alone.
    Plain,
    /// The MPEG-2 audio extension: one AU per PES, whole (design §2.3, MPG4-7).
    WholeAu,
    /// AC-3 / DTS: sub-id, number_of_frame_headers, first_access_unit_pointer.
    Frames { sub_id: u8 },
    /// DVD LPCM: the AC-3 style three bytes, then the 3-byte LPCM header.
    Lpcm {
        sub_id: u8,
        channels: usize,
        rate: u32,
    },
    /// Subpicture: the sub-id only.
    SubId { sub_id: u8 },
}

impl Payload {
    fn header_len(self) -> usize {
        match self {
            Payload::Plain | Payload::WholeAu => 0,
            Payload::Frames { .. } => 4,
            Payload::Lpcm { .. } => 7,
            Payload::SubId { .. } => 1,
        }
    }
}

/// One output stream (a stream_id, or a private_stream_1 sub-stream).
#[derive(Debug, Clone)]
pub(crate) struct StreamSpec {
    pub stream_id: u8,
    pub payload: Payload,
    /// Index into the buffer table.
    pub buffer: usize,
    /// Subpictures: not held to the lookahead (design §2.4 step 1).
    pub sparse: bool,
}

/// One P-STD buffer `Bn` and its bound (MS-7, MS-13).
#[derive(Debug, Clone, Copy)]
pub(crate) struct BufferSpec {
    pub stream_id: u8,
    pub scale_1024: bool,
    pub size: u16,
}

impl BufferSpec {
    pub(crate) fn bytes(self) -> u64 {
        u64::from(self.size) * if self.scale_1024 { 1024 } else { 128 }
    }
}

/// An access unit ready to packetize.
#[derive(Debug, Clone)]
pub(crate) struct Au {
    pub pts: u64,
    /// Coded DTS, present only when it differs from the PTS (MS-19).
    pub dts: Option<u64>,
    /// Offset of the byte whose presence lets a PES carry this AU's PTS: its first
    /// byte, or for video the first picture start code (MS-15, MS-19).
    pub mark: usize,
    pub data: Vec<u8>,
    /// DVD LPCM quantization of `data` (16/20/24); 0 otherwise.
    pub lpcm_bits: u8,
}

// Move an AU's timestamps `d90` ticks back.
#[inline]
fn shift_back(au: &mut Au, d90: u64) {
    au.pts = au.pts.saturating_sub(d90);
    au.dts = au.dts.map(|d| d.saturating_sub(d90));
}

// A queued AU costs at least its record, so empty AUs cannot queue without bound.
fn queue_cost(au: &Au) -> usize {
    au.data.len().max(std::mem::size_of::<QAu>())
}

// The AU's decoding time in 27 MHz ticks.
fn dec27(au: &Au) -> u64 {
    au.dts.unwrap_or(au.pts).saturating_mul(300)
}

struct QAu {
    au: Au,
    id: u64,
    dec27: u64,
    sent: usize,
}

struct Stream {
    spec: StreamSpec,
    queue: VecDeque<QAu>,
    first_pes_done: bool,
    active: bool,
    last_dec27: u64,
    last_pts: Option<u64>,
    lagging_counted: bool,
    /// The partly sent head AU, as its buffer holds it.
    open: Option<Open>,
    /// AUs whose timestamp is far past every stream, held until one in reach follows or the
    /// wait ends.
    far: Vec<Au>,
    /// The last AU over 1 s ahead of its stream, until the stream goes on 1 s past it.
    leap: Option<Leap>,
}

// An AU far ahead of the one before it: damaged if a later one of its stream steps back.
struct Leap {
    id: u64,
    dec27: u64,
    /// `last_dec27` and `last_pts` of the stream before it.
    from27: u64,
    from_pts: Option<u64>,
}

struct Open {
    id: u64,
    dec27: u64,
    bytes: u64,
}

/// What one P-STD buffer holds, kept as AUs enter and leave it (MS-16).
#[derive(Default)]
struct Held {
    /// Bytes in the buffer, without AUs whose decoding time has come.
    fill: u64,
    /// Complete AUs by decoding time: `(dec27, bytes)`.
    complete: BinaryHeap<Reverse<(u64, u64)>>,
    /// AUs completed at or after their decoding time since the last removal.
    due_now: usize,
}

// Take one AU out of the count at `dec27`.
fn undue(due: &mut BTreeMap<u64, (usize, u64)>, dec27: u64) {
    if let Some(d) = due.get_mut(&dec27) {
        d.0 = d.0.saturating_sub(1);
        if d.0 == 0 {
            due.remove(&dec27);
        }
    }
}

/// Anomalies the scheduler resolved rather than refusing the stream (design §2.4).
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) struct PstdCounters {
    /// AUs whose last byte arrived after their decoding time (`pstd_late_aus`).
    pub late_aus: u64,
    /// Consecutive coded PTS more than 0.7 s apart (`pts_gap_over_0_7s`, MPG2-11).
    pub pts_gaps: u64,
    /// Tracks the interleave cap treated as sparse.
    pub interleave_cap: u64,
    /// Padding-only packs written to keep SCR spacing ≤ 0.7 s.
    pub padding_packs: u64,
    /// EOF passes that lifted the lead and whole-frame waits to drain what was stuck.
    pub forced_eof: u64,
    /// Quiet timestamp gaps closed by shifting later timestamps back, not padding.
    pub rebased_gaps: u64,
    /// AUs whose far timestamp a later one of their stream disproved; re-timed.
    pub far_aus: u64,
    /// The same for subtitles and for a track's first units, which have no known place: left out.
    pub far_dropped: u64,
}

/// The pack writer.
pub(crate) struct Mux<W: Write> {
    writer: W,
    streams: Vec<Stream>,
    buffers: Vec<BufferSpec>,
    /// One per buffer.
    held: Vec<Held>,
    /// Queued AUs by decoding time: how many, and their unsent bytes.
    due: BTreeMap<u64, (usize, u64)>,
    /// The pack being built, reused.
    pack: Vec<u8>,
    /// System header + PSM for the first pack (MS-21 §2.7.8); `None` once written.
    first: Option<Vec<u8>>,
    /// Lowest `program_mux_rate` (design §2.4 step 5, R0).
    r0: u32,
    t: Option<u64>,
    last_scr: Option<u64>,
    next_id: u64,
    /// Bytes queued or held, each AU at its `queue_cost`.
    queued_bytes: usize,
    counters: PstdCounters,
    /// Total 27 MHz shift removed from timestamps by re-basing; applied to later AUs.
    shift27: u64,
    pushed_bytes: u64,
    /// EOF with nothing schedulable: the lead and whole-frame waits are lifted (B1).
    forcing: bool,
    #[cfg(test)]
    visits: std::cell::Cell<u64>,
}

// What one PES will carry.
struct PesPlan {
    /// ES bytes (after any sub-stream header).
    len: usize,
    /// The head AU commences in this PES, which then starts at the AU's first unsent byte.
    start: bool,
}

impl<W: Write> Mux<W> {
    pub(crate) fn new(
        writer: W,
        streams: Vec<StreamSpec>,
        buffers: Vec<BufferSpec>,
        first: Vec<u8>,
        r0: u32,
    ) -> Self {
        Self {
            writer,
            streams: streams
                .into_iter()
                .map(|spec| Stream {
                    // Every carried track holds the lookahead from the start, so one that
                    // lags in the source interleave is waited for (design §2.4 step 1); the
                    // extension, which IFO coding mode 3 may only declare, from its first AU.
                    active: !spec.sparse && spec.payload != Payload::WholeAu,
                    spec,
                    queue: VecDeque::new(),
                    first_pes_done: false,
                    last_dec27: 0,
                    last_pts: None,
                    lagging_counted: false,
                    open: None,
                    far: Vec::new(),
                    leap: None,
                })
                .collect(),
            held: buffers.iter().map(|_| Held::default()).collect(),
            buffers,
            due: BTreeMap::new(),
            pack: Vec::with_capacity(pack::PACK_BYTES),
            first: Some(first),
            r0,
            t: None,
            last_scr: None,
            next_id: 0,
            queued_bytes: 0,
            counters: PstdCounters::default(),
            shift27: 0,
            pushed_bytes: 0,
            forcing: false,
            #[cfg(test)]
            visits: Default::default(),
        }
    }

    pub(crate) fn counters(&self) -> PstdCounters {
        self.counters
    }

    #[cfg(any(test, feature = "test-util"))]
    pub(crate) fn into_writer(self) -> W {
        self.writer
    }

    /// Queue one AU of stream `si`, in that stream's decode order.
    pub(crate) fn push(&mut self, si: usize, mut au: Au) {
        shift_back(&mut au, self.shift27 / 300);
        self.pushed_bytes += au.data.len() as u64;
        // Video is not held: the timeline's own step check covers it.
        if self.streams[si].spec.stream_id == pack::VIDEO_ID {
            self.enqueue(si, au);
        } else {
            self.queued_bytes += queue_cost(&au);
            self.streams[si].far.push(au);
        }
        self.settle_far(false);
    }

    // Queue each held AU at most INTERLEAVE_CAP27 past the furthest stream. A track's real times
    // only rise, so one still further ahead of such an AU is damaged. `all`, FAR_RUN or the byte
    // cap ends the wait: the last held time of the stream then counts as reached.
    fn settle_far(&mut self, all: bool) {
        let mut si = 0;
        while si < self.streams.len() {
            let Some(last) = self.streams[si].far.last().map(dec27) else {
                si += 1;
                continue;
            };
            let ended = all
                || self.streams[si].far.len() >= FAR_RUN
                || self.queued_bytes > INTERLEAVE_CAP_BYTES;
            let lead = self.streams.iter().map(|s| s.last_dec27).max().unwrap_or(0);
            let reached = if ended { lead.max(last) } else { lead };
            let limit = reached.saturating_add(INTERLEAVE_CAP27);
            let far = &mut self.streams[si].far;
            let Some(at) = far.iter().rposition(|a| dec27(a) <= limit) else {
                si += 1;
                continue;
            };
            let settled: Vec<Au> = far.drain(..=at).collect();
            let mut damaged = Vec::new();
            for au in settled {
                self.queued_bytes -= queue_cost(&au);
                let dec = dec27(&au);
                if dec > limit {
                    damaged.push(au);
                    continue;
                }
                let mut before = self.take_leapt(si, dec);
                before.append(&mut damaged);
                self.place_damaged(si, before, dec);
                self.enqueue(si, au);
            }
            // The furthest stream may have moved: look at every stream again.
            si = 0;
        }
    }

    // The AUs of stream `si` from its leap on, out of the queue, when one at `dec` is over 1 s
    // behind the leap: its time was damaged. An AU with bytes sent stays.
    fn take_leapt(&mut self, si: usize, dec: u64) -> Vec<Au> {
        let s = &mut self.streams[si];
        let Some(leap) = (s.leap).take_if(|l| dec.saturating_add(HZ27) < l.dec27) else {
            return Vec::new();
        };
        let kept = (s.queue.iter())
            .rposition(|q| q.id < leap.id || q.sent > 0)
            .map_or(0, |i| i + 1);
        let taken: Vec<QAu> = s.queue.drain(kept..).collect();
        // Once the first is sent, the stream did reach that time.
        if taken.first().is_some_and(|q| q.id == leap.id) {
            s.last_dec27 = leap.from27;
            s.last_pts = leap.from_pts;
            // The step was no gap of the content.
            let gap = u64::from(leap.from_pts.is_some());
            self.counters.pts_gaps = self.counters.pts_gaps.saturating_sub(gap);
        }
        for q in &taken {
            self.queued_bytes -= queue_cost(&q.au);
            if let Some(d) = self.due.get_mut(&q.dec27) {
                d.1 = d.1.saturating_sub(q.au.data.len() as u64);
            }
            undue(&mut self.due, q.dec27);
        }
        taken.into_iter().map(|q| q.au).collect()
    }

    // AUs with damaged times ahead of a good one at `dec`. A steady track's go evenly between the
    // good ones around them. A subtitle, or a unit with none before it, has no known place.
    fn place_damaged(&mut self, si: usize, damaged: Vec<Au>, dec: u64) {
        let n = damaged.len() as u64;
        let s = &self.streams[si];
        if s.spec.sparse || s.last_pts.is_none() {
            self.counters.far_dropped += n;
            return;
        }
        let from = s.last_dec27.min(dec);
        self.counters.far_aus += n;
        for (i, mut au) in (1u64..).zip(damaged) {
            au.pts = (from + (dec - from) / (n + 1) * i) / 300;
            au.dts = None;
            self.enqueue(si, au);
        }
    }

    fn enqueue(&mut self, si: usize, au: Au) {
        let dec27 = dec27(&au);
        // A stream with no AU yet is measured against the furthest one.
        let after = match self.streams[si].last_pts {
            Some(_) => self.streams[si].last_dec27,
            None => self.streams.iter().map(|s| s.last_dec27).max().unwrap_or(0),
        };
        let s = &mut self.streams[si];
        if (s.leap.as_ref()).is_some_and(|l| dec27 >= l.dec27.saturating_add(HZ27)) {
            s.leap = None;
        }
        if s.leap.is_none() && !s.spec.sparse && after > 0 && dec27 > after.saturating_add(HZ27) {
            s.leap = Some(Leap {
                id: self.next_id,
                dec27,
                from27: s.last_dec27,
                from_pts: s.last_pts,
            });
        }
        // MS-18 / MPG2-11: a gap over 0.7 s is the content's own (a still or slideshow); count it.
        if !s.spec.sparse
            && let Some(prev) = s.last_pts
            && au.pts.abs_diff(prev) > MAX_PTS_GAP_TICKS
        {
            self.counters.pts_gaps += 1;
        }
        s.last_pts = Some(au.pts);
        s.active = true;
        s.last_dec27 = s.last_dec27.max(dec27);
        self.queued_bytes += queue_cost(&au);
        let id = self.next_id;
        self.next_id += 1;
        let d = self.due.entry(dec27).or_default();
        d.0 += 1;
        d.1 += au.data.len() as u64;
        s.queue.push_back(QAu {
            au,
            id,
            dec27,
            sent: 0,
        });
    }

    // Design §2.4 step 1: every active non-sparse track has data decoding at or past
    // `t + 1 s`, or the interleave cap lets the clock pass a lagging one.
    fn ready(&mut self, t: u64, eof: bool) -> bool {
        if eof || self.queued_bytes > INTERLEAVE_CAP_BYTES {
            return true;
        }
        let lead = self.streams.iter().map(|s| s.last_dec27).max().unwrap_or(0);
        let mut ok = true;
        for s in &mut self.streams {
            if !s.active || s.spec.sparse || s.last_dec27 >= t + LOOKAHEAD27 {
                continue;
            }
            if s.last_dec27 + INTERLEAVE_CAP27 < lead {
                if !s.lagging_counted {
                    s.lagging_counted = true;
                    self.counters.interleave_cap += 1;
                }
                continue;
            }
            ok = false;
        }
        ok
    }

    // Test-only count of records walked; a no-op in a release build.
    fn visit(&self, _n: usize) {
        #[cfg(test)]
        self.visits.set(self.visits.get() + _n as u64);
    }

    // Bytes that may still enter buffer `b`, as of the last `remove_decoded` (MS-16).
    fn room(&self, b: usize) -> u64 {
        self.visit(1);
        // MS-16: "0 ≤ Fn(t) ≤ BSn"; an AU leaves Bn at its decoding time.
        self.buffers[b].bytes().saturating_sub(self.held[b].fill)
    }

    // Remove every complete AU whose decoding time has come by `t`.
    fn remove_decoded(&mut self, t: u64) {
        let mut visited = 0;
        for h in &mut self.held {
            visited += 1;
            h.due_now = 0;
            while let Some(&Reverse((dec, bytes))) = h.complete.peek()
                && dec <= t
            {
                visited += 1;
                h.complete.pop();
                h.fill = h.fill.saturating_sub(bytes);
            }
        }
        self.visit(visited);
    }

    // Plan one PES of stream `si` in `avail` pack bytes at `t` (design §2.3 "PES packing").
    fn plan_pes(&self, si: usize, avail: usize, t: u64) -> Option<PesPlan> {
        let s = &self.streams[si];
        let head = s.queue.front()?;
        let hdr = s.spec.payload.header_len();
        let pstd = if s.first_pes_done { 0 } else { 3 };
        let buffer_bytes = self.buffers[s.spec.buffer].bytes();
        let mut room = self.room(s.spec.buffer);
        let unit = |q: &QAu| lpcm_unit(s.spec.payload, q.au.lpcm_bits);
        // Design §2.4 (MPG3-7): an AU larger than its buffer can never pass the overflow
        // test, so it takes the late path rather than deadlocking.
        if head.au.data.len() as u64 + hdr as u64 > buffer_bytes {
            room = u64::MAX;
        }
        // An AU its per-PES sub-headers push past the buffer: nothing in it can complete, so
        // nothing will ever leave. It takes the late path too.
        let held = &self.held[s.spec.buffer];
        if head.sent > 0
            && room < pack::PACK_BYTES as u64
            && held.complete.is_empty()
            && held.due_now == 0
        {
            room = u64::MAX;
        }
        let room = usize::try_from(room.saturating_sub(hdr as u64)).unwrap_or(usize::MAX);
        // Audio AUs go whole into one PES when a pack can hold them: PS readers time a
        // frame by the PES its first byte is in, some only once it completes there (the
        // extension additionally by MPG4-7).
        let whole = match s.spec.payload {
            Payload::WholeAu | Payload::Frames { .. } => true,
            Payload::Plain => (0xC0..=0xDF).contains(&s.spec.stream_id),
            _ => false,
        };
        // No PES passes its head AU, so none states more than the bytes queued.
        let room = room.min(head.au.data.len() - head.sent);
        if head.sent <= head.au.mark {
            let dist = head.au.mark - head.sent;
            let ts = if head.au.dts.is_some() { 10 } else { 5 };
            // An AU starts at most `LEAD27` ahead of its decode time, unless the end of the title
            // forces it out.
            let lead_ok = self.forcing || head.dec27.saturating_sub(t) <= LEAD27;
            let fresh = pack::PACK_BYTES - pack::PACK_HEADER_BYTES - (9 + pstd + ts + hdr);
            if lead_ok && dist >= fresh {
                // No PES reaches the commencement byte (MS-15), so the bytes before it
                // go first without a PTS; the PES holding it carries the PTS.
                let cap = avail.checked_sub(9 + pstd + hdr)?;
                let len = cap.min(dist).min(room);
                return (len > 0).then_some(PesPlan { len, start: false });
            }
            if let Some(cap) = avail.checked_sub(9 + pstd + ts + hdr)
                && lead_ok
                && dist < cap
            {
                // `room` ends at this AU's last byte, so at most one AU commences per PES.
                let mut len = cap.min(room);
                if whole && head.sent == 0 {
                    // Wait for a fresh pack when one could hold the whole AU; a larger AU
                    // (BD AC-3 at 640 kbit/s) spans PES.
                    if head.au.data.len() <= cap && head.au.data.len() <= room {
                        len = head.au.data.len();
                    } else if head.au.data.len() <= fresh && !self.forcing {
                        len = 0;
                    }
                }
                len = round_down(len, unit(head).max(1));
                if len > dist {
                    return Some(PesPlan { len, start: true });
                }
            }
        }
        // A tail with no commencement (for the extension, only an AU too big for one pack).
        if head.sent > 0 {
            let cap = avail.checked_sub(9 + pstd + hdr)?;
            let mut len = cap.min(room);
            // D1: bytes before the commencement byte go without a PTS; the PES holding
            // the mark carries the PTS (MS-15).
            if head.sent <= head.au.mark {
                len = len.min(head.au.mark - head.sent);
            }
            len = round_down(len, unit(head).max(1));
            if len > 0 {
                return Some(PesPlan { len, start: false });
            }
        }
        None
    }

    // Append one PES of stream `si` from `plan` to the pack `out`; update queue and buffer model.
    // Each AU it completes goes to `done_aus` as `(decoding time, offset in the pack of its last
    // byte, oversize, offset of the PES)`.
    fn emit_pes(
        &mut self,
        si: usize,
        plan: PesPlan,
        t: u64,
        out: &mut Vec<u8>,
        done_aus: &mut Vec<(u64, usize, bool, usize)>,
    ) {
        let b = self.streams[si].spec.buffer;
        let buffer_bytes = self.buffers[b].bytes();
        let at = out.len();
        let s = &self.streams[si];
        let mut fields = PesFields::default();
        if plan.start
            && let Some(q) = s.queue.front()
        {
            // MS-15/MS-19: the PTS names the AU commencing here; DTS only where it differs.
            fields.pts = Some(q.au.pts);
            fields.dts = q.au.dts;
        }
        if !s.first_pes_done {
            // MS-21 §2.7.7: P-STD fields in the first PES of each stream (and sub-stream).
            let b = self.buffers[s.spec.buffer];
            fields.pstd = Some((b.scale_1024, b.size));
        }
        let head_sent = s.queue.front().map_or(0, |q| q.sent);
        fields.data_alignment =
            matches!(s.spec.payload, Payload::Plain | Payload::WholeAu) && head_sent == 0;
        let hdr_len = s.spec.payload.header_len();
        out.extend_from_slice(&pack::pes_header(
            s.spec.stream_id,
            &fields,
            hdr_len + plan.len,
        ));
        // The private_stream_1 sub-stream header (MS-14 "user definable"; MS-29 FFmpeg).
        let frames = u8::from(plan.start);
        let pointer = u16::from(plan.start);
        match s.spec.payload {
            Payload::Plain | Payload::WholeAu => {}
            Payload::Frames { sub_id } => {
                out.push(sub_id);
                out.push(frames);
                out.extend_from_slice(&pointer.to_be_bytes());
            }
            Payload::Lpcm {
                sub_id,
                channels,
                rate,
            } => {
                let bits = s.queue.front().map_or(16, |q| q.au.lpcm_bits);
                let lpcm = packetizer::codec::lpcm::dvd_header(channels, rate, bits)
                    .unwrap_or([0x0C, 0, 0x80]);
                out.push(sub_id);
                out.push(frames);
                // The pointer counts the 3 LPCM header bytes too (MS-29: `avio_wb16(ctx->pb, 4)`).
                let pointer = if plan.start { 4u16 } else { 0 };
                out.extend_from_slice(&pointer.to_be_bytes());
                out.extend_from_slice(&lpcm);
            }
            Payload::SubId { sub_id } => out.push(sub_id),
        }
        // Consume `plan.len` ES bytes, attributing them (and the sub-stream header) to AUs.
        let mut left = plan.len;
        let mut hdr_bytes = hdr_len as u64;
        while left > 0 {
            self.visit(1);
            let s = &mut self.streams[si];
            let Some(q) = s.queue.front_mut() else { break };
            let take = left.min(q.au.data.len() - q.sent);
            out.extend_from_slice(&q.au.data[q.sent..q.sent + take]);
            q.sent += take;
            left -= take;
            let (id, dec27, done) = (q.id, q.dec27, q.sent == q.au.data.len());
            let bytes = take as u64 + std::mem::take(&mut hdr_bytes);
            // The AU's bytes in the buffer, sub-headers included.
            let mut e = s.open.take().filter(|o| o.id == id).unwrap_or(Open {
                id,
                dec27,
                bytes: 0,
            });
            e.bytes += bytes;
            if let Some(d) = self.due.get_mut(&dec27) {
                d.1 = d.1.saturating_sub(take as u64);
            }
            let held = &mut self.held[b];
            held.fill += bytes;
            if !done {
                s.open = Some(e);
                continue;
            }
            undue(&mut self.due, dec27);
            // The buffer's decoding time: a re-base may have moved it apart from the queue's.
            if e.dec27 <= t {
                held.fill = held.fill.saturating_sub(e.bytes);
                held.due_now += 1;
            } else {
                held.complete.push(Reverse((e.dec27, e.bytes)));
            }
            // Design §2.4 (MPG3-7): the AU plan_pes let past a buffer it cannot fit.
            let oversize = e.bytes > buffer_bytes;
            done_aus.push((dec27, out.len() - 1, oversize, at));
            self.queued_bytes -= queue_cost(&q.au);
            s.queue.pop_front();
        }
        self.streams[si].first_pes_done = true;
    }

    // Design §2.4 step 5: the lowest rate, rounded up to 50 B/s units, that delivers every
    // queued AU by its decoding time; `RATE_BOUND` when one is already due.
    fn rate(&self, t: u64) -> u32 {
        let mut units = u128::from(self.r0);
        let mut bytes = 0u64;
        for (&dec, &(_, b)) in self.due.range(..=t + LOOKAHEAD27) {
            self.visit(1);
            bytes += b;
            if dec <= t {
                return pack::RATE_BOUND;
            }
            let packs = bytes.div_ceil(EST_PAYLOAD) + 1;
            let need = (u128::from(packs) * pack::PACK_BYTES as u128 * TICKS_PER_BYTE_UNIT)
                .div_ceil(u128::from(dec - t));
            units = units.max(need);
        }
        units.min(u128::from(pack::RATE_BOUND)) as u32
    }

    // Build and write the pack at SCR `t`; `false` when it carried nothing (and was not
    // the first, which must carry the system header and map, MS-21 §2.7.8).
    fn write_pack(&mut self, t: u64, padding_only: bool) -> io::Result<bool> {
        self.remove_decoded(t);
        // Sized once something is to go: planning changes nothing the rate is read from.
        let mut rate = padding_only.then_some(self.r0);
        let mut out = std::mem::take(&mut self.pack);
        out.clear();
        // The pack header, filled in once the rate is known.
        out.resize(pack::PACK_HEADER_BYTES, 0);
        let prefix = self.first.take();
        out.extend_from_slice(prefix.as_deref().unwrap_or_default());
        let mut avail = pack::PACK_BYTES - out.len();
        let mut any = false;
        let mut last_pes = None;
        // AUs completed in this pack: (decoding time, offset in the pack, oversize, PES start).
        let mut done_aus: Vec<(u64, usize, bool, usize)> = Vec::new();
        while !padding_only && avail >= 10 {
            let mut best: Option<(u64, usize, PesPlan)> = None;
            for si in 0..self.streams.len() {
                let Some(dec) = self.streams[si].queue.front().map(|q| q.dec27) else {
                    continue;
                };
                if best.as_ref().is_some_and(|(d, _, _)| *d <= dec) {
                    continue;
                }
                if let Some(p) = self.plan_pes(si, avail, t) {
                    best = Some((dec, si, p));
                }
            }
            let Some((_, si, plan)) = best else { break };
            rate.get_or_insert_with(|| self.rate(t));
            let at = out.len();
            self.emit_pes(si, plan, t, &mut out, &mut done_aus);
            avail -= out.len() - at;
            last_pes = Some(at);
            any = true;
        }
        if !any && prefix.is_none() && !padding_only {
            self.pack = out;
            return Ok(false);
        }
        let rate = rate.unwrap_or_else(|| self.rate(t));
        // Design §2.3 pack fill: a padding PES for ≥ 7 bytes; 1-6 bytes become PES-header
        // stuffing on the last PES (MS-13 "No more than 32"), keeping the pack header
        // unstuffed like a DVD VOB pack; pack stuffing (MS-3 ≤ 7) only with no PES at all.
        let mut stuffed = None;
        let stuffing = match (avail, last_pes) {
            (0, _) => 0,
            (a, _) if a >= pack::MIN_PADDING_PES => {
                out.extend_from_slice(&pack::padding_pes(a));
                0
            }
            (a, Some(at)) => {
                pack::stuff_pes_header(&mut out, at, a);
                stuffed = Some((at, a));
                0
            }
            (a, None) => a,
        };
        // MS-16: complete "at the decoding time"; later is counted, not refused. A byte's
        // arrival follows MS-4 eq. 2-21 from this pack's SCR and rate.
        for (dec27, off, oversize, pes_at) in done_aus {
            let shift = stuffed
                .filter(|(at, _)| *at == pes_at)
                .map_or(0, |(_, n)| n);
            let pos = off + stuffing + shift;
            let arrival = t
                + ((pos - pack::SCR_BASE_LAST_BYTE) as u128 * TICKS_PER_BYTE_UNIT
                    / u128::from(rate)) as u64;
            if arrival > dec27 || oversize {
                self.counters.late_aus += 1;
            }
        }
        out.splice(
            ..pack::PACK_HEADER_BYTES,
            pack::pack_header(t, rate, stuffing),
        );
        debug_assert_eq!(out.len(), pack::PACK_BYTES);
        let written = self.writer.write_all(&out);
        self.pack = out;
        written?;
        self.last_scr = Some(t);
        // MS-4: every byte of this pack enters before any byte of the next; the next
        // pack's 8 bytes before its SCR byte arrive at no less than R0.
        self.t = Some(t + dur27(pack::PACK_BYTES as u64, rate) + dur27(8, self.r0));
        Ok(true)
    }

    // When stream `si`'s head can next go, if blocked only by time or buffer room.
    fn wake_time(&self, si: usize, t: u64) -> Option<u64> {
        let s = &self.streams[si];
        let head = s.queue.front()?;
        self.visit(1);
        let removal = self.held[s.spec.buffer]
            .complete
            .peek()
            .map(|Reverse((d, _))| *d)
            .filter(|&d| d > t);
        // Not yet within the 0.95 s lead: wait for it; else (a tail, or an AU waiting for
        // room) only a removal can unblock it.
        let lead = (head.sent <= head.au.mark).then(|| head.dec27.saturating_sub(LEAD27));
        let w = match lead {
            Some(l) if l > t => Some(l),
            _ => removal,
        };
        w.map(|w| w.max(t + 1))
    }

    /// Write every pack the lookahead allows; at `eof`, everything.
    pub(crate) fn pump(&mut self, eof: bool) -> io::Result<()> {
        if eof {
            self.settle_far(true);
        }
        loop {
            let pending = self.streams.iter().any(|s| !s.queue.is_empty());
            if !pending && self.first.is_none() {
                return Ok(());
            }
            let t = match self.t {
                Some(t) => t,
                None => {
                    // Design §2.4 step 8: initial SCR = the lowest decoding time − 1 s.
                    let lo = self
                        .streams
                        .iter()
                        .filter_map(|s| s.queue.front())
                        .map(|q| q.dec27)
                        .min();
                    lo.unwrap_or(0).saturating_sub(HZ27)
                }
            };
            if !self.ready(t, eof) {
                self.t = Some(t);
                return Ok(());
            }
            if self.write_pack(t, false)? {
                continue;
            }
            // Nothing eligible: advance to the next removal or eligibility time, keeping
            // SCR spacing ≤ 0.7 s with padding packs (MS-17).
            let next = (0..self.streams.len())
                .filter_map(|si| self.wake_time(si, t))
                .min();
            let Some(next) = next else {
                if !eof {
                    return Ok(());
                }
                // At EOF nothing is left behind. Lift the waits and drop empty AUs once;
                // what still cannot go is an error, never a silent Ok.
                if self.forcing {
                    let left: usize = self.streams.iter().map(|s| s.queue.len()).sum();
                    tracing::error!(
                        target: "mpeg",
                        access_units = left,
                        "mpg: access units could not be packetized"
                    );
                    return Err(crate::Error::Unpacketized.into());
                }
                self.forcing = true;
                self.counters.forced_eof += 1;
                let left: usize = self.streams.iter().map(|s| s.queue.len()).sum();
                tracing::warn!(
                    target: "mpeg",
                    access_units = left,
                    "mpg: end of input with access units no pack could take; the 0.95 s lead \
                     and whole-frame waits are lifted to write them"
                );
                for s in &mut self.streams {
                    while s.queue.front().is_some_and(|q| q.au.data.is_empty()) {
                        if let Some(q) = s.queue.pop_front() {
                            self.queued_bytes -= queue_cost(&q.au);
                            undue(&mut self.due, q.dec27);
                        }
                    }
                }
                continue;
            };
            match self.last_scr {
                // A wake within the lead may be a written AU's removal, which no re-base
                // moves: pad it (one pack), so the loop always progresses.
                Some(last)
                    if next.saturating_sub(last) > MAX_PAD_GAP27
                        || (next.saturating_sub(last) > LEAD27
                            && self.pad_over_budget(next, last)) =>
                {
                    self.rebase(last, next);
                }
                Some(last) if next > last.saturating_add(MAX_SCR_GAP27) => {
                    let at = last.saturating_add(MAX_SCR_GAP27).max(t);
                    self.counters.padding_packs += 1;
                    self.write_pack(at, true)?;
                }
                _ => self.t = Some(next),
            }
        }
    }

    // Padding stays within a floor plus `PAD_RATIO` × the input, and at most one pack per
    // wait inside the 0.95 s lead.
    fn pad_over_budget(&self, next: u64, last: u64) -> bool {
        let packs = next.saturating_sub(last) / MAX_SCR_GAP27;
        (self.counters.padding_packs + packs) * pack::PACK_BYTES as u64
            > PAD_FLOOR_BYTES + PAD_RATIO * self.pushed_bytes
    }

    // Every stream is quiet until `next`: shift queued timestamps back so it lands within
    // one SCR step of `last` (rounded up). Written AUs keep their decoding times, except
    // those a forced EOF drain wrote past the lead: only moving them lets the loop progress.
    fn rebase(&mut self, last: u64, next: u64) {
        let d90 = next.saturating_sub(last + MAX_SCR_GAP27).div_ceil(300);
        let d27 = d90 * 300;
        if d27 == 0 {
            self.t = Some(next);
            return;
        }
        self.counters.rebased_gaps += 1;
        self.shift27 += d27;
        for s in &mut self.streams {
            s.last_dec27 = s.last_dec27.saturating_sub(d27);
            s.last_pts = s.last_pts.map(|p| p.saturating_sub(d90));
            for au in &mut s.far {
                shift_back(au, d90);
            }
            if let Some(l) = &mut s.leap {
                l.dec27 = l.dec27.saturating_sub(d27);
                l.from27 = l.from27.saturating_sub(d27);
                l.from_pts = l.from_pts.map(|p| p.saturating_sub(d90));
            }
            for q in &mut s.queue {
                q.dec27 = q.dec27.saturating_sub(d27);
                shift_back(&mut q.au, d90);
            }
        }
        let moved = |d: u64| {
            if d > last + LEAD27 {
                d.saturating_sub(d27)
            } else {
                d
            }
        };
        for o in self.streams.iter_mut().filter_map(|s| s.open.as_mut()) {
            o.dec27 = moved(o.dec27);
        }
        for h in &mut self.held {
            h.complete = std::mem::take(&mut h.complete)
                .into_iter()
                .map(|Reverse((d, b))| Reverse((moved(d), b)))
                .collect();
        }
        let mut due = BTreeMap::new();
        for (d, (n, b)) in std::mem::take(&mut self.due) {
            let e: &mut (usize, u64) = due.entry(d.saturating_sub(d27)).or_default();
            e.0 += n;
            e.1 += b;
        }
        self.due = due;
        self.t = Some(next - d27);
    }

    /// Drain everything and write `MPEG_program_end_code`.
    pub(crate) fn finish(&mut self) -> io::Result<()> {
        self.pump(true)?;
        self.writer.write_all(&pack::PROGRAM_END)?;
        self.writer.flush()
    }
}

/// ES bytes of one DVD LPCM packing unit at `bits`; 1 for every other payload.
fn lpcm_unit(payload: Payload, bits: u8) -> usize {
    match payload {
        Payload::Lpcm { channels, .. } => packetizer::codec::lpcm::dvd_unit_bytes(channels, bits),
        _ => 1,
    }
}

fn round_down(n: usize, unit: usize) -> usize {
    n - n % unit
}

#[cfg(test)]
#[path = "pstd_tests.rs"]
mod tests;
