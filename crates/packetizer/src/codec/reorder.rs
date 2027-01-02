//! Display-order PTS reconstruction for sparse-PTS program-stream video.
//!
//! MPEG program streams (DVD VOB, HD-DVD EVO) timestamp video at GOP granularity, so
//! H.264/HEVC/VC-1 non-anchor frames collapse to the same block timestamp and a decoder reports
//! non-monotonic DTS.
//!
//! [`SparsePtsReorder`](crate::mux::codec::reorder::SparsePtsReorder)
//! reconstructs a display-order PTS per frame from picture type (I/P/B) and
//! sparse anchor PTS, applied only to program-stream sources.

use super::AccessUnit;
use super::coding::CodingType;

// Fallback per-frame duration (ns) when anchor spacing can't calibrate one: 24000/1001 fps
// film, the dominant HD-DVD cadence.
const FALLBACK_FRAME_DUR_NS: i64 = 1_001_000_000 / 24;

// Force-complete the current GOP at this many buffered pictures even without a keyframe, so a
// stream that never signals one can't buffer unbounded RAM.
const MAX_GOP_FRAMES: usize = 600;

// Byte cap on the buffered GOP, complementing MAX_GOP_FRAMES, so few-but-huge access units
// can't over-allocate either.
const MAX_GOP_BYTES: usize = 64 * 1024 * 1024;

// A frame lasts 8..=125 ms (120 to 8 fps); anything else is a clock jump or a lost stretch.
const FRAME_DUR_NS: std::ops::RangeInclusive<i64> = 8_000_000..=125_000_000;

/// A picture's coded order count (H.264 `pic_order_cnt_lsb`, POC type 0).
#[derive(Clone, Copy)]
pub(crate) struct PicOrder {
    pub lsb: u32,
    /// Width of `lsb` in bits (4..=16).
    pub bits: u32,
    /// Whether the picture is a reference (`nal_ref_idc` != 0).
    pub reference: bool,
}

/// One buffered coded picture awaiting its GOP's completion.
struct Pending {
    /// Explicit PES PTS (ns) for this AU, or `None` when the source omitted it.
    explicit: Option<i64>,
    /// Coded picture type; `P` (anchor) when the parser could not determine it,
    /// so an unknown frame is never mis-placed as a bi-predicted B.
    ctype: CodingType,
    order: Option<PicOrder>,
    frame: AccessUnit,
}

/// A completed GOP, buffered until the NEXT GOP's anchor is known so a per-frame
/// duration can be calibrated from the two anchors before its frames are emitted.
struct Gop {
    pend: Vec<Pending>,
    /// Display index (0-based) of each `pend` entry, in `pend` (decode) order.
    dispidx: Vec<i64>,
    /// Display-frame count (== `pend.len()`).
    count: i64,
    /// The anchor: `(explicit_pts, dispidx)` of the first buffered frame that
    /// carried an explicit PTS, used to lock the display origin. `None` when the
    /// GOP carried no PTS at all (origin then continues from the running base).
    anchor: Option<(i64, i64)>,
}

/// Reconstructs display-order PTS for a sparse-PTS video elementary stream.
pub(crate) struct SparsePtsReorder {
    /// Frames of the GOP currently accumulating, in decode order.
    cur: Vec<Pending>,
    /// Total `data` bytes buffered in `cur` — the byte-cap counter, reset each
    /// time `cur` is drained into a completed GOP.
    cur_bytes: usize,
    /// The previously-completed GOP, held one step so its duration can be
    /// calibrated from the next GOP's anchor before it is emitted. Before the first
    /// timestamp, it is the whole run of untimed GOPs.
    held: Option<Gop>,
    /// Per-frame display duration (ns), measured from the anchors of each pair of GOPs; 0 until
    /// known.
    dur_ns: i64,
    /// A longer duration measured once, waiting for the next pair to repeat it.
    longer: Option<i64>,
    /// Display time (ns) at which the next emitted GOP should begin, when its own
    /// anchor is absent. Advanced by each emitted GOP.
    next_start_ns: i64,
    /// A GOP has been emitted.
    placed: bool,
}

impl SparsePtsReorder {
    pub(crate) fn new() -> Self {
        Self {
            cur: Vec::new(),
            cur_bytes: 0,
            held: None,
            dur_ns: 0,
            longer: None,
            next_start_ns: 0,
            placed: false,
        }
    }

    // Test-only: `push_ordered` without an order count.
    #[cfg(test)]
    pub(crate) fn push(&mut self, explicit: Option<i64>, frame: AccessUnit) -> Vec<AccessUnit> {
        self.push_ordered(explicit, None, frame)
    }

    /// Feed one parsed frame with its explicit PES PTS (or `None`) and, where the bitstream
    /// codes one, its order count. Returns any frames whose display PTS is now finalized
    /// (emitted in decode order).
    pub(crate) fn push_ordered(
        &mut self,
        explicit: Option<i64>,
        order: Option<PicOrder>,
        mut frame: AccessUnit,
    ) -> Vec<AccessUnit> {
        let ctype = frame
            .coding
            .map(|c| c.coding_type())
            .unwrap_or(CodingType::P);
        // A keyframe opens a new GOP: whatever is in `cur` is a complete GOP, so
        // complete it. Also force-complete a run with no keyframe, bounded by
        // frame count AND bytes, so few-but-huge access units can't buffer unbounded.
        let mut out = Vec::new();
        let over_cap = self.cur.len() >= MAX_GOP_FRAMES || self.cur_bytes >= MAX_GOP_BYTES;
        if (frame.keyframe || over_cap) && !self.cur.is_empty() {
            out = self.complete_current_gop();
        }
        // The cap counts what is held: a frame may keep the capacity of the PES it came from.
        if frame.data.capacity() > 2 * frame.data.len() + 4096 {
            frame.data.shrink_to_fit();
        }
        self.cur_bytes += frame.data.capacity();
        self.cur.push(Pending {
            explicit,
            ctype,
            order,
            frame,
        });
        out
    }

    /// Flush all buffered frames at end of stream.
    pub(crate) fn flush(&mut self) -> Vec<AccessUnit> {
        let mut out = self.complete_current_gop();
        if let Some(gop) = self.held.take() {
            out.extend(self.emit_gop(gop));
        }
        out
    }

    /// Move `cur` into a completed [`Gop`]; if a GOP was already held, calibrate
    /// the duration from the two anchors and emit the held one.
    fn complete_current_gop(&mut self) -> Vec<AccessUnit> {
        if self.cur.is_empty() {
            return Vec::new();
        }
        let pend = std::mem::take(&mut self.cur);
        self.cur_bytes = 0;
        let dispidx =
            order_indices(&pend).unwrap_or_else(|| display_indices(pend.iter().map(|p| p.ctype)));
        let count = pend.len() as i64;
        let anchor = pend
            .iter()
            .zip(&dispidx)
            .find_map(|(p, &d)| p.explicit.map(|pts| (pts, d)));
        let mut gop = Gop {
            pend,
            dispidx,
            count,
            anchor,
        };

        let mut out = Vec::new();
        match self.held.take() {
            Some(mut held) => {
                // No clock yet on either side: wait as one run, so the first timestamp places
                // all of it.
                let bytes = |g: &Gop| {
                    g.pend
                        .iter()
                        .map(|p| p.frame.data.capacity())
                        .sum::<usize>()
                };
                if !self.placed
                    && held.anchor.is_none()
                    && gop.anchor.is_none()
                    && held.pend.len() + gop.pend.len() <= MAX_GOP_FRAMES
                    && bytes(&held) + bytes(&gop) <= MAX_GOP_BYTES
                {
                    let before = held.count;
                    held.dispidx.extend(gop.dispidx.iter().map(|d| d + before));
                    held.pend.append(&mut gop.pend);
                    held.count += gop.count;
                    self.held = Some(held);
                    return out;
                }
                // Calibrate a per-frame duration from the two anchors' spacing over
                // their display-slot distance. Approximate, but each GOP re-locks
                // its own origin, so this only sets intra-GOP spacing.
                if let (Some((p_held, d_held)), Some((p_next, d_next))) = (held.anchor, gop.anchor)
                {
                    // Slots between the anchors: the held GOP's frames after its
                    // anchor plus the next anchor's own display offset.
                    let span = p_next - p_held;
                    let slots = held.count - d_held + d_next;
                    // Pulldown rounds a GOP's span to whole fields: over 5% of fewer than 5 pictures.
                    if slots > 0 && (self.dur_ns == 0 || slots >= 5) {
                        self.adopt_duration(span / slots);
                    }
                }
                // Nothing placed yet and no timestamp here: count back from the next GOP's.
                if !self.placed
                    && held.anchor.is_none()
                    && let Some((p, d)) = gop.anchor
                {
                    let dur = if self.dur_ns > 0 {
                        self.dur_ns
                    } else {
                        FALLBACK_FRAME_DUR_NS
                    };
                    self.next_start_ns = p - (d + held.count) * dur;
                }
                out = self.emit_gop(held);
                self.held = Some(gop);
            }
            None => self.held = Some(gop),
        }
        out
    }

    // Take a plausible frame duration that differs by over 5% from the one in use: rounding
    // must not move the timeline from GOP to GOP.
    fn adopt_duration(&mut self, measured: i64) {
        let differs = |from: i64| (measured - from).abs() > from / 20;
        if !FRAME_DUR_NS.contains(&measured) || (self.dur_ns != 0 && !differs(self.dur_ns)) {
            self.longer = None;
            return;
        }
        // Lost pictures lengthen a measurement: a longer one must be seen twice.
        if self.dur_ns != 0 && measured > self.dur_ns && self.longer.is_none_or(differs) {
            self.longer = Some(measured);
            return;
        }
        self.longer = None;
        self.dur_ns = measured;
    }

    /// Assign each frame in `gop` its display PTS and return them in decode order.
    fn emit_gop(&mut self, gop: Gop) -> Vec<AccessUnit> {
        // No second GOP to measure against: use the timestamps inside this one.
        if self.dur_ns == 0 {
            let stamped = || {
                let slots = gop.pend.iter().zip(&gop.dispidx);
                slots.filter_map(|(p, &d)| Some((d, p.explicit?)))
            };
            if let (Some((d0, t0)), Some((d1, t1))) = (stamped().min(), stamped().max())
                && d1 > d0
            {
                self.adopt_duration((t1 - t0) / (d1 - d0));
            }
        }
        let dur = if self.dur_ns > 0 {
            self.dur_ns
        } else {
            FALLBACK_FRAME_DUR_NS
        };
        // Lock the display origin: prefer the GOP's own anchor PTS (back out its
        // display offset); otherwise continue from the running base.
        let origin = match gop.anchor {
            Some((pts, didx)) => pts - didx * dur,
            None => self.next_start_ns,
        };
        let Gop {
            pend,
            dispidx,
            count,
            ..
        } = gop;
        let mut out = Vec::with_capacity(pend.len());
        for (mut p, didx) in pend.into_iter().zip(dispidx) {
            p.frame.pts_ns = origin + didx * dur;
            // Carry the calibrated per-frame duration so the muxer emits a
            // BlockDuration and the back-patched Segment Duration covers the
            // final frame (the source gives no duration on this path).
            p.frame.duration_ns = Some(dur as u64);
            out.push(p.frame);
        }
        // Next GOP with no anchor continues after this one's last display slot.
        self.next_start_ns = origin + count * dur;
        self.placed = true;
        out
    }
}

// Display index of each picture by its order count (H.264 §8.2.1.1). `None` when a picture
// has none or two agree: the caller then uses the picture types.
fn order_indices(pend: &[Pending]) -> Option<Vec<i64>> {
    let mut prev: Option<i64> = None;
    // I and P pictures display in decode order; when the counts say otherwise (damage, a
    // mid-GOP reset) the picture types are the safer guide.
    let mut anchor: Option<i64> = None;
    let mut poc = Vec::with_capacity(pend.len());
    for p in pend {
        let o = p.order?;
        let max = 1i64 << o.bits;
        let lsb = i64::from(o.lsb);
        let v = prev.map_or(lsb, |r| {
            let d = (lsb - r).rem_euclid(max);
            r + if d > max / 2 { d - max } else { d }
        });
        if o.reference || prev.is_none() {
            prev = Some(v);
        }
        if p.ctype != CodingType::B {
            if anchor.is_some_and(|a| v <= a) {
                return None;
            }
            anchor = Some(v);
        }
        poc.push(v);
    }
    let mut order: Vec<usize> = (0..poc.len()).collect();
    order.sort_by_key(|&i| poc[i]);
    if order.windows(2).any(|w| poc[w[0]] == poc[w[1]]) {
        return None;
    }
    let mut disp = vec![0i64; poc.len()];
    for (slot, &i) in order.iter().enumerate() {
        disp[i] = slot as i64;
    }
    Some(disp)
}

// Display index (decode order in and out) via the classic single-anchor-delay reorder: exact
// where no B is a reference (VC-1). HEVC always uses it, H.264 when `order_indices` gives none.
fn display_indices(types: impl Iterator<Item = CodingType>) -> Vec<i64> {
    let types: Vec<CodingType> = types.collect();
    let mut disp = vec![0i64; types.len()];
    let mut held: Option<usize> = None;
    let mut cursor = 0i64;
    for (i, &c) in types.iter().enumerate() {
        match c {
            CodingType::I | CodingType::P => {
                if let Some(h) = held {
                    disp[h] = cursor;
                    cursor += 1;
                }
                held = Some(i);
            }
            CodingType::B => {
                disp[i] = cursor;
                cursor += 1;
            }
        }
    }
    if let Some(h) = held {
        disp[h] = cursor;
    }
    disp
}

#[cfg(test)]
#[path = "reorder_tests.rs"]
mod tests;
