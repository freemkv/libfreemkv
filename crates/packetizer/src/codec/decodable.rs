//! Which pictures of a one-picture-per-PES video stream (H.264, HEVC, VC-1) a decoder can
//! reconstruct from the pictures this output holds. MPEG-2 decides per GOP in its own parser.
//!
//! Pictures are decided in decode order against the anchors the output holds: none at the
//! stream start, at a join (the decode clock or PTS moves at a random-access picture), at a
//! broken link, or after a gap (from the keyframe the `ResyncGate` resumes on; until then
//! the gate drops and counts). A picture that needs a missing anchor is dropped and its
//! discontinuity flag carries to the next emitted frame. Dropped pictures keep their display
//! slots, so every kept frame keeps its PTS.

use super::reorder::{PicOrder, SparsePtsReorder};
use super::startcode::NalIterator;
use super::{AccessUnit, MAX_REASSERT_BYTES, Packet, pts_or_last, pts_to_ns, push_length_prefixed};
use std::collections::VecDeque;

/// What a picture needs from the pictures before it in decode order.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Need {
    /// Not a picture, or one decodable from its own random-access picture: kept.
    Nothing,
    /// The frame's keyframe. `closed`: its leading pictures need no earlier picture;
    /// `broken`: the anchor before it is not the one its leading pictures were coded against.
    Rap { closed: bool, broken: bool },
    /// Intra picture that is not a random-access point: kept, and an anchor.
    Intra,
    /// Predicted anchor: needs the last anchor, then is one.
    Anchor,
    /// Leading picture: needs the anchor before its random-access picture unless that is closed.
    Leading,
    /// Leading when displayed before its random-access picture, else trailing.
    ByPts,
    /// Trailing non-anchor picture: needs one anchor.
    Trailing,
    /// The second field of the pair the last picture opened: kept exactly when that field was,
    /// and no anchor of its own.
    SecondField,
}

// Most leading pictures assumed where only PTS tells a join (no DTS): no stream bounds how
// many pictures display before a random-access picture and decode after it.
const MAX_LEADING: i64 = 16;

// Frame period assumed before one is measured (24 fps).
const FALLBACK_PERIOD_NS: i64 = 1_000_000_000 / 24;

// PTS steps below this are not a frame period (none is under 1/120 s).
const MIN_PERIOD_NS: i64 = 5_000_000;

// Most parameter sets carried from dropped pictures: more than H.264 has ids for (256 PPS, 32
// SPS).
const MAX_CARRIED_SETS: usize = 320;

// Steps before a segment's own period may lengthen the one in force.
const MIN_SEG_STEPS: u8 = 3;

/// Pictures left out because the output lacks one they are predicted from. After a gap they
/// are damage; at a stream start or a join they are normal.
#[derive(Default)]
pub(crate) struct DropCount {
    kept: u64,
    dropped: u64,
    /// The part of `dropped` that a gap caused.
    lost: u64,
}

impl DropCount {
    pub(crate) fn record(&mut self, kept: bool, after_gap: bool) {
        if kept {
            self.kept += 1;
        } else {
            self.dropped += 1;
            self.lost += u64::from(after_gap);
        }
    }

    /// Pictures a gap cost: all of them when none was ever kept. So it can fall when the first
    /// picture is kept.
    pub(crate) fn lost(&self) -> u64 {
        if self.kept == 0 {
            self.dropped
        } else {
            self.lost
        }
    }

    /// Report once, at end of stream.
    pub(crate) fn report(&self, codec: &'static str) {
        let (kept, dropped, lost) = (self.kept, self.dropped, self.lost());
        if lost > 0 {
            tracing::warn!(target: "packetizer", codec, kept, dropped, lost, "video pictures left out: the pictures they are predicted from are missing");
        } else if dropped > 0 {
            tracing::debug!(target: "packetizer", codec, kept, dropped, "leading pictures left out at a stream start or join");
        }
    }
}

/// Per-stream decodability state; see the module docs.
#[derive(Default)]
pub(crate) struct Decodable {
    /// Anchors the output holds, saturating at 2.
    held: u8,
    /// Whether the current random-access picture is closed.
    rap_closed: bool,
    /// PTS (unwrapped ns) of the current random-access picture.
    rap_pts: Option<i64>,
    /// A discontinuity was seen; the held anchors reset at the next keyframe.
    gap: bool,
    /// The current random-access picture is the one resumed on after a gap.
    after_gap: bool,
    /// Whether the last picture (or first field) was kept.
    last_kept: bool,
    /// Pictures kept and left out, reported at end of stream.
    drops: DropCount,
    /// A dropped picture's discontinuity flag, carried to the next emitted frame.
    carry_discontinuity: bool,
    /// Highest PTS seen (unwrapped ns): the display frontier a random-access picture continues.
    high: Option<i64>,
    /// Last PTS seen (unwrapped ns), for the frame period.
    last: Option<i64>,
    /// Frame period (ns) of the last finished random-access segment.
    period: Option<i64>,
    /// Smallest step inside the current random-access segment (ns), and how many steps it holds.
    seg_period: Option<i64>,
    seg_steps: u8,
    /// Decode time (unwrapped ns: DTS, else PTS) of the last picture.
    last_decode: Option<i64>,
    /// Accumulated 33-bit wrap offset (ns).
    wrap: i64,
    /// Pictures since the last one observed: they had no PTS.
    unobserved: i64,
    /// Whether a random-access picture always displays after every earlier picture (HEVC
    /// IRAP, VC-1 entry point), so any backward step at one is a join.
    strict: bool,
    /// Whether a NAL with this first byte is a parameter set. `None`: the frames hold no
    /// length-prefixed NALs, and nothing is carried.
    is_param_set: Option<fn(u8) -> bool>,
    /// In-band parameter sets of dropped pictures, oldest first, for the next kept frame: the
    /// parser counts them as known to the decoder.
    carried: Vec<Vec<u8>>,
}

// The parameter sets at the front of a length-prefixed access unit.
fn leading_sets(mut data: &[u8], is_param_set: fn(u8) -> bool) -> impl Iterator<Item = &[u8]> {
    std::iter::from_fn(move || {
        let (len, rest) = data.split_first_chunk::<4>()?;
        let (nal, rest) = rest.split_at_checked(u32::from_be_bytes(*len) as usize)?;
        data = rest;
        Some(nal)
    })
    .take_while(move |nal| nal.first().is_some_and(|&b| is_param_set(b)))
}

// 2^33 90 kHz ticks in ns: the PTS wrap.
pub(super) const WRAP_NS: i64 = crate::timeline::PTS_WRAP_NS;

impl Decodable {
    pub(crate) fn new(strict: bool) -> Self {
        Self {
            strict,
            ..Self::default()
        }
    }

    fn unwrap(&self, pts: i64) -> i64 {
        let u = pts.saturating_add(self.wrap);
        match self.high {
            Some(h) if h.saturating_sub(u) > WRAP_NS / 2 => u.saturating_add(WRAP_NS),
            Some(h) if u.saturating_sub(h) > WRAP_NS / 2 => u.saturating_sub(WRAP_NS),
            _ => u,
        }
    }

    // The frame period in force. A shorter step counts at once; a longer period only once the
    // current segment has a few steps, so a slower clip after a faster one is measured afresh.
    fn frame_period(&self) -> Option<i64> {
        match (self.seg_period, self.period) {
            (Some(s), Some(p)) if self.seg_steps < MIN_SEG_STEPS => Some(s.min(p)),
            (Some(s), _) => Some(s),
            (None, p) => p,
        }
    }

    /// Whether a random-access picture at `pts` / `dts` (ns) starts a join. With a DTS (it
    /// has leading pictures only then), the decode clock moved by other than ~one frame from
    /// the last picture; else its PTS does not continue the display frontier within a run of
    /// leading pictures, or (strict) steps back.
    pub(crate) fn joined(&self, pts: Option<i64>, dts: Option<i64>) -> bool {
        if let (Some(d), Some(last)) = (dts, self.last_decode) {
            let p = self.frame_period().unwrap_or(FALLBACK_PERIOD_NS);
            // A 2:3 pulldown frame decodes 1.5 periods after the one before it, an I field
            // half a period after the P field it pairs with.
            let step = self.unwrap(d).saturating_sub(last);
            // Pictures without a PTS were not observed: each adds up to a pulldown frame.
            let most = (p * 7 / 4).saturating_add((p * 3 / 2).saturating_mul(self.unobserved));
            return step < p * 3 / 8 || step > most;
        }
        let (Some(pts), Some(high)) = (pts, self.high) else {
            return false;
        };
        // A forward move is judged only once a frame period is measured.
        let window = |p: i64| (MAX_LEADING + 1) * p + p / 2;
        let step = self.unwrap(pts).saturating_sub(high);
        let forward = self.frame_period().is_some_and(|p| step > window(p));
        let back = if self.strict {
            step < 0
        } else {
            step < -window(self.frame_period().unwrap_or(FALLBACK_PERIOD_NS))
        };
        forward || back
    }

    // Whether a random-access picture is half a frame after the last picture: the I field of a
    // P/I pair, whose step is no frame period.
    fn is_field_step(&self, pts: Option<i64>, dts: Option<i64>) -> bool {
        let (Some(t), Some(last), Some(p)) = (dts.or(pts), self.last_decode, self.frame_period())
        else {
            return false;
        };
        let step = self.unwrap(t).saturating_sub(last);
        (p * 3 / 8..=p * 5 / 8).contains(&step)
    }

    // Move the frontier, decode clock and measured period to `pts` / `dts`; a join re-bases
    // the frontier.
    fn observe(&mut self, pts: i64, dts: Option<i64>, joined: bool) {
        let u = self.unwrap(pts);
        self.wrap = u.saturating_sub(pts);
        let decode = dts.map_or(u, |d| self.unwrap(d));
        if !joined {
            // The decode clock steps one frame at a time; PTS steps depend on the reordering.
            let steps = [
                self.last.map(|l| u.saturating_sub(l).saturating_abs()),
                self.last_decode
                    .map(|l| decode.saturating_sub(l).saturating_abs()),
            ];
            let step = steps.into_iter().flatten().filter(|&d| d >= MIN_PERIOD_NS);
            if let Some(d) = step.min() {
                self.seg_period = Some(self.seg_period.map_or(d, |p| p.min(d)));
                self.seg_steps = self.seg_steps.saturating_add(1);
            }
        }
        self.unobserved = 0;
        self.last = Some(u);
        self.last_decode = Some(decode);
        self.high = Some(match self.high {
            Some(h) if !joined => h.max(u),
            _ => u,
        });
    }

    /// Decide `frame` (decode order); `None` drops it. `pts` / `dts` are its PES timestamps,
    /// as carried.
    pub(crate) fn admit(
        &mut self,
        mut frame: AccessUnit,
        need: Need,
        pts: Option<i64>,
        dts: Option<i64>,
    ) -> Option<AccessUnit> {
        let rap = matches!(need, Need::Rap { .. });
        let joined = rap && self.joined(pts, dts);
        let field_step = rap && !joined && self.is_field_step(pts, dts);
        // Steps are measured frame to frame: the second field of a pair is half a frame after
        // its first.
        if let Some(p) = pts
            && need != Need::SecondField
            && !field_step
        {
            self.observe(p, dts, joined);
        } else if pts.is_none() && !matches!(need, Need::Nothing | Need::SecondField) {
            self.unobserved = self.unobserved.saturating_add(1);
        }
        if rap && (joined || self.seg_steps >= MIN_SEG_STEPS) {
            self.period = self.frame_period();
            self.seg_period = None;
            self.seg_steps = 0;
        }
        // A flag on the keyframe itself is also how a clip join looks: not counted as loss.
        let before = self.gap;
        self.gap |= frame.discontinuity;
        // The second field of an I/I pair is the same resume point.
        if frame.keyframe && need != Need::SecondField {
            self.after_gap = before;
            if std::mem::take(&mut self.gap) {
                self.held = 0;
            }
        }
        let ok = match need {
            Need::Nothing => true,
            Need::Rap { closed, broken } => {
                if joined || broken {
                    self.held = 0;
                }
                self.rap_closed = closed;
                self.rap_pts = pts.map(|p| self.unwrap(p));
                true
            }
            Need::Intra => true,
            Need::Anchor | Need::Trailing => self.held >= 1,
            Need::Leading => self.held >= self.leading_need(),
            Need::ByPts => {
                let leading =
                    matches!((pts, self.rap_pts), (Some(p), Some(r)) if self.unwrap(p) < r);
                self.held >= if leading { self.leading_need() } else { 1 }
            }
            Need::SecondField => self.last_kept,
        };
        if ok && matches!(need, Need::Rap { .. } | Need::Intra | Need::Anchor) {
            self.held = (self.held + 1).min(2);
        }
        if !matches!(need, Need::Nothing | Need::SecondField) {
            self.last_kept = ok;
        }
        let after_gap = self.gap || self.after_gap;
        if need != Need::Nothing {
            self.drops.record(ok, after_gap);
        }
        if ok {
            frame.discontinuity |= std::mem::take(&mut self.carry_discontinuity);
            if !self.carried.is_empty()
                && let Some(is_param_set) = self.is_param_set
            {
                self.release_sets(&mut frame.data, is_param_set);
            }
            Some(frame)
        } else {
            self.carry_discontinuity |= frame.discontinuity;
            self.carry_sets(&frame.data);
            None
        }
    }

    // Keep the parameter sets of a dropped frame, each body once and where it came last, so the
    // newest stays the active one. Over the cap the oldest go.
    fn carry_sets(&mut self, data: &[u8]) {
        let Some(is_param_set) = self.is_param_set else {
            return;
        };
        for set in leading_sets(data, is_param_set) {
            if set.len() > MAX_REASSERT_BYTES {
                tracing::debug!(target: "packetizer", bytes = set.len(), "an oversized parameter set is left out with its picture");
                continue;
            }
            self.carried.retain(|s| s != set);
            self.carried.push(set.to_vec());
            while self.carried.len() > MAX_CARRIED_SETS
                || self.carried.iter().map(Vec::len).sum::<usize>() > MAX_REASSERT_BYTES
            {
                self.carried.remove(0);
            }
        }
    }

    // Put the carried parameter sets in front of a kept frame, but those it holds itself.
    fn release_sets(&mut self, data: &mut Vec<u8>, is_param_set: fn(u8) -> bool) {
        let mut lead = Vec::new();
        for set in std::mem::take(&mut self.carried) {
            if leading_sets(data, is_param_set).all(|own| own != set) {
                push_length_prefixed(&mut lead, &set);
            }
        }
        data.splice(0..0, lead);
    }

    fn leading_need(&self) -> u8 {
        if self.rap_closed { 1 } else { 2 }
    }
}

/// The way out of a one-picture-per-PES parser: display-order PTS where the source has too few,
/// then only the frames that decode from what this output holds.
pub(crate) struct PictureOut {
    /// Display-order PTS reconstruction, enabled only on the program-stream
    /// (HD-DVD EVO) path where the source stamps a PTS once per GOP. `None` on
    /// the BD/UHD transport path, which carries a per-frame PTS.
    reorder: Option<SparsePtsReorder>,
    decodable: Decodable,
    /// What each frame held by `reorder` needs, in decode order.
    needs: VecDeque<Need>,
    /// PTS (ns) of the last frame: a PES without a timestamp repeats it.
    last_pts_ns: Option<i64>,
    /// A gap was seen and no frame has carried its flag yet.
    gap: bool,
}

impl PictureOut {
    /// Without reordering; `strict` as in [`Decodable`].
    pub(crate) fn new(strict: bool) -> Self {
        Self {
            reorder: None,
            decodable: Decodable::new(strict),
            needs: VecDeque::new(),
            last_pts_ns: None,
            gap: false,
        }
    }

    /// For a source whose PTS are reconstructed in display order.
    pub(crate) fn reordering() -> Self {
        Self {
            reorder: Some(SparsePtsReorder::new()),
            // Reconstructed PTS are approximate: only a step past the leading window is a join.
            ..Self::new(false)
        }
    }

    /// For frames of length-prefixed NALs: the parameter sets of a dropped picture go to the next
    /// kept one. `is_param_set` tells one by its first byte.
    pub(crate) fn carrying_sets(mut self, is_param_set: fn(u8) -> bool) -> Self {
        self.decodable.is_param_set = Some(is_param_set);
        self
    }

    pub(crate) fn reorders(&self) -> bool {
        self.reorder.is_some()
    }

    /// See [`Decodable::joined`].
    pub(crate) fn joined(&self, pts: Option<i64>, dts: Option<i64>) -> bool {
        self.decodable.joined(pts, dts)
    }

    /// A gap was seen and no frame has carried its flag yet.
    pub(crate) fn gap(&self) -> bool {
        self.gap
    }

    /// Take in the gap flag of `pes` and give its presentation and decode time (ns); `None` when it
    /// is empty.
    ///
    /// A frame carries its presentation time whatever the output: MKV block timecodes are that, and
    /// a DTS there would show B-frames in decode order (visible judder) and break PTS-based
    /// seeking. The DTS stands in only where the PTS is absent.
    pub(crate) fn begin(&mut self, pes: &Packet) -> Option<(Option<i64>, Option<i64>)> {
        self.gap |= pes.discontinuity;
        (!pes.data.is_empty()).then(|| {
            let pts = pes.pts.or(pes.dts).map(pts_to_ns);
            (pts, pes.pts.and(pes.dts).map(pts_to_ns))
        })
    }

    /// Give a finished frame its PTS and the pending gap flag, route it through the PTS reorderer
    /// when enabled, then keep it only if it decodes from what this output holds.
    pub(crate) fn finish(
        &mut self,
        explicit: Option<i64>,
        dts: Option<i64>,
        order: Option<PicOrder>,
        mut frame: AccessUnit,
        need: Need,
    ) -> Vec<AccessUnit> {
        frame.discontinuity = std::mem::take(&mut self.gap);
        match self.reorder.as_mut() {
            // The reorderer assigns its own times.
            Some(r) => {
                self.needs.push_back(need);
                let out = r.push_ordered(explicit, order, frame);
                self.decide(out)
            }
            None => {
                // A missing time must not read as 0.
                frame.pts_ns = pts_or_last(explicit, &mut self.last_pts_ns);
                let kept = self.decodable.admit(frame, need, explicit, dts);
                kept.into_iter().collect()
            }
        }
    }

    // Decide frames the reorderer released (decode order, display PTS assigned).
    fn decide(&mut self, frames: Vec<AccessUnit>) -> Vec<AccessUnit> {
        frames
            .into_iter()
            .filter_map(|f| {
                let need = self.needs.pop_front().unwrap_or(Need::Nothing);
                let pts = Some(f.pts_ns);
                self.decodable.admit(f, need, pts, None)
            })
            .collect()
    }

    /// Drain the frames still held at end of stream and report the pictures left out.
    pub(crate) fn flush(&mut self, codec: &'static str) -> Vec<AccessUnit> {
        let out = match self.reorder.as_mut() {
            Some(r) => {
                let out = r.flush();
                self.decide(out)
            }
            None => Vec::new(),
        };
        self.decodable.drops.report(codec);
        out
    }

    /// A PES that gave no frame. One of `data` without any NAL held a picture that is now
    /// unreadable: lost, and a gap for the pictures after it.
    #[cold]
    pub(crate) fn left_out(&mut self, codec: &'static str, data: &[u8]) {
        if NalIterator::new(data).next().is_some() {
            return;
        }
        let (kept, bytes) = (self.decodable.drops.kept, data.len());
        tracing::debug!(target: "packetizer", codec, kept, bytes, "a video packet without a start code: its picture is lost");
        self.decodable.drops.record(false, true);
        self.gap = true;
    }

    /// Pictures a gap cost.
    pub(crate) fn lost(&self) -> u64 {
        self.decodable.drops.lost()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn extreme_timestamps_do_not_overflow() {
        let mut d = Decodable::new(false);
        d.observe(i64::MAX - 10, None, false);
        d.observe(0, None, false);
        d.observe(i64::MAX - 10, None, false);
    }

    #[test]
    fn a_picture_without_a_pts_does_not_make_the_next_gop_a_join() {
        const F: i64 = 40_000_000;
        let mut d = Decodable::new(false);
        let mut admit = |need: Need, pts: Option<i64>, dts: Option<i64>| {
            let frame = AccessUnit {
                keyframe: matches!(need, Need::Rap { .. }),
                ..AccessUnit::default()
            };
            d.admit(frame, need, pts, dts)
        };
        let rap = |closed| Need::Rap {
            closed,
            broken: false,
        };
        admit(rap(true), Some(F), Some(0));
        for k in 1..=3 {
            admit(Need::Anchor, Some((k + 1) * F), Some(k * F));
        }
        admit(Need::Anchor, None, None);
        admit(rap(false), Some(8 * F), Some(5 * F));
        assert!(admit(Need::Leading, Some(6 * F), None).is_some());
    }
}
