//! MPEG-2 Video elementary stream parser.
//!
//! Reassembles coded pictures (access units) from the demuxed PES stream and
//! extracts sequence headers for MKV codecPrivate. One PES is NOT one frame:
//! on a DVD a coded picture can span many ~2 KB Program-Stream PES packets
//! with only the first carrying a PTS, so this parser buffers ES bytes across
//! PES packets and emits exactly one access unit per coded picture (never one per
//! PES, which would write truncated fragments).

use super::coding::{CodingType, Mpeg2Coding, PictureInfo};
use super::decodable::{DropCount, WRAP_NS};
use super::startcode::{find_code, find_start_code};
use super::{AccessUnit, CodecParser, pts_to_ns};
use crate::Packet;

/// Sequence header start code suffix.
const SEQ_HEADER_CODE: u8 = 0xB3;

/// Sequence / picture extension start code suffix.
const SEQ_EXT_CODE: u8 = 0xB5;

/// Group-of-pictures header start code suffix.
const GOP_CODE: u8 = 0xB8;

/// Picture start code suffix.
const PICTURE_CODE: u8 = 0x00;

/// Slice start codes are 0x01..=0xAF (ISO/IEC 13818-2 Table 6-1); 0x00 is a picture.
const LAST_SLICE_CODE: u8 = 0xAF;

// Most bytes of a sequence header with its extensions and user data kept for CodecPrivate.
const MAX_SEQ_HEADER_BYTES: usize = 64 * 1024;

/// Picture coding type: I-frame.
const PICTURE_TYPE_I: u8 = 1;

/// Cap on frames buffered in one GOP. A DVD GOP is ~15 frames; a run past the cap is
/// flushed at its next anchor, or at twice the cap without one.
const MAX_PENDING_FRAMES: usize = 600;

// Most frames a GOP can miss by its temporal_references. Above it one of them is damaged.
const MAX_MISSING_FRAMES: u64 = 32;

// Byte cap on one buffered GOP; mirrors the AC-3/DTS/PGS byte caps.
const MAX_PENDING_BYTES: usize = 8 * 1024 * 1024;

/// Frame rate table (index from sequence header frame_rate_code).
pub(crate) const FRAME_RATES: [(u32, u32); 9] = [
    (0, 1),        // 0: forbidden
    (24000, 1001), // 1: 23.976
    (24, 1),       // 2: 24
    (25, 1),       // 3: 25
    (30000, 1001), // 4: 29.97
    (30, 1),       // 5: 30
    (50, 1),       // 6: 50
    (60000, 1001), // 7: 59.94
    (60, 1),       // 8: 60
];

/// MPEG-2 Video elementary stream parser / access-unit reassembler.
pub struct Mpeg2Parser {
    /// Raw bytes of the last seen sequence header (+ sequence extension if
    /// present), captured for MKV codecPrivate.
    seq_header: Option<Vec<u8>>,
    /// Reassembles PES fragments into complete access units (one coded picture with its
    /// leading sequence and GOP headers), carrying each one's timing, source and gap flag.
    /// Only MPEG-2 does this in its parser: `PipelinedPesStream` owns the other codecs'.
    au_asm: crate::au_assembly::AuAssembler,
    /// Full-frame presentation interval (ns) at the sequence-header display rate
    /// (`1/frame_rate`). The field period is half this. Per-frame durations are
    /// `nb_fields × field_period`, so 2:3-telecined frames alternate 2- and
    /// 3-field durations. 0 until a sequence header with a valid frame rate.
    frame_duration_ns: i64,
    /// `progressive_sequence` from the sequence extension — selects the
    /// `nb_fields` rules for `repeat_first_field` pictures.
    progressive_sequence: bool,
    /// Pictures of the current GOP, buffered in DECODE order until the GOP
    /// completes (the next GOP/sequence header). Held so each frame's PTS can be
    /// the display-order prefix-sum of field durations — exact for 2:3 pulldown
    /// without ever reordering emitted blocks (B-frames keep decode order; only
    /// their PTS is lower).
    gop_buf: Vec<BufferedPicture>,
    /// Running total of `data` bytes buffered in `gop_buf` — the byte-cap counter,
    /// incremented on each push and reset when the GOP flushes. Avoids re-summing
    /// the whole buffer per picture (which would be O(pictures²)).
    gop_bytes: usize,
    /// Total field-display periods of all frames already emitted, in display
    /// order — the running base for each new frame's display time.
    emitted_fields: u64,
    /// Frames missing since the picture that last set `origin_pts_ns`. Each counts two fields in
    /// `emitted_fields` and may have lasted three (2:3 pulldown).
    missing_frames: u64,
    /// PTS (ns) that display-field 0 of the whole stream maps to. Re-locked from
    /// each GOP's first PES PTS so video stays in sync with the PES-timestamped
    /// audio. None until the first PES timestamp is seen.
    origin_pts_ns: Option<i64>,
    /// `temporal_reference` of the last picture, extended past its 10-bit wrap.
    last_tr: i64,
    /// PTS (ns) of the last picture emitted while no frame rate was known.
    last_unrated_pts: Option<i64>,
    /// Pictures of the GOPs before the first timestamp, timed from display field 0, and
    /// whether each is kept.
    untimed: Vec<(AccessUnit, bool)>,
    /// `data` bytes held in `untimed`.
    untimed_bytes: usize,
    /// Pictures without a timestamp have been reported.
    untimed_warned: bool,
    /// Top-parity and `temporal_reference` of an unpaired first field picture; the next
    /// opposite-parity field with the same reference is its second field.
    pending_first_field: Option<(bool, i64)>,
    /// Anchor frames (I/P) a decoder holds from this stream's emitted pictures,
    /// saturating at 2. Zero at the stream start, at a join (the timeline origin
    /// moves) and at a `broken_link` GOP; a picture needing more is dropped.
    refs: u8,
    /// `closed_gop` of the GOP being decided.
    gop_closed: bool,
    /// `temporal_reference` of the current GOP's first anchor; a B before it in
    /// display order is a leading picture.
    gop_anchor_tr: Option<i64>,
    /// Whether the last first-field or frame picture was kept; its second field follows it.
    last_kept: bool,
    /// A dropped picture's discontinuity flag, carried to the next emitted frame.
    carry_discontinuity: bool,
    /// A discontinuity was seen; `refs` resets at the I-picture the `ResyncGate` resumes on.
    gap: bool,
    /// The current I-picture is the one resumed on after a gap.
    after_gap: bool,
    /// The gap flag of an access unit that held no picture.
    headless_gap: bool,
    /// Pictures kept and left out, reported at end of stream.
    drops: DropCount,
}

/// GOP header flags (ISO/IEC 13818-2 §6.3.8).
#[derive(Clone, Copy)]
struct GopFlags {
    /// The GOP's leading B-pictures use backward prediction only.
    closed: bool,
    /// The anchor before this GOP is not the one its leading B-pictures were coded against.
    broken_link: bool,
}

/// One coded picture buffered awaiting its GOP's completion (see `gop_buf`).
struct BufferedPicture {
    /// `temporal_reference`, extended past its 10-bit wrap: display order within the run.
    tr: i64,
    /// Codec-agnostic per-picture coding info. The single source of this
    /// picture's field count (`nb_fields()`), field order, and coding type;
    /// also stamped onto the emitted [`AccessUnit::coding`].
    info: PictureInfo,
    /// This picture's own PES PTS (ns), if its access unit carried one.
    explicit_pts: Option<i64>,
    /// Flags of the GOP this picture's access unit opens, if it opens one.
    gop: Option<GopFlags>,
    /// The second field of a field pair; decodable exactly when its first field is.
    second_field: bool,
    /// The emitted frame (PTS + duration filled in at GOP flush).
    frame: AccessUnit,
}

impl Default for Mpeg2Parser {
    fn default() -> Self {
        Self::new()
    }
}

impl Mpeg2Parser {
    /// Create a new MPEG-2 parser with no captured sequence-header state.
    pub fn new() -> Self {
        Self {
            seq_header: None,
            au_asm: crate::au_assembly::AuAssembler::mpeg2(),
            frame_duration_ns: 0,
            progressive_sequence: false,
            gop_buf: Vec::new(),
            gop_bytes: 0,
            emitted_fields: 0,
            missing_frames: 0,
            origin_pts_ns: None,
            last_tr: 0,
            last_unrated_pts: None,
            untimed: Vec::new(),
            untimed_bytes: 0,
            untimed_warned: false,
            pending_first_field: None,
            refs: 0,
            gop_closed: false,
            gop_anchor_tr: None,
            last_kept: false,
            carry_discontinuity: false,
            gap: false,
            after_gap: false,
            headless_gap: false,
            drops: DropCount::default(),
        }
    }

    // Decode + buffer one reassembled AU into the current GOP.
    fn process_au(&mut self, au: crate::au_assembly::AssembledAu, out: &mut Vec<AccessUnit>) {
        let data = au.data;
        // An access unit must contain a coded picture; a fragment that assembled
        // without one (only headers, or truncated at EOF) yields nothing.
        let Some(pic) = find_code(&data, 0, PICTURE_CODE) else {
            self.headless_gap |= au.discontinuity;
            return;
        };
        // Sequence and GOP headers precede the picture they introduce.
        let head = &data[..pic];
        let gop_header = find_code(head, 0, GOP_CODE);
        let seq_header = extract_seq_header(head);
        // A GOP header (0xB8) or a fresh sequence header (0xB3) starts a new GOP.
        let gop_boundary = gop_header.is_some() || seq_header.is_some();
        // A GOP boundary means the buffered run is a COMPLETE GOP, so flush it before this
        // picture's headers (a new frame rate among them) take effect.
        if gop_boundary && !self.gop_buf.is_empty() {
            self.flush_gop(out);
        }
        // Capture a sequence header for codecPrivate; a new one replaces the
        // stored value and re-locks the frame duration.
        if let Some(h) = seq_header {
            self.progressive_sequence = parse_progressive_sequence(&h);
            let rate = parse_frame_rate(&h);
            self.seq_header = Some(h);
            if let Some((num, den)) = rate {
                let ns = 1_000_000_000i64 * i64::from(den) / i64::from(num);
                // Held pictures are timed in the old rate's fields.
                if ns != self.frame_duration_ns {
                    self.release_untimed_at_zero(out);
                }
                self.set_frame_duration(ns);
            }
        }
        // closed_gop and broken_link: bits 6 and 5 of the GOP header's fourth byte.
        // A sequence header with no GOP header starts a GOP read as open.
        let mut gop = gop_boundary.then(|| {
            let b = gop_header
                .and_then(|g| data.get(g + 7))
                .copied()
                .unwrap_or(0);
            GopFlags {
                closed: b & 0x40 != 0,
                broken_link: b & 0x20 != 0,
            }
        });
        // The 10 bits after the picture start code are temporal_reference, display order within the
        // GOP; the next 3 are picture_coding_type. Both 0 when the picture header is truncated.
        let (raw_tr, raw_coding_type) = match data[pic + 4..] {
            [hi, lo, ..] => ((i64::from(hi) << 2) | i64::from(lo >> 6), (lo >> 3) & 0x07),
            _ => (0, 0),
        };
        // A GOP header resets temporal_reference (ISO/IEC 13818-2 §6.3.9). A sequence header
        // does not, but it too starts a new run here.
        let mut tr = if gop_boundary {
            raw_tr
        } else {
            self.last_tr + ((raw_tr - self.last_tr + 512) & 1023) - 512
        };
        // A GOP whose headers were lost: it must not be sorted into the one before it.
        let mut lost_start = false;
        let restart = !gop_boundary
            && matches!(raw_coding_type, 1..=3)
            && self.tr_restarts(tr, raw_coding_type == 3);
        if restart {
            self.flush_gop(out);
            tr = raw_tr;
            // Without its I picture nothing here decodes up to the next one.
            lost_start = raw_coding_type != PICTURE_TYPE_I;
            gop = Some(GopFlags {
                closed: false,
                broken_link: lost_start,
            });
            tracing::debug!(target: "packetizer", tr, lost_start, "MPEG-2: a GOP without its header");
        }
        self.last_tr = tr;
        // Decode the picture coding extension ONCE here and fold every per-picture
        // datum into one codec-agnostic `PictureInfo`; `nb_fields()`, `keyframe()`,
        // and `field_order()` all derive from it, so nothing re-parses the stream.
        let (mut tff, rff, progressive_frame, frame_picture) = picture_coding_flags(&data[pic..]);
        // A GOP or sequence header always starts a new pair; drop a stale lone field.
        if gop_boundary || restart {
            self.pending_first_field = None;
        }
        let mut second_field = false;
        if frame_picture {
            self.pending_first_field = None;
        } else if let Some((first_top, first_tr)) = self.pending_first_field.take()
            && first_top != tff
            && first_tr == tr
        {
            // Second field of a pair: report the first field's order.
            tff = first_top;
            second_field = true;
        } else {
            self.pending_first_field = Some((tff, tr));
        }
        let info = PictureInfo::mpeg2(
            coding_type_from_raw(raw_coding_type),
            Mpeg2Coding {
                top_field_first: tff,
                repeat_first_field: rff,
                progressive_frame,
                progressive_sequence: self.progressive_sequence,
                frame_picture,
            },
        )
        .with_closed_gop(gop.is_some_and(|g| g.closed));
        let keyframe = info.keyframe();

        // Both fields of a frame are one access unit. Lost data between them leaves the
        // second alone.
        let gap = au.discontinuity || self.headless_gap;
        if second_field
            && !gap
            && let Some(first) = self.gop_buf.last_mut()
        {
            self.gop_bytes += data.len();
            first.frame.data.extend_from_slice(&data);
            let half = self.frame_duration_ns / 2;
            first.explicit_pts = first.explicit_pts.or(au.pts.map(|p| p - half));
            first.info = PictureInfo::mpeg2(
                first.info.coding_type(),
                Mpeg2Coding {
                    top_field_first: tff,
                    repeat_first_field: false,
                    progressive_frame: false,
                    progressive_sequence: false,
                    frame_picture: true,
                },
            )
            .with_closed_gop(first.info.closed_gop());
            first.frame.coding = Some(first.info);
            return;
        }

        // Safety cap on frames and bytes. The next anchor is the clean cut: every picture held
        // displays before it. A run without one is cut at twice the cap.
        let (n, bytes) = (self.gop_buf.len(), self.gop_bytes);
        let anchor = info.coding_type() != CodingType::B && !second_field;
        if n >= 2 * MAX_PENDING_FRAMES
            || bytes >= 2 * MAX_PENDING_BYTES
            || (anchor && (n >= MAX_PENDING_FRAMES || bytes >= MAX_PENDING_BYTES))
        {
            self.flush_gop(out);
        }
        self.gop_bytes += data.len();
        self.gop_buf.push(BufferedPicture {
            tr,
            info,
            explicit_pts: au.pts,
            gop,
            second_field,
            frame: AccessUnit {
                pts_ns: 0,
                keyframe,
                // Set on the picture a gap cut and on the first one after it; it rides through
                // GOP buffering to the ResyncGate.
                discontinuity: au.discontinuity
                    | lost_start
                    | std::mem::take(&mut self.headless_gap),
                data,
                duration_ns: None,
                coding: Some(info),
                source: au.source,
            },
        });
    }

    // Whether a picture with no GOP header restarts temporal_reference (H.262 6.3.9): in one
    // run no frame repeats one, an anchor displays after every picture decoded before it, and
    // a B after the anchor before the last.
    fn tr_restarts(&self, tr: i64, b_picture: bool) -> bool {
        // Equal to the last picture: the other field of its frame, or a stream that never counts.
        if self.gop_buf.last().is_none_or(|last| last.tr == tr) {
            return false;
        }
        if !b_picture {
            return self.gop_buf.iter().any(|bp| bp.tr >= tr);
        }
        let mut anchor = None;
        for bp in self.gop_buf.iter().rev() {
            if bp.tr == tr {
                return true;
            }
            if bp.info.coding_type() != CodingType::B {
                match anchor {
                    Some(a) if a != bp.tr => return tr < bp.tr,
                    _ => anchor = Some(bp.tr),
                }
            }
        }
        false
    }

    // Adopt a frame period. The fields already shown were timed with the old one, so the
    // origin moves to where they ended. Without a clock yet, they are recounted in new fields.
    fn set_frame_duration(&mut self, ns: i64) {
        if ns != self.frame_duration_ns {
            let shown = self.frame_duration_ns / 2 * self.emitted_fields as i64;
            if let Some(origin) = self.origin_pts_ns.as_mut() {
                *origin += shown;
                self.emitted_fields = 0;
            } else {
                self.emitted_fields = (shown.max(0) as u64).div_ceil((ns / 2).max(1) as u64);
            }
        }
        self.frame_duration_ns = ns;
    }

    // Emit the buffered GOP in decode order with display-order PTS/duration.
    fn flush_gop(&mut self, out: &mut Vec<AccessUnit>) {
        let n = self.gop_buf.len();
        if n == 0 {
            return;
        }
        // The GOP is fully drained below; reset the running byte counter.
        self.gop_bytes = 0;
        let field_period = self.frame_duration_ns / 2;
        if field_period <= 0 {
            // No sequence header / frame rate yet (malformed lead-in): emit in
            // decode order off each AU's own PES PTS, with no field timing.
            let keep = self.decodable(false);
            let first = self.gop_buf.iter().find_map(|bp| bp.explicit_pts);
            if self.last_unrated_pts.is_none() {
                tracing::warn!(target: "packetizer", "MPEG-2: no usable frame rate; pictures without a timestamp repeat the last one");
            }
            for (bp, keep) in std::mem::take(&mut self.gop_buf).into_iter().zip(keep) {
                let pts = bp
                    .explicit_pts
                    .or(self.last_unrated_pts)
                    .or(first)
                    .unwrap_or(0);
                self.last_unrated_pts = Some(pts);
                let mut f = bp.frame;
                f.pts_ns = pts;
                self.emit(f, keep, out);
            }
            return;
        }
        // Fields displayed BEFORE each picture within this GOP: order indices by
        // temporal_reference (display order) and prefix-sum `nb_fields`. A frame missing between
        // two present ones keeps its slot, as two fields.
        let mut order: Vec<usize> = (0..n).collect();
        order.sort_by_key(|&i| self.gop_buf[i].tr);
        let holes = order.windows(2).map(|w| {
            let step = self.gop_buf[w[1]].tr - self.gop_buf[w[0]].tr;
            (step - 1).max(0) as u64
        });
        let plausible = holes.clone().sum::<u64>() <= MAX_MISSING_FRAMES;
        let mut cum_before = vec![0u64; n];
        let mut running = 0u64;
        let mut missing = 0u64;
        // The first PES PTS in display order, its picture, and the frames missing before it.
        let mut clock = None;
        for (&i, hole) in order.iter().zip(std::iter::once(0).chain(holes)) {
            if plausible {
                missing += hole;
                running += 2 * hole;
            }
            cum_before[i] = running;
            running += self.gop_buf[i].info.nb_fields() as u64;
            if clock.is_none() {
                clock = self.gop_buf[i].explicit_pts.map(|p| (p, i, missing));
            }
        }
        let gop_fields = running;
        let base = self.emitted_fields;
        // (Re-)lock the timeline origin to the GOP's PES PTS. An origin that moves
        // by more than half a field is a join: no earlier picture is a reference. Each frame
        // taken for missing can have lasted a field more, or never have been.
        let mut joined = false;
        self.missing_frames += missing;
        if let Some((p, i, missing_before)) = clock {
            let origin = p - field_period * (base + cum_before[i]) as i64;
            let missing_after = missing - missing_before;
            let unsure = (self.missing_frames - missing_after) as i64;
            joined = self.origin_pts_ns.is_some_and(|prev| {
                // A 33-bit PTS wrap is not a join.
                let mut moved = origin - prev;
                if moved < -WRAP_NS / 2 {
                    moved += WRAP_NS;
                } else if moved > WRAP_NS / 2 {
                    moved -= WRAP_NS;
                }
                let slack = field_period / 2;
                moved > slack + field_period * unsure || moved < -slack - 2 * field_period * unsure
            });
            self.origin_pts_ns = Some(origin);
            self.missing_frames = missing_after;
        }
        // Without a clock yet, the pictures are held for the next GOP's.
        let known = self.origin_pts_ns.or(self.last_unrated_pts);
        let origin = known.unwrap_or(0);
        let keep = self.decodable(joined);
        if known.is_some() {
            self.release_untimed(origin, out);
        }
        let gop = std::mem::take(&mut self.gop_buf);
        for ((i, mut bp), keep) in gop.into_iter().enumerate().zip(keep) {
            bp.frame.pts_ns = origin + field_period * (base + cum_before[i]) as i64;
            bp.frame.duration_ns = Some(bp.info.nb_fields() as u64 * field_period as u64);
            if known.is_some() {
                self.emit(bp.frame, keep, out);
            } else {
                self.untimed_bytes += bp.frame.data.len();
                self.untimed.push((bp.frame, keep));
            }
        }
        // Dropped pictures keep their display slots, so every kept frame keeps its PTS.
        self.emitted_fields += gop_fields;
        if self.untimed.len() >= MAX_PENDING_FRAMES || self.untimed_bytes >= MAX_PENDING_BYTES {
            self.release_untimed_at_zero(out);
            self.origin_pts_ns = Some(0);
        }
    }

    // Emit the pictures held for a clock, now that display field 0 is at `origin`.
    fn release_untimed(&mut self, origin: i64, out: &mut Vec<AccessUnit>) {
        self.untimed_bytes = 0;
        for (mut f, keep) in std::mem::take(&mut self.untimed) {
            f.pts_ns += origin;
            self.emit(f, keep, out);
        }
    }

    // No clock came for the held pictures: they are placed from time 0.
    fn release_untimed_at_zero(&mut self, out: &mut Vec<AccessUnit>) {
        if !self.untimed.is_empty() {
            if !std::mem::replace(&mut self.untimed_warned, true) {
                tracing::warn!(target: "packetizer", "MPEG-2: pictures without any timestamp are placed from time 0");
            } else {
                tracing::debug!(target: "packetizer", "MPEG-2: pictures without any timestamp are placed from time 0");
            }
            self.release_untimed(0, out);
        }
    }

    // Decide, in decode order, which buffered pictures decode from references this
    // stream emitted: an I always; a P after an anchor; a B with both anchors, or
    // with one when it is not a leading picture or its GOP is closed.
    fn decodable(&mut self, joined: bool) -> Vec<bool> {
        if joined {
            self.refs = 0;
        }
        let mut keep = Vec::with_capacity(self.gop_buf.len());
        for bp in &self.gop_buf {
            if let Some(g) = bp.gop {
                self.gop_closed = g.closed;
                self.gop_anchor_tr = None;
                if g.broken_link {
                    self.refs = 0;
                }
            }
            // After a gap the gate drops (and counts) up to the next I, which holds none before it.
            // A flag on the I itself is also how a clip join looks: not counted as loss.
            let before = self.gap;
            self.gap |= bp.frame.discontinuity;
            // A second field shares its first field's fate, except the I field the gate resumes on.
            let mut own = !bp.second_field;
            if bp.frame.keyframe {
                // The second field of an I/I pair is the same resume point.
                self.after_gap = before || (bp.second_field && self.after_gap);
                if std::mem::take(&mut self.gap) {
                    self.refs = 0;
                    own = true;
                    // Pictures displayed before this I predict from an anchor that was lost.
                    if !bp.second_field {
                        self.gop_anchor_tr = None;
                        if bp.gop.is_none() {
                            self.gop_closed = false;
                        }
                    }
                }
            }
            if !own {
                keep.push(self.last_kept);
                continue;
            }
            let ok = match bp.info.coding_type() {
                CodingType::I => true,
                CodingType::P => self.refs >= 1,
                CodingType::B => {
                    let leading =
                        !self.gop_closed && self.gop_anchor_tr.is_none_or(|anchor| bp.tr < anchor);
                    self.refs >= if leading { 2 } else { 1 }
                }
            };
            if bp.info.coding_type() != CodingType::B {
                self.gop_anchor_tr.get_or_insert(bp.tr);
                if ok {
                    self.refs = (self.refs + 1).min(2);
                }
            }
            self.last_kept = ok;
            let after_gap = self.gap || self.after_gap;
            self.drops.record(ok, after_gap);
            keep.push(ok);
        }
        keep
    }

    // Emit a kept frame; a dropped one passes its discontinuity flag on.
    fn emit(&mut self, mut frame: AccessUnit, keep: bool, out: &mut Vec<AccessUnit>) {
        if keep {
            frame.discontinuity |= std::mem::take(&mut self.carry_discontinuity);
            out.push(frame);
        } else {
            self.carry_discontinuity |= frame.discontinuity;
        }
    }
}

impl CodecParser for Mpeg2Parser {
    fn parse(&mut self, pes: &Packet) -> Vec<AccessUnit> {
        if pes.data.is_empty() && !pes.discontinuity {
            return Vec::new();
        }
        // Feed the fragment to the assembler, which reframes on picture boundaries.
        // MKV block timecodes are presentation timestamps; prefer PTS (DTS shows
        // B-frames in decode order — judder/broken seeking), DTS only as fallback.
        let pts = pes.pts.or(pes.dts).map(pts_to_ns);
        let pts = pts.filter(|_| !pes.data.is_empty());
        let aus = self
            .au_asm
            .push(&pes.data, pts, None, pes.source, pes.discontinuity);
        let mut out = Vec::new();
        for au in aus {
            self.process_au(au, &mut out);
        }
        out
    }

    fn flush(&mut self) -> Vec<AccessUnit> {
        // Force-complete the trailing access unit, then flush the final GOP so
        // nothing is left buffered at EOF.
        let mut out = Vec::new();
        for au in self.au_asm.flush() {
            self.process_au(au, &mut out);
        }
        self.flush_gop(&mut out);
        self.release_untimed_at_zero(&mut out);
        self.drops.report("mpeg2");
        out
    }

    fn codec_private(&self) -> Option<Vec<u8>> {
        self.seq_header.clone()
    }

    fn lost_units(&self) -> u64 {
        self.drops.lost() + self.au_asm.lost_units()
    }
}

// The sequence header with its extensions and user data, as MKV CodecPrivate. Past the cap it
// ends before the unit that crosses it.
fn extract_seq_header(au: &[u8]) -> Option<Vec<u8>> {
    let b3 = find_code(au, 0, SEQ_HEADER_CODE)?;
    let (mut end, mut last) = (au.len(), b3);
    while let Some(sc) = find_start_code(au, last + 4) {
        if sc + 3 >= au.len() {
            break;
        }
        // A slice or a picture (0x00), or a GOP header, ends it.
        let c = au[sc + 3];
        if c <= LAST_SLICE_CODE || c == GOP_CODE {
            end = sc;
            break;
        }
        if sc - b3 > MAX_SEQ_HEADER_BYTES {
            break;
        }
        last = sc;
    }
    if end - b3 > MAX_SEQ_HEADER_BYTES {
        end = if last > b3 {
            last
        } else {
            b3 + MAX_SEQ_HEADER_BYTES
        };
        tracing::debug!(target: "packetizer", bytes = end - b3, "MPEG-2: an oversized sequence header is cut for the track header");
    }
    Some(au[b3..end].to_vec())
}

/// The frame rate of a sequence header: its frame_rate_code, times the sequence extension's
/// (frame_rate_extension_n + 1) / (frame_rate_extension_d + 1) (ISO/IEC 13818-2 §6.3.5).
fn parse_frame_rate(hdr: &[u8]) -> Option<(u32, u32)> {
    let frame_rate_code = usize::from(hdr.get(7)? & 0x0F);
    // Code 0 is forbidden: the table's zero rate.
    let (num, den) = (FRAME_RATES.get(frame_rate_code).copied()).filter(|&(n, _)| n != 0)?;
    // low_delay (1 bit), then n (2) and d (5).
    let b = find_extension(hdr, 0b0001)
        .and_then(|ext| ext.get(5))
        .map_or(0, |&b| u32::from(b));
    Some((num * (((b >> 5) & 0x03) + 1), den * ((b & 0x1F) + 1)))
}

// The first extension whose id nibble is `id`, from that byte on.
fn find_extension(data: &[u8], id: u8) -> Option<&[u8]> {
    let mut at = 0;
    while let Some(q) = find_code(data, at, SEQ_EXT_CODE) {
        at = q + 4;
        if data.get(at).is_some_and(|b| b >> 4 == id) {
            return Some(&data[at..]);
        }
    }
    None
}

// Extract picture-coding-extension field/pulldown flags for `PictureInfo`.
fn picture_coding_flags(au: &[u8]) -> (bool, bool, bool, bool) {
    // The picture coding extension is the B5 whose ext-id nibble is 1000.
    let Some(&[_, _, e2, e3, e4, ..]) = find_extension(au, 0b1000) else {
        return (false, false, true, true);
    };
    // picture_structure (e2 bits 1-0): 11 = frame picture; 01/10 = field.
    let frame_picture = e2 & 0x03 == 0b11;
    // A field picture forces top_field_first to 0 (§6.3.10); its order is
    // picture_structure (01 = top field), carried in `tff` instead.
    let tff = if frame_picture {
        (e3 >> 7) & 1 == 1
    } else {
        e2 & 0x03 == 0b01
    };
    let rff = (e3 >> 1) & 1 == 1;
    let progressive_frame = (e4 >> 7) & 1 == 1;
    (tff, rff, progressive_frame, frame_picture)
}

/// Map MPEG-2 `picture_coding_type` (ISO/IEC 13818-2 §6.3.9) to the
/// codec-agnostic [`CodingType`]: 1 → I, 3 → B, else (2 = P, 4 = D) → P.
fn coding_type_from_raw(raw: u8) -> CodingType {
    match raw {
        PICTURE_TYPE_I => CodingType::I,
        3 => CodingType::B,
        _ => CodingType::P,
    }
}

// Read `progressive_sequence` from the sequence extension; false when absent.
fn parse_progressive_sequence(hdr: &[u8]) -> bool {
    find_extension(hdr, 0b0001)
        .and_then(|ext| ext.get(1))
        .is_some_and(|b| (b >> 3) & 1 == 1)
}

#[cfg(test)]
#[path = "mpeg2_tests.rs"]
mod tests;
