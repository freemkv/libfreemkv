//! H.264 (AVC) elementary stream parser.
//!
//! Extracts SPS and PPS NAL units for MKV codecPrivate.
//! Detects keyframes: IDR slices, and open-GOP intra-coded access units (the
//! non-IDR recovery points BD titles use — see the intra promotion in `parse`).
//! Each PES packet = one access unit = one frame.

#[cfg(test)]
use super::PARAM_REASSERT_REALLOCS;
use super::coding::{CodingType, PictureInfo};
use super::decodable::{Need, PictureOut};
use super::reorder::PicOrder;
use super::startcode::{
    BitReader, NalIterator, cropped_size, read_vui_period, skip_vui_head, unescape_ebsp,
};
use super::{
    CodecParser, Frame, PARAM_REASSERT_HEADROOM, ParamSet, PesPacket, ReassertCredit,
    lead_with_param_sets, pts_to_ns, push_length_prefixed, push_u16_prefixed,
};

/// H.264 NAL unit types we care about.
const NAL_SLICE_NON_IDR: u8 = 1;
const NAL_SLICE_IDR: u8 = 5;
const NAL_SPS: u8 = 7;
const NAL_PPS: u8 = 8;
const NAL_AUD: u8 = 9;

// Map an H.264 slice_type (§7.4.3, Table 7-6) to a coding type via slice_type % 5 (values 5..=9
// repeat 0..=4).
fn h264_slice_coding_type(slice_type: u32) -> Option<CodingType> {
    match slice_type {
        0..=9 => Some(match slice_type % 5 {
            0 | 3 => CodingType::P, // P, SP
            1 => CodingType::B,
            _ => CodingType::I, // 2 = I, 4 = SI
        }),
        _ => None,
    }
}

/// H.264 (AVC) Annex B → MKV codec parser: extracts SPS/PPS for the avcC
/// codecPrivate, detects IDR keyframes, and converts each PES access unit into
/// length-prefixed NAL units. Implements [`CodecParser`].
pub struct H264Parser {
    sps: ParamSet,
    pps: ParamSet,
    /// MVC dependent-view (Blu-ray 3D right-eye) passthrough mode. When set, the
    /// parser does NOT strip SPS/PPS (nor re-assert at keyframes): every NAL —
    /// subset SPS (type 15), prefix (14), coded-slice-extension (20), PPS (8) —
    /// is length-prefixed in-band, so each emitted frame is a self-contained
    /// dependent access unit suitable for a Matroska `BlockAdditional`. The base
    /// view's avcC/param-set stripping is unchanged (separate parser instance).
    mvc_passthrough: bool,
    /// An oversized parameter set was reported.
    oversized_warned: bool,
    /// PTS reordering, and which pictures decode from the pictures this output holds (not the
    /// MVC dependent view, whose access units follow their base picture's fate).
    pictures: PictureOut,
    /// Slice-header layout of the active SPS, for field pairing and display reordering.
    order_sps: Option<SpsDtsInfo>,
    /// `(frame_num, bottom_field_flag, is a reference)` of a field picture still waiting for
    /// its second field.
    unpaired_field: Option<(u32, bool, bool)>,
    /// Whether the last picture, or first field of a pair, was a keyframe.
    last_keyframe: bool,
    /// A gap was seen and no frame has carried its flag yet.
    gap: bool,
    reassert: ReassertCredit,
}

impl Default for H264Parser {
    fn default() -> Self {
        Self::new()
    }
}

impl H264Parser {
    /// Create a fresh H.264 parser with no parameter sets captured yet.
    pub fn new() -> Self {
        Self {
            sps: ParamSet::default(),
            pps: ParamSet::default(),
            mvc_passthrough: false,
            oversized_warned: false,
            pictures: PictureOut::new(false),
            order_sps: None,
            unpaired_field: None,
            last_keyframe: false,
            gap: false,
            reassert: ReassertCredit::new(),
        }
    }

    /// Enable display-order PTS reconstruction for a program-stream source.
    /// No-op (leaves timestamps as parsed) for a transport-stream source.
    pub(crate) fn with_ps_reorder(mut self, enabled: bool) -> Self {
        if enabled {
            self.pictures = PictureOut::reordering();
        }
        self
    }

    // Enable MVC dependent-view passthrough (see `mvc_passthrough` field): keep
    // every param set in-band so each frame is self-contained. Blu-ray 3D only.
    pub(crate) fn with_mvc_passthrough(mut self, enabled: bool) -> Self {
        self.mvc_passthrough = enabled;
        self
    }
}

#[cfg(test)]
thread_local! {
    static SPS_PARSED_BYTES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

// Copy the leading bytes of an EBSP with emulation-prevention bytes removed.
fn unescape_ebsp_prefix(ebsp: &[u8]) -> Vec<u8> {
    const PREFIX_OCTETS: usize = 16;
    unescape_ebsp(ebsp, PREFIX_OCTETS)
}

// Whether a parameter set can seed the avcC.
fn sps_usable(n: &[u8]) -> bool {
    (4..=0xFFFF).contains(&n.len()) && parse_sps_dts_info(n).is_some()
}

fn pps_usable(n: &[u8]) -> bool {
    (2..=0xFFFF).contains(&n.len())
}

impl CodecParser for H264Parser {
    fn parse(&mut self, pes: &PesPacket) -> Vec<Frame> {
        self.gap |= pes.discontinuity;
        if pes.data.is_empty() {
            return Vec::new();
        }
        self.reassert.refill(pes.data.len());

        // MKV block timecodes are presentation timestamps (decode order stored,
        // player reorders). Use PTS not DTS: DTS presents B-frames in decode
        // order (visible judder) and breaks PTS-based seeking; fall back only if absent.
        let explicit_pts = pes.pts.or(pes.dts).map(pts_to_ns);
        let dts = pes.pts.and(pes.dts).map(pts_to_ns);

        // Single pass: detect IDR keyframes, seed/strip param sets, and convert
        // Annex B (start-code prefixed) NALUs to length-prefixed NALUs (MKV with
        // AVCDecoderConfigurationRecord expects a 4-byte length prefix per NAL).
        let mut keyframe = false;
        // Picture coding type, MEASURED from the first picture's slice headers.
        let mut coding_type: Option<CodingType> = None;
        // Open-GOP promotion needs every slice of the FIRST picture intra. A later slice with
        // first_mb_in_slice == 0 starts the next picture (the P second field of a 1080i
        // anchor), which doesn't veto it. `saw_vcl` guards a param-set-only access unit.
        let mut all_vcl_intra = true;
        let mut saw_vcl = false;
        let mut first_pic_done = false;
        // The first slice's order count, for display reordering.
        let mut order = None;
        // The first field picture here, as `unpaired_field` holds it, and whether the other
        // field is here too.
        let mut field: Option<(u32, bool, bool)> = None;
        let mut both_fields = false;
        // In-band redefinitions, held aside so they lead the AU in SPS, PPS order:
        // a PPS is parsed against the SPS before it, so a re-asserted PPS must
        // never precede a redefined SPS.
        let mut inband_sps = Vec::new();
        let mut inband_pps = Vec::new();
        // Pre-sized so the keyframe parameter-set re-assert below splices in front without a
        // realloc. A tiny picture reserves no more than its own size.
        let headroom = PARAM_REASSERT_HEADROOM.min(pes.data.len());
        let mut frame_data = Vec::with_capacity(pes.data.len() + 64 + headroom);

        // MVC dependent-view passthrough: keep ALL param sets in-band (the frame
        // is a self-contained BlockAdditional access unit), never strip/re-assert.
        let mvc = self.mvc_passthrough;

        for nal in NalIterator::new(&pes.data) {
            let nal_type = nal[0] & 0x1F;

            match nal_type {
                // Param sets: seed avcC, strip if unchanged vs active set, emit
                // in-band on any change. In MVC passthrough these fall through to
                // the default arm so subset SPS/PPS stay in-band (self-contained AU).
                NAL_SPS if !mvc => {
                    if self.sps.cur.as_deref() != Some(nal) {
                        self.order_sps = parse_sps_dts_info(nal).or(self.order_sps);
                    }
                    self.sps.handle(
                        "h264",
                        nal,
                        sps_usable,
                        &mut inband_sps,
                        &mut self.oversized_warned,
                    );
                }
                NAL_PPS if !mvc => {
                    self.pps.handle(
                        "h264",
                        nal,
                        pps_usable,
                        &mut inband_pps,
                        &mut self.oversized_warned,
                    );
                }
                // Access unit delimiters: drop. Matroska H.264 frame data omits
                // AUDs (the container delimits access units), so keeping them
                // in-band is redundant. Mirrors the HEVC parser.
                NAL_AUD => {}
                _ => {
                    if nal_type == NAL_SLICE_IDR {
                        keyframe = true;
                    }
                    // Slice header (§7.3.3: first_mb_in_slice, slice_type, both ue(v)), read
                    // after unescaping EBSP (§7.3.1). Each slice of the first picture feeds
                    // `coding_type` and `all_vcl_intra`.
                    let is_slice = nal_type == NAL_SLICE_NON_IDR || nal_type == NAL_SLICE_IDR;
                    // Once the first picture is over, or known to be a B, no later slice changes
                    // the outcome.
                    let settled = first_pic_done || coding_type == Some(CodingType::B);
                    if is_slice && !settled {
                        let header = unescape_ebsp_prefix(&nal[1..]);
                        let mut br = BitReader::new(&header);
                        match (br.read_ue(), br.read_ue()) {
                            (Some(0), _) if saw_vcl => first_pic_done = true,
                            (Some(_first_mb), Some(slice_type)) => {
                                let ct = h264_slice_coding_type(slice_type);
                                // The picture is a B if any slice is, else a P if any slice is.
                                coding_type = match (coding_type, ct) {
                                    (Some(CodingType::B), _) | (_, Some(CodingType::B)) => {
                                        Some(CodingType::B)
                                    }
                                    (Some(CodingType::P), _) | (_, Some(CodingType::P)) => {
                                        Some(CodingType::P)
                                    }
                                    (a, b) => a.or(b),
                                };
                                if ct != Some(CodingType::I) {
                                    all_vcl_intra = false;
                                }
                            }
                            // An unparseable slice header cannot be proven intra.
                            _ => all_vcl_intra = false,
                        }
                    }
                    if is_slice && !saw_vcl && self.pictures.reorders() {
                        let sps = self.order_sps.as_ref();
                        order = sps.and_then(|s| parse_slice_order(nal, s));
                    }
                    if is_slice
                        && !mvc
                        && !both_fields
                        && let Some(sps) = self.order_sps.as_ref().filter(|s| !s.frame_mbs_only)
                        && let Some(s) = parse_slice_field_info(nal, sps)
                        && let Some(bottom) = s.field
                    {
                        match field {
                            None => field = Some((s.frame_num, bottom, nal[0] & 0x60 != 0)),
                            Some((_, first, _)) => both_fields = first != bottom,
                        }
                    }
                    saw_vcl |= is_slice;
                    push_length_prefixed(&mut frame_data, nal);
                }
            }
        }

        if frame_data.is_empty() && inband_sps.is_empty() && inband_pps.is_empty() {
            return Vec::new();
        }

        // Open-GOP anchor heuristic (recovery_point SEI §D.2.8 is authoritative, not read):
        // promote when every slice of the first picture is intra, a following P field
        // allowed, base view only. Else the resync gate can drop frames to EOF.
        let idr = keyframe;
        if saw_vcl && all_vcl_intra && !mvc {
            keyframe = true;
        }
        // A second field has its first field's frame_num and the other parity, and is never an
        // IDR (H.264 §7.4.1.2.4). Lost data between them leaves it on its own, and a
        // non-reference first field takes no reference second field.
        let mut second_field = false;
        if saw_vcl {
            let first = self.unpaired_field.take();
            second_field = !self.gap
                && !idr
                && !both_fields
                // An I field after a P field is a resume point of its own.
                && (!keyframe || self.last_keyframe)
                && matches!(
                    (first, field),
                    (Some((n, a, r1)), Some((m, b, r2))) if n == m && a != b && (r1 || !r2)
                );
            if !second_field {
                self.last_keyframe = keyframe;
                if !both_fields {
                    self.unpaired_field = field;
                }
            }
        }
        // A B displayed before its random-access picture is a leading picture; an IDR has none.
        let need = match coding_type {
            _ if mvc || !saw_vcl => Need::Nothing,
            _ if second_field => Need::SecondField,
            _ if keyframe => Need::Rap {
                closed: idr,
                broken: false,
            },
            Some(CodingType::B) => Need::ByPts,
            _ => Need::Anchor,
        };

        // Repeat the active SPS/PPS at every keyframe the credit covers: a decoder that dropped one
        // recovers, and a stale avcC re-apply can't revert it. A type this AU redefined goes in-band
        // instead, in its place.
        lead_with_param_sets(
            &mut frame_data,
            [(&inband_sps, &self.sps), (&inband_pps, &self.pps)],
            keyframe && !mvc,
            &mut self.reassert,
        );

        let pts_ns = self.pictures.frame_pts(explicit_pts);
        let frame = Frame {
            // Coding-type only: H.264 field order is not decoded here, so
            // `field_order()` stays `None` — honestly absent, never guessed.
            coding: coding_type.map(PictureInfo::coding_type_only),
            source: pes.source,
            pts_ns,
            keyframe,
            // This PES's gap flag, or that of an earlier one that gave no frame.
            discontinuity: std::mem::take(&mut self.gap),
            data: frame_data,
            duration_ns: None,
        };
        self.pictures.finish(explicit_pts, dts, order, frame, need)
    }

    fn flush(&mut self) -> Vec<Frame> {
        self.pictures.flush("h264")
    }

    fn codec_private(&self) -> Option<Vec<u8>> {
        // Build AVCDecoderConfigurationRecord from SPS + PPS
        let sps = self.sps.first.as_ref()?;
        let pps = self.pps.first.as_ref()?;

        if sps.len() < 4 {
            return None;
        }

        // avcC encodes each NAL's length in a 16-bit field; a param set over
        // 65535 bytes would truncate the length while full bytes are appended,
        // mis-framing the record. Refuse rather than emit a corrupt avcC.
        if sps.len() > 0xFFFF || pps.len() > 0xFFFF {
            return None;
        }

        // AVCDecoderConfigurationRecord (ISO 14496-15): fields built below are
        // configurationVersion, profile/compatibility/level from SPS[1..4],
        // lengthSizeMinusOne=3, then one SPS and one PPS, length-prefixed.

        let mut record = vec![
            1,      // configurationVersion
            sps[1], // profile
            sps[2], // compatibility
            sps[3], // level
            0xFF,   // 6 bits reserved (111111) + 2 bits lengthSizeMinusOne (11 = 3)
            0xE1,   // 3 bits reserved (111) + 5 bits numSPS (1)
        ];
        push_u16_prefixed(&mut record, sps);
        record.push(1); // numPPS
        push_u16_prefixed(&mut record, pps);

        // ISO 14496-15 §5.3.3.1.2: High-Profile and related chroma/bit-depth
        // profiles get 4 trailing extension bytes (chroma_format_idc, luma/chroma
        // bit depths). Do NOT append for Baseline/Main/Extended: strict parsers reject them.
        let rbsp = unescape_ebsp(&sps[1..], sps.len());
        if SPS_CHROMA_PROFILES.contains(&u32::from(sps[1]))
            && let Some(head) = read_sps_head(&mut BitReader::new(&rbsp))
        {
            // Only the low bits of each value, the width of its avcC field: an out-of-range one
            // wraps, so a corrupt-but-decodable SPS still yields an avcC.
            // byte 0: 111111xx — reserved(6) + chroma_format_idc(2)
            record.push(0xFC | (head.chroma_format_idc & 0x03) as u8);
            // byte 1: 11111xxx — reserved(5) + bit_depth_luma_minus8(3)
            record.push(0xF8 | (head.bit_depth_luma_minus8 & 0x07) as u8);
            // byte 2: 11111xxx — reserved(5) + bit_depth_chroma_minus8(3)
            record.push(0xF8 | (head.bit_depth_chroma_minus8 & 0x07) as u8);
            // byte 3: num_of_sequence_parameter_set_ext (0 = none)
            record.push(0x00);
        }

        Some(record)
    }

    fn lost_units(&self) -> u64 {
        self.pictures.lost()
    }
}

/// An SPS up to `bit_depth_chroma_minus8` (H.264 §7.3.2.1.1). Outside [`SPS_CHROMA_PROFILES`]
/// the chroma fields are not coded and read as 8-bit 4:2:0.
struct SpsHead {
    profile_idc: u32,
    constraint_flags: u32,
    level_idc: u32,
    chroma_format_idc: u32,
    separate_colour_plane: bool,
    bit_depth_luma_minus8: u32,
    bit_depth_chroma_minus8: u32,
}

fn read_sps_head(r: &mut BitReader) -> Option<SpsHead> {
    let mut head = SpsHead {
        profile_idc: r.read_bits(8)?,
        constraint_flags: r.read_bits(8)?,
        level_idc: r.read_bits(8)?,
        chroma_format_idc: 1,
        separate_colour_plane: false,
        bit_depth_luma_minus8: 0,
        bit_depth_chroma_minus8: 0,
    };
    r.read_ue()?; // seq_parameter_set_id
    if SPS_CHROMA_PROFILES.contains(&head.profile_idc) {
        head.chroma_format_idc = r.read_ue()?;
        head.separate_colour_plane = head.chroma_format_idc == 3 && r.read_bit()? == 1;
        head.bit_depth_luma_minus8 = r.read_ue()?;
        head.bit_depth_chroma_minus8 = r.read_ue()?;
    }
    Some(head)
}

/// SPS fields the sink-side DTS deriver ([`crate::mux::decode_ts`]) needs: the
/// reorder depth R, the slice-header layout, and the VUI field period.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct SpsDtsInfo {
    /// Reorder depth R, per the design's §2.3 fallback chain (see [`parse_sps_dts_info`]).
    pub reorder: u32,
    /// `log2_max_frame_num_minus4 + 4`: the `frame_num` width in a slice header.
    pub log2_max_frame_num: u32,
    /// `frame_mbs_only_flag`: when 0, slice headers carry `field_pic_flag`.
    pub frame_mbs_only: bool,
    /// `separate_colour_plane_flag`: when 1, slice headers carry `colour_plane_id`.
    pub separate_colour_plane: bool,
    /// Width of `pic_order_cnt_lsb` in a slice header; `None` unless POC type 0.
    pub poc_lsb_bits: Option<u32>,
    /// The nominal frame period, two VUI clock ticks (`2·num_units_in_tick ÷
    /// time_scale`), in 90 kHz ticks when `timing_info_present_flag` is set.
    pub frame_period_ticks: Option<i64>,
    /// Cropped picture size in luma samples; `None` when the crop leaves nothing.
    pub size: Option<(u32, u32)>,
}

// `pic_order_cnt_lsb` of a coded slice NAL (H.264 §7.3.3); `None` unless POC type 0.
fn parse_slice_order(nal: &[u8], sps: &SpsDtsInfo) -> Option<PicOrder> {
    let bits = sps.poc_lsb_bits?;
    let header = *nal.first()?;
    let hdr = unescape_ebsp(&nal[1..], SLICE_HEADER_OCTETS);
    let mut r = BitReader::new(&hdr);
    read_slice_fields(&mut r, sps)?;
    if header & 0x1F == NAL_SLICE_IDR {
        r.read_ue()?; // idr_pic_id
    }
    Some(PicOrder {
        lsb: r.read_bits(bits)?,
        bits,
        reference: header & 0x60 != 0,
    })
}

// Profiles whose SPS carries chroma_format_idc, bit depths and scaling lists (H.264 §7.3.2.1.1).
const SPS_CHROMA_PROFILES: [u32; 14] = [
    100, 110, 122, 144, 244, 44, 83, 86, 118, 128, 138, 139, 134, 135,
];

// Intra profiles when constraint_set3_flag = 1: no reordering (design §2.3 step 2, H.264 E.2.1 [I]).
const INTRA_PROFILES: [u32; 6] = [44, 86, 100, 110, 122, 244];

// Upper bound of H.264 MaxDpbFrames, and the inference for an unknown level (design §2.3).
const MAX_DPB_FRAMES: u32 = 16;

/// Parse the DTS-relevant fields of an H.264 SPS NAL (1-byte header included):
/// emulation prevention removed, then SPS → VUI → `hrd_parameters` (NAL and VCL)
/// → `bitstream_restriction` (H.264 §7.3.2.1.1, E.1.1, E.1.2 \[I\]). R is, in order:
/// `max_num_reorder_frames`; 0 for the intra profiles with `constraint_set3_flag`;
/// 0 for `pic_order_cnt_type = 2`; else MaxDpbFrames inferred from the level
/// (E.2.1 \[I\]). `None` when the SPS is cut short before the VUI flag.
pub(crate) fn parse_sps_dts_info(sps_nal: &[u8]) -> Option<SpsDtsInfo> {
    #[cfg(test)]
    SPS_PARSED_BYTES.with(|c| c.set(c.get() + sps_nal.len()));
    let raw = sps_nal.get(1..)?;
    let rbsp = unescape_ebsp(raw, raw.len());
    let mut r = BitReader::new(&rbsp);
    let head = read_sps_head(&mut r)?;
    // constraint_set3_flag is the 4th flag bit (constraint_set0 is the MSB).
    let constraint_set3 = head.constraint_flags & 0x10 != 0;
    if SPS_CHROMA_PROFILES.contains(&head.profile_idc) {
        r.read_bit()?; // qpprime_y_zero_transform_bypass_flag
        if r.read_bit()? == 1 {
            // seq_scaling_matrix_present_flag: 8 lists, or 12 for 4:4:4.
            let lists = if head.chroma_format_idc != 3 { 8 } else { 12 };
            for i in 0..lists {
                if r.read_bit()? == 1 {
                    skip_scaling_list(&mut r, if i < 6 { 16 } else { 64 })?;
                }
            }
        }
    }
    let log2_max_frame_num = r.read_ue()?.saturating_add(4);
    if log2_max_frame_num > 16 {
        return None; // log2_max_frame_num_minus4 is 0..=12
    }
    let pic_order_cnt_type = r.read_ue()?;
    let mut poc_lsb_bits = None;
    match pic_order_cnt_type {
        0 => {
            // log2_max_pic_order_cnt_lsb_minus4 + 4, 4..=16
            poc_lsb_bits = Some(r.read_ue()?.saturating_add(4)).filter(|&n| n <= 16);
        }
        1 => {
            r.read_bit()?; // delta_pic_order_always_zero_flag
            r.read_se()?; // offset_for_non_ref_pic
            r.read_se()?; // offset_for_top_to_bottom_field
            let cycle = r.read_ue()?; // num_ref_frames_in_pic_order_cnt_cycle, 0..=255
            if cycle > 255 {
                return None;
            }
            for _ in 0..cycle {
                r.read_se()?; // offset_for_ref_frame[i]
            }
        }
        _ => {}
    }
    r.read_ue()?; // max_num_ref_frames
    r.read_bit()?; // gaps_in_frame_num_value_allowed_flag
    let width_mbs = r.read_ue()?.saturating_add(1);
    let height_map_units = r.read_ue()?.saturating_add(1);
    let frame_mbs_only = r.read_bit()? == 1;
    if !frame_mbs_only {
        r.read_bit()?; // mb_adaptive_frame_field_flag
    }
    r.read_bit()?; // direct_8x8_inference_flag
    // left, right, top, bottom
    let mut crop = [0u32; 4];
    if r.read_bit()? == 1 {
        // frame_cropping_flag: four ue(v) offsets.
        for offset in &mut crop {
            *offset = r.read_ue()?;
        }
    }
    let vui_present = r.read_bit()? == 1;
    // A cut-short VUI keeps what it reached; a missing reorder count falls back
    // to the level inference, which is never below max_num_reorder_frames.
    let mut vui = Vui::default();
    if vui_present {
        let _ = parse_vui(&mut r, &mut vui);
    }
    let frame_height_mbs = (2 - frame_mbs_only as u32).saturating_mul(height_map_units);
    let reorder = if let Some(n) = vui.max_num_reorder_frames {
        n
    } else if constraint_set3 && INTRA_PROFILES.contains(&head.profile_idc) {
        0
    } else if pic_order_cnt_type == 2 {
        // POC type 2: output order is decode order.
        0
    } else {
        max_dpb_frames(
            head.profile_idc,
            constraint_set3,
            head.level_idc,
            width_mbs,
            frame_height_mbs,
        )
    };
    Some(SpsDtsInfo {
        reorder,
        log2_max_frame_num,
        frame_mbs_only,
        separate_colour_plane: head.separate_colour_plane,
        poc_lsb_bits,
        frame_period_ticks: vui.frame_period_ticks,
        size: cropped_size(
            (u64::from(width_mbs) * 16, u64::from(frame_height_mbs) * 16),
            crop,
            if head.separate_colour_plane {
                0
            } else {
                head.chroma_format_idc
            },
            if frame_mbs_only { 1 } else { 2 },
        ),
    })
}

/// VUI values [`parse_sps_dts_info`] keeps.
#[derive(Default)]
struct Vui {
    frame_period_ticks: Option<i64>,
    max_num_reorder_frames: Option<u32>,
}

// scaling_list(sizeOfScalingList) (H.264 §7.3.2.1.1.1): only delta_scale se(v) is coded.
fn skip_scaling_list(r: &mut BitReader, size: usize) -> Option<()> {
    let mut last_scale: i64 = 8;
    let mut next_scale: i64 = 8;
    for _ in 0..size {
        if next_scale != 0 {
            let delta_scale = r.read_se()?;
            next_scale = (last_scale + delta_scale + 256).rem_euclid(256);
        }
        if next_scale != 0 {
            last_scale = next_scale;
        }
    }
    Some(())
}

// vui_parameters() (H.264 E.1.1 [I]), filling `out` as fields are reached.
fn parse_vui(r: &mut BitReader, out: &mut Vui) -> Option<()> {
    skip_vui_head(r)?;
    if r.read_bit()? == 1 {
        // timing_info_present_flag
        let period = read_vui_period(r, 2)?;
        r.read_bit()?; // fixed_frame_rate_flag
        out.frame_period_ticks = period;
    }
    let nal_hrd = r.read_bit()? == 1;
    if nal_hrd {
        skip_hrd_parameters(r)?;
    }
    let vcl_hrd = r.read_bit()? == 1;
    if vcl_hrd {
        skip_hrd_parameters(r)?;
    }
    if nal_hrd || vcl_hrd {
        r.read_bit()?; // low_delay_hrd_flag
    }
    r.read_bit()?; // pic_struct_present_flag
    if r.read_bit()? == 1 {
        // bitstream_restriction_flag
        r.read_bit()?; // motion_vectors_over_pic_boundaries_flag
        r.read_ue()?; // max_bytes_per_pic_denom
        r.read_ue()?; // max_bits_per_mb_denom
        r.read_ue()?; // log2_max_mv_length_horizontal
        r.read_ue()?; // log2_max_mv_length_vertical
        let max_num_reorder_frames = r.read_ue()?;
        r.read_ue()?; // max_dec_frame_buffering
        out.max_num_reorder_frames = Some(max_num_reorder_frames);
    }
    Some(())
}

// hrd_parameters() (H.264 E.1.2 [I]), skipped field by field.
fn skip_hrd_parameters(r: &mut BitReader) -> Option<()> {
    let cpb_cnt_minus1 = r.read_ue()?;
    if cpb_cnt_minus1 > 31 {
        return None; // cpb_cnt_minus1 is 0..=31
    }
    r.read_bits(8)?; // bit_rate_scale u(4), cpb_size_scale u(4)
    for _ in 0..=cpb_cnt_minus1 {
        r.read_ue()?; // bit_rate_value_minus1
        r.read_ue()?; // cpb_size_value_minus1
        r.read_bit()?; // cbr_flag
    }
    // initial_cpb_removal_delay_length_minus1, cpb_removal_delay_length_minus1,
    // dpb_output_delay_length_minus1, time_offset_length: u(5) each.
    r.read_bits(20)?;
    Some(())
}

// MaxDpbFrames = Min(MaxDpbMbs / (PicWidthInMbs · FrameHeightInMbs), 16) (H.264 A.3.1 [I]).
// Level 1b is level_idc 11 + constraint_set3 on Baseline/Main/Extended, or level_idc 9.
// An unknown level, or one too low for the picture size, infers 16.
fn max_dpb_frames(profile_idc: u32, set3: bool, level_idc: u32, w_mbs: u32, h_mbs: u32) -> u32 {
    let level_1b =
        level_idc == 9 || (level_idc == 11 && set3 && matches!(profile_idc, 66 | 77 | 88));
    let max_dpb_mbs: u32 = match level_idc {
        _ if level_1b => 396,
        10 => 396,
        11 => 900,
        12 | 13 | 20 => 2376,
        21 => 4752,
        22 | 30 => 8100,
        31 => 18000,
        32 => 20480,
        40 | 41 => 32768,
        42 => 34816,
        50 => 110400,
        51 | 52 => 184320,
        60..=62 => 696320,
        _ => return MAX_DPB_FRAMES,
    };
    let frame_mbs = w_mbs.saturating_mul(h_mbs);
    if frame_mbs == 0 {
        return MAX_DPB_FRAMES;
    }
    match max_dpb_mbs / frame_mbs {
        0 => MAX_DPB_FRAMES,
        n => n.min(MAX_DPB_FRAMES),
    }
}

/// First-slice-header fields that decide field pairing (H.264 §7.3.3 \[I\]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct SliceFieldInfo {
    /// `first_mb_in_slice`: 0 starts a new picture.
    pub first_mb: u32,
    /// `frame_num`, `log2_max_frame_num` bits wide.
    pub frame_num: u32,
    /// `Some(bottom_field_flag)` for a field picture, `None` for a frame.
    pub field: Option<bool>,
}

// Everything read of a slice header fits well inside 32 RBSP octets.
const SLICE_HEADER_OCTETS: usize = 32;

/// Read `first_mb_in_slice`, `frame_num` and `field_pic_flag`/`bottom_field_flag`
/// from a coded slice NAL (1-byte header included), after emulation prevention is
/// removed. `sps` supplies the header layout; `None` when the header is cut short.
pub(crate) fn parse_slice_field_info(nal: &[u8], sps: &SpsDtsInfo) -> Option<SliceFieldInfo> {
    let hdr = unescape_ebsp(nal.get(1..)?, SLICE_HEADER_OCTETS);
    read_slice_fields(&mut BitReader::new(&hdr), sps)
}

// A slice header up to and with bottom_field_flag (H.264 §7.3.3).
fn read_slice_fields(r: &mut BitReader, sps: &SpsDtsInfo) -> Option<SliceFieldInfo> {
    let first_mb = r.read_ue()?;
    r.read_ue()?; // slice_type
    r.read_ue()?; // pic_parameter_set_id
    if sps.separate_colour_plane {
        r.skip_bits(2)?; // colour_plane_id
    }
    let frame_num = r.read_bits(sps.log2_max_frame_num)?;
    let field = if !sps.frame_mbs_only && r.read_bit()? == 1 {
        Some(r.read_bit()? == 1) // bottom_field_flag
    } else {
        None
    };
    Some(SliceFieldInfo {
        first_mb,
        frame_num,
        field,
    })
}

#[cfg(test)]
#[path = "h264_tests.rs"]
mod tests;
