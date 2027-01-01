//! Matroska (MKV) muxer.
//!
//! Writes EBML header, Segment with tracks, clusters, and cues.
//! Designed for streaming writes: clusters are written as data arrives,
//! cues and seek head are finalized at the end.

use super::decode_ts::{DtsCounters, DtsDeriver};
use super::ebml;
// Clip-boundary timeline-continuity corrector — shared verbatim with the
// `demux://` sink.
use super::timeline::TimelineContinuity;
use crate::disc::{
    AudioStream, Chapter, Codec, CodecKind, ColorSpace, HdrFormat, SubtitleStream, VideoStream,
};
// Production code reaches resolutions only through `VideoStream::resolution`;
// the fixtures below name the variants directly.
#[cfg(test)]
use crate::disc::Resolution;
use std::collections::VecDeque;
use std::io::{self, Seek, Write};

// ── CICP colour codes (ITU-T H.273) ──────────────────────────────────────────
// Matroska's Colour element (RFC 9559) carries Matrix/Transfer/Primaries verbatim as
// ITU-T H.273 CICP code-points; named constants keep each value traceable to the spec table.

/// ColourPrimaries = 1 (BT.709 / sRGB) — ITU-T H.273 Table 2.
const CICP_PRIMARIES_BT709: u8 = 1;
/// ColourPrimaries = 5 (BT.470 System B/G — PAL/SECAM SD) — ITU-T H.273 Table 2.
const CICP_PRIMARIES_BT470BG: u8 = 5;
/// ColourPrimaries = 6 (BT.601-525 / SMPTE 170M — NTSC SD) — ITU-T H.273 Table 2.
const CICP_PRIMARIES_BT601_525: u8 = 6;
/// ColourPrimaries = 9 (BT.2020 / BT.2100) — ITU-T H.273 Table 2.
const CICP_PRIMARIES_BT2020: u8 = 9;
/// ColourPrimaries = 2 ("unspecified" — colorimetry unknown) — ITU-T H.273
/// Table 2.
const CICP_PRIMARIES_UNSPECIFIED: u8 = 2;

/// TransferCharacteristics = 1 (BT.709) — ITU-T H.273 Table 3.
const CICP_TRANSFER_BT709: u8 = 1;
/// TransferCharacteristics = 5 (BT.470 System B/G) — ITU-T H.273 Table 3.
const CICP_TRANSFER_BT470BG: u8 = 5;
/// TransferCharacteristics = 6 (BT.601-525 / SMPTE 170M) — ITU-T H.273 Table 3.
const CICP_TRANSFER_BT601_525: u8 = 6;
/// TransferCharacteristics = 14 (BT.2020 10-bit, SDR) — ITU-T H.273 Table 3.
const CICP_TRANSFER_BT2020_10: u8 = 14;
/// TransferCharacteristics = 16 (SMPTE ST 2084 / PQ — HDR10/HDR10+/DV) — ITU-T
/// H.273 Table 3.
const CICP_TRANSFER_PQ: u8 = 16;
/// TransferCharacteristics = 18 (ARIB STD-B67 / Hybrid Log-Gamma) — ITU-T H.273
/// Table 3.
const CICP_TRANSFER_HLG: u8 = 18;
/// TransferCharacteristics = 2 ("unspecified" — transfer unknown) — ITU-T H.273
/// Table 3.
const CICP_TRANSFER_UNSPECIFIED: u8 = 2;

/// MatrixCoefficients = 1 (BT.709) — ITU-T H.273 Table 4.
const CICP_MATRIX_BT709: u8 = 1;
/// MatrixCoefficients = 5 (BT.470 System B/G) — ITU-T H.273 Table 4.
const CICP_MATRIX_BT470BG: u8 = 5;
/// MatrixCoefficients = 6 (BT.601-525 / SMPTE 170M) — ITU-T H.273 Table 4.
const CICP_MATRIX_BT601_525: u8 = 6;
/// MatrixCoefficients = 9 (BT.2020 non-constant luminance) — ITU-T H.273 Table 4.
const CICP_MATRIX_BT2020NC: u8 = 9;
/// MatrixCoefficients = 2 ("unspecified" — matrix unknown) — ITU-T H.273 Table 4.
const CICP_MATRIX_UNSPECIFIED: u8 = 2;

/// Matroska Colour/Range = 1 (broadcast / studio-swing "limited" range). RFC
/// 9559 Range element. (0 = unspecified, 2 = full.)
const COLOUR_RANGE_LIMITED: u8 = 1;

/// BlockAddIDType "dvcC" — the DOVIDecoderConfigurationRecord fourcc, big-endian
/// ASCII 'd''v''c''C'. Matroska BlockAdditionMapping/BlockAddIDType for a Dolby
/// Vision configuration record (RFC 9559 + Dolby Vision-in-Matroska spec).
pub(super) const BLOCK_ADD_ID_TYPE_DVCC: u64 = 0x6476_6343;

/// ASCII "dvvC": the same record's type for Dolby Vision profiles above 7.
pub(super) const BLOCK_ADD_ID_TYPE_DVVC: u64 = 0x6476_7643;

// BlockAddIDType "mvcC" — MVCDecoderConfigurationRecord fourcc, big-endian ASCII 'm''v''c''C'.
pub(super) const BLOCK_ADD_ID_TYPE_MVCC: u64 = 0x6D76_6343;

/// BlockAddIDValue for the MVC mapping — the value each per-frame `BlockAddID`
/// references (RFC 9559 requires ≥ 2; 1 is the default plain BlockAdditional).
const BLOCK_ADD_ID_VALUE_MVC: u64 = 2;

// Build an MVCDecoderConfigurationRecord (BlockAddIDExtraData for the mvcC mapping). `None` if
// either param set is absent, too short, or too long.
fn mvc_decoder_config_record(subset_sps: &[u8], pps: &[u8]) -> Option<Vec<u8>> {
    if subset_sps.len() < 4 || subset_sps.len() > 0xFFFF || pps.is_empty() || pps.len() > 0xFFFF {
        return None;
    }
    let mut record = vec![
        1,             // configurationVersion
        subset_sps[1], // AVCProfileIndication (whole MVC stream, from subset SPS)
        subset_sps[2], // profile_compatibility
        subset_sps[3], // AVCLevelIndication
        // complete_representation(1)=1 | explicit_au_track(1)=0 |
        // reserved '1111'(4) | lengthSizeMinusOne(2)=3(11) → 1_0_1111_11 = 0xBF.
        0xBF,
        // reserved '0'(1) | numOfSequenceParameterSets(7)=1 → 0_0000001 = 0x01.
        // NB: distinct from the AVC record's byte[5] (reserved(3)|numSPS(5)).
        0x01,
        (subset_sps.len() >> 8) as u8,
        subset_sps.len() as u8,
    ];
    record.extend_from_slice(subset_sps);
    record.push(1); // numOfPictureParameterSets
    record.push((pps.len() >> 8) as u8);
    record.push(pps.len() as u8);
    record.extend_from_slice(pps);
    Some(record)
}

// Build the CodecPrivate for an MVC base track: avcc + mvcC extension block (Matroska Codec
// Specifications §4.3.9).
fn mvc_codec_private(avcc: &[u8], record: &[u8]) -> Vec<u8> {
    let ext_size = (4 + record.len()) as u32; // "mvcC" (4) + record; = block size − 4
    let mut out = Vec::with_capacity(avcc.len() + 8 + record.len());
    out.extend_from_slice(avcc);
    out.extend_from_slice(&ext_size.to_be_bytes());
    out.extend_from_slice(b"mvcC");
    out.extend_from_slice(record);
    out
}

// CICP (matrix, transfer, primaries, range) of a colour space alone: SDR transfer, limited range.
pub(crate) fn cicp_for_color_space(cs: ColorSpace) -> (u8, u8, u8, u8) {
    match cs {
        // SDR BT.2020 (UHD MPLS dynamic_range 0); the HDR override below selects PQ/HLG.
        ColorSpace::Bt2020 => (
            CICP_MATRIX_BT2020NC,
            CICP_TRANSFER_BT2020_10,
            CICP_PRIMARIES_BT2020,
            COLOUR_RANGE_LIMITED,
        ),
        ColorSpace::Bt709 => (
            CICP_MATRIX_BT709,
            CICP_TRANSFER_BT709,
            CICP_PRIMARIES_BT709,
            COLOUR_RANGE_LIMITED,
        ),
        // PAL SD: BT.470 System B/G matrix/transfer/primaries.
        ColorSpace::Bt470bg => (
            CICP_MATRIX_BT470BG,
            CICP_TRANSFER_BT470BG,
            CICP_PRIMARIES_BT470BG,
            COLOUR_RANGE_LIMITED,
        ),
        // NTSC SD: SMPTE 170M / BT.601-525.
        ColorSpace::Smpte170m => (
            CICP_MATRIX_BT601_525,
            CICP_TRANSFER_BT601_525,
            CICP_PRIMARIES_BT601_525,
            COLOUR_RANGE_LIMITED,
        ),
        // Unknown colorimetry → CICP "unspecified" (2) for matrix/transfer/primaries,
        // limited range (disc norm); MKV and the FVI sidecar both emit 2 so the two
        // sinks of one title agree (matches `Colour::from_color_space`'s Unknown mapping).
        ColorSpace::Unknown => (
            CICP_MATRIX_UNSPECIFIED,
            CICP_TRANSFER_UNSPECIFIED,
            CICP_PRIMARIES_UNSPECIFIED,
            COLOUR_RANGE_LIMITED,
        ),
    }
}

// Resolve a video stream's CICP colour code points (matrix, transfer, primaries, range) with a
// single precedence shared by every sink so they never drift.
pub(crate) fn cicp_for_video(v: &VideoStream) -> (u8, u8, u8, u8) {
    if let Some(c) = v.measured_cicp {
        return (c.matrix, c.transfer, c.primaries, c.range);
    }
    let (m, t, p, r) = cicp_for_color_space(v.color_space);
    // Override the transfer for HDR signalled by the HdrFormat (the coarse enum
    // can't express PQ/HLG). Only applies on the enum fallback; a measured CICP
    // already carries the real transfer and returned above.
    let t = match v.hdr {
        HdrFormat::Hdr10 | HdrFormat::Hdr10Plus | HdrFormat::DolbyVision => CICP_TRANSFER_PQ,
        HdrFormat::Hlg => CICP_TRANSFER_HLG,
        _ => t,
    };
    (m, t, p, r)
}

/// MKV track definition (built from disc stream metadata).
pub struct MkvTrack {
    pub track_type: u64, // 1=video, 2=audio, 17=subtitle
    pub codec_id: &'static str,
    pub language: String,
    pub name: String, // Track name / label (e.g. "English (Lossless)")
    pub codec_private: Option<Vec<u8>>,
    pub is_default: bool,
    pub is_forced: bool,
    // Video-specific
    pub pixel_width: u32,
    pub pixel_height: u32,
    pub default_duration_ns: u64, // nanoseconds per frame (0 = unknown)
    pub display_width: u32,       // display aspect ratio width (0 = same as pixel)
    pub display_height: u32,      // display aspect ratio height (0 = same as pixel)
    // HDR colour metadata
    pub colour_matrix: u8,    // MatrixCoefficients (9=bt2020nc)
    pub colour_transfer: u8,  // TransferCharacteristics (16=smpte2084/PQ)
    pub colour_primaries: u8, // Primaries (9=bt2020)
    pub colour_range: u8,     // Range (1=tv/limited)
    // Scan type. `interlaced` drives FlagInterlaced (0x9A): true → 1
    // (interlaced), false → 2 (progressive). `field_order` (0x9D) is only
    // meaningful when interlaced; `FIELD_ORDER_UNDETERMINED` omits it.
    pub interlaced: bool,
    pub field_order: u8,
    // Audio-specific
    pub sample_rate: f64,
    pub channels: u8,
    pub bit_depth: u8,
    // Dolby Vision: the dvcC (DOVIDecoderConfigurationRecord) for the DV layer,
    // emitted as a BlockAdditionMapping. `None` for non-DV tracks.
    pub dv_config: Option<Vec<u8>>,
    /// HDR10 static metadata measured from the bitstream (HEVC SEI), or `None`
    /// when the stream carried no HDR10 SEI. Set from the first coded picture's
    /// `PictureInfo` at muxer activation (the same deferred path FieldOrder
    /// uses), NOT at construction — the SEI is only known once the elementary
    /// stream is parsed. When `Some`, the serializer emits MasteringMetadata +
    /// MaxCLL/MaxFALL inside Colour; when `None` they are omitted entirely.
    pub hdr10: Option<crate::mux::codec::Hdr10Metadata>,
    /// Blu-ray 3D (MVC): the dependent (right-eye) view's `(subset_sps, pps)`
    /// NAL units, from which the serializer builds the `mvcC`
    /// MVCDecoderConfigurationRecord (ISO/IEC 14496-15 §7.6.2) for the track's
    /// BlockAdditionMapping. `None` for non-3D tracks. Set at muxer activation
    /// from the dependent stream's parameter sets, never at construction. When
    /// `Some`, the per-frame dependent view rides as a `BlockAdditional`. (No
    /// `StereoMode`: RFC 9559 assigns none to MVC-in-BlockAdditional.)
    pub mvc_params: Option<(Vec<u8>, Vec<u8>)>,
}

/// Build a DOVIDecoderConfigurationRecord (dvcC) — 24 bytes — for the Matroska
/// BlockAdditionMapping, with RPU and EL present. `bl_present` is false for a track
/// carrying only EL + RPU (the disc's dual-PID Profile 7 secondary stream, muxed as its
/// own track beside the base layer), per Dolby's MPEG-2 TS spec §7.2.2.
pub fn dolby_vision_config(profile: u8, level: u8, bl_present: bool, bl_compat_id: u8) -> Vec<u8> {
    let mut v = vec![0u8; 24];
    v[0] = 1; // dv_version_major
    v[1] = 0; // dv_version_minor
    // profile(7) | level(6) | rpu_present(1) | el_present(1) | bl_present(1)
    v[2] = ((profile & 0x7F) << 1) | ((level >> 5) & 0x01);
    v[3] = ((level & 0x1F) << 3) | (1 << 2) | (1 << 1) | u8::from(bl_present);
    v[4] = (bl_compat_id & 0x0F) << 4;
    // v[5..24] reserved = 0
    v
}

// Dolby Vision level for a disc Profile 7 title: the base layer is always 3840x2160 (the
// DV-tagged stream is often the 1080p EL), so the level follows the frame rate alone
// (Dolby Vision Profiles and Levels: 6 = 2160p24, 7 = p30, 8 = p48, 9 = p60).
fn dv_level_2160p(num: u32, den: u32) -> u8 {
    let (num, den) = (u64::from(num), u64::from(den.max(1)));
    if num == 0 {
        return 6;
    }
    [24, 30, 48]
        .iter()
        .position(|&max| num <= max * den)
        .map_or(9, |i| 6 + i as u8)
}

/// SEI chromaticity unit (Rec. ITU-T H.265 D.3.28): `display_primaries_*` and
/// `white_point_*` are in increments of 0.00002. Matroska chromaticity elements
/// are floats in the [0, 1] range, so the conversion is `value * 0.00002`.
const HDR10_CHROMATICITY_UNIT: f64 = 0.00002;
/// SEI luminance unit (Rec. ITU-T H.265 D.3.28): `max/min_display_mastering_
/// luminance` are in increments of 0.0001 cd/m². Matroska Luminance elements are
/// floats in cd/m², so the conversion is `value * 0.0001`.
const HDR10_LUMINANCE_UNIT: f64 = 0.0001;

// Emit the HDR10 static-metadata children of Colour: MasteringMetadata + MaxCLL/MaxFALL. Called
// only when measured from bitstream SEI.
fn write_hdr10<W: Write + Seek>(w: &mut W, h: &crate::mux::codec::Hdr10Metadata) -> io::Result<()> {
    let chroma = |v: u16| -> f64 { v as f64 * HDR10_CHROMATICITY_UNIT };
    let lum = |v: u32| -> f64 { v as f64 * HDR10_LUMINANCE_UNIT };

    let mm_pos = ebml::start_master(w, ebml::MASTERING_METADATA)?;
    // SEI index 2 = Red, 0 = Green, 1 = Blue.
    ebml::write_float(
        w,
        ebml::PRIMARY_R_CHROMATICITY_X,
        chroma(h.display_primaries_x[2]),
    )?;
    ebml::write_float(
        w,
        ebml::PRIMARY_R_CHROMATICITY_Y,
        chroma(h.display_primaries_y[2]),
    )?;
    ebml::write_float(
        w,
        ebml::PRIMARY_G_CHROMATICITY_X,
        chroma(h.display_primaries_x[0]),
    )?;
    ebml::write_float(
        w,
        ebml::PRIMARY_G_CHROMATICITY_Y,
        chroma(h.display_primaries_y[0]),
    )?;
    ebml::write_float(
        w,
        ebml::PRIMARY_B_CHROMATICITY_X,
        chroma(h.display_primaries_x[1]),
    )?;
    ebml::write_float(
        w,
        ebml::PRIMARY_B_CHROMATICITY_Y,
        chroma(h.display_primaries_y[1]),
    )?;
    ebml::write_float(w, ebml::WHITE_POINT_CHROMATICITY_X, chroma(h.white_point_x))?;
    ebml::write_float(w, ebml::WHITE_POINT_CHROMATICITY_Y, chroma(h.white_point_y))?;
    ebml::write_float(
        w,
        ebml::LUMINANCE_MAX,
        lum(h.max_display_mastering_luminance),
    )?;
    ebml::write_float(
        w,
        ebml::LUMINANCE_MIN,
        lum(h.min_display_mastering_luminance),
    )?;
    ebml::end_master(w, mm_pos)?;

    // Optional, independent Colour children (RFC 9559): absent SEI → element omitted.
    if let Some(cll) = h.max_content_light_level {
        ebml::write_uint(w, ebml::MAX_CLL, cll as u64)?;
    }
    if let Some(fall) = h.max_pic_average_light_level {
        ebml::write_uint(w, ebml::MAX_FALL, fall as u64)?;
    }
    Ok(())
}

// RFC 9559 §12 Language is ISO 639-2; empty means "no language stated" → `und`. Single decision
// point so every scanner doesn't repeat the default.
pub(crate) fn language_or_und(lang: &str) -> String {
    if lang.is_empty() {
        "und".to_string()
    } else {
        lang.to_string()
    }
}

/// Matroska CodecID for `codec` carried as a `kind` track, or `None` when Matroska has no ID
/// for it here (text subtitles, whose payload is not in Matroska block form; `Unknown`; a codec
/// of another kind). Exhaustive, so a new `Codec` variant must be mapped or refused here.
fn codec_id(codec: Codec, kind: CodecKind) -> Option<&'static str> {
    // `A_DTS` is the sole registered ID for the whole DTS family; players tell core/HD-HRA/
    // HD-MA apart from the bitstream. Unregistered `A_DTS/MA`/`A_DTS/HR` break strict parsers.
    let id = match codec {
        Codec::H264 => ebml::CODEC_H264,
        Codec::Hevc => ebml::CODEC_HEVC,
        Codec::Vc1 => ebml::CODEC_VC1,
        Codec::Mpeg2 => ebml::CODEC_MPEG2,
        Codec::Mpeg1 => ebml::CODEC_MPEG1,
        Codec::Av1 => ebml::CODEC_AV1,
        Codec::Ac3 => ebml::CODEC_AC3,
        Codec::Ac3Plus => ebml::CODEC_EAC3,
        Codec::TrueHd => ebml::CODEC_TRUEHD,
        Codec::DtsHdMa | Codec::DtsHdHr | Codec::Dts => ebml::CODEC_DTS,
        Codec::Lpcm => ebml::CODEC_PCM_BE,
        Codec::Aac => ebml::CODEC_AAC,
        Codec::Mp2 => ebml::CODEC_MP2,
        Codec::Mp3 => ebml::CODEC_MP3,
        Codec::Flac => ebml::CODEC_FLAC,
        Codec::Opus => ebml::CODEC_OPUS,
        Codec::Pgs => ebml::CODEC_PGS,
        Codec::DvdSub => ebml::CODEC_VOBSUB,
        Codec::Srt | Codec::Ssa | Codec::Unknown(_) => return None,
    };
    (codec.kind() == kind).then_some(id)
}

/// Whether `s` has a Matroska CodecID, i.e. whether `mkv://` carries it.
pub(crate) fn is_mappable(s: &crate::disc::Stream) -> bool {
    match s {
        crate::disc::Stream::Video(v) => codec_id(v.codec, CodecKind::Video).is_some(),
        crate::disc::Stream::Audio(a) => codec_id(a.codec, CodecKind::Audio).is_some(),
        crate::disc::Stream::Subtitle(t) => codec_id(t.codec, CodecKind::Subtitle).is_some(),
    }
}

// The pre-mux plan's reason `mkv://` leaves stream `s` out: no Matroska CodecID.
pub(crate) fn fit_refusal(s: &crate::disc::Stream) -> Option<super::fit::SkipReason> {
    use super::fit::SkipReason;
    (!is_mappable(s)).then_some(match s {
        crate::disc::Stream::Video(_) => SkipReason::UnmappableVideo,
        crate::disc::Stream::Audio(_) => SkipReason::UnmappableAudio,
        crate::disc::Stream::Subtitle(_) => SkipReason::UnmappableSubtitle,
    })
}

// Test shorthands for [`MkvTrack::from_stream`] on a stream known to be mappable.
#[cfg(test)]
impl MkvTrack {
    pub fn video(v: &VideoStream) -> Self {
        Self::try_video(v).expect("mappable video codec")
    }
    pub fn audio(a: &AudioStream) -> Self {
        Self::try_audio(a).expect("mappable audio codec")
    }
    pub fn subtitle(s: &SubtitleStream) -> Self {
        Self::try_subtitle(s).expect("mappable subtitle codec")
    }
}

impl MkvTrack {
    /// Build the track for a title stream, or `None` when its codec has no Matroska CodecID
    /// (the stream is then left out rather than declared under another codec's ID).
    pub(crate) fn from_stream(s: &crate::disc::Stream) -> Option<Self> {
        match s {
            crate::disc::Stream::Video(v) => Self::try_video(v),
            crate::disc::Stream::Audio(a) => Self::try_audio(a),
            crate::disc::Stream::Subtitle(t) => Self::try_subtitle(t),
        }
    }

    // Video track: language `und`, colour from `cicp_for_video`, and, for a disc's Dolby
    // Vision enhancement layer, a dvcC BlockAdditionMapping.
    fn try_video(v: &VideoStream) -> Option<Self> {
        let codec_id = codec_id(v.codec, CodecKind::Video)?;
        // Unknown resolution: (0, 0), nothing is fabricated. PixelWidth and PixelHeight are
        // mandatory in a Video element (RFC 9559), so the writer then leaves out the whole
        // element, and the colour and scan type in it.
        let (w, h) = v.resolution.pixels().unwrap_or((0, 0));
        let (num, den) = v.frame_rate.as_fraction();
        let default_duration_ns = if num > 0 {
            (1_000_000_000u64 * den as u64) / num as u64
        } else {
            0
        };
        // CICP (matrix, transfer, primaries, range) — ITU-T H.273 code points.
        // Derived by the single shared resolver so every sink (this muxer, the
        // FVI sidecar in `videomap.rs`) reports identical code points.
        let (matrix, transfer, primaries, range) = cicp_for_video(v);
        // HD/UHD/BD is square-pixel so display == pixel. DVD (720x480/576) is
        // anamorphic — coded pixels aren't square, so derive width from the DAR
        // (e.g. 720x576 16:9 -> 1024x576) or players show 5:4/3:2 instead of 16:9.
        let (display_width, display_height) = match v.display_aspect {
            // u64: a caller-supplied ratio must not overflow; an unrepresentable width keeps (w, h).
            Some((an, ad)) if an > 0 && ad > 0 && h > 0 => {
                let dw = (u64::from(h) * u64::from(an) + u64::from(ad) / 2) / u64::from(ad);
                u32::try_from(dw).map_or((w, h), |dw| (dw, h))
            }
            _ => (w, h),
        };
        if v.hdr == HdrFormat::DolbyVision && !v.secondary {
            tracing::warn!(
                target: "mux",
                pid = v.pid,
                "Dolby Vision profile of the source track is unknown; the MKV track is not signalled as Dolby Vision"
            );
        }
        Some(Self {
            track_type: ebml::TRACK_TYPE_VIDEO,
            codec_id,
            language: "und".into(),
            name: v.label.to_string(),
            codec_private: None,
            is_default: !v.secondary,
            is_forced: false,
            pixel_width: w,
            pixel_height: h,
            default_duration_ns,
            display_width,
            display_height,
            colour_matrix: matrix,
            colour_transfer: transfer,
            colour_primaries: primaries,
            colour_range: range,
            interlaced: v.resolution.is_interlaced(),
            // FieldOrder is a bitstream property the IFO/MPLS scan can't know, so it
            // defaults to UNDETERMINED here; `MkvStream` sets the MEASURED value from
            // the first coded picture. Still UNDETERMINED at mux time = logged, never faked.
            field_order: ebml::FIELD_ORDER_UNDETERMINED,
            // DefaultDecodedFieldDuration is not written: with it, Windows Explorer reported half the
            // frame rate, or "Variable". The elementary stream already signals interlace.
            sample_rate: 0.0,
            channels: 0,
            bit_depth: 0,
            // The disc's DV track is its EL + RPU stream beside the HDR10 base track: no BL, and
            // the BL's compatibility id (6, UHD BD HDR10 base), as Dolby TS §7.2.2 gives. A
            // primary DV track's profile is not carried on the stream, so none is claimed.
            dv_config: (v.hdr == HdrFormat::DolbyVision && v.secondary)
                .then(|| dolby_vision_config(7, dv_level_2160p(num, den), false, 6)),
            // HDR10 static metadata is measured from the HEVC SEI at mux time, not known
            // at construction; the mux stream sets it before the header is written
            // (same deferred path FieldOrder uses). `None` here -> omitted unless seen.
            hdr10: None,
            mvc_params: None,
        })
    }

    // Audio track; every DTS family member maps to the single registered `A_DTS`.
    fn try_audio(a: &AudioStream) -> Option<Self> {
        let codec_id = codec_id(a.codec, CodecKind::Audio)?;
        // Unknown sample rate/channels -> accessors return 0, so the serializer omits
        // SamplingFrequency/Channels rather than writing a fabricated 48kHz/6ch value.
        let sr = a.sample_rate.hz();
        let ch = a.channels.count();

        let name = a.label.to_string();

        Some(Self {
            track_type: ebml::TRACK_TYPE_AUDIO,
            codec_id,
            language: language_or_und(&a.language),
            name,
            codec_private: None,
            is_default: !a.secondary,
            is_forced: false,
            pixel_width: 0,
            pixel_height: 0,
            default_duration_ns: 0,
            display_width: 0,
            display_height: 0,
            colour_matrix: 0,
            colour_transfer: 0,
            colour_primaries: 0,
            colour_range: 0,
            interlaced: false,
            field_order: ebml::FIELD_ORDER_UNDETERMINED,
            sample_rate: sr,
            channels: ch,
            // Matroska requires BitDepth for `A_PCM/INT/*`. 24 unless the parser's
            // codec_private says the source was 16-bit (set by `MkvStream`).
            bit_depth: if a.codec == Codec::Lpcm { 24 } else { 0 },
            dv_config: None,
            hdr10: None,
            mvc_params: None,
        })
    }

    // Subtitle track (PGS or VobSub); `codec_data` (the VobSub `.idx` palette header) becomes
    // the CodecPrivate and the forced flag is propagated.
    fn try_subtitle(s: &SubtitleStream) -> Option<Self> {
        let codec_id = codec_id(s.codec, CodecKind::Subtitle)?;
        Some(Self {
            track_type: ebml::TRACK_TYPE_SUBTITLE,
            codec_id,
            language: language_or_und(&s.language),
            name: String::new(),
            codec_private: s.codec_data.as_deref().map(<[u8]>::to_vec),
            is_default: false,
            is_forced: s.forced,
            pixel_width: 0,
            pixel_height: 0,
            default_duration_ns: 0,
            display_width: 0,
            display_height: 0,
            colour_matrix: 0,
            colour_transfer: 0,
            colour_primaries: 0,
            colour_range: 0,
            interlaced: false,
            field_order: ebml::FIELD_ORDER_UNDETERMINED,
            sample_rate: 0.0,
            channels: 0,
            bit_depth: 0,
            dv_config: None,
            hdr10: None,
            mvc_params: None,
        })
    }
}

/// Cue point for seeking.
struct CuePoint {
    timestamp_ticks: i64, // TimestampScale ticks
    track: usize,
    cluster_pos: u64, // relative to Segment start
}

// Most size and duration patches held for `finish()`. A full list is written out at once;
// a film has at most some tens of thousands.
const MAX_HELD_PATCHES: usize = 1 << 16;
// Most cues held: 145 hours at the closest spacing of 2 s. Past it every second one is dropped.
const MAX_CUES: usize = 1 << 18;

// Bytes of one Seek entry the SeekHead reserves: a fixed-width SeekID and SeekPosition.
const SEEK_ENTRY_LEN: usize = 21;

/// SeekHead entry that needs its 8-byte SeekPosition back-patched after Cues are written.
struct SeekPositionFixup {
    target_id: u32,
    value_offset: u64, // absolute file offset of the 8-byte SeekPosition value
}

/// Per-track state keyed by muxer track index: one slot per track instead of a hashed
/// map, since the frame path consults several on every frame. Iterates in track order.
struct TrackMap<V> {
    slots: Vec<Option<(usize, V)>>,
    len: usize,
}

impl<V> TrackMap<V> {
    fn new() -> Self {
        Self {
            slots: Vec::new(),
            len: 0,
        }
    }

    fn get(&self, track: &usize) -> Option<&V> {
        self.slots.get(*track)?.as_ref().map(|(_, v)| v)
    }

    fn get_mut(&mut self, track: &usize) -> Option<&mut V> {
        self.slots.get_mut(*track)?.as_mut().map(|(_, v)| v)
    }

    fn insert(&mut self, track: usize, value: V) -> Option<V> {
        if self.slots.len() <= track {
            self.slots.resize_with(track + 1, || None);
        }
        let old = self.slots[track].replace((track, value)).map(|(_, v)| v);
        self.len += usize::from(old.is_none());
        old
    }

    fn remove(&mut self, track: &usize) -> Option<V> {
        let old = self.slots.get_mut(*track)?.take().map(|(_, v)| v);
        self.len -= usize::from(old.is_some());
        old
    }

    fn is_empty(&self) -> bool {
        self.len == 0
    }

    fn values(&self) -> impl Iterator<Item = &V> {
        self.slots.iter().filter_map(|s| s.as_ref().map(|(_, v)| v))
    }

    fn iter_mut(&mut self) -> impl Iterator<Item = (&usize, &mut V)> {
        self.slots
            .iter_mut()
            .filter_map(|s| s.as_mut().map(|(k, v)| (&*k, v)))
    }
}

/// A `Write` over the muxer's writer that advances the muxer's logical position.
struct Tally<'a, W> {
    w: &'a mut W,
    pos: &'a mut u64,
}

impl<W: Write> Write for Tally<'_, W> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let n = self.w.write(buf)?;
        *self.pos += n as u64;
        Ok(n)
    }

    fn write_all(&mut self, buf: &[u8]) -> io::Result<()> {
        self.w.write_all(buf)?;
        *self.pos += buf.len() as u64;
        Ok(())
    }

    fn flush(&mut self) -> io::Result<()> {
        self.w.flush()
    }
}

/// MKV muxer. Call `write_frame_at_with_padding` for each frame, then `finish` at the end.
pub struct MkvMuxer<W: Write + Seek> {
    writer: W,
    segment_start: u64,
    cluster_open: bool,
    cluster_pos: u64,
    cluster_size_pos: u64,
    /// Offset of the next byte written, kept by the frame path (every write goes through
    /// `Tally`) so it never asks the writer: on a `BufWriter<File>` that is a flush and
    /// an lseek. Patches seek back here.
    pos: u64,
    /// `(size field offset, body size)` of every closed Cluster, written by `finish()` or
    /// when the list is full. Until then a Cluster carries the EBML unknown size, so a
    /// cut-short file still parses.
    cluster_sizes: Vec<(u64, u64)>,
    cluster_ts_ticks: i64,
    /// Reusable scratch buffer for ONE BlockGroup's head and trailer, not its payloads: the
    /// frame and an MVC dependent AU are written from their own slices (`write_block_group`).
    /// Built in memory, the group's size is known before it reaches the file, so there is no
    /// back-patch seek. Kept on the muxer so the allocation is made once, not per frame.
    block_group_buf: Vec<u8>,
    base_pts_ticks: Option<i64>,
    /// Last block timecode (TimestampScale ticks, relative to base_pts) written
    /// PER TRACK, to enforce strictly-monotonic per-track timestamps —
    /// players and decoders reject non-monotonic DTS, and some audio PES PTS land on
    /// the same tick (or tick back one from rounding).
    last_pts_ticks: TrackMap<i64>,
    /// Per-track-index flag: true if the track is video. The strictly-monotonic
    /// block-timestamp nudge must be skipped for EVERY video track stamped with PTS
    /// (all but a VfW one, see `vfw_dts`), not just track 0 — a title can carry a
    /// second video track (e.g. a Dolby Vision enhancement layer at index 1) whose
    /// B-frame PTS is just as legitimately non-monotonic. Keying the exemption on
    /// track type (not index) keeps that EL's true PTS instead of clobbering it.
    track_is_video: Vec<bool>,
    /// Per-track-index flag: true if the track is a subtitle track
    /// (`track_type == 17`). A subtitle block must NEVER be written as a bare
    /// `SimpleBlock`: subtitle tracks carry no `DefaultDuration`, so without a
    /// `BlockDuration` a demuxer has nothing to bound the cue and ffmpeg reports
    /// "Timestamps are unset in a packet for stream N" (issue #52). Keyed on
    /// track type (mirroring `track_is_video`) so the invariant holds for every
    /// subtitle track — including a sparse forced-narrative second track.
    track_is_subtitle: Vec<bool>,
    /// Per-track-index flag: true for an `S_VOBSUB` track, whose SPU carries its
    /// own display duration.
    track_is_vobsub: Vec<bool>,
    /// Index of the PRIMARY video track — the first track whose type is video.
    /// This (not the literal index 0) is the clip-boundary epoch driver: the
    /// M2TS/PMT path orders streams by PMT declaration order and may list an
    /// audio ES before the video ES, so `streams[0]` is not guaranteed to be
    /// the primary video. `None` when the title has no video track (no track
    /// drives epochs).
    primary_video_track: Option<usize>,
    /// Per-track: whether the track declared an `mvcC` BlockAdditionMapping (its
    /// `mvc_params` was set at activation). A `BlockAdditional` with BlockAddID=2
    /// is only conforming when the track carries the matching mapping, so
    /// `write_frame_at_with_padding`'s additional is dropped for a track without it (e.g.
    /// the dependent view's parameter sets were never captured before activation).
    track_has_mvc_mapping: Vec<bool>,
    /// Cross-clip timeline-continuity corrector (clip-boundary PTS rebasing).
    continuity: TimelineContinuity,
    /// The run's counters, told what damaged timestamps cost at finish.
    flush: Option<crate::io::FlushProgress>,
    cues: Vec<CuePoint>,
    /// Cues were dropped to bound memory; said once.
    cues_thinned: bool,
    frame_count: u64,
    /// Frames dropped because no cluster was open yet. With video only a keyframe of the primary
    /// track opens one; without, frames ahead of any held keyframe and held frames older than the
    /// one that opened the output count too. `finish()` fails on `frame_count == 0` and logs this
    /// count; a PARTIAL drop is only logged.
    dropped_pre_cluster: u64,
    /// Audio and subtitles from between a clip's IN and its first usable keyframe, held until
    /// that keyframe opens a cluster. Without video: everything before the first frame that can
    /// open the output.
    pre_key: VecDeque<HeldBlock>,
    /// Without video: the track whose keyframes open every cluster after the first.
    sound_driver: usize,
    /// Per track: DefaultDuration in ns (0 = none).
    default_durations: Vec<u64>,
    pre_key_bytes: usize,
    // Without video: PTS of the first held keyframe that waits at most SOUND_WAIT_NS for the
    // sound driver: sound, or any frame where all tracks are subtitles.
    waits_since_ns: Option<i64>,
    /// Dependent-view units (BlockAdditional) dropped because the track declares no mapping.
    additionals_dropped: u64,
    /// Ticks the timeline origin sits before the first video keyframe.
    origin_lead_ticks: i64,
    /// Per subtitle track: file offset of an open-ended block's 3-byte
    /// BlockDuration value, and that block's timestamp in ticks.
    subtitle_open_end: TrackMap<(u64, i64)>,
    /// `(offset of the 3-byte value, duration in ticks)` of every open-ended block the next
    /// one on its track ended before the cap, written by `finish()` or when the
    /// list is full. Until then the block carries the cap: a seek back here would flush the
    /// write buffer for every subtitle.
    subtitle_ends: Vec<(u64, u64)>,
    seek_fixups: Vec<SeekPositionFixup>,
    /// Absolute file offset of the CUES SeekHead entry (a fixed 21-byte Seek
    /// element). When `finish()` writes no Cues element (zero cue points), this
    /// entry is overwritten with a Void so the SeekHead carries no pointer to a
    /// non-existent / wrong element.
    cues_seek_entry_pos: Option<u64>,
    /// As `cues_seek_entry_pos`, for the Tags entry (no Tags without a duration).
    tags_seek_entry_pos: Option<u64>,
    info_offset: u64,
    tracks_offset: u64,
    chapters_offset: Option<u64>,
    /// Total payload bytes muxed PER TRACK (index = track_idx). Used to emit a
    /// per-track `BPS` statistics tag (bytes*8/duration) at finalize so Windows
    /// shows a bitrate for every track, not just CBR audio.
    track_bytes: Vec<u64>,
    /// Track UIDs in track order (parallels `track_bytes`), for the BPS Targets.
    track_uids: Vec<u64>,
    /// Segment duration in seconds (from `Info`), for the BPS denominator.
    duration_secs: f64,
    /// Byte offset of the DURATION element's 8-byte payload when it was written
    /// as a patch-later placeholder — the source supplied no duration (e.g.
    /// HD-DVD, whose `.MAP` timemaps are not parsed). `None` when a real duration
    /// was written up-front. Back-patched at `finish()` from the muxed timeline.
    duration_patch_pos: Option<u64>,
    /// Highest block end (TimestampScale ticks) per track, without those proved damaged;
    /// the largest is the muxed runtime, for the DURATION placeholder.
    max_block_ticks: Vec<i64>,
    /// Time of the last cue on a cluster-driving keyframe (ticks).
    last_key_cue_ticks: Option<i64>,
    /// Timestamp (TimestampScale ticks) of the last video keyframe written on the
    /// video track. A non-keyframe frame written as a BlockGroup needs a
    /// `ReferenceBlock` so players don't mistake it for a keyframe, and it must
    /// reference a keyframe on its OWN track.
    ///
    /// Per track, not global: the ReferenceBlock is emitted for ANY video track,
    /// so a single global value made a secondary video track's non-keyframe point
    /// at a keyframe on a different track (or at 0, a self-reference, when the
    /// primary had not produced one yet). Indexed by `track_idx`.
    last_video_keyframe_ticks: Vec<Option<i64>>,
    /// Per AC-3, E-AC-3, MP2, DTS and TrueHD track: what its bitstream says about the channel
    /// count the header states, which an IFO or a playlist may have wrong or not at all.
    /// See [`ChannelFixup`].
    channel_fixups: TrackMap<ChannelFixup>,
    /// Deferred PGS forced-subtitle detection. A PGS subtitle track reserves a
    /// 1-byte `FlagForced` value up-front; as its display sets are written, the
    /// track is judged forced iff it displayed at least one subtitle and EVERY
    /// display set carried the HDMV `forced_on_flag` (a dedicated forced/narrative
    /// track). At `finish()` the reserved byte is promoted to 1 for such tracks —
    /// so forced subs are flagged even on discs without vendor label metadata.
    /// A vendor forced flag is cleared only under the cross-track guard in
    /// `finish()` (see `super::codec::pgs::demotable`).
    pgs_forced_fixups: TrackMap<PgsForcedFixup>,
    /// Deferred `FlagInterlaced` correction. A video track's scan type is written
    /// up-front from the FIRST coded picture, but MPEG-2 `progressive_frame` is a
    /// PER-picture flag (§6.3.10): the first picture (a progressive leader/logo on
    /// an interlaced feature, or an interlaced leader on a progressive one) can
    /// misrepresent the whole title. Each entry records the `FlagInterlaced` byte
    /// offset and the `FieldOrder` element's span, then counts progressive vs
    /// interlaced pictures across the WHOLE track; at `finish()` the byte is
    /// rewritten to the MAJORITY scan (and a now-wrong FieldOrder Void'd).
    flag_interlaced_fixups: TrackMap<FlagInterlacedFixup>,
    /// `--log-level 3` opening-frame capture: the first ~100 coded frames per
    /// track are written (raw) to a `<output>.opening.bin` side file with a
    /// per-frame summary logged, so an opening-GOP / menu / mid-GOP-open issue is
    /// diagnosable from a future log without the disc. `None` on normal runs
    /// (diag off) — the muxer pays nothing.
    opening_capture: Option<crate::diag::OpeningCapture>,
    /// Per track: file offset of a Void reserved for a CodecPrivate that was not
    /// known at header time (AAC), filled by [`Self::set_codec_private`].
    codec_private_reserves: TrackMap<u64>,
    /// Per MPEG-2 video track: the DefaultDuration measured from the kept frames.
    frame_rate_fixups: TrackMap<FrameRateFixup>,
    /// Per track: the DTS deriver of a `V_MS/VFW/FOURCC` video track (VC-1), else `None`.
    /// A VfW-compatibility track stores decode-order timestamps, the AVI convention:
    /// FFmpeg (`matroskadec` `ms_compat`, `matroskaenc` `write_dts`), VLC (`b_dts_only`),
    /// GStreamer and mkvmerge (`m_use_dts` for VC-1) all write and read DTS there. A PTS
    /// in display order reads back as a DTS going backwards at every B-picture.
    vfw_dts: Vec<Option<DtsDeriver>>,
    /// Kept frames of every track, in arrival order, held while a VfW deriver's
    /// start-up window waits for the unit that resolves it.
    dts_hold: VecDeque<HeldBlock>,
    dts_hold_bytes: usize,
    /// Per track: damaged timestamps far ahead, in the PTS a VfW deriver takes (used on a
    /// VfW track only) and in the block timestamps written.
    jumps: Vec<(ForwardJump, ForwardJump)>,
    /// Smallest and largest PTS (ns) in `dts_hold`.
    dts_hold_span: Option<(i64, i64)>,
}

// Deferred DefaultDuration correction for an MPEG-2 video track: the header holds the
// sequence rate (29.97 for NTSC), but soft-telecined film is 23.976 coded frames a second.
// `finish()` rewrites it when the kept frames show another standard rate.
struct FrameRateFixup {
    /// Absolute file offset of the DefaultDuration value, and its byte length.
    value_offset: u64,
    value_len: usize,
    /// The value written up-front, in ns.
    initial_ns: u64,
    frames: u64,
    min_pts_ns: i64,
    max_pts_ns: i64,
    /// Frames that carried a duration, and the sum of those durations.
    timed: u64,
    shown_ns: u64,
    /// Half frames kept: 1 for a field picture on its own, else 2.
    halves: u64,
}

impl FrameRateFixup {
    // The frame period to declare instead of the one written, if the kept frames show one.
    // Their own durations are not stretched by lost pictures; the PTS span is, and serves
    // only when some frame had none.
    fn correction(&self) -> Option<u64> {
        if self.frames < FRAME_RATE_MIN_FRAMES {
            return None;
        }
        let measured = if self.timed == self.frames {
            2.0 * self.shown_ns as f64 / self.halves as f64
        } else {
            self.max_pts_ns.saturating_sub(self.min_pts_ns) as f64 / (self.frames - 1) as f64
        };
        let ns = standard_frame_period_ns(measured, self.initial_ns)?;
        // Only pulldown makes frames longer than declared: 30 to 24, 60 to 30 and 60 to 24.
        let ratio = ns as f64 / self.initial_ns as f64;
        let possible = ratio < 1.005
            || [1.25_f64, 2.0, 2.5]
                .iter()
                .any(|r| (ratio / r - 1.0).abs() <= 0.005);
        (possible && ns != self.initial_ns && uint_len(ns) <= self.value_len).then_some(ns)
    }
}

// Fewest kept frames from which a frame period is measured, by durations or by PTS span.
const FRAME_RATE_MIN_FRAMES: u64 = 120;

// The standard frame period (ns) within 0.5% of `measured`, if any. A rate and its 1000/1001
// partner are both that near: the NTSC one is taken unless 24, 30 or 60 is declared, as
// pulldown turns 30 into 24 and 29.97 into 23.976.
fn standard_frame_period_ns(measured: f64, declared_ns: u64) -> Option<u64> {
    use crate::disc::FrameRate::*;
    let periods = [F23_976, F24, F25, F29_97, F30, F50, F59_94, F60].map(|r| {
        let (num, den) = r.as_fraction();
        (den == 1001, (1_000_000_000u64 * den as u64) / num as u64)
    });
    let whole = [F24, F30, F60]
        .iter()
        .any(|r| 1_000_000_000 / u64::from(r.as_fraction().0) == declared_ns);
    periods
        .into_iter()
        .filter(|&(_, ns)| (measured - ns as f64).abs() <= ns as f64 * 0.005)
        .min_by_key(|&(n, _)| n == whole)
        .map(|(_, ns)| ns)
}

// Bytes `v` needs in big-endian, at least 1. (`ebml::write_uint` uses 8 for any value over
// 32 bits.)
fn uint_len(v: u64) -> usize {
    (8 - (v.leading_zeros() / 8) as usize).max(1)
}

// Bytes reserved for a late AAC CodecPrivate, all in one Void so the Tracks size never
// changes: the most one Void covers. ID (2), size (1-2) and an ASC of up to 125 bytes; one
// that carries a channel layout and its comment (ADTS channel_configuration 0) needs over 13.
const CODEC_PRIVATE_RESERVE: usize = 128;

/// Deferred Channels correction: the track header's `Channels` byte is written up-front from
/// the (unreliable) declared count and rewritten from what the stored stream carries. MP2
/// settles by its own tracker. AC-3, E-AC-3, DTS and TrueHD take the first count read, so a file
/// cut short has one, and settle in `finish()` on the count of the main content
/// ([`ChannelTally`]).
struct ChannelFixup {
    /// Absolute file offset of the 1-byte Channels value in the Tracks element.
    value_offset: u64,
    /// Channel count the IFO or playlist declared; 0 when unknown and the Matroska default
    /// of 1 was written as a placeholder (AC-3, E-AC-3, MP2, DTS and TrueHD).
    claimed: u8,
    /// Channel count currently written at `value_offset`.
    written: u8,
    /// An MP2 track's tracker has settled: no more frames to look at.
    settled: bool,
    /// The counts an AC-3, E-AC-3, DTS or TrueHD track's frames stated.
    tally: ChannelTally,
    /// The core counts of DTS frames whose extension states no total.
    core_tally: ChannelTally,
    /// Which bitstream describes the count.
    source: ChannelSource,
    /// File offset of the 3-byte layout ("5.1") that ends a generated TrueHD track name.
    name_layout: Option<u64>,
}

/// A channel count and how many of its channels are LFE (0 where the source does not say;
/// only TrueHD names need it).
type Layout = (u8, u8);

// The layout text of a generated label for `channels`; always 3 bytes ("7.1"). Named as
// `correct_truehd_stream` names it.
fn layout_text((channels, lfe): Layout) -> Option<String> {
    use crate::disc::AudioChannels;
    let layout = match AudioChannels::from_layout(channels.saturating_sub(lfe), lfe) {
        AudioChannels::Unknown => AudioChannels::from_count(channels),
        named => named,
    };
    let label = crate::labels::generate_audio_label(&Codec::TrueHd, &layout, false);
    let (_, text) = label.rsplit_once(' ')?;
    is_layout_text(text).then(|| text.to_string())
}

// The layout of the first TrueHD major sync in `data`.
fn truehd_layout(data: &[u8]) -> Option<Layout> {
    use super::codec::truehd::{truehd_channels, truehd_lfe, truehd_sync_info_from_stream};
    let info = truehd_sync_info_from_stream(data)?.format_info;
    Some((truehd_channels(info)?, truehd_lfe(info)))
}

fn is_layout_text(text: &str) -> bool {
    matches!(text.as_bytes(), [n, b'.', lfe] if n.is_ascii_digit() && lfe.is_ascii_digit())
}

// Whether `name` is the label this crate generates for a TrueHD track of a known layout, so
// its last 3 bytes may be rewritten. Any other name is the disc's or the user's.
fn is_generated_truehd_name(name: &str) -> bool {
    use crate::labels::{generate_audio_label, generate_audio_label_atmos};
    let unknown = crate::disc::AudioChannels::Unknown;
    name.rsplit_once(' ').is_some_and(|(brand, layout)| {
        is_layout_text(layout)
            && (brand == generate_audio_label(&Codec::TrueHd, &unknown, false)
                || brand == generate_audio_label_atmos(&Codec::TrueHd, &unknown, false))
    })
}

// Frames in a row that must state one channel count before it is taken as content: about
// half a second of AC-3. Fewer are damage or a stray sync word.
const CHANNEL_STRETCH: u32 = 16;

/// Which channel count a track's main content has. A playlist can join clips of different
/// layouts on one track (a stereo bumper, then a 5.1 feature), so the opening clip must not
/// decide. The rule: the count that most frames state, counting only stretches of at least
/// [`CHANNEL_STRETCH`] frames, the larger count on a tie. A track with no such stretch keeps
/// the first count read. Frames that state only a DTS core's count are tallied apart, see
/// [`ChannelTally::main_content`].
#[derive(Default)]
struct ChannelTally {
    first: Option<Layout>,
    /// The largest count two successive frames that state a total stated.
    largest: u8,
    /// The stretch under way: its count and length in frames.
    run: Option<(u8, u32)>,
    /// Frames in long enough stretches, per layout.
    frames: Vec<(Layout, u64)>,
}

impl ChannelTally {
    /// Counts one frame stating `layout`.
    fn add(&mut self, layout: Layout) {
        let channels = layout.0;
        self.first.get_or_insert(layout);
        let len = match self.run {
            Some((c, len)) if c == channels => len.saturating_add(1),
            _ => 1,
        };
        self.run = Some((channels, len));
        // One frame alone may be damage: a count is believed once two successive
        // frames that state a total do.
        if len >= 2 {
            self.largest = self.largest.max(channels);
        }
        if len >= CHANNEL_STRETCH {
            // The frames that opened the stretch count once it proves long enough.
            let n = if len == CHANNEL_STRETCH {
                u64::from(len)
            } else {
                1
            };
            Self::credit(&mut self.frames, layout, n);
        }
    }

    fn credit(frames: &mut Vec<(Layout, u64)>, layout: Layout, n: u64) {
        match frames.iter_mut().find(|(known, _)| *known == layout) {
            Some((_, total)) => *total += n,
            None => frames.push((layout, n)),
        }
    }

    /// The main content's layout: its count, then the layout most frames of that count have.
    /// `core` holds the frames whose extension states no total, so only their core's count is
    /// known: it counts like any other, unless two successive frames that state a total read a
    /// larger count on the track, which shows it to be a part. Known limit: a plain 5.1 DTS
    /// bumper is such a larger count, so a stereo DTS-HD feature that states no total is
    /// declared as 5.1.
    fn main_content(&self, core: &ChannelTally) -> Option<Layout> {
        let mut frames = self.frames.clone();
        for &(layout, n) in core.frames.iter().filter(|f| f.0.0 >= self.largest) {
            Self::credit(&mut frames, layout, n);
        }
        let of_count = |channels: u8| -> u64 {
            let same = frames.iter().filter(|((c, _), _)| *c == channels);
            same.map(|(_, n)| n).sum()
        };
        frames
            .iter()
            .max_by_key(|&&((channels, _), n)| (of_count(channels), channels, n))
            .map(|&(layout, _)| layout)
            .or(self.first)
            .or(core.first)
    }
}

enum ChannelSource {
    /// AC-3 BSI `acmod` + `lfeon`.
    Ac3,
    /// MPEG audio header `mode`, plus a CRC-verified 13818-3 `mc_header` (§2.5.3.1).
    // Not gated on IFO coding mode 3: mode 2 is "MPEG-1 or MPEG-2 without extension bit stream"
    // (EP0867877A2), i.e. ext '0' multichannel; §2.5.3.1's mandatory CRC-check is the gate.
    MpegLayerII(super::codec::mp2_channels::ChannelTracker),
    /// DTS-HD extension substream total, else core `AMODE` + `LFF` + XCh.
    Dts,
    /// TrueHD major sync channel count.
    TrueHd,
    /// E-AC-3 header channels, with its dependent substreams.
    Eac3,
}

/// Deferred PGS forced-subtitle detection state for one PGS subtitle track.
struct PgsForcedFixup {
    /// Absolute file offset of the 1-byte `FlagForced` value in the Tracks element.
    value_offset: u64,
    /// The value written up-front — the scan/vendor-label flag. Kept so
    /// `finish()` can tell a promotion from a demotion and rewrite only the byte
    /// that actually changes.
    initial_forced: bool,
    /// Shared forced-narrative classifier fed the track's display sets. The same
    /// type drives the `info`-time forced probe, so both classify identically.
    tracker: super::codec::pgs::ForcedTracker,
}

// Bytes of a FieldOrder element with a 1-byte value (ID 0x9D, size, value).
const FIELD_ORDER_LEN: usize = 3;

// Deferred FlagInterlaced correction state for one video track: every
// picture's `progressive()` verdict is tallied and the header byte is
// corrected to the majority at `finish()`.
struct FlagInterlacedFixup {
    /// Absolute file offset of the 1-byte `FlagInterlaced` value in the Tracks element.
    value_offset: u64,
    /// `(offset, len)` of the `FieldOrder` element, or of a same-size Void reserved for it
    /// when no order was known up-front. Void'd on a demotion; filled on a promotion.
    field_order_span: Option<(u64, u64)>,
    /// The FieldOrder written up-front, if any (else the span is the reserve).
    initial_field_order: Option<u8>,
    /// The value written up-front (`true` = interlaced), so `finish()` rewrites
    /// only when the majority actually disagrees.
    initial_interlaced: bool,
    /// Pictures measured progressive / interlaced across the whole track. Pictures
    /// with no scan signal (e.g. H.264/HEVC `CodingTypeOnly`) count toward neither.
    progressive_pics: u64,
    interlaced_pics: u64,
    /// Interlaced pictures by measured field order.
    tff_pics: u64,
    bff_pics: u64,
}

/// One `finish()`-time FlagInterlaced correction, resolved from the whole-stream
/// scan majority.
struct InterlacedRewrite {
    /// File offset of the 1-byte FlagInterlaced value to overwrite.
    value_offset: u64,
    /// The corrected scan (`true` = interlaced) the majority resolved to.
    final_interlaced: bool,
    /// `(offset, len)` of the up-front FieldOrder element, Void'd on a demotion.
    field_order_span: Option<(u64, u64)>,
    /// Majority field order to write into the span (interlaced, and not already there).
    field_order: Option<u8>,
    /// FlagInterlaced differs from the value written up-front.
    changed: bool,
}

// TimestampScale: nanoseconds per Matroska timestamp tick. 0.1 ms (100_000 ns) avoids
// collisions the classic 1 ms scale causes for B-frame-reordered video and TrueHD's 0.833 ms
// AUs.
const TIMESTAMP_SCALE_NS: i64 = 100_000;

// A subtitle block whose end is unknown ends at the next block on its track (written by
// `finish`), or after this cap: a PGS display set, and a VobSub SPU with no stop command.
// Both values keep the field 3 bytes wide.
const PGS_OPEN_END_TICKS: u64 = 300_000;
const VOBSUB_OPEN_END_TICKS: u64 = 100_000;

// VobSub SP_DCSQ delays count 1024 ticks of the 90 kHz clock.
const SPU_DELAY_NS: u64 = 1024 * 1_000_000_000 / 90_000;

// Display time of a VobSub SPU: the delay of its first STP_DSP (0x02) command,
// walking the SP_DCSQ chain. `None` when the SPU has no stop or is malformed.
fn vobsub_display_ns(spu: &[u8]) -> Option<u64> {
    let be16 = |at: usize| -> Option<usize> {
        Some(u16::from_be_bytes([*spu.get(at)?, *spu.get(at + 1)?]) as usize)
    };
    let mut dcsq = be16(2)?;
    // The chain only runs forward, and a DCSQ's commands end where the next one starts: each
    // byte is looked at once, whatever the offsets say.
    loop {
        let delay = be16(dcsq)? as u64;
        let next = be16(dcsq + 2)?;
        let end = if next > dcsq { next } else { spu.len() };
        let mut at = dcsq + 4;
        while at < end {
            let args = match *spu.get(at)? {
                0x02 => return Some(delay * SPU_DELAY_NS),
                0x00 | 0x01 => 0,
                0x03 | 0x04 => 2,
                0x05 => 6,
                0x06 => 4,
                0x07 => be16(at + 1)?,
                _ => break,
            };
            at += 1 + args;
        }
        // The last DCSQ points at itself; one that points back is malformed.
        if next <= dcsq {
            return None;
        }
        dcsq = next;
    }
}

// Nominal new-cluster interval (2 s) in TimestampScale ticks; a keyframe only opens a new
// cluster once this much has elapsed.
const CLUSTER_DURATION_TICKS: i64 = 2_000 * 1_000_000 / TIMESTAMP_SCALE_NS;

// Maximum block-relative timestamp in the signed 16-bit SimpleBlock/Block field; a frame
// outside this forces a new cluster so `as i16` never wraps.
const MAX_BLOCK_REL: i64 = i16::MAX as i64;
// Minimum block-relative timestamp expressible in the signed 16-bit field.
const MIN_BLOCK_REL: i64 = i16::MIN as i64;

// Offset added to every 90 kHz PTS handed to a VfW deriver: the continuous timeline can
// start near 0, where the deriver's below-zero clamp would bend the first DTS. One PTS
// wrap keeps every value positive; it is removed again from the DTS returned.
const VFW_DTS_BIAS_90K: i64 = 1 << 33;

// Start-up hold caps, as the M2TS and mpg sinks use (design §2.3 "1 s of IR timeline or
// 64 MiB"): past them a VfW window resolves over what it holds. The byte and frame caps
// also bound the blocks held ahead of the first keyframe.
const DTS_HOLD_CAP_NS: i64 = 1_000_000_000;
const DTS_HOLD_CAP_BYTES: usize = 64 * 1024 * 1024;
// Frames, too: each costs more memory than its payload, and a flood of tiny ones can share
// one timestamp.
const DTS_HOLD_CAP_FRAMES: usize = 65_536;

// Without video: how long other tracks wait for the sound driver before they open the output.
const SOUND_WAIT_NS: i64 = 1_000_000_000;

// How far ahead a timestamp must jump to be suspected of damage: in a VfW track's pictures, and
// in the blocks of every track except a PTS-stamped primary video (so a second video track too).
// A corrupt one is off by minutes, sparse WVC1 by seconds.
const TS_JUMP_SECS: i64 = super::timeline::FORWARD_JUMP_NS / NS_PER_SEC;
const NS_PER_SEC: i64 = 1_000_000_000;

// A seam-planned title whose first sample lies further than this after its IN lost its opening.
const LOST_OPENING_TICKS: i64 = super::timeline::DISCONTINUITY_BACKSTEP_NS / TIMESTAMP_SCALE_NS;

// Blocks after which a jump that has not come back is a real gap; damage runs are short.
const TS_JUMP_BLOCKS: u32 = super::timeline::JUMP_PICTURES;

/// Finds a damaged timestamp far ahead in one track's decode-order timestamps: they jump
/// forward by more than [`TS_JUMP_SECS`], then come back to within a second of where the
/// jump began. Anything else in between is more damage, or a real gap.
#[derive(Clone, Default)]
struct ForwardJump {
    /// Largest timestamp taken as good so far.
    max: Option<i64>,
    /// An open jump: the largest timestamp before it, and the blocks seen since.
    jump: Option<(i64, u32)>,
}

impl ForwardJump {
    /// Takes the next timestamp, in units of which `second` make a second. `Some(limit)`
    /// when it shows that the ones above `limit` were damaged.
    fn push(&mut self, ts: i64, second: i64) -> Option<i64> {
        let max = *self.max.get_or_insert(ts);
        self.max = Some(max.max(ts));
        if let Some((before, seen)) = self.jump {
            if ts.saturating_sub(before).saturating_abs()
                <= second * super::timeline::JUMP_RETURN_NS / NS_PER_SEC
            {
                self.jump = None;
                self.max = Some(before.max(ts));
                return Some(before);
            }
            self.jump = (seen < TS_JUMP_BLOCKS).then_some((before, seen + 1));
        } else if ts > max.saturating_add(TS_JUMP_SECS * second) {
            self.jump = Some((max, 0));
        }
        None
    }
}

/// Borrowed frame payload passed to `MkvMuxer::write_block`.
struct BlockRef<'a> {
    track_idx: usize,
    pts_ns: i64,
    keyframe: bool,
    data: &'a [u8],
    duration_ns: Option<u64>,
    block_additional: Option<&'a [u8]>,
    discard_padding_ns: i64,
}

/// A kept frame held back: while a VfW deriver's start-up window is open, or ahead of the first
/// keyframe.
struct HeldBlock {
    track_idx: usize,
    /// PTS on the continuous timeline (ns).
    pts_ns: i64,
    keyframe: bool,
    data: Vec<u8>,
    duration_ns: Option<u64>,
    block_additional: Option<Vec<u8>>,
    discard_padding_ns: i64,
}

/// Nanoseconds to timestamp ticks, at least 1 so a duration never truncates to 0.
fn ns_to_ticks(ns: u64) -> u64 {
    (ns as i64 / TIMESTAMP_SCALE_NS).max(1) as u64
}

// Force a per-track block timestamp to be strictly later than `prev` (the track's last
// timestamp, `None` for the first frame); never moves it earlier.
fn monotonic_ts(prev: Option<i64>, pts_ticks: i64) -> i64 {
    match prev {
        Some(p) => pts_ticks.max(p.saturating_add(1)),
        None => pts_ticks,
    }
}

// Per-track block timestamp: a track in presentation order (`reordered`: video stamped with
// PTS) is UNCHANGED, as B-frame PTS legitimately steps back. Audio, subtitles and a VfW
// track's DTS get the monotonic nudge.
fn block_ts(reordered: bool, prev: Option<i64>, pts_ticks: i64) -> i64 {
    if reordered {
        pts_ticks
    } else {
        monotonic_ts(prev, pts_ticks)
    }
}

// Encode a Matroska track number as an EBML VINT into a stack buffer (no heap alloc; hot path).
// 1/2/3-byte widths per VINT marker bit; handled in RELEASE (not just debug_assert).
fn track_vint(track_num: usize) -> ([u8; 3], usize) {
    if track_num < 0x80 {
        ([(track_num as u8) | 0x80, 0, 0], 1)
    } else if track_num < 0x4000 {
        ([0x40 | ((track_num >> 8) as u8), track_num as u8, 0], 2)
    } else {
        debug_assert!(
            track_num < 0x20_0000,
            "track number {track_num} exceeds the 21-bit 3-byte EBML VINT range"
        );
        (
            [
                0x20 | ((track_num >> 16) as u8),
                (track_num >> 8) as u8,
                track_num as u8,
            ],
            3,
        )
    }
}

// Preserve the existing goldens' 24-byte masked stamp, including in consumers'
// dev-dependency builds. Writing the mask itself makes their normalizers inert.
#[cfg(any(test, feature = "test-util"))]
pub(super) const FIXTURE_MUX_APP: &str = "########################";

impl<W: Write + Seek> MkvMuxer<W> {
    /// Create a new MKV muxer: writes EBML header, Segment start, Info, Tracks, Chapters.
    #[cfg(test)]
    pub fn new(
        writer: W,
        tracks: &[MkvTrack],
        title: Option<&str>,
        duration_secs: f64,
        chapters: &[Chapter],
    ) -> io::Result<Self> {
        // Direct writer tests retain coverage of the actual production stamp.
        Self::new_with_app(
            writer,
            tracks,
            &[],
            title,
            duration_secs,
            chapters,
            crate::MUX_APP,
        )
    }

    pub(crate) fn new_with_timing(
        writer: W,
        tracks: &[MkvTrack],
        timings: &[crate::pes::TrackTiming],
        title: Option<&str>,
        duration_secs: f64,
        chapters: &[Chapter],
    ) -> io::Result<Self> {
        #[cfg(any(test, feature = "test-util"))]
        let app = FIXTURE_MUX_APP;
        #[cfg(not(any(test, feature = "test-util")))]
        let app = crate::MUX_APP;
        Self::new_with_app(writer, tracks, timings, title, duration_secs, chapters, app)
    }

    fn new_with_app(
        mut writer: W,
        tracks: &[MkvTrack],
        timings: &[crate::pes::TrackTiming],
        title: Option<&str>,
        duration_secs: f64,
        chapters: &[Chapter],
        app: &str,
    ) -> io::Result<Self> {
        // EBML Header
        let ebml_pos = ebml::start_master(&mut writer, ebml::EBML)?;
        ebml::write_uint(&mut writer, ebml::EBML_VERSION, 1)?;
        ebml::write_uint(&mut writer, ebml::EBML_READ_VERSION, 1)?;
        ebml::write_uint(&mut writer, ebml::EBML_MAX_ID_LENGTH, 4)?;
        ebml::write_uint(&mut writer, ebml::EBML_MAX_SIZE_LENGTH, 8)?;
        ebml::write_string(&mut writer, ebml::EBML_DOC_TYPE, "matroska")?;
        ebml::write_uint(&mut writer, ebml::EBML_DOC_TYPE_VERSION, 4)?;
        ebml::write_uint(&mut writer, ebml::EBML_DOC_TYPE_READ_VERSION, 2)?;
        ebml::end_master(&mut writer, ebml_pos)?;

        // Segment: the unknown size stands until `finish` fills it in (a cut-short file keeps it).
        ebml::write_id(&mut writer, ebml::SEGMENT)?;
        ebml::write_unknown_size(&mut writer)?;
        let segment_start = writer.stream_position()?;

        // SeekHead with fixed-width SeekPosition placeholders.
        // Order: Info, Tracks, [Chapters], Cues, Tags.
        let mut seek_fixups: Vec<SeekPositionFixup> = Vec::new();
        let seekhead_pos = ebml::start_master(&mut writer, ebml::SEEK_HEAD)?;
        let mut targets: Vec<u32> = vec![ebml::INFO, ebml::TRACKS];
        if !chapters.is_empty() {
            targets.push(ebml::CHAPTERS);
        }
        targets.push(ebml::CUES);
        targets.push(ebml::TAGS);
        let seek_id_be = (ebml::SEEK as u16).to_be_bytes();
        let seek_inner_id_be = (ebml::SEEK_ID as u16).to_be_bytes();
        let seek_pos_id_be = (ebml::SEEK_POSITION as u16).to_be_bytes();
        // Offset of the CUES Seek entry, so that if no Cues element is written (zero
        // cue points) it can be overwritten with a Void at finish() instead of a
        // SeekHead pointer resolving to whatever element happens to land there.
        let mut cues_seek_entry_pos: Option<u64> = None;
        let mut tags_seek_entry_pos: Option<u64> = None;
        for target_id in &targets {
            let entry_pos = writer.stream_position()?;
            if *target_id == ebml::CUES {
                cues_seek_entry_pos = Some(entry_pos);
            }
            if *target_id == ebml::TAGS {
                tags_seek_entry_pos = Some(entry_pos);
            }
            writer.write_all(&[seek_id_be[0], seek_id_be[1], 0x92])?;
            writer.write_all(&[seek_inner_id_be[0], seek_inner_id_be[1], 0x84])?;
            writer.write_all(&target_id.to_be_bytes())?;
            writer.write_all(&[seek_pos_id_be[0], seek_pos_id_be[1], 0x88])?;
            let value_offset = writer.stream_position()?;
            writer.write_all(&[0u8; 8])?;
            seek_fixups.push(SeekPositionFixup {
                target_id: *target_id,
                value_offset,
            });
        }
        ebml::end_master(&mut writer, seekhead_pos)?;

        // Info
        let info_start = writer.stream_position()?;
        let info_offset = info_start - segment_start;
        let info_pos = ebml::start_master(&mut writer, ebml::INFO)?;
        ebml::write_uint(
            &mut writer,
            ebml::TIMESTAMP_SCALE,
            TIMESTAMP_SCALE_NS as u64,
        )?;
        let duration_patch_pos = if duration_secs > 0.0 {
            // Duration is expressed in TimestampScale ticks (not ms).
            let duration_ticks = duration_secs * 1_000_000_000.0 / TIMESTAMP_SCALE_NS as f64;
            ebml::write_float(&mut writer, ebml::DURATION, duration_ticks)?;
            None
        } else {
            // No declared duration (e.g. HD-DVD `.MAP` timemaps aren't parsed): reserve
            // a DURATION placeholder and back-patch it at finish() from the muxed
            // timeline. Payload sits 3 bytes in (2-byte ID `0x4489` + 1-byte size).
            let pos = writer.stream_position()?;
            ebml::write_float(&mut writer, ebml::DURATION, 0.0)?;
            Some(pos + 3)
        };
        // Stamp the freemkv version so any muxed file is traceable to the build
        // that produced it (surfaced as a media analyzer's "Writing
        // application"/"library" field).
        ebml::write_string(&mut writer, ebml::MUXING_APP, app)?;
        ebml::write_string(&mut writer, ebml::WRITING_APP, app)?;
        if let Some(t) = title {
            ebml::write_string(&mut writer, ebml::TITLE, t)?;
        }
        ebml::end_master(&mut writer, info_pos)?;

        // Tracks
        let tracks_start = writer.stream_position()?;
        let tracks_offset = tracks_start - segment_start;
        let tracks_pos = ebml::start_master(&mut writer, ebml::TRACKS)?;
        let mut track_uids: Vec<u64> = Vec::with_capacity(tracks.len());
        let mut channel_fixups: TrackMap<ChannelFixup> = TrackMap::new();
        let mut pgs_forced_fixups: TrackMap<PgsForcedFixup> = TrackMap::new();
        let mut codec_private_reserves: TrackMap<u64> = TrackMap::new();
        let mut flag_interlaced_fixups: TrackMap<FlagInterlacedFixup> = TrackMap::new();
        let mut frame_rate_fixups: TrackMap<FrameRateFixup> = TrackMap::new();
        // Per track: whether it emitted a conforming `mvcC` BlockAdditionMapping.
        // Filled below from the SAME built record that drives the CodecPrivate
        // mvcC extension, so the three MVC signals never diverge.
        let mut track_has_mvc_mapping: Vec<bool> = Vec::with_capacity(tracks.len());
        for (i, track) in tracks.iter().enumerate() {
            let track_uid = (i + 1) as u64 | 0x100_0000;
            track_uids.push(track_uid);
            // Build the MVC (Blu-ray 3D) MVCDecoderConfigurationRecord ONCE per track;
            // `None` for non-3D or malformed params. Single source of truth for the
            // CodecPrivate mvcC extension, BlockAdditionMapping, and conformance flag.
            let mvc_record = track
                .mvc_params
                .as_ref()
                .and_then(|(sps, pps)| mvc_decoder_config_record(sps, pps));
            track_has_mvc_mapping.push(mvc_record.is_some());
            let entry_pos = ebml::start_master(&mut writer, ebml::TRACK_ENTRY)?;
            ebml::write_uint(&mut writer, ebml::TRACK_NUMBER, (i + 1) as u64)?;
            ebml::write_uint(&mut writer, ebml::TRACK_UID, track_uid)?;
            ebml::write_uint(&mut writer, ebml::TRACK_TYPE, track.track_type)?;
            if let Some(timing) = timings.get(i) {
                if timing.codec_delay_ns > 0 {
                    ebml::write_uint(&mut writer, ebml::CODEC_DELAY, timing.codec_delay_ns)?;
                }
                if timing.seek_preroll_ns > 0 {
                    ebml::write_uint(&mut writer, ebml::SEEK_PRE_ROLL, timing.seek_preroll_ns)?;
                }
            }

            if mvc_record.is_some() {
                ebml::write_uint(
                    &mut writer,
                    ebml::MAX_BLOCK_ADDITION_ID,
                    BLOCK_ADD_ID_VALUE_MVC,
                )?;
            }
            ebml::write_uint(&mut writer, ebml::FLAG_LACING, 0)?;
            ebml::write_string(&mut writer, ebml::CODEC_ID, track.codec_id)?;
            ebml::write_string(&mut writer, ebml::LANGUAGE, &track.language)?;
            let mut name_layout = None;
            if !track.name.is_empty() {
                ebml::write_string(&mut writer, ebml::TRACK_NAME, &track.name)?;
                if track.codec_id == ebml::CODEC_TRUEHD && is_generated_truehd_name(&track.name) {
                    name_layout = Some(writer.stream_position()? - 3);
                }
            }

            if !track.is_default {
                ebml::write_uint(&mut writer, ebml::FLAG_DEFAULT, 0)?;
            }
            if track.track_type == ebml::TRACK_TYPE_SUBTITLE && track.codec_id == ebml::CODEC_PGS {
                // Reserve a 1-byte FlagForced (initial = scan/vendor flag) and record
                // its offset, so PGS content can promote it to 1 at finish() if the
                // track proves forced narrative — same patchable-byte idiom as Channels.
                ebml::write_id(&mut writer, ebml::FLAG_FORCED)?;
                ebml::write_size(&mut writer, 1)?;
                let value_offset = writer.stream_position()?;
                writer.write_all(&[track.is_forced as u8])?;
                pgs_forced_fixups.insert(
                    i,
                    PgsForcedFixup {
                        value_offset,
                        initial_forced: track.is_forced,
                        tracker: super::codec::pgs::ForcedTracker::new(),
                    },
                );
            } else if track.is_forced {
                ebml::write_uint(&mut writer, ebml::FLAG_FORCED, 1)?;
            }

            // A_PCM defines no CodecPrivate; the LPCM parser's is BD re-mux metadata.
            if let Some(ref cp) = track.codec_private
                && track.codec_id != ebml::CODEC_PCM_BE
            {
                match mvc_record.as_ref() {
                    // MVC (Blu-ray 3D) base track: CodecPrivate = base-view avcC + `mvcC`
                    // extension, the track-level signal decoders read to recognise the
                    // stereoscopic track (dependent view rides in BlockAdditional below).
                    Some(record) => {
                        let cp_mvc = mvc_codec_private(cp, record);
                        ebml::write_binary(&mut writer, ebml::CODEC_PRIVATE, &cp_mvc)?;
                    }
                    // Non-MVC (2D/UHD/audio/…): write codec_private verbatim, unchanged.
                    None => ebml::write_binary(&mut writer, ebml::CODEC_PRIVATE, cp)?,
                }
            } else if track.codec_id == ebml::CODEC_AAC {
                codec_private_reserves.insert(i, writer.stream_position()?);
                writer.write_all(&ebml::void_element(CODEC_PRIVATE_RESERVE)?)?;
            }

            // DefaultDuration — frame duration in nanoseconds
            if track.default_duration_ns > 0 {
                let ns = track.default_duration_ns;
                if track.track_type == ebml::TRACK_TYPE_VIDEO && track.codec_id == ebml::CODEC_MPEG2
                {
                    // Wide enough for any rate `finish` may find; an EBML uint may have
                    // leading zeros.
                    let value_len = uint_len(ns).max(4);
                    ebml::write_id(&mut writer, ebml::DEFAULT_DURATION)?;
                    ebml::write_size(&mut writer, value_len as u64)?;
                    let value_offset = writer.stream_position()?;
                    writer.write_all(&ns.to_be_bytes()[8 - value_len..])?;
                    frame_rate_fixups.insert(
                        i,
                        FrameRateFixup {
                            value_offset,
                            value_len,
                            initial_ns: ns,
                            frames: 0,
                            min_pts_ns: i64::MAX,
                            max_pts_ns: i64::MIN,
                            timed: 0,
                            shown_ns: 0,
                            halves: 0,
                        },
                    );
                } else {
                    ebml::write_uint(&mut writer, ebml::DEFAULT_DURATION, ns)?;
                }
            }

            if track.track_type == ebml::TRACK_TYPE_VIDEO && track.pixel_width == 0 {
                tracing::warn!(
                    target: "mux",
                    track = i + 1,
                    "video track's size is unknown; the Video element is not written"
                );
            }

            // Video-specific
            if track.track_type == ebml::TRACK_TYPE_VIDEO && track.pixel_width > 0 {
                let vid_pos = ebml::start_master(&mut writer, ebml::VIDEO)?;
                ebml::write_uint(&mut writer, ebml::PIXEL_WIDTH, track.pixel_width as u64)?;
                ebml::write_uint(&mut writer, ebml::PIXEL_HEIGHT, track.pixel_height as u64)?;
                // FlagInterlaced (1=interlaced, 2=progressive) and FieldOrder are
                // written by hand (id+size+value) so their file offsets can be
                // captured for the whole-stream majority correction at finish().
                ebml::write_id(&mut writer, ebml::FLAG_INTERLACED)?;
                ebml::write_size(&mut writer, 1)?;
                let flag_offset = writer.stream_position()?;
                writer.write_all(&[if track.interlaced {
                    ebml::INTERLACED_INTERLACED as u8
                } else {
                    ebml::INTERLACED_PROGRESSIVE as u8
                }])?;
                let field_order_written =
                    track.interlaced && track.field_order != ebml::FIELD_ORDER_UNDETERMINED;
                let start = writer.stream_position()?;
                if field_order_written {
                    // `track.field_order` was set correctly before construction (the mux
                    // stream reads the first coded picture's measured field order).
                    ebml::write_uint(&mut writer, ebml::FIELD_ORDER, track.field_order as u64)?;
                } else if track.codec_id == ebml::CODEC_MPEG2 {
                    // Only MPEG-2 pictures measure a field order: reserve its size for finish().
                    writer.write_all(&ebml::void_element(FIELD_ORDER_LEN)?)?;
                }
                let end = writer.stream_position()?;
                let field_order_span = (end > start).then_some((start, end - start));
                flag_interlaced_fixups.insert(
                    i,
                    FlagInterlacedFixup {
                        value_offset: flag_offset,
                        field_order_span,
                        initial_field_order: field_order_written.then_some(track.field_order),
                        initial_interlaced: track.interlaced,
                        progressive_pics: 0,
                        interlaced_pics: 0,
                        tff_pics: 0,
                        bff_pics: 0,
                    },
                );
                if track.display_width > 0 && track.display_height > 0 {
                    ebml::write_uint(&mut writer, ebml::DISPLAY_WIDTH, track.display_width as u64)?;
                    ebml::write_uint(
                        &mut writer,
                        ebml::DISPLAY_HEIGHT,
                        track.display_height as u64,
                    )?;
                }
                // Colour metadata (HDR). Open the Colour master when the track
                // carries CICP signalling OR measured HDR10 static metadata.
                if track.colour_matrix > 0 || track.colour_transfer > 0 || track.hdr10.is_some() {
                    let col_pos = ebml::start_master(&mut writer, ebml::COLOUR)?;
                    ebml::write_uint(
                        &mut writer,
                        ebml::MATRIX_COEFFICIENTS,
                        track.colour_matrix as u64,
                    )?;
                    ebml::write_uint(
                        &mut writer,
                        ebml::TRANSFER_CHARACTERISTICS,
                        track.colour_transfer as u64,
                    )?;
                    ebml::write_uint(&mut writer, ebml::PRIMARIES, track.colour_primaries as u64)?;
                    ebml::write_uint(&mut writer, ebml::RANGE, track.colour_range as u64)?;
                    // HDR10 static metadata — emitted ONLY when measured from the
                    // bitstream SEI (never fabricated for SDR).
                    if let Some(h) = track.hdr10 {
                        write_hdr10(&mut writer, &h)?;
                    }
                    ebml::end_master(&mut writer, col_pos)?;
                }
                ebml::end_master(&mut writer, vid_pos)?;
            }

            // Blu-ray 3D (MVC) signaling: BlockAdditionMapping carries the mvcC record
            // so players recognise the dependent (right-eye) view riding as a
            // per-frame BlockAdditional under this mapping (BlockAddIDValue = 2).
            match (mvc_record.as_ref(), track.mvc_params.as_ref()) {
                (Some(record), _) => {
                    let map_pos = ebml::start_master(&mut writer, ebml::BLOCK_ADDITION_MAPPING)?;
                    ebml::write_uint(
                        &mut writer,
                        ebml::BLOCK_ADD_ID_VALUE,
                        BLOCK_ADD_ID_VALUE_MVC,
                    )?;
                    ebml::write_uint(&mut writer, ebml::BLOCK_ADD_ID_TYPE, BLOCK_ADD_ID_TYPE_MVCC)?;
                    ebml::write_binary(&mut writer, ebml::BLOCK_ADD_ID_EXTRA_DATA, record)?;
                    ebml::end_master(&mut writer, map_pos)?;
                }
                // `mvc_params` present but the record failed to build (malformed params):
                // no mapping, `track_has_mvc_mapping` is already `false`, so
                // BlockAdditionals are dropped — file stays conforming, no orphan BlockAddID.
                (None, Some((s, p))) => {
                    tracing::warn!(
                        target: "mux",
                        "MVC track: could not build MVCDecoderConfigurationRecord from the \
                         dependent view's parameter sets (subset_sps={} B, pps={} B); \
                         emitting no mvcC mapping — the 3D pairing will not be signalled.",
                        s.len(),
                        p.len(),
                    );
                }
                (None, None) => {}
            }

            // Dolby Vision signaling — BlockAdditionMapping is a child of the
            // TrackEntry (sibling of Video). Carries the dvcC so players /
            // analyzers recognise the track as Dolby Vision.
            if let Some(ref dvcc) = track.dv_config {
                let map_pos = ebml::start_master(&mut writer, ebml::BLOCK_ADDITION_MAPPING)?;
                // BlockAddIDType = "dvcC" fourcc (DOVIDecoderConfigurationRecord).
                ebml::write_uint(&mut writer, ebml::BLOCK_ADD_ID_TYPE, BLOCK_ADD_ID_TYPE_DVCC)?;
                ebml::write_binary(&mut writer, ebml::BLOCK_ADD_ID_EXTRA_DATA, dvcc)?;
                ebml::end_master(&mut writer, map_pos)?;
            }

            // Audio-specific
            if track.track_type == ebml::TRACK_TYPE_AUDIO {
                let source = match track.codec_id {
                    ebml::CODEC_AC3 => Some(ChannelSource::Ac3),
                    ebml::CODEC_MP2 => Some(ChannelSource::MpegLayerII(Default::default())),
                    ebml::CODEC_DTS => Some(ChannelSource::Dts),
                    ebml::CODEC_TRUEHD => Some(ChannelSource::TrueHd),
                    ebml::CODEC_EAC3 => Some(ChannelSource::Eac3),
                    _ => None,
                };
                // An unknown count (0) is left out, which Matroska reads as 1, rather than fabricated.
                // Where the bitstream states it, that 1 is written as a placeholder to correct.
                let channels = match (track.channels, &source) {
                    (0, Some(_)) => 1,
                    (n, _) => n,
                };
                let known_rate = track.sample_rate > 0.0;
                if channels == 0 {
                    tracing::warn!(
                        target: "mux",
                        track = i + 1,
                        "audio track's channel count is unknown; Channels is not written and players read it as 1"
                    );
                }
                if known_rate || channels > 0 || track.bit_depth > 0 {
                    let aud_pos = ebml::start_master(&mut writer, ebml::AUDIO)?;
                    if known_rate {
                        ebml::write_float(
                            &mut writer,
                            ebml::SAMPLING_FREQUENCY,
                            track.sample_rate,
                        )?;
                    } else {
                        tracing::warn!(
                            target: "mux",
                            track = i + 1,
                            "audio track's sample rate is unknown; SamplingFrequency is not written"
                        );
                    }
                    if channels > 0 {
                        // Capture the offset of the 1-byte Channels value so an AC-3, E-AC-3,
                        // MP2, DTS or TrueHD track can correct it from its bitstream.
                        ebml::write_id(&mut writer, ebml::CHANNELS)?;
                        ebml::write_size(&mut writer, 1)?;
                        let value_offset = writer.stream_position()?;
                        writer.write_all(&[channels])?;
                        if let Some(source) = source {
                            channel_fixups.insert(
                                i,
                                ChannelFixup {
                                    value_offset,
                                    claimed: track.channels,
                                    written: channels,
                                    settled: false,
                                    tally: ChannelTally::default(),
                                    core_tally: ChannelTally::default(),
                                    source,
                                    name_layout,
                                },
                            );
                        }
                    }
                    if track.bit_depth > 0 {
                        ebml::write_uint(&mut writer, ebml::BIT_DEPTH, track.bit_depth as u64)?;
                    }
                    ebml::end_master(&mut writer, aud_pos)?;
                }
            }

            ebml::end_master(&mut writer, entry_pos)?;
        }
        ebml::end_master(&mut writer, tracks_pos)?;

        // Chapters
        let mut chapters_offset: Option<u64> = None;
        if !chapters.is_empty() {
            let chapters_start = writer.stream_position()?;
            chapters_offset = Some(chapters_start - segment_start);
            let chapters_pos = ebml::start_master(&mut writer, ebml::CHAPTERS)?;
            let edition_pos = ebml::start_master(&mut writer, ebml::EDITION_ENTRY)?;
            for (i, ch) in chapters.iter().enumerate() {
                let atom_pos = ebml::start_master(&mut writer, ebml::CHAPTER_ATOM)?;
                ebml::write_uint(&mut writer, ebml::CHAPTER_UID, (i + 1) as u64)?;
                let time_ns = (ch.time_secs * 1_000_000_000.0) as u64;
                ebml::write_uint(&mut writer, ebml::CHAPTER_TIME_START, time_ns)?;
                let display_pos = ebml::start_master(&mut writer, ebml::CHAPTER_DISPLAY)?;
                ebml::write_string(&mut writer, ebml::CHAP_STRING, &ch.name)?;
                ebml::write_string(&mut writer, ebml::CHAP_LANGUAGE, "und")?;
                ebml::end_master(&mut writer, display_pos)?;
                ebml::end_master(&mut writer, atom_pos)?;
            }
            ebml::end_master(&mut writer, edition_pos)?;
            ebml::end_master(&mut writer, chapters_pos)?;
        }

        let pos = writer.stream_position()?;
        Ok(Self {
            writer,
            segment_start,
            cluster_open: false,
            cluster_pos: 0,
            cluster_size_pos: 0,
            pos,
            cluster_sizes: Vec::new(),
            block_group_buf: Vec::new(),
            cluster_ts_ticks: 0,
            base_pts_ticks: None,
            last_pts_ticks: TrackMap::new(),
            track_is_video: tracks
                .iter()
                .map(|t| t.track_type == ebml::TRACK_TYPE_VIDEO)
                .collect(),
            track_is_subtitle: tracks
                .iter()
                .map(|t| t.track_type == ebml::TRACK_TYPE_SUBTITLE)
                .collect(),
            track_is_vobsub: tracks
                .iter()
                .map(|t| t.codec_id == ebml::CODEC_VOBSUB)
                .collect(),
            primary_video_track: tracks
                .iter()
                .position(|t| t.track_type == ebml::TRACK_TYPE_VIDEO),
            track_has_mvc_mapping,
            continuity: TimelineContinuity::new(),
            flush: None,
            cues: Vec::new(),
            cues_thinned: false,
            frame_count: 0,
            dropped_pre_cluster: 0,
            pre_key: VecDeque::new(),
            pre_key_bytes: 0,
            waits_since_ns: None,
            sound_driver: tracks
                .iter()
                .position(|t| {
                    t.track_type != ebml::TRACK_TYPE_VIDEO
                        && t.track_type != ebml::TRACK_TYPE_SUBTITLE
                })
                .unwrap_or(0),
            default_durations: tracks.iter().map(|t| t.default_duration_ns).collect(),
            additionals_dropped: 0,
            origin_lead_ticks: 0,
            subtitle_open_end: TrackMap::new(),
            subtitle_ends: Vec::new(),
            seek_fixups,
            cues_seek_entry_pos,
            tags_seek_entry_pos,
            info_offset,
            tracks_offset,
            chapters_offset,
            track_bytes: vec![0u64; tracks.len()],
            track_uids,
            duration_secs,
            duration_patch_pos,
            max_block_ticks: vec![0; tracks.len()],
            last_key_cue_ticks: None,
            last_video_keyframe_ticks: vec![None; tracks.len()],
            channel_fixups,
            pgs_forced_fixups,
            flag_interlaced_fixups,
            opening_capture: None,
            codec_private_reserves,
            frame_rate_fixups,
            vfw_dts: tracks
                .iter()
                .map(|t| {
                    (t.track_type == ebml::TRACK_TYPE_VIDEO && t.codec_id == ebml::CODEC_VC1)
                        .then(|| DtsDeriver::for_codec(Codec::Vc1, t.codec_private.as_deref()))
                })
                .collect(),
            dts_hold: VecDeque::new(),
            dts_hold_bytes: 0,
            jumps: vec![Default::default(); tracks.len()],
            dts_hold_span: None,
        })
    }

    /// Fill a CodecPrivate reserved at header time. `Ok(false)` when the track
    /// had no reservation (already set, or not AAC) or `cp` does not fit.
    pub(crate) fn set_codec_private(&mut self, track: usize, cp: &[u8]) -> io::Result<bool> {
        let Some(&pos) = self.codec_private_reserves.get(&track) else {
            return Ok(false);
        };
        let mut rest = match CODEC_PRIVATE_RESERVE.checked_sub(3 + cp.len()) {
            Some(r) => r,
            None => {
                tracing::warn!(
                    target: "mux",
                    track = track + 1,
                    len = cp.len(),
                    "late AAC CodecPrivate does not fit the space reserved for it; the track has no decoder configuration"
                );
                return Ok(false);
            }
        };
        let mut el = Vec::with_capacity(CODEC_PRIVATE_RESERVE);
        ebml::write_id(&mut el, ebml::CODEC_PRIVATE)?;
        // A 1-byte remainder cannot hold a Void, so widen the size VINT instead.
        if rest == 1 {
            el.extend_from_slice(&[0x40, cp.len() as u8]);
            rest = 0;
        } else {
            ebml::write_size(&mut el, cp.len() as u64)?;
        }
        el.extend_from_slice(cp);
        if rest >= 2 {
            el.extend_from_slice(&ebml::void_element(rest)?);
        }
        self.writer.seek(std::io::SeekFrom::Start(pos))?;
        self.writer.write_all(&el)?;
        self.writer.seek(std::io::SeekFrom::Start(self.pos))?;
        self.codec_private_reserves.remove(&track);
        Ok(true)
    }

    /// Whether the track declared the mapping its dependent-view units need.
    pub(crate) fn has_mvc_mapping(&self, track: usize) -> bool {
        self.track_has_mvc_mapping
            .get(track)
            .copied()
            .unwrap_or(false)
    }

    // The frame path's writer: counts what it writes into `pos`.
    fn out(&mut self) -> Tally<'_, W> {
        Tally {
            w: &mut self.writer,
            pos: &mut self.pos,
        }
    }

    /// Put the timeline origin `lead_ns` before the first video keyframe (the
    /// earliest audio/video frame), and count `dropped` frames that lay before it.
    pub(crate) fn set_origin_lead_ns(&mut self, lead_ns: i64, dropped: u64) {
        self.origin_lead_ticks = lead_ns.max(0) / TIMESTAMP_SCALE_NS;
        self.dropped_pre_cluster += dropped;
    }

    /// Attach an opening-frame capture (`--log-level 3`). The capture writes the
    /// first ~100 coded frames per track to `<output>.opening.bin` and logs a
    /// per-frame summary, so opening-GOP / menu issues are diagnosable from a
    /// log + side file without the disc. `None` is a no-op (normal runs).
    pub(crate) fn set_opening_capture(&mut self, capture: Option<crate::diag::OpeningCapture>) {
        self.opening_capture = capture;
    }
    /// Drive seam correction from the title's PlayItem marks instead of inferring it from PTS
    /// jumps. Each clip is placed at the sum of the earlier clips' durations, so output runs
    /// exactly as long as the playlist says. A single clip is trimmed to its marks too. No-op
    /// without usable marks on the PES clock: DVD, HD-DVD and file sources keep the
    /// inference path.
    pub(crate) fn set_clips(&mut self, clips: &[crate::disc::Clip]) {
        self.continuity = TimelineContinuity::with_clips(clips);
    }

    pub(crate) fn set_flush(&mut self, flush: crate::io::FlushProgress) {
        self.flush = Some(flush);
    }

    /// Write a single frame. `duration_ns = Some` emits a `BlockGroup` with
    /// `BlockDuration` (e.g. PGS subtitles, so the on-screen bitmap is
    /// removed at the right time); otherwise a plain `SimpleBlock`.
    ///
    /// TEST-ONLY wrapper over [`MkvMuxer::write_frame_at`] — production
    /// calls `write_frame_at_with_padding` to preserve container trimming.
    #[cfg(test)]
    pub fn write_frame(
        &mut self,
        track_idx: usize,
        pts_ns: i64,
        keyframe: bool,
        data: &[u8],
        duration_ns: Option<u64>,
        block_additional: Option<&[u8]>,
    ) -> io::Result<()> {
        self.write_frame_at(
            track_idx,
            pts_ns,
            keyframe,
            data,
            duration_ns,
            block_additional,
            None,
            None,
        )
    }

    /// [`Self::write_frame_at_with_padding`] without padding, its coding made from `scan`.
    #[allow(clippy::too_many_arguments)]
    #[cfg(test)]
    pub fn write_frame_at(
        &mut self,
        track_idx: usize,
        pts_ns: i64,
        keyframe: bool,
        data: &[u8],
        duration_ns: Option<u64>,
        block_additional: Option<&[u8]>,
        src_byte: Option<u64>,
        scan: Option<super::codec::FieldOrder>,
    ) -> io::Result<()> {
        use super::codec::{FieldOrder, PictureInfo, coding::CodingType, coding::Mpeg2Coding};
        // A P frame picture carrying `scan`.
        let coding = scan.map(|o| {
            PictureInfo::mpeg2(
                CodingType::P,
                Mpeg2Coding {
                    top_field_first: o == FieldOrder::Tff,
                    repeat_first_field: false,
                    progressive_frame: o == FieldOrder::Progressive,
                    progressive_sequence: false,
                    frame_picture: true,
                },
            )
        });
        self.write_frame_at_with_padding(
            track_idx,
            pts_ns,
            keyframe,
            data,
            duration_ns,
            block_additional,
            src_byte,
            coding,
            0,
        )
    }

    /// Write one frame. `src_byte` is its source byte offset, which names its clip under a
    /// seam plan. `coding` is the parser's picture info, for the scan type, the frame rate
    /// and the trims at a clip mark. `discard_padding_ns` becomes DiscardPadding.
    ///
    /// `block_additional` is the dependent view of a Blu-ray 3D frame (BlockAddID 2), always
    /// in a `BlockGroup`. `duration_ns` also selects a `BlockGroup`, else a `SimpleBlock`.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn write_frame_at_with_padding(
        &mut self,
        track_idx: usize,
        pts_ns: i64,
        keyframe: bool,
        data: &[u8],
        duration_ns: Option<u64>,
        block_additional: Option<&[u8]>,
        src_byte: Option<u64>,
        coding: Option<super::codec::PictureInfo>,
        discard_padding_ns: i64,
    ) -> io::Result<()> {
        // This picture's measured scan type, tallied for the FlagInterlaced majority.
        let scan = coding.as_ref().and_then(|c| c.field_order());
        // --log-level 3: capture the first ~100 coded frames per track to the side file
        // BEFORE any timeline mangling, with the parser's own PTS, so an opening-GOP
        // issue is reconstructable offline. No-op/no alloc normally (capture = `None`).
        if let Some(cap) = self.opening_capture.as_mut() {
            cap.record(track_idx, pts_ns, keyframe, data);
        }

        // A block for an undeclared TrackNumber would make the file inconsistent.
        if track_idx >= self.track_uids.len() {
            return Err(crate::error::Error::MuxTrackRange {
                track: track_idx,
                tracks: self.track_uids.len(),
            }
            .into());
        }

        // Is this a video track? Used for the monotonic block-timestamp nudge
        // below, which must exempt EVERY video track (incl. a Dolby Vision EL).
        let is_video = self.track_is_video.get(track_idx).copied().unwrap_or(false);

        // Clip-boundary epochs are driven by the PRIMARY video track only (not literal
        // index 0 — M2TS/PMT can list audio first): a Dolby Vision EL's overlapping PTS
        // would false-trigger a reset every GOP, inflating a 1-clip title to ~7h.
        let is_sub = self.track_is_subtitle.get(track_idx).copied();
        let is_sound = !is_video && !is_sub.unwrap_or(false);
        let drives_epoch = self
            .continuity
            .drives(track_idx, self.primary_video_track, is_sound);

        // Map the raw PES PTS onto the continuous timeline FIRST: source PTS jumps
        // backward at a clip boundary, so rebasing avoids non-monotonic timestamps.
        // `None` = outside clip IN/OUT marks; dropping avoids duplicate content at a join.
        let Some(pts_ns) = self.continuity.map_picture(
            pts_ns,
            drives_epoch,
            track_idx,
            is_video,
            src_byte,
            is_video.then_some(super::timeline::SeamPic { keyframe, coding }),
        ) else {
            return Ok(());
        };
        // The timeline took a jump of the primary video back: what was written above it does
        // not count for the runtime, nor as the last block a VfW track must rise from.
        let damaged = self.continuity.take_damaged_above();
        if let (Some(limit), Some(base)) = (damaged, self.base_pts_ticks) {
            let limit = (limit / TIMESTAMP_SCALE_NS).saturating_sub(base).max(0);
            if let Some(end) = self.max_block_ticks.get_mut(track_idx) {
                *end = (*end).min(limit);
            }
            if let Some(last) = self.last_pts_ticks.get_mut(&track_idx) {
                *last = (*last).min(limit);
            }
            self.drop_damaged_cues(track_idx, limit);
        }
        // Tally this KEPT picture's measured scan type for the whole-stream
        // FlagInterlaced majority (dropped-by-mark frames must not count). A
        // picture with no scan signal (`None`) counts toward neither.
        if let Some(scan) = scan
            && let Some(fixup) = self.flag_interlaced_fixups.get_mut(&track_idx)
        {
            use super::codec::FieldOrder;
            match scan {
                FieldOrder::Progressive => fixup.progressive_pics += 1,
                FieldOrder::Tff => {
                    fixup.interlaced_pics += 1;
                    fixup.tff_pics += 1;
                }
                FieldOrder::Bff => {
                    fixup.interlaced_pics += 1;
                    fixup.bff_pics += 1;
                }
            }
        }
        if let Some(f) = self.frame_rate_fixups.get_mut(&track_idx) {
            f.frames += 1;
            f.min_pts_ns = f.min_pts_ns.min(pts_ns);
            f.max_pts_ns = f.max_pts_ns.max(pts_ns);
            f.halves += if coding.is_some_and(|c| c.nb_fields() == 1) {
                1
            } else {
                2
            };
            if let Some(d) = duration_ns {
                f.timed += 1;
                f.shown_ns = f.shown_ns.saturating_add(d);
            }
        }

        // A VfW-compatibility track is stamped with DTS: its deriver takes every kept
        // frame in decode order, on the continuous timeline (so a clip join is one clock).
        if let Some(d) = self.vfw_dts.get_mut(track_idx).and_then(Option::as_mut) {
            let ticks = |ns| super::codec::ns_to_ticks(ns) + VFW_DTS_BIAS_90K;
            let jumps = self.jumps.get_mut(track_idx);
            let jumped = jumps.and_then(|(pts, _)| pts.push(pts_ns, NS_PER_SEC));
            if let Some(limit) = damaged.or(jumped) {
                d.forget_above(ticks(limit));
            }
            d.push(ticks(pts_ns), data);
        }
        if self.dts_hold.is_empty() && !self.vfw_dts_pending() {
            return self.write_block(BlockRef {
                track_idx,
                pts_ns,
                keyframe,
                data,
                duration_ns,
                block_additional,
                discard_padding_ns,
            });
        }
        // A start-up window is open: hold every track's frames in arrival order until
        // it resolves, so the replay keeps the interleave the source had.
        self.hold_block(HeldBlock {
            track_idx,
            pts_ns,
            keyframe,
            data: data.to_vec(),
            duration_ns,
            block_additional: block_additional.map(<[u8]>::to_vec),
            discard_padding_ns,
        });
        if self.dts_hold_over_cap() {
            for d in self.vfw_dts.iter_mut().flatten() {
                d.release_cap();
            }
        }
        if self.vfw_dts_pending() {
            return Ok(());
        }
        self.drain_dts_hold()
    }

    // Whether a VfW track's deriver still waits for the unit that resolves its window.
    fn vfw_dts_pending(&self) -> bool {
        self.vfw_dts.iter().flatten().any(DtsDeriver::pending)
    }

    fn hold_block(&mut self, held: HeldBlock) {
        self.dts_hold_bytes += held.data.len() + held.block_additional.as_ref().map_or(0, Vec::len);
        let (lo, hi) = self.dts_hold_span.unwrap_or((held.pts_ns, held.pts_ns));
        self.dts_hold_span = Some((lo.min(held.pts_ns), hi.max(held.pts_ns)));
        self.dts_hold.push_back(held);
    }

    fn dts_hold_over_cap(&self) -> bool {
        let span = self
            .dts_hold_span
            .map_or(0, |(lo, hi)| hi.saturating_sub(lo));
        span > DTS_HOLD_CAP_NS
            || self.dts_hold_bytes > DTS_HOLD_CAP_BYTES
            || self.dts_hold.len() > DTS_HOLD_CAP_FRAMES
    }

    // Replay the held frames through the block writer, in arrival order.
    fn drain_dts_hold(&mut self) -> io::Result<()> {
        self.dts_hold_bytes = 0;
        self.dts_hold_span = None;
        while let Some(h) = self.dts_hold.pop_front() {
            self.write_block(BlockRef {
                track_idx: h.track_idx,
                pts_ns: h.pts_ns,
                keyframe: h.keyframe,
                data: &h.data,
                duration_ns: h.duration_ns,
                block_additional: h.block_additional.as_deref(),
                discard_padding_ns: h.discard_padding_ns,
            })?;
        }
        Ok(())
    }

    // The block timestamp (ns) of `track_idx`'s next frame at `pts_ns`: its DTS on a VfW
    // track (the deriver's decision for the oldest frame not yet written), else its PTS.
    // A frame whose DTS equals its PTS (`Some(None)`) keeps its exact PTS.
    fn block_time_ns(&mut self, track_idx: usize, pts_ns: i64) -> i64 {
        let Some(d) = self.vfw_dts.get_mut(track_idx).and_then(Option::as_mut) else {
            return pts_ns;
        };
        let resolved = d.pop();
        debug_assert!(
            resolved.is_some(),
            "a VfW frame is written only once its DTS is resolved"
        );
        match resolved.flatten() {
            Some(dts) => super::codec::pts_to_ns(dts - VFW_DTS_BIAS_90K),
            None => pts_ns,
        }
    }

    // Timestamps of `track_idx` above `limit` proved damaged: drop their cues. The damage is at
    // most some tens of blocks old, so only the newest cues are looked at.
    fn drop_damaged_cues(&mut self, track_idx: usize, limit: i64) {
        const NEWEST: usize = 1024;
        let track = track_idx + 1;
        let from = self.cues.len().saturating_sub(NEWEST);
        let newest = self.cues.split_off(from);
        self.cues.extend(
            newest
                .into_iter()
                .filter(|c| c.track != track || c.timestamp_ticks <= limit),
        );
        if track_idx == self.cluster_driver() {
            self.last_key_cue_ticks = self.cues[from..]
                .iter()
                .rev()
                .find(|c| c.track == track)
                .map(|c| c.timestamp_ticks);
        }
    }

    // The muxed runtime: the latest block end of any track.
    fn runtime_ticks(&self) -> i64 {
        self.max_block_ticks.iter().copied().max().unwrap_or(0)
    }

    // The track whose keyframes open clusters.
    fn cluster_driver(&self) -> usize {
        self.primary_video_track.unwrap_or(self.sound_driver)
    }

    // The opening of the title is missing: time 0 stays the clip's IN.
    fn lost_opening(&self, first: i64) -> bool {
        first > LOST_OPENING_TICKS && self.continuity.seams.is_some()
    }

    // Without video: open on the earliest held keyframe; the rest follows in arrival order.
    fn open_from_held(&mut self) -> io::Result<()> {
        let first = (self.pre_key.iter().enumerate())
            .filter(|(_, h)| h.keyframe)
            .min_by_key(|(_, h)| h.pts_ns)
            .map(|(i, _)| i);
        let Some(h) = first.and_then(|i| self.pre_key.remove(i)) else {
            return Ok(());
        };
        let before = self.pre_key.len();
        self.pre_key.retain(|o| o.pts_ns >= h.pts_ns);
        self.dropped_pre_cluster += (before - self.pre_key.len()) as u64;
        // Set first, so the nested call does not hold the opener again.
        let first = h.pts_ns / TIMESTAMP_SCALE_NS - self.origin_lead_ticks;
        self.base_pts_ticks = Some(if self.lost_opening(first) { 0 } else { first });
        let driver = std::mem::replace(&mut self.sound_driver, h.track_idx);
        let written = self.write_block(BlockRef {
            track_idx: h.track_idx,
            pts_ns: h.pts_ns,
            keyframe: h.keyframe,
            data: &h.data,
            duration_ns: h.duration_ns,
            block_additional: h.block_additional.as_deref(),
            discard_padding_ns: h.discard_padding_ns,
        });
        self.sound_driver = driver;
        written
    }

    // Holds a block that precedes the first keyframe; past the cap the oldest are dropped.
    fn hold_before_key(&mut self, held: HeldBlock) {
        self.pre_key_bytes += held.data.len();
        self.pre_key.push_back(held);
        while self.pre_key_bytes > DTS_HOLD_CAP_BYTES || self.pre_key.len() > DTS_HOLD_CAP_FRAMES {
            let Some(old) = self.pre_key.pop_front() else {
                break;
            };
            self.pre_key_bytes -= old.data.len();
            self.dropped_pre_cluster += 1;
        }
    }

    // Write one kept frame's block. On a VfW track the block carries the frame's DTS.
    fn write_block(&mut self, block: BlockRef<'_>) -> io::Result<()> {
        let BlockRef {
            track_idx,
            pts_ns,
            keyframe,
            data,
            duration_ns,
            block_additional,
            discard_padding_ns,
        } = block;
        let is_video = self.track_is_video.get(track_idx).copied().unwrap_or(false);
        let pts_ns = self.block_time_ns(track_idx, pts_ns);
        let raw_ticks = pts_ns / TIMESTAMP_SCALE_NS;

        // Without video, hold until the sound track speaks or has kept others waiting.
        if self.base_pts_ticks.is_none() && self.primary_video_track.is_none() {
            // Nothing held can open the output yet: a frame that cannot either is not kept.
            if !keyframe && self.pre_key.is_empty() {
                self.dropped_pre_cluster += 1;
                return Ok(());
            }
            self.hold_before_key(HeldBlock {
                track_idx,
                pts_ns,
                keyframe,
                data: data.to_vec(),
                duration_ns,
                block_additional: block_additional.map(<[u8]>::to_vec),
                discard_padding_ns,
            });
            let sound_key = keyframe && track_idx == self.sound_driver;
            let sub = |t: usize| self.track_is_subtitle.get(t).copied().unwrap_or(false);
            let all = self.track_is_subtitle.iter().all(|&s| s);
            if keyframe && self.waits_since_ns.is_none() && (all || !sub(track_idx)) {
                self.waits_since_ns = Some(pts_ns);
            }
            let waited =
                (self.waits_since_ns).is_some_and(|t| pts_ns.saturating_sub(t) >= SOUND_WAIT_NS);
            // Half the cap: open rather than lose the oldest.
            let full = self.pre_key_bytes > DTS_HOLD_CAP_BYTES / 2
                || self.pre_key.len() > DTS_HOLD_CAP_FRAMES / 2;
            return if sound_key || full || waited {
                self.open_from_held()
            } else {
                Ok(())
            };
        }

        // Clusters normally open on a video keyframe so Cues resolve to a seekable
        // IDR. For an audio/subtitle-only title the sound driver's keyframes do.
        let is_video_key = keyframe && track_idx == self.cluster_driver();

        // Base is the first *kept* keyframe, NOT the first frame seen: with B-frame
        // reordering the first frame seen can have a higher PTS, which would make
        // later timestamps negative and wrap to ~u64::MAX on the `as u64` cast.
        let base = match self.base_pts_ticks {
            Some(b) => b,
            None => {
                // The marks trimmed pictures ahead of the first usable keyframe: time 0 is
                // the clip's IN, not that keyframe. The same holds when the opening is missing.
                let cut = self
                    .primary_video_track
                    .is_some_and(|t| self.continuity.dropped_for(&[t]) > 0);
                if !is_video_key {
                    if cut && !is_video {
                        self.hold_before_key(HeldBlock {
                            track_idx,
                            pts_ns,
                            keyframe,
                            data: data.to_vec(),
                            duration_ns,
                            block_additional: block_additional.map(<[u8]>::to_vec),
                            discard_padding_ns,
                        });
                    } else {
                        // No cluster can open yet: that takes a keyframe of the primary video.
                        // Drop and count, so an all-dropped run is an error at finish().
                        self.dropped_pre_cluster += 1;
                    }
                    return Ok(());
                }
                let first = raw_ticks - self.origin_lead_ticks;
                let lost_opening = self.lost_opening(first);
                // A VC-1 DTS may lie below 0.
                let base = if cut || lost_opening {
                    first.min(0)
                } else {
                    first
                };
                self.base_pts_ticks = Some(base);
                base
            }
        };
        // Floor at 0: a frame earlier than base (pre-keyframe audio, or a stream
        // discontinuity back-jump) would compute negative and wrap to ~u64::MAX on
        // the `as u64` write; clamp to t=0 instead of corrupting the timeline.
        let pts_ticks = (raw_ticks - base).max(0);

        // Nudge a truncated/backward tick to prev+1, from the last GOOD one. PTS-stamped video
        // is EXEMPT (B-frames step back). A second video track keeps its timestamps, but its
        // damage must not set the runtime.
        let is_vfw = matches!(self.vfw_dts.get(track_idx), Some(Some(_)));
        let reordered = is_video && !is_vfw;
        let mut prev = self.last_pts_ticks.get(&track_idx).copied();
        let primary = Some(track_idx) == self.primary_video_track;
        if !(reordered && primary)
            && let Some((_, blocks)) = self.jumps.get_mut(track_idx)
        {
            let second = NS_PER_SEC / TIMESTAMP_SCALE_NS;
            let good = blocks.push(pts_ticks, second);
            // Without a clear return the block still never waits for one far ahead.
            let near = |p: &i64| p.saturating_sub(pts_ticks) <= TS_JUMP_SECS * second;
            prev = good.or(prev.filter(near));
            if let Some(limit) = good {
                if let Some(end) = self.max_block_ticks.get_mut(track_idx) {
                    *end = (*end).min(limit.max(0));
                }
                self.drop_damaged_cues(track_idx, limit.max(0));
            }
        }
        let pts_ticks = block_ts(reordered, prev, pts_ticks);

        let needs_new_cluster = !self.cluster_open
            || (is_video_key && (pts_ticks - self.cluster_ts_ticks) >= CLUSTER_DURATION_TICKS);

        let mut cued = false;
        if needs_new_cluster {
            if !is_video_key {
                // No cluster is open and this frame cannot open one: drop and count.
                self.dropped_pre_cluster += 1;
                return Ok(());
            }
            // The first keyframe sits `origin_lead_ticks` after the earliest sample: open
            // its cluster as early as a block offset allows, so the earlier samples
            // replayed after it land in the same cluster and clusters stay ascending.
            let open_ts = if self.last_pts_ticks.is_empty() {
                (pts_ticks - MAX_BLOCK_REL).clamp(0, pts_ticks)
            } else {
                pts_ticks
            };
            self.start_cluster(open_ts)?;
            self.push_cue(track_idx, pts_ticks);
            cued = true;
        } else {
            let rel = pts_ticks - self.cluster_ts_ticks;
            if !(MIN_BLOCK_REL..=MAX_BLOCK_REL).contains(&rel) {
                // Block-relative timestamp is signed 16-bit (~±3.27s at 0.1ms scale); a
                // long GOP/audio stretch or PTS back-jump can wrap it, so force a fresh
                // cluster, with a Cue entry if this is a keyframe.
                self.start_cluster(pts_ticks)?;
                if keyframe {
                    self.push_cue(track_idx, pts_ticks);
                    cued = true;
                }
            }
        }

        if is_video_key {
            // A keyframe inside a cluster that a long GOP forced open is a seek point too.
            let due = self
                .last_key_cue_ticks
                .is_none_or(|last| pts_ticks.saturating_sub(last) >= CLUSTER_DURATION_TICKS);
            if !cued && due {
                self.push_cue(track_idx, pts_ticks);
                cued = true;
            }
            if cued {
                self.last_key_cue_ticks = Some(pts_ticks);
            }
        }

        // Committed to writing this frame — record its (monotonic) timestamp so
        // the next block on this track is forced strictly later.
        self.last_pts_ticks.insert(track_idx, pts_ticks);
        // Track the highest block END (start + duration when known), not just start,
        // so a back-patched Segment Duration (for a missing source duration) covers
        // the final frame's full presentation instead of understating the runtime.
        let block_end_ticks = pts_ticks + duration_ns.map_or(0, |d| ns_to_ticks(d) as i64);
        if let Some(end) = self.max_block_ticks.get_mut(track_idx) {
            *end = (*end).max(block_end_ticks);
        }

        let relative_ts = (pts_ticks - self.cluster_ts_ticks) as i16;
        let duration_ticks = duration_ns.map(ns_to_ticks);
        // Defense in depth (issue #52): a SUBTITLE block must never be a bare
        // SimpleBlock (no DefaultDuration => unbounded cue, ffmpeg "Timestamps are
        // unset"). An unknown end gets a cap; the next block shows the end, for `finish`.
        let is_subtitle = self
            .track_is_subtitle
            .get(track_idx)
            .copied()
            .unwrap_or(false);
        let is_vobsub = self
            .track_is_vobsub
            .get(track_idx)
            .copied()
            .unwrap_or(false);
        let open_end_ticks = if is_vobsub {
            VOBSUB_OPEN_END_TICKS
        } else {
            PGS_OPEN_END_TICKS
        };
        if is_subtitle && let Some((pos, start)) = self.subtitle_open_end.remove(&track_idx) {
            let ticks = (pts_ticks - start).max(1) as u64;
            // The block already carries the cap.
            if ticks < open_end_ticks {
                self.subtitle_ends.push((pos, ticks));
                if self.subtitle_ends.len() >= MAX_HELD_PATCHES {
                    self.patch_subtitle_ends()?;
                }
            }
        }
        let duration_ticks = match duration_ticks {
            Some(dt) => Some(dt),
            None if is_vobsub => vobsub_display_ns(data)
                .filter(|&ns| ns > 0)
                .map(ns_to_ticks),
            None => None,
        };
        let open_end = is_subtitle && duration_ticks.is_none();
        let duration_ticks = duration_ticks.or(open_end.then_some(open_end_ticks));
        // A BlockAdditional with BlockAddID=2 conforms only when the track declared
        // the matching mvcC mapping; if not (dependent-view params never captured
        // before the header was written), drop it and emit a plain block instead.
        let block_additional = match block_additional {
            Some(a) if self.has_mvc_mapping(track_idx) => Some(a),
            Some(_) => {
                self.additionals_dropped += 1;
                None
            }
            None => None,
        };
        // RFC 9559 5.1.3.5.3: a BlockGroup states its duration where the track has a default one.
        let grouped = discard_padding_ns != 0 || block_additional.is_some();
        let default_ns = self.default_durations.get(track_idx).copied().unwrap_or(0);
        let duration_ticks =
            duration_ticks.or_else(|| (grouped && default_ns > 0).then(|| ns_to_ticks(default_ns)));
        // A BlockGroup has no keyframe bit: a ReferenceBlock says the frame needs another one.
        // Video names its keyframe; sound (TrueHD between major syncs) says 0, "not known"
        // (RFC 9559 5.1.3.5.5). Subtitles never need one.
        let reference = if keyframe || is_subtitle {
            None
        } else if is_video {
            Some(
                self.last_video_keyframe_ticks
                    .get(track_idx)
                    .copied()
                    .flatten()
                    .map(|kf| kf - pts_ticks)
                    .unwrap_or(0),
            )
        } else {
            Some(0)
        };
        // A BlockGroup carries DiscardPadding, BlockDuration (PGS, AC-3, every MPEG-2
        // picture) or an MVC dependent view (a non-key base frame also gets its
        // ReferenceBlock, so a player never seeks to a P/B frame); else a SimpleBlock.
        if discard_padding_ns != 0 || block_additional.is_some() || duration_ticks.is_some() {
            let extras = BlockExtras {
                reference,
                duration_ticks,
                discard_padding_ns,
            };
            self.write_block_group(track_idx + 1, relative_ts, data, extras, block_additional)?;
        } else {
            self.write_simple_block(track_idx + 1, relative_ts, keyframe, data)?;
        }
        // BlockDuration is the group's last element: its 3 value bytes end the write.
        if open_end {
            self.subtitle_open_end
                .insert(track_idx, (self.pos - 3, pts_ticks));
        }
        // Recorded per track (not a single global slot) so a later non-keyframe
        // references a keyframe on its OWN track — a shared slot produced cross-track
        // references on a multi-video-track title (MVC base+EL, or a two-angle disc).
        if keyframe
            && is_video
            && let Some(slot) = self.last_video_keyframe_ticks.get_mut(track_idx)
        {
            *slot = Some(pts_ticks);
        }
        self.frame_count += 1;

        // Per-track byte total for the finalize-time BPS statistics tag.
        if let Some(b) = self.track_bytes.get_mut(track_idx) {
            *b += data.len() as u64;
        }

        // Read the channel count this frame states (see `ChannelFixup` for the rule).
        if let Some(fixup) = self.channel_fixups.get_mut(&track_idx)
            && !fixup.settled
        {
            let actual = match &mut fixup.source {
                ChannelSource::Ac3 => super::codec::ac3::acmod_channels(data).map(|c| (c, 0)),
                ChannelSource::MpegLayerII(t) => t.observe(data).map(|c| (c, 0)),
                ChannelSource::Dts => super::codec::dts::au_channels(data).map(|c| (c, 0)),
                ChannelSource::Eac3 => super::mp4::dolby_channels(data).map(|c| (c, 0)),
                // Every access unit is looked at but few hold a major sync: find it with the
                // vectorised search, then parse from there.
                ChannelSource::TrueHd => {
                    memchr::memmem::find(data, &super::codec::truehd::MAJOR_SYNC)
                        .and_then(|at| truehd_layout(&data[at..]))
                }
            };
            if let Some(actual) = actual.filter(|&(channels, _)| channels > 0) {
                if matches!(fixup.source, ChannelSource::MpegLayerII(_)) {
                    fixup.settled = true;
                    self.settle_channels(track_idx, actual)?;
                } else {
                    let core_only = matches!(fixup.source, ChannelSource::Dts)
                        && super::codec::dts::lacks_channel_total(data);
                    // A core's count is written only while nothing else was read.
                    let is_first = fixup.tally.first.is_none()
                        && !(core_only && fixup.core_tally.first.is_some());
                    if core_only {
                        fixup.core_tally.add(actual);
                    } else {
                        fixup.tally.add(actual);
                    }
                    if is_first {
                        self.write_channels(track_idx, actual.0)?;
                    }
                }
            }
        }

        // Accumulate PGS forced-subtitle state; `finish()` promotes FlagForced only
        // for a track that displayed subtitles and had every one forced.
        if let Some(fixup) = self.pgs_forced_fixups.get_mut(&track_idx) {
            fixup.tracker.observe(data);
        }

        // The first keyframe is out: what waited for it follows (the list is empty in the
        // nested calls).
        self.pre_key_bytes = 0;
        for h in std::mem::take(&mut self.pre_key) {
            self.write_block(BlockRef {
                track_idx: h.track_idx,
                pts_ns: h.pts_ns,
                keyframe: h.keyframe,
                data: &h.data,
                duration_ns: h.duration_ns,
                block_additional: h.block_additional.as_deref(),
                discard_padding_ns: h.discard_padding_ns,
            })?;
        }
        Ok(())
    }

    // Apply deferred in-place byte patches in `finish()`; offsets are disjoint
    // fixed-size regions reserved up-front, so nothing shifts. Shared by the
    // PGS-forced and FlagInterlaced fixups.
    fn patch_bytes(&mut self, patches: &[(u64, Vec<u8>)]) -> io::Result<()> {
        if patches.is_empty() {
            return Ok(());
        }
        for (off, bytes) in patches {
            self.writer.seek(std::io::SeekFrom::Start(*off))?;
            self.writer.write_all(bytes)?;
        }
        self.writer.seek(std::io::SeekFrom::Start(self.pos))?;
        Ok(())
    }

    // Write each closed Cluster's size over its unknown-size placeholder, in file order:
    // the fixed 8-byte VINT a per-cluster `ebml::end_master` back-patch would have written.
    fn patch_cluster_sizes(&mut self) -> io::Result<()> {
        if self.cluster_sizes.is_empty() {
            return Ok(());
        }
        for &(at, size) in &self.cluster_sizes {
            self.writer.seek(std::io::SeekFrom::Start(at))?;
            self.writer.write_all(&ebml::fixed_width_vint8(size))?;
        }
        self.writer.seek(std::io::SeekFrom::Start(self.pos))?;
        self.cluster_sizes.clear();
        Ok(())
    }

    // Write the end of each subtitle block another one ended over the cap it carries, in file
    // order: the 3-byte BlockDuration value.
    fn patch_subtitle_ends(&mut self) -> io::Result<()> {
        if self.subtitle_ends.is_empty() {
            return Ok(());
        }
        self.subtitle_ends.sort_unstable();
        for &(at, ticks) in &self.subtitle_ends {
            self.writer.seek(std::io::SeekFrom::Start(at))?;
            self.writer.write_all(&ticks.to_be_bytes()[5..])?;
        }
        self.writer.seek(std::io::SeekFrom::Start(self.pos))?;
        self.subtitle_ends.clear();
        Ok(())
    }

    // The track's channel count is decided: say so when the declared one was wrong (and, for
    // MP2, what decided it, right or wrong), and make the header state it, as does a TrueHD
    // track name generated from the declared one.
    fn settle_channels(&mut self, track: usize, layout: Layout) -> io::Result<()> {
        let actual = layout.0;
        let Some(fixup) = self.channel_fixups.get(&track) else {
            return Ok(());
        };
        let (claimed, name_layout) = (fixup.claimed, fixup.name_layout);
        if let ChannelSource::MpegLayerII(t) = &fixup.source {
            let (frames, last) = t.evidence();
            let ext = t.extension_signalled();
            tracing::debug!(
                target: "freemkv::diag",
                "tag=mp2.channels track={track} declared={claimed} stored={actual} frames={frames} extension_signalled={ext} last_fallback={last:?}",
            );
        }
        if claimed > 0 && actual != claimed {
            tracing::warn!(
                target: "mux",
                "audio track {track}: declared with {claimed} channels but the stored bitstream carries {actual}; trusting the bitstream",
            );
        }
        if let Some(at) = name_layout
            && let Some(text) = layout_text(layout)
        {
            self.patch_bytes(&[(at, text.into_bytes())])?;
        }
        self.write_channels(track, actual)
    }

    // Rewrites a track's 1-byte Channels value in place unless it already holds `actual`.
    fn write_channels(&mut self, track: usize, actual: u8) -> io::Result<()> {
        let Some(fixup) = self
            .channel_fixups
            .get_mut(&track)
            .filter(|f| f.written != actual)
        else {
            return Ok(());
        };
        fixup.written = actual;
        let offset = fixup.value_offset;
        self.patch_bytes(&[(offset, vec![actual])])
    }

    // Report the VfW block timestamps the deriver had to correct or guess, as the M2TS and
    // mpg sinks report theirs.
    fn warn_vfw_dts(&self) {
        let mut c = DtsCounters::default();
        for d in self.vfw_dts.iter().flatten() {
            c += d.counters();
        }
        if c != DtsCounters::default() {
            tracing::warn!(
                target: "mux",
                dts_order_violations = c.order_violations,
                dts_hold_overflow = c.hold_overflow,
                "mkv: VC-1 block timestamps (DTS) needed correction"
            );
        }
    }

    /// Finish the MKV file: write Cues element. Returns the tracks that hold no block.
    ///
    /// A cluster opens on a keyframe of the primary video track. Without video the first one
    /// opens on the earliest held keyframe of any track, and later ones on those of the sound
    /// driver. With video, the caller must deliver its keyframe before or alongside other-track
    /// data, or every frame is dropped and `finish` returns `Error::MkvInvalid` rather than emit
    /// an empty MKV.
    pub(crate) fn finish(mut self) -> io::Result<Vec<usize>> {
        // End of input resolves a VfW start-up window still open (a title of one
        // picture); its held frames go out before anything is finalized.
        for d in self.vfw_dts.iter_mut().flatten() {
            d.finish();
        }
        self.drain_dts_hold()?;
        if self.primary_video_track.is_none() && self.base_pts_ticks.is_none() {
            self.open_from_held()?;
        }
        // No keyframe came for these.
        self.dropped_pre_cluster += self.pre_key.len() as u64;
        self.warn_vfw_dts();
        // Every frame is in: AC-3, E-AC-3, DTS and TrueHD settle on their main content's count,
        // an MP2 track shorter than the tracker's look on its base count.
        let settled: Vec<(usize, Layout)> = self
            .channel_fixups
            .iter_mut()
            .filter(|(_, f)| !f.settled)
            .filter_map(|(&i, f)| {
                let count = match &mut f.source {
                    ChannelSource::MpegLayerII(t) => t.finish().map(|c| (c, 0)),
                    ChannelSource::Ac3
                    | ChannelSource::Dts
                    | ChannelSource::TrueHd
                    | ChannelSource::Eac3 => {
                        f.tally.main_content(&f.core_tally)
                    }
                };
                // A count read from the bitstream may still be the placeholder.
                if count.is_none() && f.claimed == 0 {
                    tracing::warn!(
                        target: "mux",
                        track = i + 1,
                        "audio track's channel count is unknown and its frames state none; Channels says 1"
                    );
                }
                Some((i, count?))
            })
            .collect();
        for (track, layout) in settled {
            self.settle_channels(track, layout)?;
        }
        self.continuity.report_damaged(None, self.flush.as_ref());
        // Order matters: a title the seam plan dropped ENTIRELY also has zero frames,
        // and `MkvInvalid` is classified as a skippable empty nav/menu stub — so that
        // case must be decided FIRST, or a real feature silently drops at exit 0.
        if self.frame_count == 0 && self.continuity.dropped_total() > 0 {
            return Err(crate::error::Error::SinkWroteNothing.into());
        }
        if self.frame_count == 0 {
            // Skippable, so an all-titles rip goes on; frames that arrived and were all
            // dropped are still reported.
            if self.dropped_pre_cluster > 0 {
                tracing::warn!(
                    target: "mux",
                    dropped = self.dropped_pre_cluster,
                    driver_track = self.cluster_driver(),
                    "every frame of the title was dropped: no keyframe arrived on the cluster-driving track; the title has no output"
                );
            }
            return Err(crate::error::Error::MkvInvalid.into());
        }
        // Partial pre-cluster drops don't fail the mux (leading audio ahead of the
        // first video IDR is normal), but must leave a record — this counter was
        // write-only, so frames silently vanished while the run reported success.
        if self.dropped_pre_cluster > 0 {
            tracing::warn!(
                target: "mux",
                dropped = self.dropped_pre_cluster,
                frames_written = self.frame_count,
                driver_track = self.cluster_driver(),
                "frames were discarded before the first cluster opened (no keyframe on the cluster-driving track had arrived yet); they are absent from the output"
            );
        }
        if self.additionals_dropped > 0 {
            tracing::warn!(
                target: "mux",
                dropped = self.additionals_dropped,
                "3D: the dependent view was dropped because its parameter sets were not found or not usable; the output is base-view (2D) only"
            );
        }
        self.continuity
            .check_drops(self.continuity.dropped_total(), self.frame_count)?;
        // The source declared no duration up-front (DURATION was reserved as a
        // placeholder). Derive the real runtime from the muxed timeline so the
        // Segment declares it — and so the BPS tags below can be computed.
        if self.duration_patch_pos.is_some() && self.runtime_ticks() > 0 {
            self.duration_secs =
                self.runtime_ticks() as f64 * TIMESTAMP_SCALE_NS as f64 / 1_000_000_000.0;
        }
        // Close final cluster
        self.end_cluster()?;
        self.patch_cluster_sizes()?;
        self.patch_subtitle_ends()?;

        // Correct FlagForced for PGS tracks from what the mux saw (in-place rewrite).
        // PROMOTE (0->1) a track whose displays all carry `forced_on_flag`. DEMOTE
        // (1->0) a vendor-labelled track that contradicts it, per [`super::codec::pgs::demotable`].
        let disc_uses_forced_flag = self
            .pgs_forced_fixups
            .values()
            .any(|f| f.tracker.facts().forced_displays > 0);
        let busiest = self
            .pgs_forced_fixups
            .values()
            .map(|f| f.tracker.facts().displays)
            .max()
            .unwrap_or(0);
        let rewrites: Vec<(u64, u8)> = self
            .pgs_forced_fixups
            .values()
            .filter_map(|f| {
                if f.tracker.is_forced() && !f.initial_forced {
                    return Some((f.value_offset, 1u8));
                }
                if f.initial_forced
                    && !f.tracker.is_forced()
                    && super::codec::pgs::demotable(
                        f.tracker.facts(),
                        disc_uses_forced_flag,
                        busiest,
                    )
                {
                    tracing::info!(
                        target: "mux",
                        displays = f.tracker.facts().displays,
                        forced_displays = f.tracker.facts().forced_displays,
                        busiest,
                        "PGS track labelled forced showed no forced display sets on a disc that uses the flag; clearing FlagForced"
                    );
                    return Some((f.value_offset, 0u8));
                }
                None
            })
            .collect();
        self.patch_bytes(
            &rewrites
                .into_iter()
                .map(|(off, value)| (off, vec![value]))
                .collect::<Vec<_>>(),
        )?;

        // Correct an MPEG-2 track's DefaultDuration from its measured frame period.
        let rate_patches: Vec<(u64, Vec<u8>)> = self
            .frame_rate_fixups
            .values()
            .filter_map(|f| {
                f.correction()
                    .map(|ns| (f.value_offset, ns.to_be_bytes()[8 - f.value_len..].to_vec()))
            })
            .collect();
        self.patch_bytes(&rate_patches)?;

        // Correct FlagInterlaced from the WHOLE-stream scan majority: the header
        // value came from only the FIRST coded picture. Rewrite the byte to the
        // dominant scan; on a demotion to progressive, Void the stale FieldOrder.
        let interlaced_rewrites: Vec<InterlacedRewrite> = self
            .flag_interlaced_fixups
            .values()
            .filter_map(|f| {
                // No scan signal at all (e.g. H.264/HEVC): keep the provisional value.
                if f.progressive_pics == 0 && f.interlaced_pics == 0 {
                    return None;
                }
                // Interlaced only on a strict majority — a tie stays progressive so
                // a mostly-progressive title is not needlessly deinterlaced.
                let final_interlaced = f.interlaced_pics > f.progressive_pics;
                // The majority order, when it is not the one in the header. A tie keeps that.
                let majority = match f.tff_pics.cmp(&f.bff_pics) {
                    std::cmp::Ordering::Greater => Some(ebml::FIELD_ORDER_TFF),
                    std::cmp::Ordering::Less => Some(ebml::FIELD_ORDER_BFF),
                    std::cmp::Ordering::Equal => None,
                };
                let field_order =
                    majority.filter(|&o| final_interlaced && f.initial_field_order != Some(o));
                if field_order.is_some() && f.initial_field_order.is_some() {
                    tracing::warn!(
                        target: "mux",
                        tff = f.tff_pics,
                        bff = f.bff_pics,
                        "FieldOrder corrected from the whole-stream majority; the first coded picture did not represent the title"
                    );
                }
                if final_interlaced == f.initial_interlaced && field_order.is_none() {
                    return None; // the first picture already matched the majority
                }
                Some(InterlacedRewrite {
                    value_offset: f.value_offset,
                    final_interlaced,
                    field_order_span: f.field_order_span,
                    field_order,
                    changed: final_interlaced != f.initial_interlaced,
                })
            })
            .collect();
        let mut interlaced_patches: Vec<(u64, Vec<u8>)> = Vec::new();
        for rw in &interlaced_rewrites {
            let value = if rw.final_interlaced {
                ebml::INTERLACED_INTERLACED
            } else {
                ebml::INTERLACED_PROGRESSIVE
            } as u8;
            interlaced_patches.push((rw.value_offset, vec![value]));
            if let (Some(order), Some((fo_off, fo_len))) = (rw.field_order, rw.field_order_span) {
                let mut el = Vec::new();
                ebml::write_uint(&mut el, ebml::FIELD_ORDER, u64::from(order))?;
                if el.len() as u64 == fo_len {
                    interlaced_patches.push((fo_off, el));
                }
            }
            // Demotion to progressive: the up-front FieldOrder element is now
            // contradictory — overwrite it with a same-length Void so no later
            // element shifts.
            if !rw.final_interlaced
                && let Some((fo_off, fo_len)) = rw.field_order_span
            {
                interlaced_patches.push((fo_off, ebml::void_element(fo_len as usize)?));
            }
            if rw.changed {
                tracing::warn!(
                    target: "mux",
                    interlaced = rw.final_interlaced,
                    "FlagInterlaced corrected from the whole-stream scan majority; the first coded picture did not represent the title"
                );
            }
        }
        self.patch_bytes(&interlaced_patches)?;

        // Cues and Tags are built in memory and written once: a size patched in the file costs
        // two seeks and a flush per element.
        let cues_start = self.writer.stream_position()?;
        let cues_offset = cues_start - self.segment_start;
        let have_cues = !self.cues.is_empty();
        let mut tail: Vec<u8> = Vec::new();
        if have_cues {
            let cues_pos = ebml::start_master_buf(&mut tail, ebml::CUES)?;
            for cue in &self.cues {
                let cp_pos = ebml::start_master_buf(&mut tail, ebml::CUE_POINT)?;
                ebml::write_uint(&mut tail, ebml::CUE_TIME, cue.timestamp_ticks as u64)?;
                let ctp_pos = ebml::start_master_buf(&mut tail, ebml::CUE_TRACK_POSITIONS)?;
                ebml::write_uint(&mut tail, ebml::CUE_TRACK, cue.track as u64)?;
                ebml::write_uint(&mut tail, ebml::CUE_CLUSTER_POSITION, cue.cluster_pos)?;
                ebml::end_master_buf_with(&mut tail, ctp_pos, 0)?;
                ebml::end_master_buf_with(&mut tail, cp_pos, 0)?;
            }
            ebml::end_master_buf_with(&mut tail, cues_pos, 0)?;
        }

        // Per-track BPS statistics tags (mkvmerge convention): a reader that shows
        // container `BPS` (Windows Explorer) rather than computing it from stream
        // size gets a bitrate for EVERY track this way, not just CBR audio.
        let tags_offset = cues_offset + tail.len() as u64;
        let before_tags = tail.len();
        self.append_bps_tags(&mut tail)?;
        let have_tags = tail.len() > before_tags;
        self.writer.write_all(&tail)?;

        // Back-patch SeekHead SeekPosition values now offsets are known. If no Cues
        // were written, skip the CUES fixup (else it'd point at whatever now sits at
        // `cues_offset` — Tags/EOF) and Void the whole entry below instead.
        for fixup in &self.seek_fixups {
            if (fixup.target_id == ebml::CUES && !have_cues)
                || (fixup.target_id == ebml::TAGS && !have_tags)
            {
                continue;
            }
            let offset = match fixup.target_id {
                ebml::INFO => self.info_offset,
                ebml::TRACKS => self.tracks_offset,
                // The CHAPTERS entry is reserved only with chapters, which set the offset.
                ebml::CHAPTERS => match self.chapters_offset {
                    Some(off) => off,
                    None => return Err(crate::error::Error::MkvUnencodable.into()),
                },
                ebml::CUES => cues_offset,
                ebml::TAGS => tags_offset,
                // The SeekHead reserves only the targets above.
                _ => return Err(crate::error::Error::MkvUnencodable.into()),
            };
            self.writer
                .seek(std::io::SeekFrom::Start(fixup.value_offset))?;
            self.writer.write_all(&offset.to_be_bytes())?;
        }
        // Back-patch the DURATION placeholder (source supplied no duration) with
        // the real runtime from the muxed timeline. The CUES-void and seek-to-end
        // below re-seek absolutely, so no position restore is needed here.
        if let Some(pos) = self.duration_patch_pos {
            if self.runtime_ticks() > 0 {
                self.writer.seek(std::io::SeekFrom::Start(pos))?;
                self.writer
                    .write_all(&(self.runtime_ticks() as f64).to_be_bytes())?;
            } else {
                // Timeline never advanced past tick 0 (degenerate single-frame recovery):
                // can't derive a runtime, so DON'T leave DURATION=0.0 (reads as corrupt).
                // Void the whole 11-byte element instead; `pos` is payload start (+3), back up 3.
                self.writer.seek(std::io::SeekFrom::Start(pos - 3))?;
                self.writer.write_all(&ebml::void_element(11)?)?;
            }
        }

        // A Seek entry whose element was not written becomes a Void of the same size, so the
        // SeekHead points at nothing that is not there.
        for (written, entry) in [
            (have_cues, self.cues_seek_entry_pos),
            (have_tags, self.tags_seek_entry_pos),
        ] {
            if !written && let Some(at) = entry {
                self.writer.seek(std::io::SeekFrom::Start(at))?;
                self.writer
                    .write_all(&ebml::void_element(SEEK_ENTRY_LEN)?)?;
            }
        }
        self.writer.seek(std::io::SeekFrom::End(0))?;
        // The Segment ends here. RFC 9559 §5.1: an unknown size is for live output, and
        // mkvmerge hangs on it in a file.
        ebml::end_master(&mut self.writer, self.segment_start - 8)?;

        self.writer.flush()?;
        Ok((0..self.track_bytes.len())
            .filter(|&t| self.track_bytes[t] == 0)
            .collect())
    }

    // Write a Tags master with a per-track BPS SimpleTag (bytes*8/duration),
    // mirroring mkvmerge so readers like Windows Explorer show a bitrate.
    // No-op when duration is unknown or no track carried any bytes.
    fn append_bps_tags(&self, out: &mut Vec<u8>) -> io::Result<()> {
        if self.duration_secs <= 0.0 {
            return Ok(());
        }
        if self.track_bytes.iter().all(|&b| b == 0) {
            return Ok(());
        }
        let tags_pos = ebml::start_master_buf(out, ebml::TAGS)?;
        for (&uid, &bytes) in self.track_uids.iter().zip(self.track_bytes.iter()) {
            if bytes == 0 {
                continue;
            }
            // bits per second = bytes * 8 / duration_secs, rounded to nearest.
            let bps = ((bytes as f64) * 8.0 / self.duration_secs).round() as u64;
            let tag_pos = ebml::start_master_buf(out, ebml::TAG)?;
            // Targets → TagTrackUID (this tag applies to one track).
            let targets_pos = ebml::start_master_buf(out, ebml::TARGETS)?;
            ebml::write_uint(out, ebml::TAG_TRACK_UID, uid)?;
            ebml::end_master_buf_with(out, targets_pos, 0)?;
            // SimpleTag(TagName="BPS", TagString="<bps>").
            let st_pos = ebml::start_master_buf(out, ebml::SIMPLE_TAG)?;
            ebml::write_string(out, ebml::TAG_NAME, "BPS")?;
            ebml::write_string(out, ebml::TAG_STRING, &bps.to_string())?;
            ebml::end_master_buf_with(out, st_pos, 0)?;
            ebml::end_master_buf_with(out, tag_pos, 0)?;
        }
        ebml::end_master_buf_with(out, tags_pos, 0)?;
        Ok(())
    }

    // A seek point for `track_idx` at `ticks`, in the open cluster.
    fn push_cue(&mut self, track_idx: usize, ticks: i64) {
        if self.cues.len() >= MAX_CUES {
            if !std::mem::replace(&mut self.cues_thinned, true) {
                tracing::warn!(
                    target: "mux",
                    cues = self.cues.len(),
                    "too many seek points; every second one is dropped"
                );
            }
            let mut keep = false;
            self.cues.retain(|_| {
                keep = !keep;
                keep
            });
        }
        self.cues.push(CuePoint {
            timestamp_ticks: ticks,
            track: track_idx + 1,
            cluster_pos: self.cluster_pos - self.segment_start,
        });
    }

    fn start_cluster(&mut self, ts_ticks: i64) -> io::Result<()> {
        // Close previous cluster if open
        if self.cluster_open {
            self.end_cluster()?;
        }
        self.cluster_pos = self.pos;
        ebml::write_id(&mut self.out(), ebml::CLUSTER)?;
        self.cluster_size_pos = self.pos;
        ebml::write_unknown_size(&mut self.out())?;
        ebml::write_uint(&mut self.out(), ebml::CLUSTER_TIMESTAMP, ts_ticks as u64)?;
        self.cluster_ts_ticks = ts_ticks;
        self.cluster_open = true;
        Ok(())
    }

    // Record the closed Cluster's size for `finish()`; no seek back now.
    fn end_cluster(&mut self) -> io::Result<()> {
        if self.cluster_open {
            let size = self.pos - self.cluster_size_pos - 8;
            if size >= 0x0100_0000_0000_0000 {
                return Err(crate::error::Error::MkvUnencodable.into());
            }
            self.cluster_sizes.push((self.cluster_size_pos, size));
            self.cluster_open = false;
            if self.cluster_sizes.len() >= MAX_HELD_PATCHES {
                self.patch_cluster_sizes()?;
            }
        }
        Ok(())
    }

    fn write_simple_block(
        &mut self,
        track_num: usize,
        relative_ts: i16,
        keyframe: bool,
        data: &[u8],
    ) -> io::Result<()> {
        // SimpleBlock: [track_number VINT] [relative_ts i16] [flags u8] [data]
        let (tv, tv_len) = track_vint(track_num);
        let track_vint = &tv[..tv_len];

        let flags: u8 = if keyframe { 0x80 } else { 0x00 };

        let block_size = track_vint.len() + 2 + 1 + data.len(); // vint + ts(2) + flags(1) + data
        // The header (at most 1 + 8 + 3 + 2 + 1 bytes) goes out in one write, not five.
        let mut head = io::Cursor::new([0u8; 16]);
        ebml::write_id(&mut head, ebml::SIMPLE_BLOCK)?;
        ebml::write_size(&mut head, block_size as u64)?;
        head.write_all(track_vint)?;
        head.write_all(&relative_ts.to_be_bytes())?;
        head.write_all(&[flags])?;
        let head_len = head.position() as usize;
        let mut out = self.out();
        out.write_all(&head.get_ref()[..head_len])?;
        out.write_all(data)
    }

    // Write a BlockGroup with no seek and no payload copy: its small head and trailer are
    // built in the reused scratch buffer, the frame and MVC dependent AU are written
    // straight from their slices in between: the same bytes as one contiguous write.
    fn write_block_group(
        &mut self,
        track_num: usize,
        relative_ts: i16,
        data: &[u8],
        extras: BlockExtras,
        additional: Option<&[u8]>,
    ) -> io::Result<()> {
        let mut buf = std::mem::take(&mut self.block_group_buf);
        buf.clear();
        let res = Self::build_block_group(
            &mut buf,
            track_num,
            relative_ts,
            data.len(),
            extras,
            additional.map(<[u8]>::len),
        )
        .and_then(|head| {
            let mut out = self.out();
            out.write_all(&buf[..head])?;
            out.write_all(data)?;
            out.write_all(&buf[head..])?;
            match additional {
                Some(a) => out.write_all(a),
                None => Ok(()),
            }
        });
        // Hand the scratch buffer back so the next frame reuses it, on error too.
        self.block_group_buf = buf;
        res
    }

    // Assemble a BlockGroup into `buf` minus its two payloads: the frame (`data_len`
    // bytes) goes at the returned split, the MVC dependent AU (`additional_len`, as
    // BlockAdditions > BlockMore { BlockAddID=2, BlockAdditional }) after the buffer.
    fn build_block_group(
        buf: &mut Vec<u8>,
        track_num: usize,
        relative_ts: i16,
        data_len: usize,
        extras: BlockExtras,
        additional_len: Option<usize>,
    ) -> io::Result<usize> {
        let BlockExtras {
            reference,
            duration_ticks,
            discard_padding_ns,
        } = extras;
        let (tv, tv_len) = track_vint(track_num);
        let track_vint = &tv[..tv_len];
        // The 0x80 Keyframe flag is SimpleBlock-only; inside a BlockGroup Block
        // it is reserved and MUST be 0 — keyframe-ness is signalled by the
        // presence/absence of ReferenceBlock.
        let flags: u8 = 0x00;
        let block_size = track_vint.len() + 2 + 1 + data_len;

        let bg_pos = ebml::start_master_buf(buf, ebml::BLOCK_GROUP)?;
        ebml::write_id(buf, ebml::BLOCK)?;
        ebml::write_size(buf, block_size as u64)?;
        buf.extend_from_slice(track_vint);
        buf.extend_from_slice(&relative_ts.to_be_bytes());
        buf.push(flags);
        let head = buf.len();
        if discard_padding_ns != 0 {
            ebml::write_int(buf, ebml::DISCARD_PADDING, discard_padding_ns)?;
        }
        if let Some(dt) = duration_ticks {
            ebml::write_uint(buf, ebml::BLOCK_DURATION, dt)?;
        }
        if let Some(ref_off) = reference {
            ebml::write_int(buf, ebml::REFERENCE_BLOCK, ref_off)?;
        }
        let outside = additional_len.unwrap_or(0) as u64;
        if let Some(len) = additional_len {
            let adds_pos = ebml::start_master_buf(buf, ebml::BLOCK_ADDITIONS)?;
            let more_pos = ebml::start_master_buf(buf, ebml::BLOCK_MORE)?;
            ebml::write_uint(buf, ebml::BLOCK_ADD_ID, BLOCK_ADD_ID_VALUE_MVC)?;
            ebml::write_id(buf, ebml::BLOCK_ADDITIONAL)?;
            ebml::write_size(buf, len as u64)?;
            ebml::end_master_buf_with(buf, more_pos, outside)?;
            ebml::end_master_buf_with(buf, adds_pos, outside)?;
        }
        ebml::end_master_buf_with(buf, bg_pos, data_len as u64 + outside)?;
        Ok(head)
    }
}

// The BlockGroup elements beside the Block: ReferenceBlock, BlockDuration, DiscardPadding.
#[derive(Clone, Copy)]
struct BlockExtras {
    reference: Option<i64>,
    duration_ticks: Option<u64>,
    discard_padding_ns: i64,
}

#[cfg(test)]
#[path = "mkv_tests.rs"]
mod tests;
