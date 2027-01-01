//! Colour and codec configuration records: CICP code points, Dolby Vision, HDR10 and MVC.

use super::ebml;
use crate::disc::{ColorSpace, HdrFormat, VideoStream};
use std::io::{self, Seek, Write};

// ── CICP colour codes (ITU-T H.273) ──────────────────────────────────────────
// Matroska's Colour element (RFC 9559) carries Matrix/Transfer/Primaries verbatim as
// ITU-T H.273 CICP code-points; named constants keep each value traceable to the spec table.

/// ColourPrimaries = 1 (BT.709 / sRGB) — ITU-T H.273 Table 2.
pub(super) const CICP_PRIMARIES_BT709: u8 = 1;
/// ColourPrimaries = 5 (BT.470 System B/G — PAL/SECAM SD) — ITU-T H.273 Table 2.
pub(super) const CICP_PRIMARIES_BT470BG: u8 = 5;
/// ColourPrimaries = 6 (BT.601-525 / SMPTE 170M — NTSC SD) — ITU-T H.273 Table 2.
pub(super) const CICP_PRIMARIES_BT601_525: u8 = 6;
/// ColourPrimaries = 9 (BT.2020 / BT.2100) — ITU-T H.273 Table 2.
pub(super) const CICP_PRIMARIES_BT2020: u8 = 9;
/// ColourPrimaries = 2 ("unspecified" — colorimetry unknown) — ITU-T H.273
/// Table 2.
pub(super) const CICP_PRIMARIES_UNSPECIFIED: u8 = 2;

/// TransferCharacteristics = 1 (BT.709) — ITU-T H.273 Table 3.
pub(super) const CICP_TRANSFER_BT709: u8 = 1;
/// TransferCharacteristics = 5 (BT.470 System B/G) — ITU-T H.273 Table 3.
pub(super) const CICP_TRANSFER_BT470BG: u8 = 5;
/// TransferCharacteristics = 6 (BT.601-525 / SMPTE 170M) — ITU-T H.273 Table 3.
pub(super) const CICP_TRANSFER_BT601_525: u8 = 6;
/// TransferCharacteristics = 14 (BT.2020 10-bit, SDR) — ITU-T H.273 Table 3.
pub(super) const CICP_TRANSFER_BT2020_10: u8 = 14;
/// TransferCharacteristics = 16 (SMPTE ST 2084 / PQ — HDR10/HDR10+/DV) — ITU-T
/// H.273 Table 3.
pub(super) const CICP_TRANSFER_PQ: u8 = 16;
/// TransferCharacteristics = 18 (ARIB STD-B67 / Hybrid Log-Gamma) — ITU-T H.273
/// Table 3.
pub(super) const CICP_TRANSFER_HLG: u8 = 18;
/// TransferCharacteristics = 2 ("unspecified" — transfer unknown) — ITU-T H.273
/// Table 3.
pub(super) const CICP_TRANSFER_UNSPECIFIED: u8 = 2;

/// MatrixCoefficients = 1 (BT.709) — ITU-T H.273 Table 4.
pub(super) const CICP_MATRIX_BT709: u8 = 1;
/// MatrixCoefficients = 5 (BT.470 System B/G) — ITU-T H.273 Table 4.
pub(super) const CICP_MATRIX_BT470BG: u8 = 5;
/// MatrixCoefficients = 6 (BT.601-525 / SMPTE 170M) — ITU-T H.273 Table 4.
pub(super) const CICP_MATRIX_BT601_525: u8 = 6;
/// MatrixCoefficients = 9 (BT.2020 non-constant luminance) — ITU-T H.273 Table 4.
pub(super) const CICP_MATRIX_BT2020NC: u8 = 9;
/// MatrixCoefficients = 2 ("unspecified" — matrix unknown) — ITU-T H.273 Table 4.
pub(super) const CICP_MATRIX_UNSPECIFIED: u8 = 2;

/// Matroska Colour/Range = 1 (broadcast / studio-swing "limited" range). RFC
/// 9559 Range element. (0 = unspecified, 2 = full.)
pub(super) const COLOUR_RANGE_LIMITED: u8 = 1;

// Build an MVCDecoderConfigurationRecord (BlockAddIDExtraData for the mvcC mapping). `None` if
// either param set is absent, too short, or too long.
pub(super) fn mvc_decoder_config_record(subset_sps: &[u8], pps: &[u8]) -> Option<Vec<u8>> {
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
pub(super) fn mvc_codec_private(avcc: &[u8], record: &[u8]) -> Vec<u8> {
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
pub(super) fn dv_level_2160p(num: u32, den: u32) -> u8 {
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
pub(super) fn write_hdr10<W: Write + Seek>(
    w: &mut W,
    h: &crate::mux::codec::Hdr10Metadata,
) -> io::Result<()> {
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
