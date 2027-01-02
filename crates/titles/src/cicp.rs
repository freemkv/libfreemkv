//! Colour as ITU-T H.273 numbers it (CICP): matrix, transfer, primaries and range. Matroska
//! and MP4 store these numbers.

use crate::{ColorSpace, HdrFormat, VideoStream};

// ColourPrimaries, H.273 table 2.
pub const CICP_PRIMARIES_BT709: u8 = 1;
pub const CICP_PRIMARIES_UNSPECIFIED: u8 = 2;
/// BT.470 System B/G: PAL and SECAM.
pub const CICP_PRIMARIES_BT470BG: u8 = 5;
/// BT.601 with 525 lines, SMPTE 170M: NTSC.
pub const CICP_PRIMARIES_BT601_525: u8 = 6;
pub const CICP_PRIMARIES_BT2020: u8 = 9;

// TransferCharacteristics, H.273 table 3.
pub const CICP_TRANSFER_BT709: u8 = 1;
pub const CICP_TRANSFER_UNSPECIFIED: u8 = 2;
pub const CICP_TRANSFER_BT470BG: u8 = 5;
pub const CICP_TRANSFER_BT601_525: u8 = 6;
/// BT.2020 with 10 bits, SDR.
pub const CICP_TRANSFER_BT2020_10: u8 = 14;
/// SMPTE ST 2084: HDR10, HDR10+ and Dolby Vision.
pub const CICP_TRANSFER_PQ: u8 = 16;
/// Hybrid Log-Gamma, ARIB STD-B67.
pub const CICP_TRANSFER_HLG: u8 = 18;

// MatrixCoefficients, H.273 table 4.
pub const CICP_MATRIX_BT709: u8 = 1;
pub const CICP_MATRIX_UNSPECIFIED: u8 = 2;
/// BT.2020 with non-constant luminance.
pub const CICP_MATRIX_BT2020NC: u8 = 9;

/// The limited (studio) range as Matroska's Range element says it (RFC 9559); 2 is full.
pub const COLOUR_RANGE_LIMITED: u8 = 1;

/// CICP (matrix, transfer, primaries, range) of a colour space alone: SDR transfer, limited range.
pub fn cicp_for_color_space(cs: ColorSpace) -> (u8, u8, u8, u8) {
    let (primaries, transfer) = match cs {
        ColorSpace::Bt709 => (CICP_PRIMARIES_BT709, CICP_TRANSFER_BT709),
        ColorSpace::Bt2020 => (CICP_PRIMARIES_BT2020, CICP_TRANSFER_BT2020_10),
        ColorSpace::Bt470bg => (CICP_PRIMARIES_BT470BG, CICP_TRANSFER_BT470BG),
        ColorSpace::Smpte170m => (CICP_PRIMARIES_BT601_525, CICP_TRANSFER_BT601_525),
        ColorSpace::Unknown => (CICP_PRIMARIES_UNSPECIFIED, CICP_TRANSFER_UNSPECIFIED),
    };
    // H.273 gives the matrix of each of these the number of its primaries.
    (primaries, transfer, primaries, COLOUR_RANGE_LIMITED)
}

/// The CICP (matrix, transfer, primaries, range) of a video stream, for every sink: what the
/// bitstream states, else what its colour space and HDR format mean.
pub fn cicp_for_video(v: &VideoStream) -> (u8, u8, u8, u8) {
    if let Some(c) = v.measured_cicp {
        return (c.matrix, c.transfer, c.primaries, c.range);
    }
    let (m, sdr, p, r) = cicp_for_color_space(v.color_space);
    let t = match v.hdr {
        HdrFormat::Hdr10 | HdrFormat::Hdr10Plus | HdrFormat::DolbyVision => CICP_TRANSFER_PQ,
        HdrFormat::Hlg => CICP_TRANSFER_HLG,
        HdrFormat::Sdr => sdr,
    };
    (m, t, p, r)
}

/// The HDR format a transfer number alone tells: HDR10 stands for HDR10+ and Dolby Vision too.
pub fn hdr_from_transfer(transfer: u8) -> HdrFormat {
    match transfer {
        CICP_TRANSFER_PQ => HdrFormat::Hdr10,
        CICP_TRANSFER_HLG => HdrFormat::Hlg,
        _ => HdrFormat::Sdr,
    }
}

/// The colour space of the primaries' number.
pub fn color_space_from_primaries(primaries: u8) -> ColorSpace {
    let named = ColorSpace::ALL
        .iter()
        .find(|&&cs| cicp_for_color_space(cs).2 == primaries);
    named.copied().unwrap_or(ColorSpace::Unknown)
}
