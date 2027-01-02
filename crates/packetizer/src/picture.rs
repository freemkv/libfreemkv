//! Picture geometry of a video track: the coded size its codec private states, the lines that
//! are picture rather than macroblock padding, and the size and display shape a writer declares.

use super::decode_ts::AnnexB;
use crate::codec::{h264, hevc, vc1};
use titles::{Codec, Resolution, VideoStream};

/// Cropped luma size from the first SPS of an avcC/hvcC record.
pub fn coded_picture_size(codec: Codec, record: &[u8]) -> Option<(u32, u32)> {
    match codec {
        Codec::H264 => {
            let es = crate::hevc::avcc_to_annex_b(record)?;
            let sps = AnnexB::new(&es).find(|n| n.first().is_some_and(|b| b & 0x1F == 7))?;
            h264::parse_sps_dts_info(sps)?.size
        }
        Codec::Hevc => {
            let es = crate::hevc::hvcc_to_annex_b(record)?;
            let sps =
                AnnexB::new(&es).find(|n| n.first().is_some_and(|b| (b >> 1) & 0x3F == 33))?;
            hevc::parse_sps_size(sps)
        }
        _ => None,
    }
}

/// The lines of a picture stored in whole macroblocks: 1088 for 1080, 2176 for 2160.
pub fn picture_lines(w: u32, h: u32) -> u32 {
    match (w, h) {
        (1440 | 1920, 1088) => 1080,
        (3840, 2176) => 2160,
        _ => h,
    }
}

/// `picture_lines`, unless the stated `aspect` has square pixels over every coded line: then
/// none of them is padding.
pub fn shown_lines(w: u32, h: u32, aspect: Option<(u32, u32)>) -> u32 {
    match aspect.filter(|&(n, d)| n > 0 && d > 0) {
        Some((n, d)) if u64::from(n) * u64::from(h) == u64::from(d) * u64::from(w) => h,
        _ => picture_lines(w, h),
    }
}

/// The coded size and display shape of a video track where both are known: a stated aspect,
/// or a coded size that keeps the nominal shape. `None`: the writer keeps its own rule.
pub fn settled_picture(v: &VideoStream, private: &[u8]) -> Option<((u32, u32), (u32, u32))> {
    let nominal = v.resolution.pixels()?;
    let (w, h) = match v.codec {
        Codec::Mpeg2 => mpeg2_hd_size(private)?,
        Codec::Vc1 => vc1::parse_vc1_resolution(vc1::seq_header_in(private)?)?,
        codec => coded_picture_size(codec, private)?,
    };
    let size = (w, shown_lines(w, h, v.display_aspect));
    if !(1..=0xFFFF).contains(&size.0) || !(1..=0xFFFF).contains(&size.1) {
        return None;
    }
    if let Some(stated) = v.display_aspect.filter(|&(n, d)| n > 0 && d > 0) {
        return Some((size, stated));
    }
    let same_shape =
        u64::from(size.0) * u64::from(nominal.1) == u64::from(nominal.0) * u64::from(size.1);
    (same_shape || (size == (1440, 1080) && nominal == (1920, 1080))).then_some((size, nominal))
}

/// `w:h` in lowest terms. `None` where a side is 0 or does not fit.
pub fn lowest_terms(w: u128, h: u128) -> Option<(u32, u32)> {
    if w == 0 || h == 0 {
        return None;
    }
    let (mut g, mut rest) = (w, h);
    while rest != 0 {
        (g, rest) = (rest, g % rest);
    }
    Some((u32::try_from(w / g).ok()?, u32::try_from(h / g).ok()?))
}

/// The display shape `w:h` in lowest terms, where it differs from the nominal one of `res`.
pub fn unusual_shape(w: u128, h: u128, res: Resolution) -> Option<(u32, u32)> {
    let (bw, bh) = res.pixels()?;
    lowest_terms(w, h)
        .filter(|&(w, h)| u64::from(w) * u64::from(bh) != u64::from(bw) * u64::from(h))
}

// Size from an MPEG-2 sequence header, for HD only: SD keeps the writer's own rule, and so does
// a size extension (ISO/IEC 13818-2 6.2.2.3), which no disc uses.
fn mpeg2_hd_size(private: &[u8]) -> Option<(u32, u32)> {
    let at = private.windows(4).position(|w| w == [0, 0, 1, 0xB3])?;
    let b = private.get(at + 4..at + 7)?;
    let w = u32::from(b[0]) << 4 | u32::from(b[1] >> 4);
    let h = u32::from(b[1] & 0x0F) << 8 | u32::from(b[2]);
    let extended = private.windows(7).any(|x| {
        x[..4] == [0, 0, 1, 0xB5] && x[4] >> 4 == 1 && (x[5] & 0x01 != 0 || x[6] & 0xE0 != 0)
    });
    (!extended && (w > 720 || h > 576)).then_some((w, h))
}
