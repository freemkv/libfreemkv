//! A TrackEntry's Video metadata: size, shape, colour, HDR and frame rate.

use super::ebml_read::{
    MAX_STRING_LEN, checked_size, for_each_child, read_uint_bounded, skip_bytes,
};
use crate::disc::*;
use crate::mux::ebml;
use std::io::{self, Read};

// Matroska Video>DisplayUnit (RFC 9559 5.1.4.1.28.14); 3 = aspect ratio, 4 = unknown.
pub(super) const DISPLAY_UNIT: u32 = 0x54B2;
pub(super) const DISPLAY_UNIT_UNKNOWN: u64 = 4;
// Video>PixelCrop{Bottom,Top,Left,Right} (RFC 9559 5.1.4.1.28.8-11).
pub(super) const PIXEL_CROP_BOTTOM: u32 = 0x54AA;
pub(super) const PIXEL_CROP_TOP: u32 = 0x54BB;
const PIXEL_CROP_LEFT: u32 = 0x54CC;
const PIXEL_CROP_RIGHT: u32 = 0x54DD;

// The Video children a remux carries on: pixel and display size, and Colour.
#[derive(Default)]
pub(super) struct VideoMeta {
    pub(super) pixel_width: u32,
    pub(super) pixel_height: u32,
    pub(super) display_width: Option<u64>,
    pub(super) display_height: Option<u64>,
    pub(super) display_unit: u64,
    // PixelCrop (bottom, top, left, right).
    pub(super) crop: [u64; 4],
    // (matrix, transfer, primaries, range) as declared; `None` = no Colour element.
    pub(super) colour: Option<[Option<u64>; 4]>,
    pub(super) interlaced: bool,
    // FieldOrder as stored, when it names one.
    pub(super) field_order: Option<u8>,
    // Colour carries MasteringMetadata, MaxCLL or MaxFALL, which a remux does not carry on.
    pub(super) static_hdr: bool,
}

impl VideoMeta {
    // The resolution bucket of the coded size and scan type. 1088 is 1080 lines in whole
    // macroblocks.
    pub(super) fn resolution(&self) -> Resolution {
        let res = match self.pixel_height {
            1081..=1088 => Resolution::R1080p,
            h => Resolution::from_height(h),
        };
        match res {
            Resolution::R480p if self.interlaced => Resolution::R480i,
            Resolution::R576p if self.interlaced => Resolution::R576i,
            Resolution::R1080p if self.interlaced => Resolution::R1080i,
            res => res,
        }
    }

    // The coded size, when `res` cannot stand for it; a side past 16 bits is damage.
    pub(super) fn off_bucket_size(&self, res: Resolution) -> Option<(u32, u32)> {
        let (w, h) = (self.pixel_width, self.pixel_height);
        let sane = (1..=0xFFFF).contains(&w) && (1..=0xFFFF).contains(&h);
        (sane && res.pixels() != Some((w, h))).then_some((w, h))
    }

    // Display shape as a reduced `(w, h)` when it differs from the writer's pixel grid for `res`.
    pub(super) fn display_aspect(&self, res: Resolution) -> Option<(u32, u32)> {
        // RFC 9559: the Display size defaults to the pixel size minus the PixelCrop edges.
        let [cb, ct, cl, cr] = self.crop;
        let pw = u64::from(self.pixel_width).saturating_sub(cl.saturating_add(cr));
        let ph = u64::from(self.pixel_height).saturating_sub(ct.saturating_add(cb));
        let (dw, dh) = if self.display_unit == DISPLAY_UNIT_UNKNOWN {
            (pw, ph)
        } else {
            (
                self.display_width.unwrap_or(pw),
                self.display_height.unwrap_or(ph),
            )
        };
        // Nothing here crops, so the shape is scaled back to the whole coded picture.
        let w = u128::from(dw) * u128::from(self.pixel_width) * u128::from(ph);
        let h = u128::from(dh) * u128::from(self.pixel_height) * u128::from(pw);
        if w == 0 || h == 0 {
            return None;
        }
        let (mut a, mut b) = (w, h);
        while b != 0 {
            (a, b) = (b, a % b);
        }
        let (w, h) = (u32::try_from(w / a).ok()?, u32::try_from(h / a).ok()?);
        let (bw, bh) = res.pixels()?;
        if u64::from(w) * u64::from(bh) == u64::from(bw) * u64::from(h) {
            return None;
        }
        Some((w, h))
    }

    // Declared CICP; absent members take their Matroska defaults (2 = unspecified, range 0).
    pub(super) fn cicp(&self) -> Option<MeasuredCicp> {
        let [m, t, p, r] = self.colour?;
        let code =
            |v: Option<u64>, default: u8| v.map_or(default, |v| u8::try_from(v).unwrap_or(default));
        Some(MeasuredCicp {
            matrix: code(m, 2),
            transfer: code(t, 2),
            primaries: code(p, 2),
            range: code(r, 0),
        })
    }
}

// Parse a TrackEntry's Video body.
pub(super) fn parse_video(r: &mut impl Read, size: u64) -> io::Result<VideoMeta> {
    let mut v = VideoMeta::default();
    // Untrusted u64: saturate rather than wrap onto a real size.
    let dim = |x: u64| u32::try_from(x).unwrap_or(u32::MAX);
    for_each_child(r, size, |r, id, cs| {
        match id {
            ebml::PIXEL_WIDTH => v.pixel_width = dim(read_uint_bounded(r, cs)?),
            ebml::PIXEL_HEIGHT => v.pixel_height = dim(read_uint_bounded(r, cs)?),
            ebml::DISPLAY_WIDTH => {
                v.display_width = (cs > 0).then(|| read_uint_bounded(r, cs)).transpose()?;
            }
            ebml::DISPLAY_HEIGHT => {
                v.display_height = (cs > 0).then(|| read_uint_bounded(r, cs)).transpose()?;
            }
            DISPLAY_UNIT => v.display_unit = read_uint_bounded(r, cs)?,
            PIXEL_CROP_BOTTOM => v.crop[0] = read_uint_bounded(r, cs)?,
            PIXEL_CROP_TOP => v.crop[1] = read_uint_bounded(r, cs)?,
            PIXEL_CROP_LEFT => v.crop[2] = read_uint_bounded(r, cs)?,
            PIXEL_CROP_RIGHT => v.crop[3] = read_uint_bounded(r, cs)?,
            ebml::FLAG_INTERLACED => {
                v.interlaced = read_uint_bounded(r, cs)? == ebml::INTERLACED_INTERLACED;
            }
            // 1/9 top field first, 6/14 bottom field first (RFC 9559 FieldOrder); the other
            // values name no order.
            ebml::FIELD_ORDER => {
                v.field_order = u8::try_from(read_uint_bounded(r, cs)?)
                    .ok()
                    .filter(|o| matches!(o, 1 | 6 | 9 | 14));
            }
            ebml::COLOUR => {
                let mut c = [None; 4];
                let mut static_hdr = false;
                for_each_child(r, cs, |r, cid, ccs| {
                    let slot = match cid {
                        ebml::MATRIX_COEFFICIENTS => 0,
                        ebml::TRANSFER_CHARACTERISTICS => 1,
                        ebml::PRIMARIES => 2,
                        ebml::RANGE => 3,
                        ebml::MASTERING_METADATA | ebml::MAX_CLL | ebml::MAX_FALL => {
                            static_hdr = true;
                            return skip_bytes(r, ccs);
                        }
                        _ => return skip_bytes(r, ccs),
                    };
                    // An empty code is the default, as an absent one is.
                    if ccs == 0 {
                        return Ok(());
                    }
                    c[slot] = Some(read_uint_bounded(r, ccs)?);
                    Ok(())
                })?;
                v.colour = Some(c);
                v.static_hdr |= static_hdr;
            }
            _ => skip_bytes(r, cs)?,
        }
        Ok(())
    })?;
    Ok(v)
}

// The BlockAddIDType of a BlockAdditionMapping.
pub(super) fn mapping_kind(mapping: &[u8]) -> Option<u64> {
    let mut kind = None;
    let mut body = mapping;
    for_each_child(&mut body, mapping.len() as u64, |r, id, cs| {
        match id {
            ebml::BLOCK_ADD_ID_TYPE => kind = Some(read_uint_bounded(r, cs)?),
            _ => skip_bytes(r, cs)?,
        }
        Ok(())
    })
    .ok()?;
    kind
}

// Whether a BlockAdditionMapping is a Dolby Vision record and, if so, whether the track holds
// the base layer (bl_present_flag, the last bit of the record's fourth byte).
pub(super) fn dolby_vision_bl(mapping: &[u8]) -> Option<bool> {
    let (mut kind, mut record) = (0u64, Vec::new());
    let mut body = mapping;
    for_each_child(&mut body, mapping.len() as u64, |r, id, cs| {
        match id {
            ebml::BLOCK_ADD_ID_TYPE => kind = read_uint_bounded(r, cs)?,
            ebml::BLOCK_ADD_ID_EXTRA_DATA => {
                record = ebml::read_binary_val(r, checked_size(cs, MAX_STRING_LEN)?)?;
            }
            _ => skip_bytes(r, cs)?,
        }
        Ok(())
    })
    .ok()?;
    use super::super::mkv::{BLOCK_ADD_ID_TYPE_DVCC, BLOCK_ADD_ID_TYPE_DVVC};
    if kind != BLOCK_ADD_ID_TYPE_DVCC && kind != BLOCK_ADD_ID_TYPE_DVVC {
        return None;
    }
    record.get(3).map(|b| b & 1 == 1)
}

// H.273 transfer 16 = PQ (HDR10), 18 = HLG. Dolby Vision is told by its BlockAdditionMapping;
// HDR10+ is not told apart.
pub(in crate::mux) fn hdr_from_transfer(transfer: u8) -> HdrFormat {
    match transfer {
        16 => HdrFormat::Hdr10,
        18 => HdrFormat::Hlg,
        _ => HdrFormat::Sdr,
    }
}

pub(in crate::mux) fn color_space_from_primaries(primaries: u8) -> ColorSpace {
    match primaries {
        1 => ColorSpace::Bt709,
        5 => ColorSpace::Bt470bg,
        6 => ColorSpace::Smpte170m,
        9 => ColorSpace::Bt2020,
        _ => ColorSpace::Unknown,
    }
}

// Standard rate whose frame period is within 0.01% of DefaultDuration `ns`.
pub(super) fn frame_rate_from_ns(ns: u64) -> FrameRate {
    use FrameRate::*;
    [F23_976, F24, F25, F29_97, F30, F50, F59_94, F60]
        .into_iter()
        .find(|r| {
            let (num, den) = r.as_fraction();
            let exact = 1e9 * f64::from(den) / f64::from(num);
            (ns as f64 - exact).abs() <= exact * 1e-4
        })
        .unwrap_or(Unknown)
}
