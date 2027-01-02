//! The copy control flags of a Blu-ray: its CPS Unit Usage Files (`CPSUnitNNNNN.cci`).

use crate::SECTOR_BYTES;
use crate::mkb::AacsVersion;

/// What the disc allows to be done with a CPS unit (`[BD]` Table 3-22).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CopyControl {
    /// Copy control not asserted.
    Free,
    /// No more copies. Reserved on a pressed disc.
    NoMoreCopies,
    /// One generation of copies.
    OneGeneration,
    /// No copies.
    Never,
}

/// The Basic CCI of one CPS unit (`[BD]` §3.9.4.2).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BasicCci {
    pub copy_control: CopyControl,
    /// Encryption Plus Non-assertion is asserted: copies are free, but must stay encrypted.
    /// It means something only with [`CopyControl::Free`].
    pub epn: bool,
    /// Analogue HD output must be a picture of reduced resolution.
    pub image_constraint: bool,
    /// No analogue output at all.
    pub digital_only: bool,
    /// The analogue copy protection (APSTB, `[BD]` Table 3-25): 0 off, 1-3 APS1 of that type,
    /// 4-5 reserved, 6-7 APS2.
    pub analog_protection: u8,
    /// The titles in this unit.
    pub titles: u16,
    /// Those of them that need permission from a server before playback.
    pub enhanced_titles: u16,
}

/// The Basic CCI of a CPS Unit Usage File (`[BD]` §3.9.4): a 16-byte header with the number of
/// blocks, then blocks of type, version, length and data, up to the end of the first sector.
/// `None` is "unknown": a damaged file, one without a Basic CCI of version 0x0100, or an AACS 2
/// disc, whose format is not published.
pub fn parse_cps_unit_usage(data: &[u8], version: AacsVersion) -> Option<BasicCci> {
    const BASIC_CCI: [u8; 4] = [0x01, 0x01, 0x01, 0x00];
    if version != AacsVersion::V10 {
        return None;
    }
    let data = &data[..data.len().min(SECTOR_BYTES)];
    let (header, mut area) = data.split_first_chunk::<16>()?;
    for _ in 0..u16::from_be_bytes([header[0], header[1]]) {
        let (head, rest) = area.split_first_chunk::<6>()?;
        let len = u16::from_be_bytes([head[4], head[5]]);
        let (body, rest) = rest.split_at_checked(usize::from(len))?;
        if head[..4] == BASIC_CCI {
            return basic_cci(body.try_into().ok()?);
        }
        area = rest;
    }
    None
}

// `[BD]` Tables 3-20 to 3-26.
fn basic_cci(d: &[u8; 132]) -> Option<BasicCci> {
    let titles = u16::from_be_bytes([d[2], d[3]]);
    let kinds = &d[4..];
    if usize::from(titles) > kinds.len() * 8 {
        return None;
    }
    let enhanced = |i: &u16| kinds[usize::from(i / 8)] & (0x80 >> (i % 8)) != 0;
    Some(BasicCci {
        copy_control: match d[0] & 0b11 {
            0b00 => CopyControl::Free,
            0b01 => CopyControl::NoMoreCopies,
            0b10 => CopyControl::OneGeneration,
            _ => CopyControl::Never,
        },
        epn: d[0] & 0b100 == 0,
        image_constraint: d[1] & 0b1_0000 == 0,
        digital_only: d[1] & 0b1000 != 0,
        analog_protection: d[1] & 0b111,
        titles,
        enhanced_titles: (0..titles).filter(enhanced).count() as u16,
    })
}

#[cfg(test)]
#[path = "cci_tests.rs"]
mod tests;
