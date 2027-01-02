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
    basic_cci(basic_cci_data(data, version)?)
}

/// The data of the Basic CCI as the file has it (`[BD]` §3.9.4.2): two bytes of flags, the
/// number of titles in two, and a bit for each of 1024, which an enhanced title has set.
pub fn basic_cci_data(data: &[u8], version: AacsVersion) -> Option<&[u8; 132]> {
    if version != AacsVersion::V10 {
        return None;
    }
    for block in blocks(data) {
        let (kind, body) = block?;
        if kind == BASIC_CCI {
            return body.try_into().ok();
        }
    }
    None
}

/// Whether the content of the CPS unit must be unencrypted (`[BD]` §3.9.4.2, §7.2): copies are
/// free, nothing limits the outputs, and no title is enhanced. `false` for a damaged file.
pub fn is_unencrypted(data: &[u8], version: AacsVersion) -> bool {
    let kinds = blocks(data).map_while(|block| Some(block?.0));
    let mut kinds = kinds.take_while(|kind| *kind != BASIC_CCI);
    if kinds.any(|kind| kind[..2] == ENHANCED_TITLE_USAGE) {
        return false;
    }
    parse_cps_unit_usage(data, version).is_some_and(|cci| {
        matches!(cci.copy_control, CopyControl::Free)
            && !cci.epn
            && !cci.image_constraint
            && !cci.digital_only
            && cci.analog_protection == 0
            && cci.enhanced_titles == 0
    })
}

// Type and version of two kinds of blocks.
const BASIC_CCI: [u8; 4] = [0x01, 0x01, 0x01, 0x00];
const ENHANCED_TITLE_USAGE: [u8; 2] = [0x01, 0x11];

// The blocks of a usage file: type and version, and the data. `None` for one that is cut.
fn blocks(data: &[u8]) -> impl Iterator<Item = Option<([u8; 4], &[u8])>> {
    let data = &data[..data.len().min(SECTOR_BYTES)];
    let (count, mut area) = match data.split_first_chunk::<16>() {
        Some((header, area)) => (u16::from_be_bytes([header[0], header[1]]), area),
        None => (0, data),
    };
    (0..count).map(move |_| {
        let (&[a, b, c, d, len @ ..], rest) = area.split_first_chunk::<6>()?;
        let (body, rest) = rest.split_at_checked(u16::from_be_bytes(len).into())?;
        area = rest;
        Some(([a, b, c, d], body))
    })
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
