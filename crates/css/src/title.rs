//! The key of a title of which only the first sector is known, as a player asks for it.

use crate::{SECTOR_LEN, crack_pack_at, scrambled_at, verify};
use udf::SectorRead;

// A title with nothing scrambled in this many sectors is taken for a clear one.
const CLEAR_AFTER: u32 = 2000;

// Sectors of one read.
const BATCH: u32 = 16;

/// What [`title_key_at`] found.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum TitleKey {
    /// The key of the title.
    Found([u8; 5]),
    /// Nothing in the title is scrambled, as far as it was read.
    Clear,
    /// No title starts there, it cannot be read, or it is scrambled and gives no key.
    Unknown,
}

// Prints no key.
impl std::fmt::Debug for TitleKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            TitleKey::Found(_) => "Found(<redacted>)",
            TitleKey::Clear => "Clear",
            TitleKey::Unknown => "Unknown",
        })
    }
}

/// The key of the title that starts at sector `start`, from its packs. The title ends at the first
/// sector without an MPEG start code, or where the source ends or fails.
pub fn title_key_at(reader: &mut dyn SectorRead, start: u32) -> TitleKey {
    let mut buf = vec![0u8; BATCH as usize * SECTOR_LEN];
    let mut marks = verify::Marks::default();
    let mut read = 0u32;
    'title: while let Some(lba) = start.checked_add(read) {
        let got = match reader.read_sectors(lba, &mut buf, true) {
            Ok(got) => got / SECTOR_LEN,
            // One bad sector or the end of the source: what lies before it still counts.
            Err(_) => match reader.read_sectors(lba, &mut buf[..SECTOR_LEN], true) {
                Ok(got) => got / SECTOR_LEN,
                Err(_) => break,
            },
        };
        if got == 0 {
            break;
        }
        for pack in buf.as_chunks::<SECTOR_LEN>().0.iter().take(got) {
            if pack[..3] != [0, 0, 1] {
                break 'title;
            }
            read += 1;
            if let Some(at) = scrambled_at(pack) {
                if let Some(key) = crack_pack_at(pack, at) {
                    return TitleKey::Found(key);
                }
                marks.add(verify::raw_verdict([pack.as_slice()]));
            }
        }
        if read >= CLEAR_AFTER && marks.none() {
            break;
        }
    }
    match marks.sealed() {
        0 if read > 0 => TitleKey::Clear,
        _ => TitleKey::Unknown,
    }
}

#[cfg(test)]
#[path = "title_tests.rs"]
mod tests;
