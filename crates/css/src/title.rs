//! The key of a title of which only the first sector is known, as a player asks for it.

use crate::{MAX_TRIES, SECTOR_LEN, crack_pack_at, scrambled_at, verify};
use udf::{Fault, SectorRead};

// A title with nothing scrambled in this many sectors is taken for a clear one.
const CLEAR_AFTER: u32 = 2000;

// Sectors of one read.
const BATCH: u32 = 16;

// Most sectors passed over at once when one cannot be read: the 16 a damaged block takes with it.
const MAX_SKIP: u32 = 16;

// Packs kept to check a key on.
const KEPT: usize = 8;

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
/// sector without an MPEG start code, or where the source ends; a few bad sectors are passed over.
/// The search ends after about [`MAX_TRIES`] sectors. [`TitleKey::Unknown`] when no key was found
/// in packs marked scrambled, or the title could not be read to where that is clear.
pub fn title_key_at(reader: &mut dyn SectorRead, start: u32) -> TitleKey {
    let mut buf = vec![0u8; BATCH as usize * SECTOR_LEN];
    let mut marks = verify::Marks::default();
    let (mut read, mut missed) = (0u32, 0u32);
    // Sectors still to be read one at a time: the read of their batch failed.
    let mut single = 0u32;
    // Doubled with each bad sector, as a drive may take a minute to give one up.
    let mut skip = 1;
    // Packs marked scrambled before the first bad sector.
    let mut before = Vec::new();
    'title: while read - missed < MAX_TRIES
        && let Some(lba) = start.checked_add(read)
    {
        let sectors = if single > 0 { 1 } else { BATCH as usize };
        let got = match reader.read_sectors(lba, &mut buf[..sectors * SECTOR_LEN], true) {
            Ok(got) => got / SECTOR_LEN,
            Err(e) => match reader.fault(&e) {
                Fault::Ended => return TitleKey::Unknown,
                _ if single == 0 => {
                    single = BATCH;
                    continue;
                }
                Fault::Sector | Fault::NoAnswer if skip <= MAX_SKIP => {
                    (read, missed, skip) = (read + skip, missed + skip, skip * 2);
                    continue;
                }
                // What cannot be read may be scrambled.
                _ => return TitleKey::Unknown,
            },
        };
        if got == 0 {
            break;
        }
        single = single.saturating_sub(1);
        for pack in buf.as_chunks::<SECTOR_LEN>().0.iter().take(got) {
            if pack[..3] != [0, 0, 1] {
                break 'title;
            }
            read += 1;
            if let Some(at) = scrambled_at(pack) {
                if let Some(key) = crack_pack_at(pack, at) {
                    // The title may have ended in the bad sectors: then the key is of the next.
                    return if missed == 0 || verify::opens_most(&key, &before) {
                        TitleKey::Found(key)
                    } else {
                        TitleKey::Unknown
                    };
                }
                if missed == 0 && before.len() < KEPT * SECTOR_LEN {
                    before.extend_from_slice(pack);
                }
                marks.add(verify::raw_verdict([pack.as_slice()]));
            }
        }
        if read >= CLEAR_AFTER && marks.none() {
            break;
        }
    }
    match marks.sealed() {
        0 if read > missed => TitleKey::Clear,
        _ => TitleKey::Unknown,
    }
}

#[cfg(test)]
#[path = "title_tests.rs"]
mod tests;
