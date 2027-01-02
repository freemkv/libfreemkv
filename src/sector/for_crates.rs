//! The readers of this crate as the crates beside it take them.

use crate::consts::SECTOR_BYTES;
use crate::disc::ScanReads;
use crate::error::Error;
use crate::keys::evidence::fatal_read_of;
use crate::sector::SectorSource;
use crate::sector::buffered::BufferedSectorReader;
use std::io;
use udf::{Fault, SectorRead};

// The body of an `impl SectorRead` for a `SectorSource`. One impl for all of them is not allowed:
// neither the trait nor the type would be of this crate.
macro_rules! as_sector_source {
    () => {
        fn read_sectors(
            &mut self,
            lba: u32,
            buf: &mut [u8],
            retry: bool,
        ) -> ::std::io::Result<usize> {
            $crate::sector::for_crates::read(self, lba, buf, retry)
        }
        fn capacity_sectors(&self) -> u32 {
            $crate::sector::SectorSource::capacity_sectors(self)
        }
        fn fault(&self, error: &::std::io::Error) -> ::udf::Fault {
            $crate::sector::for_crates::fault(self, error)
        }
    };
}
#[cfg(test)]
pub(crate) use as_sector_source;

impl SectorRead for dyn SectorSource + '_ {
    as_sector_source!();
}
impl SectorRead for crate::drive::Drive {
    as_sector_source!();
}
impl SectorRead for crate::sector::FileSectorSource {
    as_sector_source!();
}
impl SectorRead for crate::dirimage::DirImage {
    as_sector_source!();
}
impl SectorRead for ScanReads<'_> {
    as_sector_source!();
}
impl<S: SectorSource + ?Sized> SectorRead for BufferedSectorReader<'_, S> {
    as_sector_source!();
}
#[cfg(any(test, feature = "test-util"))]
impl SectorRead for crate::test_util::MemSource {
    as_sector_source!();
}

pub(crate) fn read<S: SectorSource + ?Sized>(
    source: &mut S,
    mut lba: u32,
    buf: &mut [u8],
    retry: bool,
) -> io::Result<usize> {
    // A source counts sectors in 16 bits.
    const MOST: usize = u16::MAX as usize * SECTOR_BYTES;
    let mut done = 0;
    for part in buf.chunks_mut(MOST) {
        let count = (part.len() / SECTOR_BYTES) as u16;
        let n = source.read_sectors(lba, count, part, retry)?;
        done += n;
        if n < part.len() {
            break;
        }
        lba = lba.saturating_add(u32::from(count));
    }
    Ok(done)
}

/// What `error`, from a read of `source`, means for the rest of the disc. A wrong answer makes a
/// damaged disc take hours, or ends the scan of a good one.
pub(crate) fn fault(source: &dyn SectorSource, error: &io::Error) -> Fault {
    let Some(e) = error.get_ref().and_then(|e| e.downcast_ref::<Error>()) else {
        // An `Error::IoError`, which converts to the error in it: see `fatal_read_of`.
        return match source.capacity_sectors() {
            0 => Fault::Ended,
            _ => Fault::Source,
        };
    };
    if fatal_read_of(source, e) {
        return Fault::Ended;
    }
    match e {
        // Not ready, or the medium was changed: the drive's state, not the sector.
        Error::DiscRead { sense: Some(s), .. } if s.is_not_ready() || s.is_unit_attention() => {
            Fault::Source
        }
        Error::DiscRead {
            status: None,
            sense: None,
            ..
        } => Fault::NoAnswer,
        Error::DiscRead { sense: Some(s), .. } if s.is_css_locked() => Fault::Locked,
        Error::DiscRead { .. } => Fault::Sector,
        _ => Fault::Source,
    }
}

#[cfg(test)]
#[path = "for_crates_tests.rs"]
mod tests;
