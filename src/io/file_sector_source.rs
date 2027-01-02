//! [`FileSectorSource`]: an image file as a [`SectorSource`]. The work is done in the crate `udf`.

use crate::error::{Error, Result};
use crate::sector::SectorSource;
use std::path::Path;

/// SectorSource backed by a file (ISO image). Every `read_sectors` call is one positioned
/// read (`pread`) against the underlying file: kernel readahead handles prefetch. After each
/// 32 MiB of consumed data (or `FREEMKV_READ_DROP_CHUNK_MIB`) the consumed window is dropped
/// from the page cache, where the system can do that, to bound memory pressure.
pub struct FileSectorSource(udf::FileSectorSource);

impl FileSectorSource {
    /// Open an existing ISO file for reading. Capacity is derived
    /// from its length / 2048 (a device node's is found by a seek). Returns
    /// [`Error::IsoTooLarge`] if the file would exceed the 32-bit
    /// LBA address space (~8 TB).
    pub fn open(path: &Path) -> Result<Self> {
        Ok(Self(udf::FileSectorSource::open(path)?))
    }

    /// Like [`open`](Self::open), but a file whose size is not a multiple of 2048 keeps its
    /// tail: the last sector is zero-padded, synthetic and not counted as loss (an `mpg://`
    /// source, mpg-output-design v5 §4 step 2, J13).
    pub(crate) fn open_padded(path: &Path) -> Result<Self> {
        Ok(Self(udf::FileSectorSource::open_padded(path)?))
    }
}

impl SectorSource for FileSectorSource {
    fn capacity_sectors(&self) -> u32 {
        udf::SectorRead::capacity_sectors(&self.0)
    }

    fn reopen(&self) -> Option<Box<dyn SectorSource>> {
        Some(Box::new(Self(self.0.reopen()?)))
    }

    fn read_sectors(
        &mut self,
        lba: u32,
        count: u16,
        out: &mut [u8],
        recovery: bool,
    ) -> Result<usize> {
        // `out` is caller input: one that is too small is an error, not a panic.
        let out = out
            .get_mut(..usize::from(count) * udf::SECTOR_BYTES)
            .ok_or_else(|| Error::unread(lba))?;
        udf::SectorRead::read_sectors(&mut self.0, lba, out, recovery)
            .map_err(crate::error_from::of_image)
    }
}

#[cfg(test)]
#[path = "file_sector_source_tests.rs"]
mod tests;
