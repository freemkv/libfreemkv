//! [`DirImage`]: a folder as a [`SectorSource`]. The work is done in the crate `udf`.

use crate::error::{Error, Result};
use crate::sector::SectorSource;
use std::path::Path;

/// A synthesized UDF disc image over a host directory.
///
/// Owns everything it reads through (`PathBuf`s and its own file handles), so
/// it is `Send + 'static` and can be moved into the mux's read thread.
pub struct DirImage(udf::DirImage);

impl std::fmt::Debug for DirImage {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}

impl DirImage {
    /// Plan and encode an image over `root`.
    ///
    /// Layout errors are decided here, at plan time, and name the file responsible; for an I/O
    /// error the log names it. A file is
    /// opened only when it is read: one that cannot be opened fails that read, and the log
    /// names it.
    pub fn open(root: &Path) -> Result<Self> {
        Ok(Self(udf::DirImage::open(root)?))
    }

    /// UDF volume identifier the image declares: the folder's own name, `FREEMKV` for a
    /// drive's root.
    pub fn volume_id(&self) -> &str {
        self.0.volume_id()
    }
}

impl SectorSource for DirImage {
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
        buf: &mut [u8],
        recovery: bool,
    ) -> Result<usize> {
        let buf = buf
            .get_mut(..usize::from(count) * udf::SECTOR_BYTES)
            .ok_or(Error::UdfBufferTooSmall)?;
        udf::SectorRead::read_sectors(&mut self.0, lba, buf, recovery)
            .map_err(crate::error_from::of_image)
    }
}

#[cfg(test)]
pub(crate) mod tests;
