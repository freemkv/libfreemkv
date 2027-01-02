//! Where the sectors come from.

use crate::error::{Error, Result};
use crate::{SECTOR_BYTES, SECTOR_BYTES_U64};
use std::io::{self, Read, Seek, SeekFrom};

/// Something that can read 2048-byte sectors.
pub trait SectorRead {
    /// Reads `buf.len() / 2048` sectors from `lba` and returns the bytes read. `retry` is false
    /// where losing the sector is acceptable; a source with one way to read ignores it.
    fn read_sectors(&mut self, lba: u32, buf: &mut [u8], retry: bool) -> io::Result<usize>;

    /// The number of sectors, or 0 if unknown.
    fn capacity_sectors(&self) -> u32;

    /// What a failed read means for the rest of the disc. A damaged file or folder is passed
    /// over; this says what is damage.
    fn fault(&self, _error: &io::Error) -> Fault {
        Fault::Sector
    }
}

impl<R: SectorRead + ?Sized> SectorRead for &mut R {
    fn read_sectors(&mut self, lba: u32, buf: &mut [u8], retry: bool) -> io::Result<usize> {
        (**self).read_sectors(lba, buf, retry)
    }

    fn capacity_sectors(&self) -> u32 {
        (**self).capacity_sectors()
    }

    fn fault(&self, error: &io::Error) -> Fault {
        (**self).fault(error)
    }
}

/// Reads sectors from `lba` on, as many as fit in `buf`, and returns their bytes: fewer where the
/// source ends, and before a sector that does not read. `Err` when that is the first one. Finding
/// it costs some failed reads, unless the source gives no answer or has ended.
pub fn read_up_to_bad<R: SectorRead + ?Sized>(
    reader: &mut R,
    lba: u32,
    buf: &mut [u8],
) -> io::Result<usize> {
    let want = buf.len() / SECTOR_BYTES;
    let (mut done, mut most) = (0, want);
    while done < want
        && let Some(at) = lba.checked_add(done as u32)
    {
        let count = most.min(want - done);
        let part = &mut buf[done * SECTOR_BYTES..][..count * SECTOR_BYTES];
        match reader.read_sectors(at, part, true) {
            Ok(..SECTOR_BYTES) => break,
            Ok(bytes) => done += bytes / SECTOR_BYTES,
            // One of them is bad, and those before it are not.
            Err(e) if count > 1 && !matches!(reader.fault(&e), Fault::NoAnswer | Fault::Ended) => {
                most = count / 2;
            }
            Err(e) if done == 0 => return Err(e),
            Err(_) => break,
        }
    }
    Ok(done * SECTOR_BYTES)
}

/// What a failed read means for the rest of the disc.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Fault {
    /// Only this sector is bad.
    Sector,
    /// Only this sector, but the drive gave no answer, which may have cost a long timeout.
    NoAnswer,
    /// The drive refuses this sector: the disc's copy protection has not been opened.
    Locked,
    /// Not the sector's fault (drive not ready, failed call on a file); ends a folder walk.
    Source,
    /// Reading is over: stopped, or the source is gone.
    Ended,
}

/// An image in anything that reads and seeks.
pub struct Image<F> {
    file: F,
    sectors: u32,
}

impl<F: Read + Seek> Image<F> {
    /// Takes `file` from its first byte on as an image. A part of a sector at its end is not counted
    /// in the size. Fails when the end cannot be found.
    pub fn new(mut file: F) -> io::Result<Self> {
        let bytes = file.seek(SeekFrom::End(0))?;
        let sectors = u32::try_from(bytes / SECTOR_BYTES_U64).unwrap_or(u32::MAX);
        Ok(Image { file, sectors })
    }
}

impl<F: Read + Seek> SectorRead for Image<F> {
    fn read_sectors(&mut self, lba: u32, buf: &mut [u8], _retry: bool) -> io::Result<usize> {
        self.file
            .seek(SeekFrom::Start(u64::from(lba) * SECTOR_BYTES_U64))?;
        let mut done = 0;
        while done < buf.len() {
            match self.file.read(&mut buf[done..]) {
                Ok(0) => break,
                Ok(n) => done += n,
                Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
                Err(e) => return Err(e),
            }
        }
        Ok(done)
    }

    fn capacity_sectors(&self) -> u32 {
        self.sectors
    }
}

/// Read the sector at `lba` into `buf`; a short read is damage.
pub(crate) fn read_sector(reader: &mut dyn SectorRead, lba: u32, buf: &mut [u8]) -> Result<()> {
    match reader.read_sectors(lba, &mut buf[..SECTOR_BYTES], true) {
        Ok(n) if n < SECTOR_BYTES => Err(Error::unread(lba)),
        Ok(_) => Ok(()),
        Err(e) => Err(Error::Read(e)),
    }
}

// What a failed read of a file or folder on this computer means for the rest of the image.
pub(crate) fn host_fault(error: &io::Error) -> Fault {
    match error.get_ref().and_then(|e| e.downcast_ref()) {
        Some(Error::Damaged { .. }) => Fault::NoAnswer,
        _ => Fault::Source,
    }
}
