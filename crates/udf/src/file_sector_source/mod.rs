//! [`FileSectorSource`] — read 2048-byte sectors from an ISO file on
//! disk via one positioned read each (`pread`), letting the kernel's own
//! readahead policy handle prefetch instead of an app-level buffer.
//!
//! Issues a sequential hint on open (Linux only; a no-op elsewhere),
//! prefetches the next window (batched on macOS), and periodically evicts the consumed
//! byte range via `posix_fadvise(DONTNEED)` to bound page-cache pressure.

#[cfg(target_os = "linux")]
pub(crate) mod linux;
#[cfg(target_os = "macos")]
pub(crate) mod macos;
#[cfg(not(any(target_os = "linux", target_os = "macos")))]
pub(crate) mod other;

// The page-cache hints, which `dirimage` gives for its host files too.
#[cfg(target_os = "linux")]
pub(crate) use linux as platform;
#[cfg(target_os = "macos")]
pub(crate) use macos as platform;
#[cfg(not(any(target_os = "linux", target_os = "macos")))]
pub(crate) use other as platform;

use std::fs::File;
#[cfg(not(any(unix, windows)))]
use std::io::Read;
use std::io::{Seek, SeekFrom};
use std::path::Path;

use crate::error::{Error, Result};
use crate::read::host_fault;
use crate::{Fault, SECTOR_BYTES, SECTOR_BYTES_U64, SectorRead};

// How many bytes are read before they are dropped from the page cache. 32 MiB was measured best on
// a 7200 rpm SATA disk.
const READ_DROP_CHUNK_BYTES_DEFAULT: u64 = 32 * 1024 * 1024;

// The most FREEMKV_READ_DROP_CHUNK_MIB may say: 64 GiB.
const READ_DROP_CHUNK_MIB_MAX: u64 = 64 * 1024;

fn read_drop_chunk_bytes() -> u64 {
    resolve_read_drop_chunk(
        std::env::var("FREEMKV_READ_DROP_CHUNK_MIB")
            .ok()
            .and_then(|v| v.parse::<u64>().ok()),
    )
}

fn resolve_read_drop_chunk(mib: Option<u64>) -> u64 {
    mib.filter(|&n| n > 0 && n <= READ_DROP_CHUNK_MIB_MAX)
        .map(|n| n * 1024 * 1024)
        .unwrap_or(READ_DROP_CHUNK_BYTES_DEFAULT)
}

/// An image file, or a device node, as a source of sectors. Each read is one positioned read of
/// the file. What was read leaves the page cache again every 32 MiB, or as many MiB as the
/// environment variable `FREEMKV_READ_DROP_CHUNK_MIB` says.
pub struct FileSectorSource {
    file: File,
    capacity: u32,
    /// `(start, end)` file range read contiguously and not yet dropped.
    drop_window: (u64, u64),
    drop_chunk_bytes: u64,
    /// `Some(file length)` for [`open_padded`](Self::open_padded): a partial tail sector is
    /// read, zero-filled to 2048 bytes.
    padded_len: Option<u64>,
    #[cfg(target_os = "macos")]
    prefetch_window: macos::PrefetchWindow,
}

// The source's length: `stated` by its metadata or, where that is 0 (a device node opened as an
// image, `iso:///dev/sr0`), the end a seek finds. One that cannot seek stays 0. Reads are
// positioned, so where this leaves the file does not matter.
fn source_len(stated: u64, file: &mut impl Seek) -> u64 {
    match stated {
        0 => file.seek(SeekFrom::End(0)).unwrap_or(0),
        len => len,
    }
}

impl FileSectorSource {
    /// Opens the image at `path`. Bytes past its last whole sector are not part of it.
    /// [`Error::IsoTooLarge`] for more sectors than a 32-bit number counts (8 TiB).
    pub fn open(path: &Path) -> Result<Self> {
        Self::open_as(path, false)
    }

    /// [`open`](Self::open) of a file that need not end with a whole sector: the last one is
    /// filled up with zeros.
    #[doc(hidden)]
    pub fn open_padded(path: &Path) -> Result<Self> {
        Self::open_as(path, true)
    }

    fn open_as(path: &Path, padded: bool) -> Result<Self> {
        let file = File::open(path).map_err(Error::Read)?;
        let stated = file.metadata().map_err(Error::Read)?.len();
        let len = source_len(stated, &mut &file);
        let sectors = match padded {
            true => len.div_ceil(SECTOR_BYTES_U64),
            false => len / SECTOR_BYTES_U64,
        };
        let capacity = u32::try_from(sectors).map_err(|_| Error::IsoTooLarge {
            path: path.to_string_lossy().into_owned(),
        })?;
        platform::hint_sequential(&file);
        Ok(Self::new(
            file,
            capacity,
            read_drop_chunk_bytes(),
            padded.then_some(len),
        ))
    }

    fn new(file: File, capacity: u32, drop_chunk_bytes: u64, padded_len: Option<u64>) -> Self {
        Self {
            file,
            capacity,
            drop_window: (0, 0),
            drop_chunk_bytes,
            padded_len,
            #[cfg(target_os = "macos")]
            prefetch_window: macos::PrefetchWindow::default(),
        }
    }

    /// A second reader of the same file. Reads are positioned, so the two do not disturb each
    /// other. `None` for a device node, which may be a live drive.
    pub fn reopen(&self) -> Option<Self> {
        if !self.file.metadata().is_ok_and(|m| m.is_file()) {
            return None;
        }
        let file = self.file.try_clone().ok()?;
        Some(Self::new(
            file,
            self.capacity,
            self.drop_chunk_bytes,
            self.padded_len,
        ))
    }
}

impl SectorRead for FileSectorSource {
    fn capacity_sectors(&self) -> u32 {
        self.capacity
    }

    fn fault(&self, error: &std::io::Error) -> Fault {
        host_fault(error)
    }

    fn read_sectors(&mut self, lba: u32, out: &mut [u8], _retry: bool) -> std::io::Result<usize> {
        let bytes = out.len() / SECTOR_BYTES * SECTOR_BYTES;
        if bytes == 0 {
            return Ok(0);
        }
        let offset = lba as u64 * SECTOR_BYTES_U64;
        // A padded source reads what the file holds and zero-fills the rest of the sector.
        let real = match self.padded_len {
            // Clamp in u64 first: on a 32-bit target `as usize` would truncate the distance.
            Some(len) => len.saturating_sub(offset).min(bytes as u64) as usize,
            None => bytes,
        };
        if let Err(e) = read_exact_at(&mut self.file, &mut out[..real], offset) {
            return Err(self.read_error(e, lba, offset + bytes as u64).into());
        }
        out[real..bytes].fill(0);

        // Amortize macOS advice over a stream, not every 2 KiB metadata sector.
        #[cfg(target_os = "macos")]
        if let Some((start, len)) = self.prefetch_window.after_read(
            offset,
            real as u64,
            self.padded_len
                .unwrap_or(self.capacity as u64 * SECTOR_BYTES_U64),
        ) {
            platform::prefetch(&self.file, start, len);
        }
        // Elsewhere only a stream-sized read asks for the next window: a metadata scan's
        // single-sector reads would each pay a blocking readahead(2) for nothing.
        #[cfg(not(target_os = "macos"))]
        if bytes >= PREFETCH_MIN_BYTES {
            platform::prefetch(&self.file, offset + bytes as u64, bytes as u64);
        }

        // Or an 85 GB image read to its end would fill the page cache and slow every writer.
        let file = &self.file;
        take_drop_window(
            &mut self.drop_window,
            self.drop_chunk_bytes,
            offset,
            bytes as u64,
            |start, len| platform::drop_window(file, start, len),
        );

        Ok(bytes)
    }
}

impl FileSectorSource {
    // A short read means the image ends before `want` (a truncated rip), not a dead bus.
    fn read_error(&self, e: std::io::Error, lba: u32, want: u64) -> Error {
        if e.kind() != std::io::ErrorKind::UnexpectedEof {
            return Error::Read(e);
        }
        let have = self
            .file
            .metadata()
            .map(|m| m.len())
            .ok()
            .filter(|&len| len > 0)
            .unwrap_or(self.capacity as u64 * SECTOR_BYTES_U64);
        Error::ImageEndsBeforeRead { lba, have, want }
    }
}

// Smallest read (outside macOS, which batches its own advice) that prefetches the next window.
#[cfg(not(target_os = "macos"))]
const PREFETCH_MIN_BYTES: usize = 256 * 1024;

// Exactly `buf.len()` bytes at `offset` in one positioned read: no seek syscall first. Short
// of them is `UnexpectedEof`, as `read_exact` reports it.
fn read_exact_at(file: &mut File, buf: &mut [u8], offset: u64) -> std::io::Result<()> {
    #[cfg(unix)]
    {
        std::os::unix::fs::FileExt::read_exact_at(file, buf, offset)
    }
    #[cfg(windows)]
    {
        let mut done = 0;
        while done < buf.len() {
            let at = offset + done as u64;
            match std::os::windows::fs::FileExt::seek_read(file, &mut buf[done..], at) {
                Ok(0) => return Err(std::io::ErrorKind::UnexpectedEof.into()),
                Ok(n) => done += n,
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
                Err(e) => return Err(e),
            }
        }
        Ok(())
    }
    #[cfg(not(any(unix, windows)))]
    {
        file.seek(SeekFrom::Start(offset))?;
        file.read_exact(buf)
    }
}

// Extend the contiguous read window `(start, end)` by `[offset, offset+len)`, calling
// `drop(start, len)` for each range to evict.
fn take_drop_window(
    window: &mut (u64, u64),
    chunk: u64,
    offset: u64,
    len: u64,
    mut drop: impl FnMut(u64, u64),
) {
    if offset != window.1 {
        // A jump: evict what was read so far, then restart at `offset`.
        if window.1 > window.0 {
            drop(window.0, window.1 - window.0);
        }
        window.0 = offset;
    }
    window.1 = offset.saturating_add(len);
    let span = window.1 - window.0;
    if span >= chunk {
        drop(window.0, span);
        window.0 = window.1;
    }
}

#[cfg(test)]
#[path = "mod_tests.rs"]
mod tests;
