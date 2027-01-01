//! Block sinks (pipeline design §2.2, slice 7): where a whole-disc copy's sectors go. A PES
//! sink takes frames; a block sink takes sector-addressed chunks — `iso://` writes a
//! sector-exact image, `null://` discards (a read test of the whole disc). [`open_block_sink`]
//! opens either from a URL, as [`crate::output`] opens a PES sink.

use crate::consts::SECTOR_BYTES;
use crate::error::{Error, Result};
use crate::halt::Halt;
use crate::io::WritebackFile;
use std::fs::File;
use std::io::{BufWriter, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

// Below write_image's 3 MiB batch, so a batch goes straight through; small writes still collect.
const ISO_BUFFER: usize = 1024 * 1024;

/// The platform's null device: the path a whole-disc copy to `null://` writes to, so the
/// copy runs (and its mapfile records the read) with nothing kept. `/dev/null` on Unix,
/// `NUL` on Windows.
pub fn null_device() -> &'static Path {
    if cfg!(windows) {
        Path::new("NUL")
    } else {
        Path::new("/dev/null")
    }
}

/// Whether `path` is the platform's null device (see [`null_device`]).
pub fn is_null_device(path: &Path) -> bool {
    path == null_device()
        || path.as_os_str() == "/dev/null"
        || (cfg!(windows) && path.as_os_str().eq_ignore_ascii_case("NUL"))
}

/// How a block sink ends.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Finish {
    /// Every sector was written: flush and make the output durable.
    Complete,
    /// The copy stopped or failed early: an image keeps its partial bytes (a resumable
    /// copy continues it); nothing is made durable.
    Incomplete,
}

/// A sector-addressed output: `iso://` or `null://`.
pub trait BlockSink: Send {
    /// Write whole sectors at sector `lba`.
    fn write_at(&mut self, lba: u64, bytes: &[u8]) -> Result<()>;
    /// End the output; returns the bytes written.
    fn finish(self: Box<Self>, how: Finish) -> Result<u64>;
}

/// A sector-exact image file. Sequential writes stream through a buffer; a write at another
/// sector seeks there first.
pub struct IsoSink {
    out: BufWriter<WritebackFile>,
    path: PathBuf,
    // The sector the file position is at; `None` after a failed write.
    at: Option<u64>,
    written: u64,
    // The parent-directory fsync (a seam so tests can make it fail).
    sync_dir: fn(&Path) -> std::io::Result<()>,
}

impl IsoSink {
    /// Create (truncate) the image at `path`.
    pub fn create(path: &Path) -> Result<IsoSink> {
        let file = WritebackFile::create(path).map_err(Error::from)?;
        Ok(IsoSink {
            out: BufWriter::with_capacity(ISO_BUFFER, file),
            path: path.to_path_buf(),
            at: Some(0),
            written: 0,
            sync_dir: crate::io::fsync::dir_checked,
        })
    }

    /// The Stop token its writes and final flush observe.
    pub(crate) fn set_halt(&mut self, halt: &Halt) {
        self.out.get_mut().set_halt(halt.clone());
    }

    // Another handle to the image, to identify it after the sink is gone.
    pub(crate) fn handle(&self) -> Option<File> {
        self.out.get_ref().try_clone_file().ok()
    }

    #[cfg(test)]
    pub(crate) fn with_dir_sync(mut self, f: fn(&Path) -> std::io::Result<()>) -> Self {
        self.sync_dir = f;
        self
    }
}

impl BlockSink for IsoSink {
    fn write_at(&mut self, lba: u64, bytes: &[u8]) -> Result<()> {
        if self.at.take() != Some(lba) {
            self.out
                .seek(SeekFrom::Start(lba * SECTOR_BYTES as u64))
                .map_err(Error::from)?;
        }
        self.out.write_all(bytes).map_err(Error::from)?;
        self.at = Some(lba + (bytes.len() / SECTOR_BYTES) as u64);
        self.written += bytes.len() as u64;
        Ok(())
    }

    fn finish(self: Box<Self>, how: Finish) -> Result<u64> {
        // `into_inner` (not `flush`) also surfaces buffered-write errors.
        let mut file = self
            .out
            .into_inner()
            .map_err(|e| Error::from(e.into_error()))?;
        if how == Finish::Complete {
            // flush() only pushes bytes into the kernel: a crash or yanked volume could
            // leave a truncated file reported as complete.
            file.sync_all().map_err(Error::from)?;
            // The file was just created: its directory entry needs its own fsync.
            let dir = match self.path.parent() {
                Some(dir) if !dir.as_os_str().is_empty() => dir,
                _ => Path::new("."),
            };
            (self.sync_dir)(dir).map_err(Error::from)?;
        }
        Ok(self.written)
    }
}

/// `null://`: discards every sector, counting them.
#[derive(Default)]
pub struct NullBlockSink {
    written: u64,
}

impl BlockSink for NullBlockSink {
    fn write_at(&mut self, _lba: u64, bytes: &[u8]) -> Result<()> {
        self.written += bytes.len() as u64;
        Ok(())
    }

    fn finish(self: Box<Self>, _how: Finish) -> Result<u64> {
        Ok(self.written)
    }
}

/// Open the block output `url`: `iso://<path>` (an image, created now) or `null://`.
/// `dir://` is the folder output of a whole-disc extraction ([`crate::Disc::extract_tree`])
/// and is refused here, as is a PES output scheme, with [`Error::StreamUrlInvalid`].
pub fn open_block_sink(url: &str) -> Result<Box<dyn BlockSink>> {
    match crate::mux::parse_url(url) {
        crate::mux::StreamUrl::Iso { path } => {
            crate::mux::resolve::validate_path(&path, "iso")?;
            Ok(Box::new(IsoSink::create(&path)?))
        }
        crate::mux::StreamUrl::Null => Ok(Box::new(NullBlockSink::default())),
        _ => Err(Error::StreamUrlInvalid {
            url: url.to_string(),
        }),
    }
}

#[cfg(test)]
#[path = "block_sink_tests.rs"]
mod tests;
