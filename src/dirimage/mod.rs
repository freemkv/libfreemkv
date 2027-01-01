//! `dir://` as an image-level SOURCE: a synthetic UDF volume over a folder.
//!
//! A user's extracted disc has files but no sectors, and everything above
//! the sector layer in this crate reads through a [`SectorSource`].
//! [`DirImage`] supplies one by synthesizing a real, minimal UDF 1.02 volume:
//! metadata is encoded into RAM by `encode`, data sectors map to on-demand
//! file reads. 3D/SSIF folders are rejected up front
//! ([`Error::DirImageSsifUnsupported`]).

mod encode;
mod layout;

use crate::error::{Error, Result};
use crate::io::file_sector_source::platform::{drop_window, hint_sequential, prefetch};
use crate::sector::SectorSource;
use encode::{MetaSectors, SECTOR};
use std::fs::File;
use std::io::{Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};

// How many host files may be held open at once. A Blu-ray BDMV/ can exceed a
// thousand files while macOS RLIMIT_NOFILE defaults to 256; reads are
// overwhelmingly sequential through one file at a time, so a small LRU works.
const HANDLE_CACHE: usize = 16;

// A read this large is a stream: ask the OS for the next window of the file behind it.
const PREFETCH_MIN_BYTES: usize = 512 * 1024;

/// One file's bytes at one place in the image.
#[derive(Debug, Clone)]
struct DataRange {
    /// Absolute first block.
    start_lba: u32,
    /// Blocks covered (the last one may be partially used, and is zero-padded).
    sectors: u32,
    /// Index into [`DirImage::files`].
    file: usize,
    /// Byte offset within the file at which this range's bytes begin.
    offset: u64,
    /// Byte length of the range.
    bytes: u64,
}

/// A file the image reads through.
#[derive(Debug)]
struct FileRef {
    host: PathBuf,
    disc_path: String,
    size: u64,
    /// Host mtime at plan time — see `layout::FileNode::mtime` for why size
    /// alone is not enough.
    mtime: Option<std::time::SystemTime>,
    /// A failed open or read of it has been warned about.
    warned: bool,
}

/// A synthesized UDF disc image over a host directory.
///
/// Owns everything it reads through (`PathBuf`s and its own file handles), so
/// it is `Send + 'static` and can be moved into `build_iso_pipeline`, which
/// hands it to `PrefetchedSectorSource`'s producer thread.
pub struct DirImage {
    meta: MetaSectors,
    /// Sorted by `start_lba`, non-overlapping.
    ranges: Vec<DataRange>,
    files: Vec<FileRef>,
    open: Vec<(usize, File)>,
    total_sectors: u32,
    volume_id: String,
    data_bytes: u64,
    /// The folder itself: a file that is missing while this is gone is no change of that file.
    root: PathBuf,
}

impl std::fmt::Debug for DirImage {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DirImage")
            .field("volume_id", &self.volume_id)
            .field("total_sectors", &self.total_sectors)
            .field("files", &self.files.len())
            .field("meta_sectors", &self.meta.len())
            .finish()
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
        let plan = layout::plan(root)?;
        let meta = encode::encode(&plan)?;

        let mut nodes = Vec::new();
        layout::flatten(&plan.root, &mut nodes);

        let mut files = Vec::with_capacity(nodes.len());
        let mut ranges = Vec::new();
        for (idx, node) in nodes.iter().enumerate() {
            // Plan-time mtime is kept only for IFOs and their backups. The plan also reads the
            // first navigation packs of some later VOB parts, but those are checked by size alone,
            // as all other files are: mtime false-positives on exFAT/FAT32 + DST.
            let content_sensitive =
                node.disc_path.rsplit('.').next().is_some_and(|e| {
                    e.eq_ignore_ascii_case("IFO") || e.eq_ignore_ascii_case("BUP")
                });
            files.push(FileRef {
                host: node.host.clone(),
                disc_path: node.disc_path.clone(),
                size: node.size,
                mtime: content_sensitive.then_some(node.mtime).flatten(),
                warned: false,
            });
            let mut offset = 0u64;
            for e in &node.extents {
                ranges.push(DataRange {
                    start_lba: plan.part_start + e.lba,
                    sectors: (e.bytes as u64).div_ceil(SECTOR as u64) as u32,
                    file: idx,
                    offset,
                    bytes: e.bytes as u64,
                });
                offset += e.bytes as u64;
            }
        }
        ranges.sort_by_key(|r| r.start_lba);
        debug_assert!(
            ranges
                .windows(2)
                .all(|w| w[0].start_lba + w[0].sectors <= w[1].start_lba),
            "planned data ranges must not overlap"
        );

        let data_bytes = layout::total_data_bytes(&plan.root);
        tracing::info!(
            target: "freemkv::dirimage",
            volume_id = %plan.volume_id,
            files = files.len(),
            dirs = plan.dir_count,
            meta_blocks = layout::metadata_block_count(&plan.root),
            total_sectors = plan.total_sectors,
            "synthesized UDF image over directory"
        );

        Ok(Self {
            meta,
            ranges,
            files,
            open: Vec::new(),
            total_sectors: plan.total_sectors,
            volume_id: plan.volume_id,
            data_bytes,
            root: root.to_path_buf(),
        })
    }

    // Whether the whole folder is gone, as after an unmount. Its mount point may stay, empty; a
    // planned folder never is.
    fn root_gone(&self) -> bool {
        std::fs::read_dir(&self.root).map_or(true, |mut entries| entries.next().is_none())
    }

    /// UDF volume identifier the image declares: the folder's own name, `FREEMKV` for a
    /// drive's root.
    pub fn volume_id(&self) -> &str {
        &self.volume_id
    }

    /// Total bytes of real file content the image carries — the folder's size,
    /// not the image's (which also counts metadata and inter-file gaps).
    pub fn data_bytes(&self) -> u64 {
        self.data_bytes
    }

    /// The range covering `lba`, if any.
    fn range_at(&self, lba: u32) -> Option<&DataRange> {
        let i = self.ranges.partition_point(|r| r.start_lba <= lba);
        let r = self.ranges.get(i.checked_sub(1)?)?;
        (lba < r.start_lba + r.sectors).then_some(r)
    }

    // Borrow an open handle for `file` (evicting the LRU handle if needed).
    // Also revalidates the plan: a folder can shrink/change between planning
    // and reading; a later truncation is caught by the short read in `fill`.
    fn handle(&mut self, file: usize) -> Result<&mut File> {
        if let Some(pos) = self.open.iter().position(|(i, _)| *i == file) {
            // `open` is ordered most-recently-used first.
            let entry = self.open.remove(pos);
            self.open.insert(0, entry);
            return Ok(&mut self.open[0].1);
        }
        let opened = File::open(&self.files[file].host).and_then(|f| Ok((f.metadata()?, f)));
        let (md, f) = match opened {
            Ok(opened) => opened,
            // A vanished file is a change; name it. With the folder gone, as any other io error,
            // it stays a retryable IoError.
            Err(e) if e.kind() == std::io::ErrorKind::NotFound && !self.root_gone() => {
                return Err(Error::DirImageFileChanged {
                    path: self.files[file].disc_path.clone(),
                });
            }
            Err(e) => return Err(self.io_failed(file, e, "folder file cannot be opened")),
        };
        // Size AND mtime: size alone is content-blind, and VOB placement depends on
        // IFO bytes 0xC0/0xC4 — an IFO rewritten in place keeps its sector-aligned
        // length, so size alone would miss it. mtime only compared if both present.
        let changed_size = md.len() != self.files[file].size;
        let changed_mtime = match (self.files[file].mtime, md.modified().ok()) {
            (Some(planned), Some(live)) => planned != live,
            _ => false,
        };
        if changed_size || changed_mtime {
            return Err(Error::DirImageFileChanged {
                path: self.files[file].disc_path.clone(),
            });
        }
        hint_sequential(&f);
        if self.open.len() >= HANDLE_CACHE {
            self.open.pop();
        }
        self.open.insert(0, (file, f));
        Ok(&mut self.open[0].1)
    }

    // Fill `out` (whole sectors) from one data range starting at `lba`, zero-padding past the
    // file's bytes — matching `file_extents`' div_ceil(2048) (`udf::file_extents`).
    fn fill(&mut self, r: &DataRange, lba: u32, out: &mut [u8]) -> Result<()> {
        let within = (lba - r.start_lba) as u64 * SECTOR as u64;
        let want = (r.bytes.saturating_sub(within)).min(out.len() as u64) as usize;
        if want == 0 {
            out.fill(0);
            return Ok(());
        }
        let at = r.offset + within;
        let file = r.file;
        let h = self.handle(file)?;
        let res = h
            .seek(SeekFrom::Start(at))
            .and_then(|_| h.read_exact(&mut out[..want]));
        if res.is_ok() {
            out[want..].fill(0);
            // Release the window just read, every time (unlike the ISO source's
            // accumulate-and-drop, which relies on one linear cursor — reads here
            // jump between files, so an accumulated count would leave bytes pinned).
            if let Some((_, fh)) = self.open.iter().find(|(i, _)| *i == file) {
                drop_window(fh, at, want as u64);
                let next = at + want as u64;
                let left = self.files[file].size.saturating_sub(next);
                if want >= PREFETCH_MIN_BYTES && left > 0 {
                    prefetch(fh, next, left.min(want as u64));
                }
            }
        }
        match res {
            Ok(()) => Ok(()),
            // The file shrank while the handle was open. Same verdict as the
            // size check in `handle`, reached the other way.
            Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => {
                Err(Error::DirImageFileChanged {
                    path: self.files[file].disc_path.clone(),
                })
            }
            Err(e) => Err(self.io_failed(file, e, "folder file cannot be read")),
        }
    }

    // The error for a failed host call on `file`: a warning the first time, then debug.
    fn io_failed(&mut self, file: usize, e: std::io::Error, what: &'static str) -> Error {
        let f = &mut self.files[file];
        let seen = std::mem::replace(&mut f.warned, true);
        let path = f.disc_path.escape_debug();
        if seen {
            tracing::debug!(target: "freemkv::dirimage", path = %path, error = %e, "{what}");
        } else {
            tracing::warn!(target: "freemkv::dirimage", path = %path, error = %e, "{what}");
        }
        Error::from(e)
    }
}

impl SectorSource for DirImage {
    fn capacity_sectors(&self) -> u32 {
        self.total_sectors
    }

    fn read_sectors(
        &mut self,
        lba: u32,
        count: u16,
        buf: &mut [u8],
        _recovery: bool,
    ) -> Result<usize> {
        let need = count as usize * SECTOR;
        if buf.len() < need {
            return Err(Error::UdfBufferTooSmall);
        }
        // A read that BEGINS at/beyond the image's own capacity addresses a sector
        // that cannot exist (an oversized/crafted offset): refuse it, as a real
        // file/ISO source's read_exact does past EOF, not fabricated zeros+success.
        if count > 0 && lba >= self.total_sectors {
            return Err(Error::DiscRead {
                sector: lba as u64,
                status: None,
                sense: None,
            });
        }
        // Walk the request in RUNS (one sequential read per extent, not a seek per sector),
        // writing each sector once. A batch overshooting the end reads its tail past capacity
        // as zeros (gaps), which the mux's final batch and the FS scan's probes expect.
        let mut i = 0u32;
        while i < count as u32 {
            // Checked: callers saturate their LBAs, so a crafted IFO can present a
            // request at the top of the address space. Wrapping here would fold
            // `at` to a LOW sector, handing the muxer a different file's bytes.
            let Some(at) = lba.checked_add(i) else {
                buf[i as usize * SECTOR..need].fill(0);
                break;
            };
            let off = i as usize * SECTOR;
            if let Some(s) = self.meta.get(&at) {
                buf[off..off + SECTOR].copy_from_slice(&s[..]);
                i += 1;
                continue;
            }
            // Metadata blocks all sit below the data floor, so a data range is
            // never interrupted by one.
            match self.range_at(at).cloned() {
                Some(r) => {
                    let run = (r.start_lba + r.sectors - at).min(count as u32 - i);
                    let end = off + run as usize * SECTOR;
                    self.fill(&r, at, &mut buf[off..end])?;
                    i += run;
                }
                // A gap between planned extents. Reads as zeros, exactly as an
                // unrecorded sector of a real image does.
                None => {
                    buf[off..off + SECTOR].fill(0);
                    i += 1;
                }
            }
        }
        Ok(need)
    }
}

#[cfg(test)]
pub(crate) mod tests;
