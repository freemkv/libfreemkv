//! A file by path or entry: its bytes, and the disc sectors that hold them.

use super::extents::{AbsExtent, FileEntry};
use super::{DirEntry, UdfFs, read_sector};
use crate::error::{Error, Result};
use crate::file::{Data, File, FileMap};
use crate::image::MAX_FILE_BYTES;
use crate::{SECTOR_BYTES, SECTOR_BYTES_U64, SectorRead};

impl UdfFs {
    /// Absolute LBA of a file's first recorded extent: a later one when the first is unrecorded.
    /// Locates a DVD's IFO and VOB files.
    pub fn file_start_lba<R: SectorRead + ?Sized>(
        &self,
        mut reader: &mut R,
        path: &str,
    ) -> Result<u32> {
        let meta_lba = self.entry_at(path)?.meta_lba;
        let extents = self.read_icb_extents(&mut reader, meta_lba, &mut Vec::new())?;
        match extents.iter().find(|x| x.recorded) {
            Some(x) => Ok(self.in_partition(x)?.lba),
            // Diagnostic sector only: 0 where a crafted `meta_lba` overflows.
            None => Err(Error::unread(self.meta_to_abs(meta_lba).unwrap_or(0))),
        }
    }

    /// The bytes of a file, which may have up to [`MAX_FILE_BYTES`].
    pub fn read_file<R: SectorRead + ?Sized>(&self, reader: &mut R, path: &str) -> Result<Vec<u8>> {
        self.read_entry(reader, self.entry_at(path)?)
    }

    /// Opens a file for reading and seeking. Its unrecorded parts read as zeros.
    pub fn open<'a, R: SectorRead + ?Sized>(
        &self,
        mut reader: &'a mut R,
        path: &str,
    ) -> Result<File<'a, R>> {
        let entry = self.entry_at(path)?;
        let (held, map) = self.data_of(&mut reader, entry, u64::MAX)?;
        // A part of it is nowhere on the disc.
        if held < map.size() {
            return Err(Error::unread(self.meta_to_abs(entry.meta_lba)?));
        }
        Ok(File::new(reader, map))
    }

    /// Where the file `entry` is on the disc, to keep beside the reader. What its extents do not
    /// cover reads as zeros.
    pub fn file_map<R: SectorRead + ?Sized>(
        &self,
        mut reader: &mut R,
        entry: &DirEntry,
    ) -> Result<FileMap> {
        let (held, map) = self.data_of(&mut reader, entry, u64::MAX)?;
        if held < map.size() {
            tracing::warn!(target: "udf", name = ?entry.name, size = map.size(), held, "the disc holds less of a file than its size; the rest reads as zeros");
        }
        Ok(map)
    }

    /// Whether `entry` is a symbolic link, whose bytes are a path and not a file's.
    pub fn is_link<R: SectorRead + ?Sized>(
        &self,
        mut reader: &mut R,
        entry: &DirEntry,
    ) -> Result<bool> {
        let fe = FileEntry::read(&mut reader, self.meta_to_abs(entry.meta_lba)?)?;
        Ok(fe.is_entry() && fe.is_link())
    }

    /// The first `max_bytes` bytes of a file, or all of it when shorter, without reading the
    /// rest. The file may be larger than [`MAX_FILE_BYTES`].
    pub fn read_file_prefix<R: SectorRead + ?Sized>(
        &self,
        reader: &mut R,
        path: &str,
        max_bytes: usize,
    ) -> Result<Vec<u8>> {
        self.read_entry_limited(reader, self.entry_at(path)?, Some(max_bytes))
    }

    /// [`Self::read_file`] of an entry the caller already holds.
    pub fn read_entry<R: SectorRead + ?Sized>(
        &self,
        reader: &mut R,
        entry: &DirEntry,
    ) -> Result<Vec<u8>> {
        self.read_entry_limited(reader, entry, None)
    }

    /// [`Self::read_entry`]; with `max_bytes`, at most that many bytes and no cap on the file's
    /// size.
    #[doc(hidden)]
    pub fn read_entry_limited<R: SectorRead + ?Sized>(
        &self,
        mut reader: &mut R,
        entry: &DirEntry,
        max_bytes: Option<usize>,
    ) -> Result<Vec<u8>> {
        self.entry_bytes(&mut reader, entry, max_bytes)
    }

    // How many bytes of a file the disc holds, and where each part of it is. Extents behind the
    // first `want` bytes or the file's end are left out; only their descriptors have to read.
    fn data_of(
        &self,
        reader: &mut dyn SectorRead,
        entry: &DirEntry,
        want: u64,
    ) -> Result<(u64, FileMap)> {
        let fe = FileEntry::read(reader, self.meta_to_abs(entry.meta_lba)?)?;
        // Listed as 0, the size may only be unknown: this is the File Entry asked again.
        let size = match entry.size {
            0 if fe.is_entry() => fe.info_length(),
            n => n,
        };
        if let Some(inline) = fe.embedded()? {
            let held = inline.len() as u64;
            let bytes = inline[..size.min(held) as usize].to_vec();
            return Ok((held, FileMap::new(size, Data::Inline(bytes))));
        }
        let extents = fe.extents(reader, &self.meta, &mut Vec::new())?;
        let (mut runs, mut sectors) = (Vec::with_capacity(extents.len() + 1), 0u64);
        for ext in extents {
            if sectors * SECTOR_BYTES_U64 >= want.min(size) {
                break;
            }
            let n = ext.len.div_ceil(SECTOR_BYTES as u32);
            let start = match ext.recorded {
                true => {
                    let start = self.in_partition(&ext)?.lba;
                    // Its last sector has a number too.
                    start.checked_add(n - 1).ok_or(Error::unread(start))?;
                    Some(start)
                }
                false => None,
            };
            runs.push((sectors, start));
            sectors += u64::from(n);
        }
        runs.push((sectors, None));
        let map = FileMap::new(size, Data::Runs(runs));
        Ok((sectors * SECTOR_BYTES_U64, map))
    }

    fn entry_bytes(
        &self,
        reader: &mut dyn SectorRead,
        entry: &DirEntry,
        max_bytes: Option<usize>,
    ) -> Result<Vec<u8>> {
        // `max_bytes == None` => read the whole file; `Some(n)` => return at most n bytes
        // (whole sectors are read, the tail is cut) and skip the cap below.
        let limit = max_bytes.unwrap_or(usize::MAX);
        let most = match entry.size {
            0 => limit as u64,
            n => n.min(limit as u64),
        };
        let (held, map) = self.data_of(reader, entry, most)?;
        // A caller that reads the listed size would take the file for an empty one.
        if entry.size == 0 && map.size() > 0 && max_bytes == Some(0) {
            return Err(Error::unread(self.meta_to_abs(entry.meta_lba)?));
        }
        // What the disc does not hold means a damaged File Entry.
        let want = map.size().min(limit as u64);
        if held < want {
            return Err(Error::unread(self.meta_to_abs(entry.meta_lba)?));
        }
        // The size is the disc's own claim, and the file is held in memory.
        if max_bytes.is_none() && want > MAX_FILE_BYTES {
            return Err(Error::unread(self.partition_start));
        }
        let want = want as usize;
        if let Some(inline) = map.inline() {
            return Ok(inline[..want].to_vec());
        }

        let cap_hint = want.min(MAX_FILE_BYTES as usize);
        let mut data = Vec::with_capacity(cap_hint.next_multiple_of(SECTOR_BYTES));
        // One sector at a time: a caller's reader may buffer, and sees where the disc is bad.
        for sector in 0..(want as u64).div_ceil(SECTOR_BYTES_U64) {
            let at = data.len();
            data.resize(at + SECTOR_BYTES, 0);
            // A part that was never recorded is zeros, and its place on the disc is not read.
            if let Some(lba) = map.lba(sector) {
                read_sector(reader, lba, &mut data[at..])?;
            }
        }
        data.truncate(want);
        Ok(data)
    }

    /// The sectors that hold a file, `(lba, sectors)` in its order, to read as its content.
    ///
    /// [`Error::Unrecorded`] for a file of which a part was never recorded; such space behind its
    /// size is no part of it, and is left out. Extents that hold less than the size are given as
    /// they are, with a warning in the log.
    pub fn file_extents<R: SectorRead + ?Sized>(
        &self,
        reader: &mut R,
        path: &str,
    ) -> Result<Vec<(u32, u32)>> {
        let entry = self.entry_at(path)?;
        self.entry_extents(reader, entry, path)
    }

    /// [`Self::file_extents`] of an entry the caller already holds; `path` only names it
    /// in an error.
    #[doc(hidden)]
    pub fn entry_extents<R: SectorRead + ?Sized>(
        &self,
        reader: &mut R,
        entry: &DirEntry,
        path: &str,
    ) -> Result<Vec<(u32, u32)>> {
        self.entry_extents_noting(reader, entry, path, &mut Vec::new())
    }

    /// [`Self::entry_extents`], also listing the continuation blocks it read in `aeds` (empty on
    /// entry).
    #[doc(hidden)]
    pub fn entry_extents_noting<R: SectorRead + ?Sized>(
        &self,
        reader: &mut R,
        entry: &DirEntry,
        path: &str,
        aeds: &mut Vec<u32>,
    ) -> Result<Vec<(u32, u32)>> {
        recorded_extents(
            self.extents_abs_noting(reader, entry.meta_lba, aeds)?,
            entry,
            path,
        )
    }

    /// Absolute disc extents (absolute_lba, sector_count) for a file, for a caller using the
    /// list purely as a byte-space address map — never reading the sectors as content.
    #[doc(hidden)]
    pub fn file_extents_addressing<R: SectorRead + ?Sized>(
        &self,
        reader: &mut R,
        path: &str,
    ) -> Result<Vec<(u32, u32)>> {
        let meta_lba = self.entry_at(path)?.meta_lba;
        span_extents(&self.extents_abs_at(reader, meta_lba)?)
    }
}

// The extents of `entry` that hold its data, as [`span_extents`] lists them.
fn recorded_extents(abs: Vec<AbsExtent>, entry: &DirEntry, path: &str) -> Result<Vec<(u32, u32)>> {
    // ECMA-167 4/12: space allocated past the information length is the file's tail, not
    // its data. An unrecorded tail is dropped; a size of 0 may be an unread File Entry's.
    let mut at = 0u64;
    let abs: Vec<AbsExtent> = abs
        .into_iter()
        .filter(|e| {
            let start = at;
            at += u64::from(e.len);
            e.recorded || entry.size == 0 || start < entry.size
        })
        .collect();
    // `at` is what all extents hold. The rest of the file is nowhere on the disc.
    if at < entry.size {
        tracing::warn!(target: "udf", path, size = entry.size, held = at, "file's extents hold less than its size; the rest is missing");
    }
    // Refuse only a hole that OCCUPIES byte space (zero-length displaces
    // nothing, so `!recorded` alone wrongly drops fine titles). The hazard is
    // LENGTH: reading it splices undefined sectors in; dropping shifts later extents.
    if abs.iter().any(|e| !e.recorded && e.len > 0) {
        return Err(Error::Unrecorded {
            path: path.to_string(),
        });
    }
    span_extents(&abs)
}

// `(lba, sectors)` per extent; an extent whose end passes the u32 LBA space is corrupt (callers
// add the two).
fn span_extents(abs: &[AbsExtent]) -> Result<Vec<(u32, u32)>> {
    abs.iter()
        .map(|e| {
            let n = (e.len as u64).div_ceil(SECTOR_BYTES_U64) as u32;
            e.lba
                .checked_add(n)
                .map(|_| (e.lba, n))
                .ok_or(Error::unread(e.lba))
        })
        .collect()
}
