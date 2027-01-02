//! A file by path or entry: its bytes, and the disc sectors that hold them.

use super::extents::{AbsExtent, FileEntry, IcbExtent};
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
        let entry = self.entry_at(path)?;
        let data_lba = self.read_icb_extent(&mut reader, entry.meta_lba)?.lba;
        self.partition_start
            .checked_add(data_lba)
            .ok_or(Error::unread(self.partition_start))
    }

    /// Read a file by path, returning its raw bytes.
    /// Reads all data extents sector by sector from disc — no buffering.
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
        let (held, map) = self.data_of(&mut reader, entry)?;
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
        Ok(self.data_of(&mut reader, entry)?.1)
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
    /// rest.
    ///
    /// Used to read only the real, record-length portion of the AACS
    /// `MKB_RO.inf` — allocated to a fixed ~128 MiB and zero-padded — instead
    /// of reading 100+ MiB of padding (and tripping `MAX_FILE_BYTES`). The
    /// caller trims the returned prefix to the MKB record length.
    pub fn read_file_prefix<R: SectorRead + ?Sized>(
        &self,
        reader: &mut R,
        path: &str,
        max_bytes: usize,
    ) -> Result<Vec<u8>> {
        self.read_entry_limited(reader, self.entry_at(path)?, Some(max_bytes))
    }

    /// [`Self::read_file`] of an entry the caller already holds (e.g. from a directory
    /// listing), with no path lookup.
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

    // Listed as 0, the size may only be unknown: a damaged File Entry is asked again.
    fn entry_size(&self, reader: &mut dyn SectorRead, entry: &DirEntry) -> Result<u64> {
        match entry.size {
            0 => self.file_size_at(reader, entry.meta_lba),
            n => Ok(n),
        }
    }

    // Tiny files (notably AACS `*.inf` key files) may store data embedded inline in
    // the ICB (AD type 3), with no out-of-line extents. Honor that before the extent
    // path, which would otherwise misparse embedded bytes as ADs and hard-error.
    fn layout(&self, reader: &mut dyn SectorRead, entry: &DirEntry) -> Result<Layout> {
        if let Some(inline) = self.read_inline_data(reader, entry.meta_lba)? {
            return Ok(Layout::Inline(inline));
        }
        // Multi-extent files (fragmented or split across dual layers) would otherwise be
        // silently truncated to the first extent.
        let extents = self.read_icb_extents(reader, entry.meta_lba)?;
        Ok(Layout::Extents(extents))
    }

    // File DATA lives in the physical partition (partition_start + lba), NOT the metadata
    // partition where ICBs live. `None` for ECMA-167 4/14.14.1.1 type 1: allocated-not-recorded.
    fn data_start(&self, ext: &IcbExtent) -> Result<Option<u32>> {
        if !ext.recorded {
            return Ok(None);
        }
        let first = self.partition_start.checked_add(ext.lba);
        first.ok_or(Error::unread(self.partition_start)).map(Some)
    }

    // How many bytes of a file the disc holds, and where each part of it is.
    fn data_of(&self, reader: &mut dyn SectorRead, entry: &DirEntry) -> Result<(u64, FileMap)> {
        let size = self.entry_size(reader, entry)?;
        Ok(match self.layout(reader, entry)? {
            Layout::Inline(bytes) => (bytes.len() as u64, FileMap::new(size, Data::Inline(bytes))),
            Layout::Extents(extents) => {
                let (mut runs, mut sectors) = (Vec::with_capacity(extents.len() + 1), 0u64);
                for ext in extents {
                    runs.push((sectors, self.data_start(&ext)?));
                    sectors += u64::from(ext.len).div_ceil(SECTOR_BYTES_U64);
                }
                runs.push((sectors, None));
                let map = FileMap::new(size, Data::Runs(runs));
                (sectors * SECTOR_BYTES_U64, map)
            }
        })
    }

    fn entry_bytes(
        &self,
        reader: &mut dyn SectorRead,
        entry: &DirEntry,
        max_bytes: Option<usize>,
    ) -> Result<Vec<u8>> {
        let size = self.entry_size(reader, entry)?;
        // A caller that reads the listed size would take the file for an empty one.
        if entry.size == 0 && size > 0 && max_bytes == Some(0) {
            return Err(Error::unread(self.meta_to_abs(entry.meta_lba)?));
        }

        // `max_bytes == None` => read the whole file; `Some(n)` => return at most n bytes
        // (whole sectors are read, the tail is cut) and skip the anti-DoS caps below.
        let limit = max_bytes.unwrap_or(usize::MAX);
        let want = usize::try_from(size).unwrap_or(usize::MAX).min(limit);

        let extents = match self.layout(reader, entry)? {
            Layout::Inline(inline) if inline.len() < want => {
                return Err(Error::unread(self.meta_to_abs(entry.meta_lba)?));
            }
            Layout::Inline(mut inline) => {
                inline.truncate(want);
                return Ok(inline);
            }
            Layout::Extents(extents) => extents,
        };

        // Reject an oversized declared total before allocating: entry.size is a raw u64
        // off the ICB, so a crafted file could force a GiB allocation. Only for the
        // UNBOUNDED path — a bounded read is already limited by `limit`.
        if max_bytes.is_none() && size > MAX_FILE_BYTES {
            return Err(Error::unread(self.partition_start));
        }

        // Pre-allocate to declared-size/prefix, capped so a bogus entry.size can't force a
        // GiB-scale reservation.
        let cap_hint = want
            .min(MAX_FILE_BYTES as usize)
            .next_multiple_of(SECTOR_BYTES);
        let mut data = Vec::with_capacity(cap_hint);
        'extents: for ext in extents {
            let data_len = ext.len;
            // Anti-DoS guard for the unbounded path: a crafted ICB could chain
            // extents whose running total exceeds the cap.
            // Skipped when bounded — `limit` already caps the read.
            if max_bytes.is_none() && data.len() as u64 + data_len as u64 > MAX_FILE_BYTES {
                return Err(Error::unread(self.partition_start));
            }
            // An unrecorded extent's bytes are defined as zeros, so emit zeros WITHOUT reading
            // media. Skipping the extent instead would slide every later extent's bytes down by
            // this hole's length.
            let abs_start = self.data_start(&ext)?;
            for i in 0..(data_len as u64).div_ceil(SECTOR_BYTES_U64) as u32 {
                if data.len() >= want {
                    break 'extents;
                }
                // Read straight into the file buffer: no per-sector staging copy.
                let at = data.len();
                data.resize(at + SECTOR_BYTES, 0);
                if let Some(start) = abs_start {
                    let abs = start.checked_add(i).ok_or(Error::unread(start))?;
                    read_sector(reader, abs, &mut data[at..])?;
                }
            }
        }

        // Trim to the real file size, or to the requested prefix — whichever is
        // smaller. Extents covering less than that mean a damaged File Entry.
        if data.len() < want {
            return Err(Error::unread(self.partition_start));
        }
        data.truncate(want);
        Ok(data)
    }

    /// Absolute disc extents `(absolute_lba, sector_count)` for a file, for a
    /// caller that will READ those sectors as the file's content — a title's
    /// play plan.
    ///
    /// Refuses, with [`Error::Unrecorded`], a file containing an unrecorded (ECMA-167
    /// 4/14.14.1.1 type-1/type-2) extent.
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

// Where a file's bytes are.
enum Layout {
    Inline(Vec<u8>),
    Extents(Vec<IcbExtent>),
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
