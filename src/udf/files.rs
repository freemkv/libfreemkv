//! A file by path or entry: its bytes, and the disc sectors that hold them.

use super::extents::AbsExtent;
use super::{DirEntry, MAX_FILE_BYTES, UdfFs, read_sector};
use crate::consts::{SECTOR_BYTES, SECTOR_BYTES_U64};
use crate::error::{Error, Result};
use crate::sector::SectorSource;

impl UdfFs {
    /// Absolute LBA of a file's first recorded extent: a later one when the first is unrecorded.
    /// Locates a DVD's IFO and VOB files.
    pub fn file_start_lba(&self, reader: &mut dyn SectorSource, path: &str) -> Result<u32> {
        let entry = self.entry_at(path)?;
        let data_lba = self.read_icb_extent(reader, entry.meta_lba)?.lba;
        self.partition_start
            .checked_add(data_lba)
            .ok_or(Error::DiscRead {
                sector: self.partition_start as u64,
                status: None,
                sense: None,
            })
    }

    /// Read a file by path, returning its raw bytes.
    /// Reads all data extents sector by sector from disc — no buffering.
    pub fn read_file(&self, reader: &mut dyn SectorSource, path: &str) -> Result<Vec<u8>> {
        self.read_file_limited(reader, path, None)
    }

    /// The first `max_bytes` bytes of a file, or all of it when shorter, without reading the
    /// rest.
    ///
    /// Used to read only the real, record-length portion of the AACS
    /// `MKB_RO.inf` — allocated to a fixed ~128 MiB and zero-padded — instead
    /// of reading 100+ MiB of padding (and tripping `MAX_FILE_BYTES`). The
    /// caller trims the returned prefix to the MKB record length.
    pub fn read_file_prefix(
        &self,
        reader: &mut dyn SectorSource,
        path: &str,
        max_bytes: usize,
    ) -> Result<Vec<u8>> {
        self.read_file_limited(reader, path, Some(max_bytes))
    }

    /// [`Self::read_file`] of an entry the caller already holds (e.g. from a directory
    /// listing), with no path lookup.
    pub(crate) fn read_entry(
        &self,
        reader: &mut dyn SectorSource,
        entry: &DirEntry,
    ) -> Result<Vec<u8>> {
        self.read_entry_limited(reader, entry, None)
    }

    // Shared impl of read_file/read_file_prefix. When max_bytes is Some, reads
    // at most that many bytes and skips the MAX_FILE_BYTES cap (already bounded).
    fn read_file_limited(
        &self,
        reader: &mut dyn SectorSource,
        path: &str,
        max_bytes: Option<usize>,
    ) -> Result<Vec<u8>> {
        let entry = self.entry_at(path)?;
        self.read_entry_limited(reader, entry, max_bytes)
    }

    pub(crate) fn read_entry_limited(
        &self,
        reader: &mut dyn SectorSource,
        entry: &DirEntry,
        max_bytes: Option<usize>,
    ) -> Result<Vec<u8>> {
        // Listed as 0, the size may only be unknown: a damaged File Entry is asked again.
        let size = match entry.size {
            0 => self.file_size_at(reader, entry.meta_lba)?,
            n => n,
        };
        // A caller that reads the listed size would take the file for an empty one.
        if entry.size == 0 && size > 0 && max_bytes == Some(0) {
            return Err(Error::DiscRead {
                sector: u64::from(self.meta_to_abs(entry.meta_lba)?),
                status: None,
                sense: None,
            });
        }

        // `max_bytes == None` => read the whole file; `Some(n)` => return at most n bytes
        // (whole sectors are read, the tail is cut) and skip the anti-DoS caps below.
        let limit = max_bytes.unwrap_or(usize::MAX);
        let want = usize::try_from(size).unwrap_or(usize::MAX).min(limit);

        // Tiny files (notably AACS `*.inf` key files) may store data embedded inline in
        // the ICB (AD type 3), with no out-of-line extents. Honor that before the extent
        // path, which would otherwise misparse embedded bytes as ADs and hard-error.
        if let Some(mut inline) = self.read_inline_data(reader, entry.meta_lba)? {
            if inline.len() < want {
                return Err(Error::DiscRead {
                    sector: u64::from(self.meta_to_abs(entry.meta_lba)?),
                    status: None,
                    sense: None,
                });
            }
            if inline.len() > want {
                inline.truncate(want);
            }
            return Ok(inline);
        }

        // Read the file's data extents. Multi-extent files (fragmented or split across
        // dual layers) would otherwise be silently truncated to the first extent, since
        // the buffer is sized to entry.size and truncate() can't grow it.
        let extents = self.read_icb_extents(reader, entry.meta_lba)?;

        // Reject an oversized declared total before allocating: entry.size is a raw u64
        // off the ICB, so a crafted file could force a GiB allocation. Only for the
        // UNBOUNDED path — a bounded read is already limited by `limit`.
        if max_bytes.is_none() && size > MAX_FILE_BYTES {
            return Err(Error::DiscRead {
                sector: self.partition_start as u64,
                status: None,
                sense: None,
            });
        }

        // File DATA lives in the physical partition (partition_start + lba), NOT the
        // metadata partition where ICBs live. Pre-allocate to declared-size/prefix,
        // capped so a bogus entry.size can't force a GiB-scale reservation.
        let cap_hint = want
            .min(MAX_FILE_BYTES as usize)
            .next_multiple_of(SECTOR_BYTES);
        let mut data = Vec::with_capacity(cap_hint);
        'extents: for ext in extents {
            let (data_lba, data_len) = (ext.lba, ext.len);
            if max_bytes.is_none() {
                // Anti-DoS guard for the unbounded path: a crafted ICB could chain
                // extents whose running total (or a single extent) exceeds the cap.
                // Skipped when bounded — `limit` already caps the read.
                if data.len() as u64 + data_len as u64 > MAX_FILE_BYTES
                    || data_len as u64 > MAX_FILE_BYTES
                {
                    return Err(Error::DiscRead {
                        sector: self.partition_start as u64,
                        status: None,
                        sense: None,
                    });
                }
            }
            let sector_count = (data_len as u64).div_ceil(SECTOR_BYTES_U64) as u32;
            // ECMA-167 4/14.14.1.1 type 1: allocated-not-recorded. Its bytes are defined
            // as zeros, so emit zeros WITHOUT reading media. Skipping the extent instead
            // would slide every later extent's bytes down by this hole's length.
            if !ext.recorded {
                for _ in 0..sector_count {
                    if data.len() >= want {
                        break 'extents;
                    }
                    data.extend_from_slice(&[0u8; SECTOR_BYTES]);
                }
                continue;
            }
            let abs_start = self
                .partition_start
                .checked_add(data_lba)
                .ok_or(Error::DiscRead {
                    sector: self.partition_start as u64,
                    status: None,
                    sense: None,
                })?;
            for i in 0..sector_count {
                if data.len() >= want {
                    break 'extents;
                }
                let abs = abs_start.checked_add(i).ok_or(Error::DiscRead {
                    sector: abs_start as u64,
                    status: None,
                    sense: None,
                })?;
                // Read straight into the file buffer: no per-sector staging copy.
                let at = data.len();
                data.resize(at + SECTOR_BYTES, 0);
                read_sector(reader, abs, &mut data[at..])?;
            }
        }

        // Trim to the real file size, or to the requested prefix — whichever is
        // smaller. Extents covering less than that mean a damaged File Entry.
        if data.len() < want {
            return Err(Error::DiscRead {
                sector: self.partition_start as u64,
                status: None,
                sense: None,
            });
        }
        if data.len() > want {
            data.truncate(want);
        }
        Ok(data)
    }

    /// Absolute disc extents `(absolute_lba, sector_count)` for a file, for a
    /// caller that will READ those sectors as the file's content — a title's
    /// play plan.
    ///
    /// Refuses, with [`Error::UdfUnrecordedExtent`], a file containing an unrecorded (ECMA-167
    /// 4/14.14.1.1 type-1/type-2) extent.
    pub fn file_extents(
        &self,
        reader: &mut dyn SectorSource,
        path: &str,
    ) -> Result<Vec<(u32, u32)>> {
        let entry = self.entry_at(path)?;
        self.entry_extents(reader, entry, path)
    }

    /// [`Self::file_extents`] of an entry the caller already holds; `path` only names it
    /// in an error.
    pub(crate) fn entry_extents(
        &self,
        reader: &mut dyn SectorSource,
        entry: &DirEntry,
        path: &str,
    ) -> Result<Vec<(u32, u32)>> {
        self.entry_extents_noting(reader, entry, path, &mut Vec::new())
    }

    // [`Self::entry_extents`], also listing the continuation blocks it read in `aeds` (empty on
    // entry).
    pub(crate) fn entry_extents_noting(
        &self,
        reader: &mut dyn SectorSource,
        entry: &DirEntry,
        path: &str,
        aeds: &mut Vec<u32>,
    ) -> Result<Vec<(u32, u32)>> {
        let abs = self.extents_abs_noting(reader, entry.meta_lba, aeds)?;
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
            tracing::warn!(target: "freemkv::udf", path, size = entry.size, held = at, "file's extents hold less than its size; the rest is missing");
        }
        // Refuse only a hole that OCCUPIES byte space (zero-length displaces
        // nothing, so `!recorded` alone wrongly drops fine titles). The hazard is
        // LENGTH: reading it splices undefined sectors in; dropping shifts later extents.
        if abs.iter().any(|e| !e.recorded && e.len > 0) {
            return Err(Error::UdfUnrecordedExtent {
                path: path.to_string(),
            });
        }
        span_extents(&abs)
    }

    // Absolute disc extents (absolute_lba, sector_count) for a file, for a caller using the
    // list purely as a byte-space address map — never reading the sectors as content.
    pub(crate) fn file_extents_addressing(
        &self,
        reader: &mut dyn SectorSource,
        path: &str,
    ) -> Result<Vec<(u32, u32)>> {
        let meta_lba = self.entry_at(path)?.meta_lba;
        span_extents(&self.extents_abs_at(reader, meta_lba)?)
    }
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
                .ok_or(Error::DiscRead {
                    sector: e.lba as u64,
                    status: None,
                    sense: None,
                })
        })
        .collect()
}
