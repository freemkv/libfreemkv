//! UDF filesystem reader — read files from Blu-ray discs (and plain UDF images).
//!
//! Blu-ray discs use UDF 2.50 with metadata partitions. The read sequence
//! follows pointers through the disc structure: AVDP → VDS → Metadata
//! Partition → File Set Descriptor → Root Directory ICB → Directory data
//! → BDMV/PLAYLIST/*.mpls, BDMV/CLIPINF/*.clpi. Each mount step reads a few
//! sectors; [`BufferedSectorReader`] batches and prefetches ranges for a scan.

use crate::consts::{SECTOR_BYTES, SECTOR_BYTES_U64};
use crate::error::{Error, Result};
use crate::sector::SectorSource;
use std::collections::HashSet;

mod rename;
pub(crate) use rename::{NamePlan, NameRule, SectorBytePatch};

/// ECMA-167 descriptor CRC, shared by UDF authoring and same-length name edits.
pub(crate) fn descriptor_crc16(data: &[u8]) -> u16 {
    let mut crc: u16 = 0;
    for &byte in data {
        crc ^= (byte as u16) << 8;
        for _ in 0..8 {
            crc = if crc & 0x8000 != 0 {
                (crc << 1) ^ 0x1021
            } else {
                crc << 1
            };
        }
    }
    crc
}

// Cap on a single unbounded metadata file read (`read_file`); bounds the allocation a crafted
// ICB info_length/extent length can force.
pub(crate) const MAX_FILE_BYTES: u64 = 64 * 1024 * 1024;

// Cap on a single directory's on-disc data, well above any legitimate BD-ROM
// directory, so a corrupt 30-bit allocation length can't force a huge alloc.
pub(crate) const MAX_DIR_BYTES: u32 = 1024 * 1024;

// Cap on the UDF-structure range `metadata_sector_ranges` prefetches from LBA 0 (64 MiB); real
// volume structures and metadata partitions are a few MiB, and both ends are disc-controlled.
const MAX_STRUCT_SECTORS: u32 = 32_768;

// Cap on range tuples collected by one tree walk; real discs need a few thousand. Bounds the
// memory a crafted extent chain shared by many entries can force.
pub(crate) const MAX_WALK_RANGES: usize = 65_536;

/// Extents a walk keeps over all stream files together. Many File Entries can share one long
/// allocation-descriptor chain, so a per-file bound does not bound the walk.
pub(crate) const MAX_STREAM_EXTENTS: usize = 4 * MAX_WALK_RANGES;

// Prefetch ranges at most this far apart (16 KiB) are read as one: passing over a few sectors
// costs a drive far less than another command, and a scan wants only the first sector of each
// `.clpi`, which lie back to back.
const PREFETCH_GAP_SECTORS: u32 = 8;

// Cap on one contiguous `prefetch` (16 MiB), so a disc-controlled length can't drive a huge alloc.
const MAX_PREFETCH_RUN_SECTORS: u32 = 8192;

// Files larger than this are not cached by `metadata_sector_ranges` (MKB_RO.inf is ~134 MB).
const MAX_CACHED_FILE_BYTES: u64 = 50_000_000;

// A `metadata_sector_ranges_for` byte limit that prefetches the whole file.
pub(crate) const WHOLE_FILE: u64 = u64::MAX;

// Smallest Main VDS extent ECMA-167 3/10.2.1 permits an AVDP to record (16
// sectors). A smaller extent is unusable, so it's ignored in favour of
// VDS_FALLBACK_START.
const VDS_MIN_SECTORS: u32 = 16;

/// Sectors of the Volume Descriptor Sequence actually swept. The sequence is
/// a short run of descriptors terminated by a Terminating Descriptor (tag 8),
/// so this only bounds the work an oversized/corrupt ExtentLength can force.
const VDS_MAX_SECTORS: u32 = 32;

/// Where the Main VDS is swept from when the anchor's own extent is unusable.
/// The customary location on optical media, and what this reader assumed
/// unconditionally before it followed the anchor's pointer.
const VDS_FALLBACK_START: u32 = 32;

/// A UDF filesystem parsed from disc.
#[derive(Debug)]
pub struct UdfFs {
    /// Root directory with full tree
    pub root: DirEntry,
    /// UDF Volume Identifier from Primary Volume Descriptor
    pub volume_id: String,
    /// Physical partition start (absolute sector)
    partition_start: u32,
    /// Metadata partition block → absolute sector map.
    /// For UDF 2.50 discs, all file/directory references use metadata-relative LBAs
    meta: MetaMap,
    /// Sectors in the metadata partition's first extent
    metadata_sectors: u32,
    /// Absolute sector of the Metadata File's own File Entry (UDF 2.50 2.2.10), when
    /// it was read. A scan reads it first, so a staged image must hold it.
    meta_file_lba: Option<u32>,
    /// Declared physical-partition mirror locator; opened only for a duplicated rename.
    meta_mirror: Option<MetadataMirror>,
    /// Volume structures the mount read, `(start, sectors)`: anchor, descriptor sequence and
    /// File Set Descriptor. A staged image must hold them to mount again.
    mount_ranges: Vec<(u32, u32)>,
    /// File Entry blocks of the folders whose list is known to be cut short.
    incomplete: Vec<u32>,
}

#[derive(Debug, Clone, Copy)]
struct MetadataMirror {
    location: u32,
    duplicated: bool,
}

/// Metadata-partition block → absolute sector, through the Metadata File's extents
/// `(abs_start, sectors)` in file order; the last extent is open-ended.
#[derive(Debug, Clone)]
pub(crate) struct MetaMap(Vec<(u32, u32)>);

impl MetaMap {
    /// One open-ended extent: the metadata partition is contiguous from `start`.
    pub(crate) fn contiguous(start: u32) -> Self {
        Self(vec![(start, 0)])
    }

    fn start(&self) -> u32 {
        self.0.first().map_or(0, |e| e.0)
    }

    // A write target must be backed by recorded sectors, including in the last extent.
    fn to_abs_bounded(&self, mut rel: u32) -> Result<u32> {
        for &(start, sectors) in &self.0 {
            if rel < sectors {
                return start.checked_add(rel).ok_or(Error::DiscRead {
                    sector: start as u64,
                    status: None,
                    sense: None,
                });
            }
            rel -= sectors;
        }
        Err(Error::DiscRead {
            sector: self.start() as u64,
            status: None,
            sense: None,
        })
    }

    fn to_abs(&self, rel: u32) -> Result<u32> {
        let mut rel = rel;
        let last = self.0.len().saturating_sub(1);
        for (i, &(start, n)) in self.0.iter().enumerate() {
            if rel < n || i == last {
                return start.checked_add(rel).ok_or(Error::DiscRead {
                    sector: start as u64,
                    status: None,
                    sense: None,
                });
            }
            rel -= n;
        }
        Err(Error::DiscRead {
            sector: 0,
            status: None,
            sense: None,
        })
    }
}

/// One allocation extent of a file, as recorded in its ICB.
///
/// `recorded` distinguishes the two extent types (ECMA-167 4/14.14.1.1):
/// type 0 — recorded and allocated: `len` bytes of real data live at `lba`.
/// Type 1 — allocated but NOT recorded: the space belongs to the file's byte
/// space but nothing was written, so its contents are zeros; `lba` is where
/// the space is allocated, not where readable data lives. Dropping a type-1
/// descriptor would slide later extents' data down, corrupting the file.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct IcbExtent {
    /// Partition-relative LBA of the extent.
    lba: u32,
    /// Declared length of the extent in bytes.
    len: u32,
    /// `false` for an ECMA-167 4/14.14.1.1 type-1 (allocated, not recorded)
    /// extent, whose bytes are logically zeros and must not be read off media.
    recorded: bool,
}

// [`IcbExtent`] with the partition offset applied to an absolute disc LBA.
// `recorded` travels with it: unrecorded means emit `len` zeros, don't read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
// pub(crate): only reached via internal `extents_abs_at`; the crate's public
// surface is Drive/Disc/ScanOptions/input()/output()/numeric errors.
pub(crate) struct AbsExtent {
    /// Absolute disc LBA of the extent.
    pub lba: u32,
    /// Declared length of the extent in bytes.
    pub len: u32,
    /// `false` for an ECMA-167 4/14.14.1.1 type-1 (allocated, not recorded)
    /// extent — see [`IcbExtent::recorded`].
    pub recorded: bool,
}

/// A directory or file entry.
#[derive(Debug, Clone)]
pub struct DirEntry {
    pub name: String,
    pub is_dir: bool,
    /// Block within the metadata partition. Not `metadata_start() + meta_lba` when the
    /// Metadata File is fragmented: later extents live elsewhere on disc.
    pub meta_lba: u32,
    /// File: its size in bytes (ICB information length). Folder: likewise; one whose entries were
    /// read and that states none, or more than it holds, has the length of its list.
    pub size: u64,
    /// Child entries (if directory)
    pub entries: Vec<DirEntry>,
}

/// A directory's files by ASCII-case-folded name, built once so repeated lookups are not
/// linear scans. The first entry of a name wins, as the path lookup finds it.
pub(crate) struct FileIndex<'a>(std::collections::HashMap<String, &'a DirEntry>);

impl<'a> FileIndex<'a> {
    /// The files (not subdirectories) of `dir`; empty when there is no such directory.
    pub(crate) fn of(dir: Option<&'a DirEntry>) -> Self {
        let mut map = std::collections::HashMap::new();
        for e in dir.into_iter().flat_map(|d| &d.entries) {
            if !e.is_dir {
                map.entry(e.name.to_ascii_uppercase()).or_insert(e);
            }
        }
        FileIndex(map)
    }

    /// The file named `name`, compared ASCII-case-insensitively.
    pub(crate) fn get(&self, name: &str) -> Option<&'a DirEntry> {
        self.0.get(&name.to_ascii_uppercase()).copied()
    }
}

// What a walk for the prefetch plan has collected so far.
#[derive(Default)]
struct RangeWalk {
    ranges: Vec<(u32, u32)>,
    // File Entries whose extents were read.
    seen: HashSet<u32>,
    aed_sectors: u32,
}

impl UdfFs {
    /// Test hook: relocate the physical partition (ICBs stay put via the metadata map).
    #[cfg(test)]
    pub(crate) fn set_partition_start(&mut self, start: u32) {
        self.partition_start = start;
    }

    /// Whether a folder's files are missing from the tree (damaged, or nested too deep).
    pub(crate) fn listing_incomplete(&self) -> bool {
        !self.incomplete.is_empty()
    }

    /// The File Entry sector of `dir` when its list is known to be cut short.
    pub(crate) fn cut_short(&self, dir: &DirEntry) -> Option<u32> {
        self.incomplete
            .contains(&dir.meta_lba)
            .then(|| self.meta_to_abs(dir.meta_lba).unwrap_or(0))
    }

    /// Physical partition start sector.
    pub fn partition_start(&self) -> u32 {
        self.partition_start
    }

    /// Metadata partition start sector.
    pub fn metadata_start(&self) -> u32 {
        self.meta.start()
    }

    /// Sectors of the metadata partition's first extent: all of it unless the Metadata File is
    /// fragmented.
    pub(crate) fn metadata_sectors(&self) -> u32 {
        self.metadata_sectors
    }

    /// Find a directory by path (e.g. "/BDMV/PLAYLIST"); `/` is the root.
    /// Path matching is case-insensitive.
    pub fn find_dir(&self, path: &str) -> Option<&DirEntry> {
        let mut current = &self.root;
        for part in path.split('/').filter(|p| !p.is_empty()) {
            current = current
                .entries
                .iter()
                .find(|e| e.is_dir && e.name.eq_ignore_ascii_case(part))?;
        }
        Some(current)
    }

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

    /// The sectors needed for disc-info and AACS, as sorted, merged `(start_lba, sector_count)`:
    /// the UDF structures, the metadata partition, and every file up to 50 MB with its File Entry.
    /// Files in a `STREAM` folder (any case) are left out; of a larger file only the File Entry
    /// is listed. Without a metadata partition, the list and File Entry of every folder and the
    /// File Entry of every file are added, `STREAM` included. `Err` for a Stop, a drive that no
    /// longer answers, or a list too long for a real disc.
    pub fn metadata_sector_ranges(&self, reader: &mut dyn SectorSource) -> Result<Vec<(u32, u32)>> {
        // A drive that is gone is not a list with fewer ranges.
        let mut reads = crate::disc::ScanReads::new(reader);
        let ranges = self.all_metadata_ranges(&mut reads);
        reads.verdict(ranges)
    }

    fn all_metadata_ranges(&self, reader: &mut dyn SectorSource) -> Result<Vec<(u32, u32)>> {
        let mut ranges = self.metadata_sector_ranges_for(reader, &|_| Some(WHOLE_FILE))?;
        // The structures the mount read may lie anywhere.
        ranges.extend(self.mount_ranges.iter().copied());
        ranges.extend(self.meta_file_lba.map(|lba| (lba, 1)));
        if self.metadata_sectors == 0 {
            self.push_tree_ranges(reader, &mut ranges)?;
        }
        ranges.sort_by_key(|r| r.0);
        Ok(merge_ranges(&ranges))
    }

    // Without a metadata partition the structures, folders and File Entries lie anywhere.
    fn push_tree_ranges(
        &self,
        reader: &mut dyn SectorSource,
        ranges: &mut Vec<(u32, u32)>,
    ) -> Result<()> {
        let mut stack = vec![&self.root];
        let mut seen = HashSet::new();
        let mut aed_sectors = 0u32;
        while let Some(e) = stack.pop() {
            if e.is_dir {
                stack.extend(e.entries.iter().rev());
            }
            ranges.push((self.meta_to_abs(e.meta_lba)?, 1));
            // A file's data is the caller's choice; a mount reads a folder's.
            if !seen.insert(e.meta_lba) || !e.is_dir {
                continue;
            }
            let mut aeds = Vec::new();
            match self.data_extents_abs(reader, e, &mut aeds) {
                Ok(exts) => ranges.extend(folder_ranges(e.meta_lba, &exts)),
                // Embedded data lives in the File Entry pushed above.
                Err(Error::UdfEmbeddedData) => {}
                Err(e) if crate::keys::evidence::fatal_read_of(reader, &e) => return Err(e),
                Err(err) => tracing::warn!(
                    target: "freemkv::udf",
                    icb_lba = e.meta_lba,
                    error_code = err.code(),
                    "folder's extent list cannot be read; left out of the ranges"
                ),
            }
            charge_dir_sectors(&mut aed_sectors, aeds.len() as u32, &self.meta)?;
            ranges.extend(aeds.iter().map(|&a| (a, 1)));
            compact_ranges(ranges, self.meta.start())?;
        }
        Ok(())
    }

    /// [`Self::metadata_sector_ranges`] over the files `wanted` accepts, by absolute path
    /// (e.g. `/BDMV/PLAYLIST/00000.mpls`): `wanted` returns how many bytes of the file to
    /// prefetch ([`WHOLE_FILE`] for all of it), or `None` to leave it out, File Entry
    /// unread. The live scan's prefetch plan.
    pub(crate) fn metadata_sector_ranges_for(
        &self,
        reader: &mut dyn SectorSource,
        wanted: &dyn Fn(&str) -> Option<u64>,
    ) -> Result<Vec<(u32, u32)>> {
        let mut ranges = Vec::new();

        // Sector 0 through the end of the metadata partition: the volume structures and every
        // directory. Where that is too far, the structures the mount read, then the partition.
        // Both ends are disc-controlled.
        let meta_end = self.meta.start().saturating_add(self.metadata_sectors);
        if meta_end <= MAX_STRUCT_SECTORS {
            ranges.push((0, meta_end));
        } else {
            ranges.extend(self.mount_ranges.iter().copied());
            ranges.extend(self.meta_file_lba.map(|lba| (lba, 1)));
            ranges.push((
                self.meta.start(),
                self.metadata_sectors.min(MAX_STRUCT_SECTORS),
            ));
        }
        // A fragmented Metadata File's later extents live elsewhere on disc; one cap for all.
        let mut left = MAX_STRUCT_SECTORS;
        for &(start, n) in self.meta.0.iter().skip(1) {
            let n = n.min(left);
            left -= n;
            if n > 0 {
                ranges.push((start, n));
            }
        }

        // Walk tree, collect ranges for each metadata file
        let mut walk = RangeWalk {
            ranges,
            ..Default::default()
        };
        let mut path = String::new();
        self.collect_file_ranges(reader, &self.root, &mut path, wanted, &mut walk)?;

        // Merge overlapping/adjacent ranges and sort
        let mut ranges = walk.ranges;
        ranges.sort_by_key(|r| r.0);
        let merged = merge_ranges(&ranges);
        Ok(merged)
    }

    /// Every sector a scan of this filesystem reads that is NOT Clip AV stream data: the volume
    /// structures, the Metadata File, every directory and File Entry (stream files' included),
    /// and every file's data outside `/BDMV/STREAM` (any size).
    ///
    /// AACS BD Pre-recorded Book 0.953 §3.7: "the BEF shall be set to 0b for the sectors that
    /// do not correspond to Clip AV stream files under \BDMV\STREAM directory." A file outside
    /// it whose File Entry cannot be read fails the walk: a staged image would lack its data.
    pub(crate) fn non_stream_ranges(
        &self,
        reader: &mut dyn SectorSource,
    ) -> Result<Vec<(u32, u32)>> {
        let mut ranges = vec![(0, self.partition_start)];
        ranges.extend(self.mount_ranges.iter().copied());
        // #75: without it a staged image's re-scan finds no metadata partition.
        ranges.extend(self.meta_file_lba.map(|lba| (lba, 1)));
        ranges.push((self.meta.start(), self.metadata_sectors.max(1)));
        ranges.extend(self.meta.0.iter().copied().filter(|&(_, n)| n > 0));
        let stream = self.find_dir("/BDMV/STREAM");
        // (entry, inside /BDMV/STREAM): there only the File Entries are staged.
        let mut stack = vec![(&self.root, false)];
        let mut seen = HashSet::new();
        let mut aed_sectors = 0u32;
        while let Some((e, in_stream)) = stack.pop() {
            if e.is_dir {
                // Reversed, so the stack yields them in directory order: File Entries are
                // then read forwards, as a buffered reader serves them.
                for c in e.entries.iter().rev() {
                    stack.push((c, in_stream || stream.is_some_and(|s| std::ptr::eq(s, c))));
                }
            }
            ranges.push((self.meta_to_abs(e.meta_lba)?, 1));
            // Entries can share one ICB: read its extents once. A stream file's visit reads no data,
            // so it does not stand for a file outside the stream directory.
            if !seen.insert((e.meta_lba, !e.is_dir && in_stream)) {
                continue;
            }
            let mut aeds = Vec::new();
            if !e.is_dir && in_stream {
                // Only its descriptors are staged; an unmappable stream file is no obstacle.
                if let Err(e) = self.extents_abs_noting(reader, e.meta_lba, &mut aeds)
                    && crate::keys::evidence::fatal_read_of(reader, &e)
                {
                    return Err(e);
                }
                charge_dir_sectors(&mut aed_sectors, aeds.len() as u32, &self.meta)?;
                ranges.extend(aeds.iter().map(|&a| (a, 1)));
                compact_ranges(&mut ranges, self.meta.start())?;
                continue;
            }
            let exts = self.data_extents_abs(reader, e, &mut aeds);
            match exts {
                Ok(exts) if e.is_dir => ranges.extend(folder_ranges(e.meta_lba, &exts)),
                Ok(exts) => ranges.extend(
                    exts.iter()
                        .filter(|x| x.recorded && x.len > 0)
                        .map(|x| (x.lba, (x.len as u64).div_ceil(SECTOR_BYTES_U64) as u32)),
                ),
                // Embedded data lives in the File Entry already staged above.
                Err(Error::UdfEmbeddedData) => {}
                // The mount lists such a folder empty, and so will a mount of the staged image.
                Err(Error::UdfAdChainTooLong) if e.is_dir && self.cut_short(e).is_some() => {
                    tracing::warn!(
                        target: "freemkv::udf",
                        icb_lba = e.meta_lba,
                        "folder's extent list cannot be followed; staged as the mount lists it, empty"
                    )
                }
                // An unread File Entry would stage a tree missing that file's data.
                Err(err) => return Err(err),
            }
            charge_dir_sectors(&mut aed_sectors, aeds.len() as u32, &self.meta)?;
            ranges.extend(aeds.iter().map(|&a| (a, 1)));
            compact_ranges(&mut ranges, self.meta.start())?;
        }
        ranges.sort_by_key(|r| r.0);
        Ok(merge_ranges(&ranges))
    }

    // Charges `n` continuation blocks to a walk's cap, MAX_TOTAL_DIR_SECTORS.
    pub(crate) fn charge_aeds(&self, spent: &mut u32, n: usize) -> Result<()> {
        charge_dir_sectors(spent, n as u32, &self.meta)
    }

    // A directory's FID data is metadata-partition-relative, a file's physical-partition-relative.
    fn data_extents_abs(
        &self,
        reader: &mut dyn SectorSource,
        e: &DirEntry,
        aeds: &mut Vec<u32>,
    ) -> Result<Vec<AbsExtent>> {
        if !e.is_dir {
            return self.extents_abs_noting(reader, e.meta_lba, aeds);
        }
        self.read_icb_extents_noting(reader, e.meta_lba, aeds)?
            .into_iter()
            .map(|x| {
                Ok(AbsExtent {
                    lba: self.meta_to_abs(x.lba)?,
                    len: x.len,
                    recorded: x.recorded,
                })
            })
            .collect()
    }

    // `path` is `entry`'s absolute path ("" for the root), restored on return.
    fn collect_file_ranges(
        &self,
        reader: &mut dyn SectorSource,
        entry: &DirEntry,
        path: &mut String,
        wanted: &dyn Fn(&str) -> Option<u64>,
        walk: &mut RangeWalk,
    ) -> Result<()> {
        for child in &entry.entries {
            let at = path.len();
            path.push('/');
            path.push_str(&child.name);
            let r = self.collect_child_ranges(reader, child, path, wanted, walk);
            path.truncate(at);
            r?;
        }
        Ok(())
    }

    fn collect_child_ranges(
        &self,
        reader: &mut dyn SectorSource,
        child: &DirEntry,
        path: &mut String,
        wanted: &dyn Fn(&str) -> Option<u64>,
        walk: &mut RangeWalk,
    ) -> Result<()> {
        if child.is_dir {
            // Only skip STREAM — those are the multi-GB video files
            if child.name.eq_ignore_ascii_case("STREAM") {
                return Ok(());
            }
            return self.collect_file_ranges(reader, child, path, wanted, walk);
        }
        // A file the scan never reads is not prefetched (nor its File Entry read).
        let Some(limit) = wanted(path) else {
            return Ok(());
        };
        // Include the ICB sector itself (in metadata partition)
        walk.ranges.push((self.meta_to_abs(child.meta_lba)?, 1));
        // Include file data — skip only truly huge files (MKB_RO.inf = 134MB)
        if child.size.min(limit) > MAX_CACHED_FILE_BYTES {
            return Ok(());
        }
        // Push every extent (a fragmented AACS cert / MPLS / CLPI spans several);
        // entries can share one ICB, so read its extents once.
        if !walk.seen.insert(child.meta_lba) {
            return Ok(());
        }
        let mut aeds = Vec::new();
        let read = self.read_icb_extents_noting(reader, child.meta_lba, &mut aeds);
        // A Stop or a gone source is no damage to one file.
        let read = match read {
            Err(e @ (Error::Halted | Error::SourceTerminated)) => return Err(e),
            read => read,
        };
        charge_dir_sectors(&mut walk.aed_sectors, aeds.len() as u32, &self.meta)?;
        walk.ranges.extend(aeds.iter().map(|&a| (a, 1)));
        match read {
            Err(Error::UdfEmbeddedData) => {}
            Err(e) => tracing::warn!(
                target: "freemkv::udf",
                path = ?path,
                icb_lba = child.meta_lba,
                code = e.code(),
                "a file's extents cannot be read; its data is left out of the ranges"
            ),
            Ok(extents) => {
                // A size not read at the mount is asked again.
                let size = match child.size {
                    0 if !extents.is_empty() => match self.file_size_at(reader, child.meta_lba) {
                        Ok(n) if n.min(limit) > MAX_CACHED_FILE_BYTES => return Ok(()),
                        Ok(n) => n,
                        Err(e @ (Error::Halted | Error::SourceTerminated)) => return Err(e),
                        Err(_) => 0,
                    },
                    n => n,
                };
                // Bytes still wanted: each extent, cached or not, uses up its length.
                let mut left = limit.min(size);
                for ext in extents {
                    if left == 0 {
                        break;
                    }
                    let take = (ext.len as u64).min(left);
                    left -= take;
                    // An unrecorded extent holds nothing to cache.
                    if !ext.recorded {
                        continue;
                    }
                    let Some(abs_start) = self.partition_start.checked_add(ext.lba) else {
                        continue;
                    };
                    let sector_count = take.div_ceil(SECTOR_BYTES_U64) as u32;
                    walk.ranges.push((abs_start, sector_count));
                }
                compact_ranges(&mut walk.ranges, self.meta.start())?;
            }
        }
        Ok(())
    }

    /// Convert a metadata-partition-relative LBA to an absolute sector number.
    /// `meta_lba` is disc-controlled, so the sum is checked to avoid a
    /// wrap-to-wrong-sector on a crafted ICB.
    pub(crate) fn meta_to_abs(&self, meta_lba: u32) -> Result<u32> {
        self.meta.to_abs(meta_lba)
    }

    // Returns the file's first RECORDED extent (not extents.first(), which may be an unrecorded
    // type-1 hole).
    fn read_icb_extent(&self, reader: &mut dyn SectorSource, meta_lba: u32) -> Result<IcbExtent> {
        let extents = self.read_icb_extents(reader, meta_lba)?;
        extents
            .iter()
            .find(|e| e.recorded)
            .copied()
            .ok_or(Error::DiscRead {
                // Diagnostic sector only; meta_to_abs can overflow on a crafted
                // meta_lba, in which case 0 is a harmless placeholder for the
                // error-context field.
                sector: self.meta_to_abs(meta_lba).unwrap_or(0) as u64,
                status: None,
                sense: None,
            })
    }

    // If this ICB embeds its data inline (ICB Tag flags low 3 bits == 3), return those bytes;
    // `Ok(None)` for the normal extent-backed case.
    fn read_inline_data(
        &self,
        reader: &mut dyn SectorSource,
        meta_lba: u32,
    ) -> Result<Option<Vec<u8>>> {
        let icb_abs = self.meta_to_abs(meta_lba)?;
        let mut icb = [0u8; SECTOR_BYTES];
        read_sector(reader, icb_abs, &mut icb)?;
        let tag = u16::from_le_bytes([icb[0], icb[1]]);
        if !matches!(tag, 261 | 266) {
            return Ok(None);
        }
        // ICB Tag flags: u16 at absolute offset 34, low 3 bits select the AD
        // type. 3 == data embedded inline in the ICB.
        let icb_flags = u16::from_le_bytes([icb[34], icb[35]]);
        if (icb_flags & 0x07) != 3 {
            return Ok(None);
        }
        // For an embedded file the allocation-descriptor field holds the data itself.
        let (at, len) = ad_field(&icb, tag).ok_or(Error::DiscRead {
            sector: icb_abs as u64,
            status: None,
            sense: None,
        })?;
        Ok(Some(icb[at..at + len].to_vec()))
    }

    // Read ALL allocation extents for a file from its ICB, in file order,
    // including multi-block continuation (extent_type 3) descriptors.
    // Unrecorded (type-1) extents are returned too — see [`IcbExtent`].
    fn read_icb_extents(
        &self,
        reader: &mut dyn SectorSource,
        meta_lba: u32,
    ) -> Result<Vec<IcbExtent>> {
        self.read_icb_extents_noting(reader, meta_lba, &mut Vec::new())
    }

    // [`Self::read_icb_extents`], also listing the continuation blocks it read in `seen_aeds`,
    // which must come in empty: it is the chain's loop guard.
    fn read_icb_extents_noting(
        &self,
        reader: &mut dyn SectorSource,
        meta_lba: u32,
        seen_aeds: &mut Vec<u32>,
    ) -> Result<Vec<IcbExtent>> {
        let icb_abs = self.meta_to_abs(meta_lba)?;
        let mut icb = [0u8; SECTOR_BYTES];
        read_sector(reader, icb_abs, &mut icb)?;

        let tag = u16::from_le_bytes([icb[0], icb[1]]);

        // Extended File Entry (UDF 2.50, used by BD-ROM) or standard File Entry.
        let bad_entry = || Error::DiscRead {
            sector: icb_abs as u64,
            status: None,
            sense: None,
        };
        if !matches!(tag, 261 | 266) {
            return Err(bad_entry());
        }
        let (ad_offset, l_ad) = ad_field(&icb, tag).ok_or_else(bad_entry)?;

        // AD type lives in ICB Tag flags (low 3 bits) at offset 34: 0=Short(8B),
        // 1=Long(16B), 2=Extended(20B), 3=embedded. Must be honoured — a hardcoded
        // 8-byte stride on Long-AD files reads impl_use garbage, truncating BD-ROM titles.
        let icb_flags = u16::from_le_bytes([icb[34], icb[35]]);
        let ad_type = (icb_flags & 0x07) as usize;
        // Type 3 is EMBEDDED data (field holds file content, not ADs); misreading it as
        // (length, LBA) pairs manufactures bogus extents a rip emits as stream data at
        // rc=0, so this must ERROR. Only tiny files use it (2 KiB cap, e.g. AACS keys).
        if ad_type == 3 {
            // ...except a zero-length file, legally encodable as embedded-with-nothing:
            // no extents and no content, so return the empty list rather than error,
            // matching what a zero-length file already produces today.
            if l_ad == 0 {
                return Ok(Vec::new());
            }
            return Err(Error::UdfEmbeddedData);
        }
        let ad_size: usize = match ad_type {
            0 => 8,  // Short AD
            1 => 16, // Long AD
            2 => 20, // Extended AD
            // Anything else is reserved by 4/14.6.8; fall back to the
            // historical 8-byte stride rather than fail the whole title.
            _ => 8,
        };

        let mut extents = Vec::new();

        // Parse the first allocation-descriptor list from the ICB. A type-3 descriptor
        // ("next extent of allocation descriptors") points at a continuation block in
        // the metadata partition; follow the chain, bounding hops to avoid looping.
        let mut block = icb;
        let mut ad_start = ad_offset;
        let mut ad_bytes = l_ad;
        // Set only when a block ends the chain (no continuation pointer). Running out
        // of hops instead leaves `extents` describing only PART of the file, which is
        // worse than failing — see the error's own documentation.
        let mut chain_ended = false;

        for _ in 0..MAX_AD_BLOCKS {
            let num_descriptors = ad_bytes / ad_size;
            let mut next_block: Option<u32> = None;

            for i in 0..num_descriptors {
                let off = ad_start + i * ad_size;
                if off + ad_size > block.len() {
                    break;
                }

                let raw_len = u32::from_le_bytes([
                    block[off],
                    block[off + 1],
                    block[off + 2],
                    block[off + 3],
                ]);
                let extent_type = raw_len >> 30;
                let data_len = raw_len & 0x3FFF_FFFF;
                // Short and Long ADs carry the extent LBA at off+4. Extended
                // ADs (20 bytes) place their extent_location lb_addr after
                // three length fields, at off+12.
                let lba_off = if ad_size == 20 { off + 12 } else { off + 4 };
                let data_lba = u32::from_le_bytes([
                    block[lba_off],
                    block[lba_off + 1],
                    block[lba_off + 2],
                    block[lba_off + 3],
                ]);

                // Any AD whose 30-bit length is 0 ends the list (ECMA-167 4/12), whatever
                // its type; continuation blocks' trailing zero padding stops here too.
                if data_len == 0 {
                    break;
                }
                match extent_type {
                    0 => extents.push(IcbExtent {
                        lba: data_lba,
                        len: data_len,
                        recorded: true,
                    }),
                    // Types 1/2 (ECMA-167 4/14.14.1.1) are sparse holes: no on-disc data,
                    // but the extent occupies `data_len` bytes of file space, so it must
                    // be KEPT with `recorded: false` — dropping it silently truncates/corrupts.
                    1 | 2 => extents.push(IcbExtent {
                        lba: data_lba,
                        len: data_len,
                        recorded: false,
                    }),
                    3 => {
                        // Continuation: the rest of the ADs live in the block
                        // at data_lba (metadata-partition-relative). Stop
                        // scanning this block and follow the pointer.
                        next_block = Some(data_lba);
                        break;
                    }
                    // Unreachable: `extent_type` is 2-bit `raw_len >> 30`, 0-3 all
                    // handled above; kept as a conservative stop, not a panic. New
                    // types must be handled here, else this silently truncates (as type 2 once was).
                    _ => break,
                }
            }

            match next_block {
                Some(cont_lba) => {
                    let abs = self.meta_to_abs(cont_lba)?;
                    (ad_start, ad_bytes) = read_aed(reader, abs, &mut block, seen_aeds)?;
                }
                None => {
                    chain_ended = true;
                    break;
                }
            }
        }

        if !chain_ended {
            return Err(Error::UdfAdChainTooLong);
        }

        Ok(extents)
    }

    /// If the ICB at `meta_lba` stores its data inline (embedded, AD type 3),
    /// return the embedded bytes; `Ok(None)` for the normal extent-backed case.
    /// Public wrapper over `read_inline_data` so the
    /// per-file tree extractor can honor inline nav files without re-walking a
    /// path. The caller trims to the entry's declared `size`.
    pub fn inline_data_at(
        &self,
        reader: &mut dyn SectorSource,
        meta_lba: u32,
    ) -> Result<Option<Vec<u8>>> {
        self.read_inline_data(reader, meta_lba)
    }

    // The size the File Entry at `meta_lba` states. `Err` for a bad tag, which the listing
    // shows as size 0.
    pub(crate) fn file_size_at(&self, reader: &mut dyn SectorSource, meta_lba: u32) -> Result<u64> {
        let abs = self.meta_to_abs(meta_lba)?;
        let mut icb = [0u8; SECTOR_BYTES];
        read_sector(reader, abs, &mut icb)?;
        match u16::from_le_bytes([icb[0], icb[1]]) {
            261 | 266 => Ok(info_length(&icb)),
            _ => Err(Error::DiscRead {
                sector: u64::from(abs),
                status: None,
                sense: None,
            }),
        }
    }

    // Absolute disc extents (absolute_lba, byte_length) for the ICB at meta_lba, keyed by ICB
    // LBA rather than path. Unrecorded extents are kept but flagged.
    pub(crate) fn extents_abs_at(
        &self,
        reader: &mut dyn SectorSource,
        meta_lba: u32,
    ) -> Result<Vec<AbsExtent>> {
        self.extents_abs_noting(reader, meta_lba, &mut Vec::new())
    }

    // [`Self::extents_abs_at`], also listing the continuation blocks it read.
    pub(crate) fn extents_abs_noting(
        &self,
        reader: &mut dyn SectorSource,
        meta_lba: u32,
        aeds: &mut Vec<u32>,
    ) -> Result<Vec<AbsExtent>> {
        let alloc = self.read_icb_extents_noting(reader, meta_lba, aeds)?;
        let mut out = Vec::with_capacity(alloc.len());
        for ext in alloc {
            let abs = self
                .partition_start
                .checked_add(ext.lba)
                .ok_or(Error::DiscRead {
                    sector: self.partition_start as u64,
                    status: None,
                    sense: None,
                })?;
            out.push(AbsExtent {
                lba: abs,
                len: ext.len,
                recorded: ext.recorded,
            });
        }
        Ok(out)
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

    /// Resolve `path` to its directory entry. Shared by both extent
    /// resolvers so they cannot drift apart on lookup semantics.
    fn entry_at(&self, path: &str) -> Result<&DirEntry> {
        let trimmed = path.trim_matches('/');
        let (dirs, filename) = match trimmed.rsplit_once('/') {
            Some((dirs, name)) => (Some(dirs), name),
            None => (None, trimmed),
        };
        let mut current = &self.root;
        for part in dirs.into_iter().flat_map(|d| d.split('/')) {
            current = current
                .entries
                .iter()
                .find(|e| e.is_dir && e.name.eq_ignore_ascii_case(part))
                .ok_or_else(|| Error::UdfNotFound {
                    path: part.to_string(),
                })?;
        }
        current
            .entries
            .iter()
            .find(|e| !e.is_dir && e.name.eq_ignore_ascii_case(filename))
            .ok_or_else(|| Error::UdfNotFound {
                path: path.to_string(),
            })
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

// A folder's recorded extents as sector ranges. Empty when they hold more than a mount reads of
// one folder (MAX_DIR_BYTES): no mount reads them, and the length is the disc's own claim.
fn folder_ranges(icb_lba: u32, exts: &[AbsExtent]) -> Vec<(u32, u32)> {
    let ranges: Vec<(u32, u32)> = exts
        .iter()
        .filter(|x| x.recorded && x.len > 0)
        .map(|x| (x.lba, u64::from(x.len).div_ceil(SECTOR_BYTES_U64) as u32))
        .collect();
    let sectors: u64 = ranges.iter().map(|r| u64::from(r.1)).sum();
    if sectors > u64::from(MAX_DIR_BYTES) / SECTOR_BYTES_U64 {
        tracing::warn!(target: "freemkv::udf", icb_lba, sectors, "folder's list is longer than a mount reads; left out of the ranges");
        return Vec::new();
    }
    ranges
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

/// Read the UDF filesystem from a Blu-ray disc, following the UDF pointer chain:
/// 1. AVDP (sector 256, else N-256 or N) → VDS location
/// 2. VDS (main, else reserve) → Partition Descriptor (physical partition start)
///    → Logical Volume Descriptor (FSD location + partition maps)
/// 3. Metadata partition file (else its mirror) → metadata content location
/// 4. FSD → root directory ICB
/// 5. Root directory → file tree
pub fn read_filesystem(reader: &mut dyn SectorSource) -> Result<UdfFs> {
    read_filesystem_sized(reader, 0)
}

/// [`read_filesystem`], with the size to use when the source states none (a live drive).
pub(crate) fn read_filesystem_sized(reader: &mut dyn SectorSource, capacity: u32) -> Result<UdfFs> {
    let capacity = match reader.capacity_sectors() {
        0 => capacity,
        stated => stated,
    };
    mount(reader, true, capacity)
}

/// Discover name edits without reading leaf File Entries for unused sizes.
/// Keep the incomplete-size tree private to UDF name planning. `None` means
/// mounting found no UDF filesystem; patch-planning errors always propagate.
pub(crate) fn read_name_patches(
    reader: &mut dyn SectorSource,
    rules: &[NameRule],
) -> Result<Option<NamePlan>> {
    let fs = match read_filesystem_inner(reader) {
        Ok(fs) => fs,
        Err(Error::UdfNotFilesystem) => return Ok(None),
        Err(e) => return Err(e),
    };
    fs.name_plan(reader, rules).map(Some)
}

// Mounts to plan renames: no leaf sizes, no recorded backups.
pub(crate) fn read_filesystem_inner(reader: &mut dyn SectorSource) -> Result<UdfFs> {
    mount(reader, false, 0)
}

/// The usual sector of the Anchor Volume Descriptor Pointer (ECMA-167 3/8.4.2.1).
pub(crate) const ANCHOR_LBA: u32 = 256;

/// Whether `sector` starts with the anchor's descriptor tag (2).
pub(crate) fn has_anchor_tag(sector: &[u8]) -> bool {
    sector.starts_with(&[2, 0])
}

// The Anchor Volume Descriptor Pointer and its sector. ECMA-167 3/8.4.2.1 records it at two or
// more of 256, N-256 and N (N the last sector): the others are tried when 256 has none.
fn read_anchor(reader: &mut dyn SectorSource, capacity: u32) -> Result<(u32, [u8; SECTOR_BYTES])> {
    let mut avdp = [0u8; SECTOR_BYTES];
    let first = match read_sector(reader, ANCHOR_LBA, &mut avdp) {
        Ok(()) if has_anchor_tag(&avdp) => return Ok((ANCHOR_LBA, avdp)),
        // Read fine, no anchor: not a UDF disc unless a backup says otherwise.
        Ok(()) => Error::UdfNotFilesystem,
        Err(e) if crate::keys::evidence::fatal_read_of(reader, &e) => return Err(e),
        Err(e) => e,
    };
    let last = capacity.saturating_sub(1);
    for lba in [last.saturating_sub(256), last] {
        // A backup names its own sector; file data at the end of a non-UDF image does not.
        if lba <= ANCHOR_LBA {
            continue;
        }
        match read_sector(reader, lba, &mut avdp) {
            Ok(()) => {}
            Err(e) if crate::keys::evidence::fatal_read_of(reader, &e) => return Err(e),
            Err(_) => continue,
        }
        if has_anchor_tag(&avdp) && avdp[12..16] == lba.to_le_bytes() {
            tracing::warn!(target: "freemkv::udf", lba, code = first.code(), "anchor at sector 256 unusable; using a backup anchor");
            return Ok((lba, avdp));
        }
    }
    Err(first)
}

// Mounts the volume. A `scan` reads leaf file sizes and takes the recorded backups; a mount for
// renaming does neither. A backup anchor needs the source's size, so `capacity` 0 tries none.
fn mount(reader: &mut dyn SectorSource, scan: bool, capacity: u32) -> Result<UdfFs> {
    let mut fs = open_volume(reader, scan, capacity)?;
    fs.read_tree(reader, scan)?;
    Ok(fs)
}

/// [`read_filesystem_sized`] over a buffered reader, which then holds the metadata partition: it
/// is loaded before the tree is walked, so no sector of it is read twice.
pub(crate) fn read_filesystem_buffered<S: SectorSource + ?Sized>(
    reader: &mut BufferedSectorReader<'_, S>,
    capacity: u32,
) -> Result<UdfFs> {
    let capacity = match reader.capacity_sectors() {
        0 => capacity,
        stated => stated,
    };
    // A sector that hangs the drive is damage here as in the rest of a scan.
    let mut reads = crate::disc::ScanReads::buffered(reader);
    let fs = open_volume(&mut reads, true, capacity);
    let mut fs = reads.verdict(fs)?;
    reader.prefetch(fs.metadata_start(), fs.metadata_sectors())?;
    let mut reads = crate::disc::ScanReads::buffered(reader);
    let tree = fs.read_tree(&mut reads, true);
    reads.verdict(tree)?;
    Ok(fs)
}

impl UdfFs {
    // Reads the root directory and the tree below it. A `scan` reads leaf file sizes too.
    fn read_tree(&mut self, reader: &mut dyn SectorSource, scan: bool) -> Result<()> {
        // Pre-seed visited with the root ICB so that any FID pointing back to it is detected
        // as a cycle immediately.
        let root_lba = self.root.meta_lba;
        let key = ((self.meta.start() as u64) << 32) | root_lba as u64;
        let mut visited: HashSet<u64> = HashSet::from([key]);
        let mut incomplete = Vec::new();
        self.root = walk_directory(
            reader,
            &mut 0,
            &self.meta,
            root_lba,
            "",
            0,
            &mut 0usize,
            &mut visited,
            scan,
            &mut incomplete,
        )?;
        self.incomplete = incomplete;
        Ok(())
    }
}

// The mount up to the tree: the volume structures and the root directory's ICB.
fn open_volume(reader: &mut dyn SectorSource, scan: bool, capacity: u32) -> Result<UdfFs> {
    // Step 1: Anchor Volume Descriptor Pointer
    let (anchor, avdp) = read_anchor(reader, capacity)?;
    let mut mount_ranges = vec![(anchor, 1)];

    // Step 2: the Volume Descriptor Sequence (ECMA-167 3/10.2.1): the anchor's main extent, the
    // customary sector 32, then the anchor's reserve. A recorded extent counts only if its shape
    // is valid (>= 16 sectors, non-zero, non-wrapping).
    let extent = |at: usize| {
        let len = u32::from_le_bytes([avdp[at], avdp[at + 1], avdp[at + 2], avdp[at + 3]]);
        let lba = u32::from_le_bytes([avdp[at + 4], avdp[at + 5], avdp[at + 6], avdp[at + 7]]);
        match len.div_ceil(SECTOR_BYTES as u32) {
            n if n >= VDS_MIN_SECTORS && lba > 0 && lba.checked_add(n).is_some() => {
                Some((lba, n.min(VDS_MAX_SECTORS)))
            }
            _ => None,
        }
    };
    let recorded = extent(16);
    let reserve = extent(24).filter(|_| scan);
    let fallback = (VDS_FALLBACK_START, VDS_MAX_SECTORS);
    let mut candidates = Vec::with_capacity(3);
    candidates.extend(recorded);
    // Compare the whole extent, not just its start: an anchor can record the
    // customary LBA but declare a narrower window than the fallback's. Matching
    // on start alone would drop the WIDER sweep, missing anything past it.
    for next in [Some(fallback), reserve].into_iter().flatten() {
        if !candidates.contains(&next) {
            candidates.push(next);
        }
    }

    let mut partition_start: u32 = 0;
    let mut num_partition_maps: u32 = 0;
    let mut lvd_sector: Option<u32> = None;
    let mut fsd_block: Option<u32> = None;
    let mut lvd_partition: Option<u16> = None;
    let mut volume_id = String::new();
    let mut metadata_size_bytes: u32 = 0;
    // A read fault inside a sweep must not abort before the next candidate is
    // tried, but it must not vanish either: if no candidate yields a partition,
    // the fault is the honest answer rather than "not a UDF disc".
    let mut sweep_err = None;
    let mut mirror_err = None;

    for (vds_start, vds_sectors) in candidates {
        mount_ranges.push((vds_start, vds_sectors));
        // The newest sequence number taken of each descriptor (ECMA-167 3/8.4.3).
        let mut newest = [0u32; 2];
        // Each partition's newest descriptor: (number, sequence, start). UDF 2.50 allows two.
        let mut parts: Vec<(u16, u32, u32)> = Vec::new();
        for i in vds_start..vds_start.saturating_add(vds_sectors) {
            let mut desc = [0u8; SECTOR_BYTES];
            if let Err(e) = read_sector(reader, i, &mut desc) {
                sweep_err = Some(e);
                break;
            }

            let desc_tag = u16::from_le_bytes([desc[0], desc[1]]);
            let seq = u32::from_le_bytes([desc[16], desc[17], desc[18], desc[19]]);
            // Partition Descriptor: another partition's supersedes nothing.
            if desc_tag == 5 {
                let number = u16::from_le_bytes([desc[22], desc[23]]);
                let start = u32::from_le_bytes([desc[188], desc[189], desc[190], desc[191]]);
                parts.retain(|p| p.0 != number || p.1 > seq);
                if !parts.iter().any(|p| p.0 == number) {
                    parts.push((number, seq, start));
                }
                continue;
            }
            let kind = match desc_tag {
                1 => 0,
                6 => 1,
                // Terminating Descriptor — end of VDS
                8 => break,
                _ => continue,
            };
            if seq < newest[kind] {
                continue;
            }
            newest[kind] = seq;
            match desc_tag {
                // Primary Volume Descriptor — volume identifier at offset 24, 32-byte d-string
                1 => {
                    volume_id = parse_dstring(&desc[24..56]);
                }
                // Logical Volume Descriptor — contains FSD location and partition maps
                6 => {
                    num_partition_maps =
                        u32::from_le_bytes([desc[268], desc[269], desc[270], desc[271]]);
                    lvd_sector = Some(i);
                    // Logical Volume Contents Use: FSD long_ad (length @248, block @252).
                    fsd_block = Some(u32::from_le_bytes([
                        desc[252], desc[253], desc[254], desc[255],
                    ]))
                    .filter(|&b| b != 0);
                    lvd_partition = (desc[440] == 1 && desc[441] == 6)
                        .then(|| u16::from_le_bytes([desc[444], desc[445]]));
                }
                _ => {}
            }
        }
        // The partition the Logical Volume Descriptor's map names (ECMA-167 3/10.7.2), else the
        // last one.
        let named = parts.iter().find(|p| Some(p.0) == lvd_partition);
        // Without a Logical Volume Descriptor the first partition found is a last resort.
        if let Some(&(_, _, start)) = named.or(parts.last())
            && (partition_start == 0 || lvd_sector.is_some())
        {
            partition_start = start;
        }
        // A sequence that lost a descriptor leaves the next candidate to try; a fault is only
        // surfaced below where the disc would otherwise read as not UDF.
        if partition_start != 0 && lvd_sector.is_some() {
            let candidate = Some((vds_start, vds_sectors));
            if candidate == reserve && candidate != recorded {
                tracing::warn!(target: "freemkv::udf", lba = vds_start, "main volume descriptor sequence unusable; using the reserve");
            }
            break;
        }
    }

    if partition_start == 0 {
        // No Partition Descriptor in any candidate sequence. A sweep read fault
        // is transient/retryable; "read fine, bytes say no" is a real verdict
        // that `mux::resolve` caches for the whole disc — don't conflate the two.
        if let Some(e) = sweep_err {
            return Err(e);
        }
        return Err(Error::UdfNotFilesystem);
    }

    // Step 3: the LVD's partition maps. A BD-ROM's (UDF 2.50) Type 2 "*UDF Metadata Partition" map
    // names the block of the Metadata File's File Entry; block 0 of the partition is the fallback.
    let mut meta_extents: Vec<(u32, u32)> = Vec::new();
    let mut meta_file_entry: Option<u32> = None;
    let mut meta_mirror = None;
    let metadata_start = if num_partition_maps >= 2 {
        let lvd_sec = lvd_sector.ok_or_else(|| {
            sweep_err.take().unwrap_or(Error::DiscRead {
                sector: 0,
                status: None,
                sense: None,
            })
        })?;

        // Read LVD to check partition map type
        let mut lvd = [0u8; SECTOR_BYTES];
        read_sector(reader, lvd_sec, &mut lvd)?;

        // Parse partition maps starting at offset 440
        // Map 0 = Type 1 (physical), Map 1 = Type 2 (metadata)
        let pm1_len = lvd[441] as usize;

        if pm1_len > 0 && 440 + pm1_len < SECTOR_BYTES {
            let pm2_map = 440 + pm1_len;
            let pm2_type = lvd[pm2_map]; // Second map type

            if pm2_type == 2 {
                // UDF 2.50 2.2.10: trust offset 40 only for "*UDF Metadata Partition";
                // still try block 0 as fallback. Retain the relative mirror locator
                // even if adding the physical partition start would overflow.
                if metadata_partition_map(&lvd, pm2_map) {
                    meta_mirror = Some(MetadataMirror {
                        location: u32::from_le_bytes([
                            lvd[pm2_map + 44],
                            lvd[pm2_map + 45],
                            lvd[pm2_map + 46],
                            lvd[pm2_map + 47],
                        ]),
                        duplicated: lvd[pm2_map + 58] & 1 != 0,
                    });
                }
                let recorded = metadata_file_location(&lvd, pm2_map)
                    .and_then(|loc| partition_start.checked_add(loc));
                let mut meta_icb = [0u8; SECTOR_BYTES];
                // Track whether ANY candidate was readable: "read fine, not a File
                // Entry" is deterministic, "could not read either" is transient —
                // collapsing them risks `mux::resolve` caching a flaky read as `UdfNotFilesystem`.
                let mut last_err = None;
                let located = recorded.map(|l| (l, true));
                let mut fe = None;
                for (cand, by_map) in located.into_iter().chain([(partition_start, false)]) {
                    match read_sector(reader, cand, &mut meta_icb) {
                        // 261 only where the map points: a plain File Entry may sit at block 0.
                        Ok(()) => match u16::from_le_bytes([meta_icb[0], meta_icb[1]]) {
                            266 => fe = Some(cand),
                            261 if by_map => fe = Some(cand),
                            _ => {}
                        },
                        Err(e) => last_err = Some(e),
                    }
                    if fe.is_some() {
                        break;
                    }
                }
                // UDF 2.50 2.2.10: the Metadata Mirror File describes the same partition.
                let mirror = meta_mirror
                    .filter(|m| scan && !matches!(m.location, 0 | u32::MAX))
                    .and_then(|m| partition_start.checked_add(m.location));
                if fe.is_none()
                    && let Some(lba) = mirror
                {
                    let mut icb = [0u8; SECTOR_BYTES];
                    match read_sector(reader, lba, &mut icb) {
                        Ok(()) if matches!(u16::from_le_bytes([icb[0], icb[1]]), 261 | 266) => {
                            tracing::warn!(target: "freemkv::udf", lba, "Metadata File Entry unusable; using the metadata mirror");
                            meta_icb = icb;
                            fe = Some(lba);
                        }
                        Err(e) if crate::keys::evidence::fatal_read_of(reader, &e) => {
                            return Err(e);
                        }
                        Ok(()) => {}
                        Err(e) => mirror_err = Some(e),
                    }
                }
                // The RECORDED candidate can fault while block 0 reads fine as some other
                // descriptor: without this check the fault is laundered into a verdict.
                if fe.is_none()
                    && let Some(e) = last_err
                {
                    return Err(e);
                }

                if let Some(meta_file_lba) = fe {
                    let (extents, first_bytes) =
                        metadata_file_extents(&meta_icb, partition_start, meta_file_lba)?;
                    metadata_size_bytes = first_bytes;
                    let start = extents.first().map_or(partition_start, |e| e.0);
                    meta_extents = extents;
                    meta_file_entry = Some(meta_file_lba);
                    start
                } else if meta_icb.iter().all(|&b| b == 0)
                    && let Some(start) =
                        locate_metadata_by_fsd(reader, partition_start, fsd_block.unwrap_or(0))?
                {
                    // An all-zero File Entry was never recorded: an image staged by
                    // 1.8.0-1.8.4 left it out (#75). The partition is found by its FSD.
                    tracing::warn!(
                        target: "freemkv::udf",
                        metadata_start = start,
                        "Metadata File Entry is unrecorded; metadata partition located by its File Set Descriptor"
                    );
                    start
                } else {
                    // Fallback: no metadata partition, use physical partition directly
                    partition_start
                }
            } else {
                partition_start
            }
        } else {
            partition_start
        }
    } else {
        // Single partition map — no metadata partition (older UDF)
        partition_start
    };

    let meta = if meta_extents.is_empty() {
        MetaMap::contiguous(metadata_start)
    } else {
        MetaMap(meta_extents)
    };

    // Step 4: File Set Descriptor at the block the LVD records (ECMA-167 3/10.6.13),
    // falling back to metadata block 0 (the customary location).
    let mut fsd = [0u8; SECTOR_BYTES];
    let mut fsd_found = false;
    let mut fsd_err = None;
    for cand in fsd_block.into_iter().chain(std::iter::once(0)) {
        match meta
            .to_abs(cand)
            .and_then(|abs| read_sector(reader, abs, &mut fsd).map(|()| abs))
        {
            Ok(abs) if u16::from_le_bytes([fsd[0], fsd[1]]) == 256 => {
                mount_ranges.push((abs, 1));
                fsd_found = true;
                break;
            }
            Ok(_) => {}
            Err(e) => fsd_err = Some(e),
        }
    }
    if !fsd_found {
        // A read fault is transient; "read fine, no FSD" is structurally not UDF.
        let fault = fsd_err.or(mirror_err).or(sweep_err);
        return Err(fault.unwrap_or(Error::UdfNotFilesystem));
    }

    // Root Directory ICB: long_ad at FSD offset 400
    // long_ad = extent_length(4) + extent_location: lba(4) + part_ref(2) + impl_use(6)
    let root_lba = u32::from_le_bytes([fsd[404], fsd[405], fsd[406], fsd[407]]);

    let root = DirEntry {
        name: String::new(),
        is_dir: true,
        meta_lba: root_lba,
        size: 0,
        entries: Vec::new(),
    };
    let metadata_sectors = (metadata_size_bytes as u64).div_ceil(SECTOR_BYTES_U64) as u32;

    Ok(UdfFs {
        root,
        volume_id,
        partition_start,
        meta,
        metadata_sectors,
        meta_file_lba: meta_file_entry,
        meta_mirror,
        mount_ranges,
        incomplete: Vec::new(),
    })
}

// How far past the partition start a staged image's File Set Descriptor is searched for.
const FSD_SEARCH_SECTORS: u32 = 4096;

// The metadata partition's start, from a File Set Descriptor (tag 256) whose tag location
// (ECMA-167 3/7.2.8: the descriptor's own logical block) is `fsd_block`; contiguous from
// there. Only sectors at or after the partition start are searched. `None` if not found.
fn locate_metadata_by_fsd(
    reader: &mut dyn SectorSource,
    partition_start: u32,
    fsd_block: u32,
) -> Result<Option<u32>> {
    const BATCH: u32 = 64;
    let mut buf = vec![0u8; BATCH as usize * SECTOR_BYTES];
    let end = partition_start.saturating_add(FSD_SEARCH_SECTORS);
    let mut lba = partition_start.saturating_add(fsd_block);
    while lba < end {
        let n = BATCH.min(end - lba);
        let bytes = n as usize * SECTOR_BYTES;
        if reader.read_sectors(lba, n as u16, &mut buf[..bytes], false)? < bytes {
            return Ok(None);
        }
        for (i, s) in buf[..bytes]
            .as_chunks::<SECTOR_BYTES>()
            .0
            .iter()
            .enumerate()
        {
            let tag = u16::from_le_bytes([s[0], s[1]]);
            let location = u32::from_le_bytes([s[12], s[13], s[14], s[15]]);
            if tag == 256 && location == fsd_block {
                return Ok((lba + i as u32).checked_sub(fsd_block));
            }
        }
        lba += n;
    }
    Ok(None)
}

// The Metadata File's recorded extents `(abs_start, sectors)` from its File Entry, plus the
// first extent's byte length. Only recorded (type 0) ADs can hold metadata blocks.
fn metadata_file_extents(
    fe: &[u8; SECTOR_BYTES],
    partition_start: u32,
    fe_lba: u32,
) -> Result<(Vec<(u32, u32)>, u32)> {
    decode_metadata_file_extents(fe, partition_start, fe_lba, false)
}

// The read path keeps its historical permissive prefix; write targets require declared
// AD bounds and full recorded sectors within the file's information length.
fn decode_metadata_file_extents(
    fe: &[u8; SECTOR_BYTES],
    partition_start: u32,
    fe_lba: u32,
    bounded: bool,
) -> Result<(Vec<(u32, u32)>, u32)> {
    let bad = Error::DiscRead {
        sector: fe_lba as u64,
        status: None,
        sense: None,
    };
    let ea_at = if bounded {
        match u16::from_le_bytes([fe[0], fe[1]]) {
            261 => 168,
            266 => 208,
            _ => return Err(bad),
        }
    } else if u16::from_le_bytes([fe[0], fe[1]]) == 261 {
        168
    } else {
        208
    };
    let l_ea =
        u32::from_le_bytes([fe[ea_at], fe[ea_at + 1], fe[ea_at + 2], fe[ea_at + 3]]) as usize;
    let l_ad =
        u32::from_le_bytes([fe[ea_at + 4], fe[ea_at + 5], fe[ea_at + 6], fe[ea_at + 7]]) as usize;
    let ad_type = fe[34] & 0x07;
    let ad_size = match ad_type {
        0 => 8,
        1 => 16,
        2 if !bounded => 20,
        3 => return Err(bad),
        _ if !bounded => 8,
        _ => return Err(bad),
    };
    let Some(ad_off) = (ea_at + 8usize).checked_add(l_ea) else {
        return Err(bad);
    };
    if ad_off.checked_add(ad_size).is_none_or(|end| end > fe.len()) {
        return Err(bad);
    }
    let n = if bounded {
        if l_ad == 0
            || !l_ad.is_multiple_of(ad_size)
            || ad_off.checked_add(l_ad).is_none_or(|end| end > fe.len())
        {
            return Err(bad);
        }
        l_ad / ad_size
    } else {
        // At least the first AD, as before L_AD was honoured.
        (l_ad / ad_size).clamp(1, (fe.len() - ad_off) / ad_size)
    };
    let mut remaining = u64::from_le_bytes([
        fe[56], fe[57], fe[58], fe[59], fe[60], fe[61], fe[62], fe[63],
    ]) / SECTOR_BYTES as u64;
    let mut extents = Vec::new();
    let mut first_bytes = 0;
    for i in 0..n {
        let o = ad_off + i * ad_size;
        let raw = u32::from_le_bytes([fe[o], fe[o + 1], fe[o + 2], fe[o + 3]]);
        let len = raw & 0x3FFF_FFFF;
        // Metadata lives only in recorded (type 0) ADs: a bad first AD is fatal,
        // a later one ends the map.
        if raw >> 30 != 0 {
            if i == 0 {
                return Err(bad);
            }
            break;
        }
        if len == 0 && i > 0 {
            break;
        }
        let lba_off = if ad_size == 20 { o + 12 } else { o + 4 };
        let pos = u32::from_le_bytes([
            fe[lba_off],
            fe[lba_off + 1],
            fe[lba_off + 2],
            fe[lba_off + 3],
        ]);
        let abs = partition_start.checked_add(pos).ok_or(Error::DiscRead {
            sector: partition_start as u64,
            status: None,
            sense: None,
        })?;
        if i == 0 {
            first_bytes = len;
        }
        if bounded {
            // Long ADs here address the physical partition (map zero).
            if ad_type == 1 && fe[o + 8..o + 10] != [0, 0] {
                break;
            }
            let sectors = (u64::from(len / SECTOR_BYTES as u32).min(remaining)) as u32;
            if sectors == 0 {
                break;
            }
            extents.push((abs, sectors));
            remaining -= u64::from(sectors);
            if !len.is_multiple_of(SECTOR_BYTES as u32) || remaining == 0 {
                break;
            }
        } else {
            extents.push((abs, len.div_ceil(SECTOR_BYTES as u32)));
        }
    }
    Ok((extents, first_bytes))
}

// UDF 2.50 2.2.10 Metadata File Location: partition-relative block of the Metadata File's File
// Entry, at offset 40 of the Type 2 map at `map`. None if the map doesn't fit, or isn't "*UDF
// Metadata Partition".
fn metadata_file_location(lvd: &[u8; SECTOR_BYTES], map: usize) -> Option<u32> {
    // ECMA-167 3/10.7.3 fixes the Type 2 map at 64 bytes.
    if map.checked_add(64)? > lvd.len() {
        return None;
    }
    // EntityID (ECMA-167 1/7.4): a flags byte then 23 identifier characters.
    if &lvd[map + 5..map + 28] != b"*UDF Metadata Partition" {
        return None;
    }
    Some(u32::from_le_bytes([
        lvd[map + 40],
        lvd[map + 41],
        lvd[map + 42],
        lvd[map + 43],
    ]))
}

fn metadata_partition_map(lvd: &[u8; SECTOR_BYTES], map: usize) -> bool {
    metadata_file_location(lvd, map).is_some() && lvd[map] == 2 && lvd[map + 1] == 64
}

/// Maximum directory nesting depth followed when building the tree.
/// Bounds recursion on a corrupt/looping disc; real BD-ROM and DVD trees
/// are far shallower (BDMV/BACKUP/BDJO is the deepest standard path at 3).
pub(crate) const MAX_DIR_DEPTH: u32 = 8;

// Global cap on directory entries (FIDs) visited across the tree walk. Real
// discs have at most a few thousand; 100_000 makes a deep/cyclic attack tree
// terminate in microseconds instead of an astronomical number of visits.
pub(crate) const MAX_TOTAL_DIR_ENTRIES: usize = 100_000;

// Tree-wide cap on directory sectors read, FID data and allocation-descriptor blocks alike
// (32 MiB); `sectors_read` below only bounds one directory, and distinct subdirectory ICBs
// can each declare a full-size extent.
pub(crate) const MAX_TOTAL_DIR_SECTORS: u32 = 16_384;

// Blocks of allocation descriptors followed for one file or folder.
const MAX_AD_BLOCKS: usize = 256;

// Charges `n` sectors to a walk's cap on directory and descriptor sectors.
fn charge_dir_sectors(dir_sectors: &mut u32, n: u32, meta: &MetaMap) -> Result<()> {
    *dir_sectors = dir_sectors.saturating_add(n);
    if *dir_sectors > MAX_TOTAL_DIR_SECTORS {
        return Err(Error::DiscRead {
            sector: meta.start() as u64,
            status: None,
            sense: None,
        });
    }
    Ok(())
}

// What one damaged File Entry or folder costs the walk: about 60 end it, as a dying drive's would,
// or 8 the drive gave no answer for, each of which may be a 60 s timeout. A folder whose File
// Entry read but is none costs nothing.
fn damage_cost(e: &Error) -> u32 {
    match e {
        Error::DiscRead {
            status: None,
            sense: None,
            ..
        } => 2048,
        _ => 256,
    }
}

// Whether `e` is damage to one sector, which costs one entry of a folder. A Stop, a dead bus, a
// gone source, a failed call on an image file and a drive that is not ready are not.
fn is_damage(e: &Error) -> bool {
    matches!(e, Error::DiscRead { .. })
        && !e.is_scsi_transport_failure()
        && !e
            .scsi_sense()
            .is_some_and(|s| s.is_not_ready() || s.is_unit_attention())
}

// Whether the list lost a sector: a rescue leaves it blank. Entries pack without gaps, so a blank
// sector is padding only past the last entry (`end`), in a length rounded up to whole sectors.
fn list_lost_a_sector(fids: &[u8], end: usize, at_zero: bool, proven: Option<usize>) -> bool {
    let blank = |b: &[u8]| b.iter().all(|&b| b == 0);
    if at_zero && fids.get(end..).is_some_and(|rest| !blank(rest)) {
        return true;
    }
    let reached = match fids.len().is_multiple_of(SECTOR_BYTES) {
        true => end.div_ceil(SECTOR_BYTES).max(1),
        false => usize::MAX,
    };
    // Zeros the last entry's CRC covers are its own bytes; a chunk reaching past it is not.
    let own = |i: usize, c: &[u8]| {
        let from = i * SECTOR_BYTES;
        proven.is_some_and(|at| from >= at && from + c.len() <= end)
    };
    (fids.chunks(SECTOR_BYTES).take(reached).enumerate()).any(|(i, c)| blank(c) && !own(i, c))
}

#[cfg(test)]
#[allow(clippy::too_many_arguments)]
fn read_directory(
    reader: &mut dyn SectorSource,
    dir_sectors: &mut u32,
    meta: &MetaMap,
    meta_lba: u32,
    name: &str,
    depth: u32,
    budget: &mut usize,
    visited: &mut HashSet<u64>,
    read_leaf_sizes: bool,
) -> Result<DirEntry> {
    walk_directory(
        reader,
        dir_sectors,
        meta,
        meta_lba,
        name,
        depth,
        budget,
        visited,
        read_leaf_sizes,
        &mut Vec::new(),
    )
}

// The File Entry's information length (ECMA-167 4/14.9, 4/14.17).
fn info_length(icb: &[u8; SECTOR_BYTES]) -> u64 {
    u64::from_le_bytes([
        icb[56], icb[57], icb[58], icb[59], icb[60], icb[61], icb[62], icb[63],
    ])
}

// Bytes of a directory's `have` that are its list: what lies past the information length is
// padding. 0 states none.
fn fid_list_len(icb: &[u8; SECTOR_BYTES], have: usize) -> usize {
    match usize::try_from(info_length(icb)).unwrap_or(usize::MAX) {
        0 => have,
        n => n.min(have),
    }
}

// Recursive UDF directory-tree walk (up to MAX_DIR_DEPTH); `budget` caps FIDs visited
// tree-wide, `dir_sectors` caps sectors read tree-wide, `visited` detects ICB-LBA cycles,
// `incomplete` gets the File Entry block of each folder whose files are left out.
#[allow(clippy::too_many_arguments)]
fn walk_directory(
    reader: &mut dyn SectorSource,
    dir_sectors: &mut u32,
    meta: &MetaMap,
    meta_lba: u32,
    name: &str,
    depth: u32,
    budget: &mut usize,
    visited: &mut HashSet<u64>,
    read_leaf_sizes: bool,
    incomplete: &mut Vec<u32>,
) -> Result<DirEntry> {
    // Read ICB for this directory
    let icb_abs = meta.to_abs(meta_lba)?;
    let mut icb = [0u8; SECTOR_BYTES];
    read_sector(reader, icb_abs, &mut icb)?;

    // What was read is no folder's File Entry. Below the root that costs the folder alone (logged
    // as a broken chain), and not what a drive that gives no answer costs (`damage_cost`).
    let broken = || match depth {
        0 => Error::DiscRead {
            sector: icb_abs as u64,
            status: None,
            sense: None,
        },
        _ => Error::UdfAdChainTooLong,
    };

    let tag = u16::from_le_bytes([icb[0], icb[1]]);

    // ECMA-167 4/14.6.8 ICB Tag flags: Uint16 at offset 34, low 3 bits pick
    // 0=short_ad, 1=long_ad, 2=extended_ad, 3=EMBEDDED (data in the entry
    // itself). Disc-controlled; same flags also drive `read_icb_extents`/`read_inline_data`.
    let ad_type = u16::from_le_bytes([icb[34], icb[35]]) & 0x07;

    // Where the allocation-descriptor field of this entry begins, and its
    // declared length. ECMA-167 4/14.17 (266): L_EA at 208, L_AD at 212, field
    // at 216 + L_EA. 4/14.9 (261): L_EA at 168, L_AD at 172, field at 176 + L_EA.
    let (ad_off, l_ad) = match tag {
        266 => {
            let l_ea = u32::from_le_bytes([icb[208], icb[209], icb[210], icb[211]]) as usize;
            let l_ad = u32::from_le_bytes([icb[212], icb[213], icb[214], icb[215]]) as usize;
            (216usize.saturating_add(l_ea), l_ad)
        }
        261 => {
            let l_ea = u32::from_le_bytes([icb[168], icb[169], icb[170], icb[171]]) as usize;
            let l_ad = u32::from_le_bytes([icb[172], icb[173], icb[174], icb[175]]) as usize;
            (176usize.saturating_add(l_ea), l_ad)
        }
        // Only tag 261/266 can be a dir's ICB; any other tag must fail: the caller lists the
        // folder empty and marks it incomplete. `read_icb_extents` is equally strict for files.
        _ => {
            return Err(broken());
        }
    };

    // EMBEDDED (AD type 3): FIDs are the descriptor field itself, not an extent.
    // Decoding it as a length/LBA pair would enumerate an unrelated sector,
    // silently yielding an EMPTY directory instead of an error.
    let dir_data = if ad_type == 3 {
        if ad_off.checked_add(l_ad).is_none_or(|end| end > icb.len()) {
            return Err(broken());
        }
        icb[ad_off..ad_off + l_ad].to_vec()
    } else {
        // Out-of-line: the FID list may span several ADs (only type 0 holds FIDs). Gather
        // every recorded extent into one buffer, following type-3 continuations.
        let ad_size: usize = match ad_type {
            0 => 8,  // short_ad
            1 => 16, // long_ad
            2 => 20, // extended_ad
            // Reserved (4/14.6.8); fall back to the short_ad stride rather than
            // fail the whole title, matching `read_icb_extents`.
            _ => 8,
        };
        // The ICB's own allocation-descriptor field must fit inside its 2048-byte
        // sector: a disc-controlled L_EA large enough to push the first
        // descriptor past the sector end is corruption, not an out-of-bounds read.
        if l_ad > 0 && ad_off.saturating_add(ad_size) > icb.len() {
            return Err(broken());
        }
        let mut dir_data: Vec<u8> = Vec::new();
        let mut sectors_read: u32 = 0;
        let mut seen_aeds: Vec<u32> = Vec::new();
        let mut chain_ended = false;
        let mut block = icb;
        let mut ad_start = ad_off;
        let mut ad_bytes = l_ad;
        'chain: for _ in 0..MAX_AD_BLOCKS {
            let avail = block.len().saturating_sub(ad_start);
            let num = ad_bytes.min(avail) / ad_size;
            let mut next_block: Option<u32> = None;

            for i in 0..num {
                let off = ad_start + i * ad_size;
                if off + ad_size > block.len() {
                    break;
                }
                let raw_len = u32::from_le_bytes([
                    block[off],
                    block[off + 1],
                    block[off + 2],
                    block[off + 3],
                ]);
                let extent_type = raw_len >> 30;
                let data_len = raw_len & 0x3FFF_FFFF;
                // Extended ADs place the extent LBA after three length fields.
                let lba_off = if ad_size == 20 { off + 12 } else { off + 4 };
                let data_lba = u32::from_le_bytes([
                    block[lba_off],
                    block[lba_off + 1],
                    block[lba_off + 2],
                    block[lba_off + 3],
                ]);

                if extent_type == 3 {
                    // Continuation (ECMA-167 4/14.14.1.1 type 3): the REST of the ADs live
                    // in the block at data_lba, NOT FID data — reading its (length,LBA) as an
                    // extent (the old first-AD-only bug) enumerates an unrelated sector. Follow the pointer instead (bounded by MAX_AD_BLOCKS).
                    if data_len > 0 {
                        next_block = Some(data_lba);
                    }
                    break;
                }
                // A zero-length descriptor terminates the AD list.
                if data_len == 0 {
                    chain_ended = true;
                    break 'chain;
                }
                // Types 1/2 are unrecorded (4/14.14.1.1): no FID data at data_lba.
                if extent_type != 0 {
                    continue;
                }
                // Bound total sectors READ (not bytes kept): each tiny extent still
                // costs a whole sector, and `data_len` is a disc-controlled 30-bit value.
                let sector_count = data_len.div_ceil(SECTOR_BYTES as u32);
                let add = sector_count as usize * SECTOR_BYTES;
                sectors_read = sectors_read.saturating_add(sector_count);
                if sectors_read > MAX_DIR_BYTES / SECTOR_BYTES as u32 {
                    return Err(Error::DiscRead {
                        sector: meta.start() as u64,
                        status: None,
                        sense: None,
                    });
                }
                charge_dir_sectors(dir_sectors, sector_count, meta)?;
                let base = dir_data.len();
                dir_data.resize(base + add, 0);
                for s in 0..sector_count {
                    let rel = data_lba.checked_add(s).ok_or(Error::DiscRead {
                        sector: meta.start() as u64,
                        status: None,
                        sense: None,
                    })?;
                    let abs = meta.to_abs(rel)?;
                    let o = base + s as usize * SECTOR_BYTES;
                    read_sector(reader, abs, &mut dir_data[o..o + SECTOR_BYTES])?;
                }
                // Drop the sector padding so the next extent's FIDs follow directly.
                dir_data.truncate(base + data_len as usize);
            }

            match next_block {
                Some(cont_lba) => {
                    charge_dir_sectors(dir_sectors, 1, meta)?;
                    let abs = meta.to_abs(cont_lba)?;
                    (ad_start, ad_bytes) = read_aed(reader, abs, &mut block, &mut seen_aeds)?;
                }
                None => {
                    // The list ran to the end of its block without a terminator.
                    if ad_bytes > avail {
                        tracing::warn!(target: "freemkv::udf", icb_abs, "directory's extent list overruns its sector; its files may be missing");
                        incomplete.push(meta_lba);
                    }
                    chain_ended = true;
                    break;
                }
            }
        }
        if !chain_ended {
            return Err(Error::UdfAdChainTooLong);
        }
        dir_data
    };

    // Parse File Identifier Descriptors. `dir_data` holds exactly the declared
    // FID bytes (padding truncated above), so its length bounds the walk.
    let dir_end = dir_data.len();
    let info = info_length(&icb);
    let declared = fid_list_len(&icb, dir_end);
    if info > dir_end as u64 {
        tracing::warn!(target: "freemkv::udf", icb_abs, info, held = dir_end, "directory's extents hold less than its information length; its files may be missing");
        incomplete.push(meta_lba);
    }
    let mut entries = Vec::new();
    let mut pos = 0;
    let mut at_zero = false;
    let mut last: Option<(usize, usize)> = None;
    // Entries the list names that cannot be listed.
    let (mut nameless, mut repeated) = (0usize, 0usize);

    // The list ends at its information length. `<=`: a header ending exactly at `dir_end` is fully
    // present. A name spilling past `dir_end` is corruption and is handled below.
    while pos < declared && pos + 38 <= dir_end {
        let fid_tag = u16::from_le_bytes([dir_data[pos], dir_data[pos + 1]]);
        // Zero is trailing padding; anything else inside the declared length is corruption.
        if fid_tag == 0 {
            at_zero = true;
            break;
        }
        if fid_tag != 257 {
            tracing::warn!(target: "freemkv::udf", fid_tag, icb_abs, "corrupt directory: bad FID tag");
            incomplete.push(meta_lba);
            // A subdirectory lists empty; the root keeps what parsed before the damage.
            if depth > 0 {
                entries.clear();
            }
            break;
        }

        let file_chars = dir_data[pos + 18];
        let l_fi = dir_data[pos + 19] as usize;

        // FID ICB is a long_ad at offset 20: extent_length[20:24],
        // extent_location/LBA[24:28], partition_ref[28:30], implementation_use[30:36].
        let icb_lba = u32::from_le_bytes([
            dir_data[pos + 24],
            dir_data[pos + 25],
            dir_data[pos + 26],
            dir_data[pos + 27],
        ]);
        let l_iu = u16::from_le_bytes([dir_data[pos + 36], dir_data[pos + 37]]) as usize;

        let is_dir = (file_chars & 0x02) != 0;
        let is_parent = (file_chars & 0x08) != 0;
        // ECMA-167 4/14.4.4 bit 2 = Deleted; its ICB may be a zero-length extent
        // (4/14.4.3) not pointing at a File Entry. Following it would fail whole
        // enumeration on a deleted dir, or fabricate a zero-byte entry for a file.
        let is_deleted = (file_chars & 0x04) != 0;

        if !is_parent && !is_deleted && l_fi > 0 {
            let name_start = pos + 38 + l_iu;
            let name_end = name_start + l_fi;
            if name_end > dir_end {
                tracing::warn!(target: "freemkv::udf", icb_abs, "corrupt directory: name overruns FID data");
                incomplete.push(meta_lba);
                if depth > 0 {
                    entries.clear();
                }
                break;
            }
            let entry_name = parse_udf_name(&dir_data[name_start..name_end]);

            if !entry_name.is_empty() {
                // Global entry budget: abort if a crafted disc tries to
                // enumerate an astronomically large tree.
                *budget = budget.saturating_add(1);
                if *budget > MAX_TOTAL_DIR_ENTRIES {
                    return Err(Error::DiscRead {
                        sector: meta.start() as u64,
                        status: None,
                        sense: None,
                    });
                }

                // Leaf FEs are read only for sizes, which only `read_name_patches` omits. A damaged
                // File Entry costs this entry only: a file of unknown size, or an empty folder.
                let mut unread = false;
                let file_size = if read_leaf_sizes || is_dir {
                    match read_file_size(reader, meta, icb_lba) {
                        Ok(size) => size,
                        Err(e)
                            if is_damage(&e)
                                && charge_dir_sectors(dir_sectors, damage_cost(&e), meta)
                                    .is_ok() =>
                        {
                            tracing::warn!(target: "freemkv::udf", name = ?entry_name, icb_lba, code = e.code(), "File Entry unreadable; size unknown, listed as 0");
                            unread = true;
                            0
                        }
                        Err(e) => return Err(e),
                    }
                } else {
                    0
                };

                if is_dir && depth < MAX_DIR_DEPTH && !unread {
                    // Cycle guard: skip any ICB LBA we have already opened as
                    // a directory (self-referential or cross-linked dirs).
                    let icb_key = ((meta.start() as u64) << 32) | icb_lba as u64;
                    if visited.contains(&icb_key) {
                        repeated += 1;
                        // Emit as a leaf so the name is preserved but don't
                        // recurse into the cycle.
                        entries.push(DirEntry {
                            name: entry_name,
                            is_dir: true,
                            meta_lba: icb_lba,
                            size: file_size,
                            entries: Vec::new(),
                        });
                    } else {
                        visited.insert(icb_key);
                        // Recurse into subdirectory. The depth cap guards against pathological
                        // nesting on a corrupt disc while covering real BD-ROM nesting
                        // (e.g. BDMV/BACKUP/BDJO/*.bdjo is 3 levels deep).
                        let subdir = match walk_directory(
                            reader,
                            dir_sectors,
                            meta,
                            icb_lba,
                            &entry_name,
                            depth + 1,
                            budget,
                            visited,
                            read_leaf_sizes,
                            incomplete,
                        ) {
                            // Lose only this folder, as Linux/libudfread do. The tree-wide caps
                            // still end the walk.
                            Err(e)
                                if matches!(e, Error::UdfAdChainTooLong)
                                    || (is_damage(&e)
                                        && *budget <= MAX_TOTAL_DIR_ENTRIES
                                        && *dir_sectors <= MAX_TOTAL_DIR_SECTORS
                                        && charge_dir_sectors(
                                            dir_sectors,
                                            damage_cost(&e),
                                            meta,
                                        )
                                        .is_ok()) =>
                            {
                                tracing::warn!(target: "freemkv::udf", code = e.code(), icb_lba, "subdirectory listed empty");
                                incomplete.push(icb_lba);
                                DirEntry {
                                    name: entry_name,
                                    is_dir: true,
                                    meta_lba: icb_lba,
                                    size: file_size,
                                    entries: Vec::new(),
                                }
                            }
                            other => other?,
                        };
                        entries.push(subdir);
                    }
                } else {
                    if is_dir {
                        if !unread {
                            tracing::warn!(target: "freemkv::udf", icb_lba, "folder nested too deep: its files are not listed");
                        }
                        incomplete.push(icb_lba);
                    }
                    entries.push(DirEntry {
                        name: entry_name,
                        is_dir,
                        meta_lba: icb_lba,
                        size: file_size,
                        entries: Vec::new(),
                    });
                }
            } else {
                nameless += 1;
            }
        }

        // Advance to next FID (4-byte aligned)
        last = Some((pos, 38 + l_iu + l_fi));
        let fid_len = (38 + l_iu + l_fi + 3) & !3;
        pos += fid_len;
    }

    // Where the last entry starts, when its CRC proves all of it was read.
    let proven = last.and_then(|(at, len)| {
        let entry = dir_data.get(at..at + len)?;
        let crc_len = usize::from(u16::from_le_bytes([entry[10], entry[11]]));
        (crc_len > 0 && 16 + crc_len >= len && rename::tag_intact(&dir_data[at..], crc_len))
            .then_some(at)
    });

    // An entry whose header the end of the list cuts off. Zeros, and bytes past the information
    // length, are padding.
    let cut = pos < declared
        && pos + 38 > dir_end
        && dir_data[pos..declared].starts_with(&257u16.to_le_bytes());
    if cut || nameless > 0 || repeated > 0 {
        tracing::warn!(target: "freemkv::udf", icb_abs, cut, nameless, repeated, "directory names files that cannot be listed; they are missing from every copy");
        incomplete.push(meta_lba);
    }

    if list_lost_a_sector(&dir_data[..declared], pos, at_zero, proven) {
        tracing::warn!(target: "freemkv::udf", icb_abs, pos, "directory list breaks off in a blank sector; files after it are missing from every copy");
        incomplete.push(meta_lba);
    }

    Ok(DirEntry {
        name: name.to_string(),
        is_dir: true,
        meta_lba,
        size: declared as u64,
        entries,
    })
}

/// Read file size (info_length) from a File Entry (261) or Extended File Entry (266) ICB.
fn read_file_size(reader: &mut dyn SectorSource, meta: &MetaMap, meta_lba: u32) -> Result<u64> {
    let abs = meta.to_abs(meta_lba)?;
    let mut icb = [0u8; SECTOR_BYTES];
    read_sector(reader, abs, &mut icb)?;

    let tag = u16::from_le_bytes([icb[0], icb[1]]);
    match tag {
        261 | 266 => Ok(info_length(&icb)),
        // The entry stays listed; its real size is unknown, and every read of it fails.
        _ => {
            tracing::warn!(target: "freemkv::udf", tag, sector = abs, "File Entry unreadable (bad tag); size unknown, listed as 0");
            Ok(0)
        }
    }
}

// Decode an OSTA CS0 string: first byte is a compression ID (8 = one byte per code point,
// i.e. Latin-1; 16 = UTF-16BE, surrogate pairs combined). Control characters (NUL included)
// are dropped.
fn decode_cs0(data: &[u8]) -> String {
    let Some((&comp, rest)) = data.split_first() else {
        return String::new();
    };
    let s: String = match comp {
        16 => char::decode_utf16(
            rest.as_chunks::<2>()
                .0
                .iter()
                .map(|&c| u16::from_be_bytes(c)),
        )
        .filter_map(|c| c.ok())
        .collect(),
        8 => rest.iter().map(|&b| b as char).collect(),
        _ => String::from_utf8_lossy(rest).into_owned(),
    };
    // Names reach error text and logs: no control characters. A '/' is kept so the
    // structure-file filter still rejects the name.
    s.chars()
        .filter(|c| !c.is_control())
        .collect::<String>()
        .trim()
        .to_string()
}

// Parse a UDF filename (an OSTA CS0 string).
pub(crate) fn parse_udf_name(data: &[u8]) -> String {
    decode_cs0(data)
}

// Keeps a walk's range list bounded: past MAX_WALK_RANGES, sort+merge in place, and fail (the
// list is disc-controlled) if it is still more than half the cap.
fn compact_ranges(ranges: &mut Vec<(u32, u32)>, meta_start: u32) -> Result<()> {
    if ranges.len() <= MAX_WALK_RANGES {
        return Ok(());
    }
    ranges.sort_by_key(|r| r.0);
    *ranges = merge_ranges(ranges);
    if ranges.len() > MAX_WALK_RANGES / 2 {
        return Err(Error::DiscRead {
            sector: meta_start as u64,
            status: None,
            sense: None,
        });
    }
    Ok(())
}

/// Merge overlapping or adjacent (start, count) ranges. Caller sorts by start
/// first; zero-length ranges are kept (unlike `whole_disc::merge_ranges`, which sorts and
/// drops them). Shared range utility — also used to build the disc's encrypted-content
/// extent map (see `Disc::encrypted_content_ranges`).
pub(crate) fn merge_ranges(ranges: &[(u32, u32)]) -> Vec<(u32, u32)> {
    let mut result: Vec<(u32, u32)> = Vec::new();
    for &(start, count) in ranges {
        let Some(last) = result.last_mut() else {
            result.push((start, count));
            continue;
        };
        // Saturating arithmetic: ranges derive from disc-controlled ICB
        // LBAs/lengths, so a corrupt disc could otherwise overflow u32
        // (panic in debug, wrap in release).
        let last_end = last.0.saturating_add(last.1);
        // Half-open ranges touch exactly when `start == last_end`; accepting
        // `last_end + 1` too merged across a genuine one-sector hole, falsely
        // reporting coverage `Disc::encrypted_content_ranges` treats as real content.
        if start <= last_end {
            // Overlapping or adjacent — extend
            let new_end = start.saturating_add(count).max(last_end);
            last.1 = new_end - last.0;
        } else {
            result.push((start, count));
        }
    }
    result
}

/// Parse a UDF d-string (fixed-length field with length byte at the end).
/// Used for Volume Identifier and other UDF descriptor strings.
/// The first byte of content is a compression ID: 8 = Latin-1, 16 = UTF-16BE.
pub(crate) fn parse_dstring(data: &[u8]) -> String {
    let Some(&len) = data.last() else {
        return String::new();
    };
    let len = len as usize;
    if len == 0 || len > data.len() {
        return String::new();
    }
    decode_cs0(&data[..len])
}

// Reads that failed twice at the bus, after which none is repeated: with many hanging sectors
// every repeat costs a whole timeout.
pub(crate) const MAX_FAILED_REPEATS: u8 = 2;

// Buffered sector reader — coalesces single-sector reads into `batch`-sized SCSI commands,
// since per-command latency dominates on USB drives.
pub(crate) struct BufferedSectorReader<'a, S: SectorSource + ?Sized = dyn SectorSource> {
    inner: &'a mut S,
    cache_start: u32,
    cache: Vec<u8>,
    cache_sectors: u32,
    batch: u16,
    /// Pre-fetched sector runs from bulk reads (AACS, MPLS, CLPI, etc.): one contiguous
    /// buffer per run, sorted by start LBA and disjoint, so a lookup is a binary search
    /// and the cache costs no per-sector allocation.
    prefetched: Vec<PrefetchRun>,
    /// The last batch that failed, as (start, sectors): inside it sectors are read one by one.
    failed: Option<(u32, u32)>,
    // Repeats of a single sector that failed at the bus again, in this step.
    pub(crate) failed_repeats: u8,
}

// 2048 bytes/sector → 128 Ki sectors ≈ 256 MiB of permanent prefetch cache.
const MAX_PREFETCH_SECTORS: u64 = 128 * 1024;

// What one prefetch (`prefetch` or `prefetch_ranges`) has cached, counted against
// MAX_PREFETCH_SECTORS, and read so far.
struct PrefetchLoad {
    cached: u64,
    done: u64,
    total: u64,
    hb: crate::progress::Heartbeat,
    // Commands in a row that failed at the bus.
    bus_faults: u8,
    // Runs held before this load: sorted and disjoint.
    known: usize,
}

// A hanging range in a joined command fails with it and then alone, so two there already make
// three; alone in its command it fails once. Three in a row: the drive stopped answering.
const MAX_BUS_FAULTS: u8 = 3;

// How one prefetched run ended.
enum PrefetchEnd {
    Done,
    // The cache is full.
    Full,
    Halted,
    // The source no longer answers: the next read reports it.
    Dead,
    // The command over these sectors `[from, to)` failed.
    Failed(u32, u32),
}

// The end of `count` sectors at `start`, clamped to u32 LBA space: both are unconstrained disc
// Uint32s, and a wrapped end would seed the permanent cache at low LBAs.
fn clamped_end(start: u32, count: u32) -> u32 {
    start.saturating_add(count)
}

/// One prefetched run: `data` holds whole sectors starting at `start`.
struct PrefetchRun {
    start: u32,
    data: Vec<u8>,
}

impl PrefetchRun {
    fn sectors(&self) -> u32 {
        (self.data.len() / SECTOR_BYTES) as u32
    }
}

impl<'a, S: SectorSource + ?Sized> BufferedSectorReader<'a, S> {
    pub(crate) fn new(inner: &'a mut S, batch: u16) -> Self {
        Self {
            inner,
            cache_start: u32::MAX,
            cache: Vec::new(),
            cache_sectors: 0,
            batch,
            prefetched: Vec::new(),
            failed: None,
            failed_repeats: 0,
        }
    }

    // The wrapped source, so a live scan can run the handshake on the drive
    // without dropping the prefetched metadata cache.
    pub(crate) fn inner_mut(&mut self) -> &mut S {
        self.inner
    }

    // Ends the buffering and hands the source back (the live scan's bus wiring).
    pub(crate) fn into_inner(self) -> &'a mut S {
        self.inner
    }
}

impl<S: SectorSource + ?Sized> BufferedSectorReader<'_, S> {
    // From here a miss reads only the sector asked for.
    pub(crate) fn no_read_ahead(&mut self) {
        self.batch = 1;
    }

    // Sectors to ask for at `lba`: a batch, short of the last one that failed; one inside it.
    fn window_sectors(&self, lba: u32) -> u16 {
        let Some((at, n)) = self.failed else {
            return self.batch;
        };
        match lba.checked_sub(at) {
            Some(d) if d < n => 1,
            Some(_) => self.batch,
            None => (at - lba).min(u32::from(self.batch)) as u16,
        }
    }

    /// Pre-read a contiguous range of sectors into the permanent cache.
    /// Used to bulk-load the UDF metadata partition so subsequent reads are instant.
    /// A failed batch ends the prefetch (the reads fall back to the sliding window);
    /// a Stop is returned, so the scan never reads on past it (§2.8).
    pub(crate) fn prefetch(&mut self, start_lba: u32, count: u32) -> crate::error::Result<()> {
        // `start_lba` is an unconstrained disc Uint32: the end stays in LBA space.
        let end = clamped_end(start_lba, count.min(MAX_PREFETCH_RUN_SECTORS));
        let mut load = self.prefetch_load(u64::from(end - start_lba));
        let outcome = self.prefetch_run(start_lba, end, &mut load);
        self.prefetched.sort_unstable_by_key(|r| r.start);
        self.merge_overlapping_runs();
        match outcome {
            PrefetchEnd::Halted => Err(crate::error::Error::Halted),
            _ => Ok(()),
        }
    }

    // The state of a load of `total` sectors into the permanent cache.
    fn prefetch_load(&self, total: u64) -> PrefetchLoad {
        PrefetchLoad {
            cached: self.prefetched.iter().map(|r| r.sectors() as u64).sum(),
            done: 0,
            total,
            hb: crate::progress::Heartbeat::new("udf_prefetch"),
            bus_faults: 0,
            known: self.prefetched.len(),
        }
    }

    /// Pre-read multiple sector ranges into the permanent prefetch cache, capped at
    /// MAX_PREFETCH_SECTORS to bound RAM against a crafted UDF. Ranges at most
    /// PREFETCH_GAP_SECTORS apart are read, and kept, as one contiguous run. A Stop ends it with
    /// `Halted`. A gone source, or MAX_BUS_FAULTS bus faults in a row, ends it with `Ok`: the
    /// next read reports it. Any other failed command costs the rest of the range it lay in or,
    /// where it covered more than one range's sectors, has each range it covered read alone.
    pub(crate) fn prefetch_ranges(&mut self, ranges: &[(u32, u32)]) -> crate::error::Result<()> {
        let mut load = self.prefetch_load(ranges.iter().map(|&(_, c)| c as u64).sum());
        let mut result = Ok(());
        let mut next = 0;
        'ranges: while let Some(&(start, count)) = ranges.get(next) {
            let first = next;
            next += 1;
            let mut end = clamped_end(start, count);
            // Join the ranges that follow within the gap.
            while let Some(&(s, c)) = ranges.get(next) {
                if s < start || s > end.saturating_add(PREFETCH_GAP_SECTORS) {
                    break;
                }
                end = end.max(clamped_end(s, c));
                next += 1;
            }
            let (bad, bad_end) = match self.prefetch_run(start, end, &mut load) {
                PrefetchEnd::Done => continue,
                PrefetchEnd::Full | PrefetchEnd::Dead => break,
                PrefetchEnd::Halted => {
                    result = Err(crate::error::Error::Halted);
                    break;
                }
                PrefetchEnd::Failed(bad, bad_end) => (bad, bad_end),
            };
            // The failed command's sectors of each range it covered.
            let hit: Vec<(u32, u32)> = ranges[first..next]
                .iter()
                .map(|&(s, c)| (s.max(bad), clamped_end(s, c)))
                .filter(|&(s, e)| s < e && s < bad_end)
                .collect();
            // Read them alone, unless the command lay inside one range: that one is damaged.
            let inside_one = matches!(hit[..], [(s, e)] if s <= bad && e >= bad_end);
            if !inside_one {
                for (s, e) in hit {
                    match self.prefetch_run(s, e, &mut load) {
                        // A range that fails alone too is left to the sliding window.
                        PrefetchEnd::Done | PrefetchEnd::Failed(..) => {}
                        PrefetchEnd::Full | PrefetchEnd::Dead => break 'ranges,
                        PrefetchEnd::Halted => {
                            result = Err(crate::error::Error::Halted);
                            break 'ranges;
                        }
                    }
                }
            }
            // Go on at the first joined range past the failed command: always a later one.
            while ranges[next - 1].0 >= bad_end {
                next -= 1;
            }
        }
        self.prefetched.sort_unstable_by_key(|r| r.start);
        self.merge_overlapping_runs();
        result
    }

    // Read `[start, end)` into one run, keeping what was read before any failure.
    fn prefetch_run(&mut self, start: u32, end: u32, load: &mut PrefetchLoad) -> PrefetchEnd {
        let room = MAX_PREFETCH_SECTORS.saturating_sub(load.cached);
        let room = room.min((end - start) as u64);
        let mut data = Vec::with_capacity(room as usize * SECTOR_BYTES);
        let mut lba = start;
        let mut outcome = PrefetchEnd::Done;
        while lba < end {
            if load.cached >= MAX_PREFETCH_SECTORS {
                // Cache cap hit: later LBAs are still served by the sliding window.
                outcome = PrefetchEnd::Full;
                break;
            }
            load.hb.tick(load.done.min(load.total), load.total);
            let left = (MAX_PREFETCH_SECTORS - load.cached) as u32;
            // Sectors already here are copied, not asked of the drive again.
            let window = self.window_from(lba, end.min(lba.saturating_add(left)));
            let in_window = !window.is_empty();
            let held = if in_window {
                window
            } else {
                self.run_from(load.known, lba, end)
            };
            if !held.is_empty() {
                let n = (held.len() / SECTOR_BYTES) as u32;
                data.extend_from_slice(held);
                // A held run's sectors are counted already, and the merge drops one copy.
                if in_window {
                    load.cached += u64::from(n);
                }
                load.done += u64::from(n);
                lba += n;
                continue;
            }
            // Stop a command where the window or a held run begins.
            let runs = &self.prefetched[..load.known];
            let to_run = runs
                .get(runs.partition_point(|r| r.start <= lba))
                .map_or(u32::MAX, |r| r.start - lba);
            let to_window = match self.cache_start.checked_sub(lba) {
                Some(d) if d > 0 && self.cache_sectors > 0 => d,
                _ => u32::MAX,
            };
            let batch = (end - lba)
                .min(self.batch as u32)
                .min(left)
                .min(to_window)
                .min(to_run) as u16;
            let at = data.len();
            data.resize(at + batch as usize * SECTOR_BYTES, 0);
            let got = match self.inner.read_sectors(lba, batch, &mut data[at..], true) {
                Ok(n) => {
                    load.bus_faults = 0;
                    ((n / SECTOR_BYTES) as u32).min(u32::from(batch))
                }
                Err(e) => {
                    data.truncate(at);
                    let bus = crate::keys::evidence::fatal_read_of(&*self, &e);
                    load.bus_faults = if bus { load.bus_faults + 1 } else { 0 };
                    outcome = match e {
                        crate::error::Error::Halted => PrefetchEnd::Halted,
                        crate::error::Error::SourceTerminated => PrefetchEnd::Dead,
                        _ if load.bus_faults >= MAX_BUS_FAULTS => PrefetchEnd::Dead,
                        _ => PrefetchEnd::Failed(lba, lba + batch as u32),
                    };
                    break;
                }
            };
            if got < u32::from(batch) {
                data.truncate(at + got as usize * SECTOR_BYTES);
                load.cached += u64::from(got);
                load.done += u64::from(got);
                outcome = PrefetchEnd::Failed(lba + got, lba + batch as u32);
                break;
            }
            load.cached += batch as u64;
            load.done += batch as u64;
            lba += batch as u32;
        }
        self.push_run(start, data);
        outcome
    }

    // The sliding window's bytes from `lba` on, short of `end`; empty when it does not hold `lba`.
    fn window_from(&self, lba: u32, end: u32) -> &[u8] {
        match lba.checked_sub(self.cache_start) {
            Some(at) if at < self.cache_sectors => {
                let n = (self.cache_sectors - at).min(end - lba);
                &self.cache[at as usize * SECTOR_BYTES..(at + n) as usize * SECTOR_BYTES]
            }
            _ => &[],
        }
    }

    // The bytes of the first `known` runs from `lba` on, short of `end`; empty when none holds it.
    fn run_from(&self, known: usize, lba: u32, end: u32) -> &[u8] {
        let runs = &self.prefetched[..known];
        let Some(run) = runs
            .partition_point(|r| r.start <= lba)
            .checked_sub(1)
            .map(|i| &runs[i])
        else {
            return &[];
        };
        let at = lba - run.start;
        if at >= run.sectors() {
            return &[];
        }
        let n = (run.sectors() - at).min(end - lba);
        &run.data[at as usize * SECTOR_BYTES..(at + n) as usize * SECTOR_BYTES]
    }

    fn push_run(&mut self, start: u32, mut data: Vec<u8>) {
        if !data.is_empty() {
            data.shrink_to_fit();
            self.prefetched.push(PrefetchRun { start, data });
        }
    }

    // Keeps the sorted runs disjoint: an overlapping run adds only its tail past the run
    // before it. `metadata_sector_ranges_for` already merges, so this is rare.
    fn merge_overlapping_runs(&mut self) {
        let runs = std::mem::take(&mut self.prefetched);
        for run in runs {
            if let Some(last) = self.prefetched.last_mut() {
                let last_end = last.start as u64 + last.sectors() as u64;
                if (run.start as u64) < last_end {
                    let skip = (last_end - run.start as u64) as usize * SECTOR_BYTES;
                    if let Some(tail) = run.data.get(skip..) {
                        last.data.extend_from_slice(tail);
                    }
                    continue;
                }
            }
            self.prefetched.push(run);
        }
    }

    /// The prefetched bytes of sector `lba`, borrowed from its run.
    fn prefetched_sector(&self, lba: u32) -> Option<&[u8]> {
        self.prefetched_span(lba, 1)
    }

    /// The prefetched bytes of `count` sectors from `lba`, when one run holds them all.
    fn prefetched_span(&self, lba: u32, count: u16) -> Option<&[u8]> {
        let end = lba.saturating_add(u32::from(count));
        let data = self.run_from(self.prefetched.len(), lba, end);
        (data.len() == usize::from(count) * SECTOR_BYTES).then_some(data)
    }

    /// Whether sector `lba` is served from the permanent prefetch cache.
    #[cfg(test)]
    pub(crate) fn is_prefetched(&self, lba: u32) -> bool {
        self.prefetched_sector(lba).is_some()
    }
}

impl<S: SectorSource + ?Sized> SectorSource for BufferedSectorReader<'_, S> {
    fn capacity_sectors(&self) -> u32 {
        self.inner.capacity_sectors()
    }

    fn read_sectors(
        &mut self,
        lba: u32,
        count: u16,
        buf: &mut [u8],
        _recovery: bool,
    ) -> std::result::Result<usize, crate::error::Error> {
        if count == 1 {
            // Contract: a single-sector read needs at least one sector of
            // destination. Return an error rather than panicking on the slice.
            if buf.len() < SECTOR_BYTES {
                return Err(crate::error::Error::UdfBufferTooSmall);
            }
            // Check the permanent prefetch cache first.
            if let Some(data) = self.prefetched_sector(lba) {
                buf[..SECTOR_BYTES].copy_from_slice(data);
                return Ok(SECTOR_BYTES);
            }
            // Tested as a DISTANCE from `cache_start`, not `cache_start + cache_sectors`:
            // `cache_start` is disc-controlled, so the sum overflowed near `u32::MAX`
            // (debug panic; release wrap silently disabled the cache).
            if lba >= self.cache_start && lba - self.cache_start < self.cache_sectors {
                let offset = (lba - self.cache_start) as usize * SECTOR_BYTES;
                buf[..SECTOR_BYTES].copy_from_slice(&self.cache[offset..offset + SECTOR_BYTES]);
                return Ok(SECTOR_BYTES);
            }
            let block = self.window_sectors(lba);
            // Invalidate before the buffer is touched: a failed read below would
            // otherwise leave the old window pointing at shrunk/overwritten bytes.
            self.cache_sectors = 0;
            let mut have = 0;
            if block > 1 {
                self.cache.resize(usize::from(block) * SECTOR_BYTES, 0);
                match self.inner.read_sectors(lba, block, &mut self.cache, true) {
                    // A Stop or a gone source: no further command.
                    Err(
                        e @ (crate::error::Error::Halted | crate::error::Error::SourceTerminated),
                    ) => return Err(e),
                    Ok(n) if n >= SECTOR_BYTES => {
                        have = ((n / SECTOR_BYTES) as u32).min(u32::from(block));
                    }
                    _ => self.failed = Some((lba, u32::from(block))),
                }
            }
            if have == 0 {
                // A batch past the last recorded sector, or over a bad one, fails as a unit: ask
                // for the one sector. With no batch tried, a failed read gets its one repeat here.
                self.cache.resize(SECTOR_BYTES, 0);
                let mut got = self.inner.read_sectors(lba, 1, &mut self.cache, true);
                let settled = match &got {
                    Ok(n) => *n >= SECTOR_BYTES,
                    Err(e) => matches!(
                        e,
                        crate::error::Error::Halted | crate::error::Error::SourceTerminated
                    ),
                };
                let hung = hangs(self, &got);
                if block <= 1 && !settled && !(hung && self.failed_repeats >= MAX_FAILED_REPEATS) {
                    got = self.inner.read_sectors(lba, 1, &mut self.cache, true);
                    if hung && hangs(self, &got) {
                        self.failed_repeats += 1;
                    }
                }
                if got? < SECTOR_BYTES {
                    return Err(crate::error::Error::DiscRead {
                        sector: u64::from(lba),
                        status: None,
                        sense: None,
                    });
                }
                have = 1;
            }
            self.cache_start = lba;
            self.cache_sectors = have;
            buf[..SECTOR_BYTES].copy_from_slice(&self.cache[..SECTOR_BYTES]);
            Ok(SECTOR_BYTES)
        } else {
            // Served only when one prefetched run holds every sector; else the source reads all.
            let want = usize::from(count) * SECTOR_BYTES;
            if let Some(data) = self.prefetched_span(lba, count)
                && let Some(out) = buf.get_mut(..want)
            {
                out.copy_from_slice(data);
                return Ok(want);
            }
            self.inner.read_sectors(lba, count, buf, true)
        }
    }

    // A FUA read asks the medium, not a cache: bypass the prefetch and sliding caches.
    fn read_sectors_fua(
        &mut self,
        lba: u32,
        count: u16,
        buf: &mut [u8],
        recovery: bool,
        fua: bool,
    ) -> std::result::Result<usize, crate::error::Error> {
        if fua {
            return self.inner.read_sectors_fua(lba, count, buf, recovery, true);
        }
        self.read_sectors(lba, count, buf, recovery)
    }

    fn unmapped_stream_files(&self) -> &[crate::sector::bus_removal::UnmappedStreamFile] {
        self.inner.unmapped_stream_files()
    }
    fn random_access(&self) -> bool {
        self.inner.random_access()
    }
}

// Whether a read failed at the bus: a sector that hangs the drive, or a drive that is gone.
fn hangs(source: &dyn SectorSource, got: &Result<usize>) -> bool {
    matches!(got, Err(e) if crate::keys::evidence::fatal_read_of(source, e))
}

/// Read one 2048-byte sector from `reader` (a drive, an image or a folder); a short read is a
/// `DiscRead`.
fn read_sector(reader: &mut dyn SectorSource, lba: u32, buf: &mut [u8]) -> Result<()> {
    if reader.read_sectors(lba, 1, buf, true)? < SECTOR_BYTES {
        return Err(Error::DiscRead {
            sector: lba as u64,
            status: None,
            sense: None,
        });
    }
    Ok(())
}

// Where the allocation-descriptor field of a File Entry (261) or Extended File Entry (266)
// starts, and its length (ECMA-167 4/14.9, 4/14.17). `None` when it overruns the sector.
fn ad_field(icb: &[u8; SECTOR_BYTES], tag: u16) -> Option<(usize, usize)> {
    let at = if tag == 266 { 208 } else { 168 };
    let word = |o: usize| u32::from_le_bytes([icb[o], icb[o + 1], icb[o + 2], icb[o + 3]]) as usize;
    let start = (at + 8usize).checked_add(word(at))?;
    let len = word(at + 4);
    (start.checked_add(len)? <= icb.len()).then_some((start, len))
}

// Load the continuation block a type-3 AD points at: an Allocation Extent Descriptor
// (ECMA-167 4/14.5, tag 258, L_AD @20, ADs from 24). Returns (ad_start, ad_bytes).
// A revisited, non-AED or overrunning block is an unfollowable chain (UdfAdChainTooLong).
fn read_aed(
    reader: &mut dyn SectorSource,
    abs: u32,
    block: &mut [u8; SECTOR_BYTES],
    seen: &mut Vec<u32>,
) -> Result<(usize, usize)> {
    if seen.contains(&abs) {
        return Err(Error::UdfAdChainTooLong);
    }
    seen.push(abs);
    read_sector(reader, abs, block)?;
    let l_ad = u32::from_le_bytes([block[20], block[21], block[22], block[23]]) as usize;
    if u16::from_le_bytes([block[0], block[1]]) != 258 || l_ad > block.len() - 24 {
        return Err(Error::UdfAdChainTooLong);
    }
    Ok((24, l_ad))
}

#[cfg(test)]
#[path = "udf_tests.rs"]
mod tests;

// Shared UDF image fixtures for tests across the disc::* format scanners:
// a MemDisc SectorSource plus a DirSpec tree via lay_dir/build_udf_skeleton.
// Format-agnostic — BD/HD-DVD/detector each build their own trees on top.
#[cfg(test)]
#[path = "udf_fixture_tests.rs"]
pub(crate) mod fixture;

#[cfg(test)]
#[path = "udf_audit_tests.rs"]
mod audit_tests;
