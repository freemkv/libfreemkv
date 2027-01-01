//! UDF filesystem reader — read files from Blu-ray discs (and plain UDF images).
//!
//! Blu-ray discs use UDF 2.50 with metadata partitions. The read sequence
//! follows pointers through the disc structure: AVDP → VDS → Metadata
//! Partition → File Set Descriptor → Root Directory ICB → Directory data
//! → BDMV/PLAYLIST/*.mpls, BDMV/CLIPINF/*.clpi. Each mount step reads a few
//! sectors; [`BufferedSectorReader`] batches and prefetches ranges for a scan.

use crate::consts::SECTOR_BYTES;
use crate::error::{Error, Result};
use crate::sector::SectorSource;
#[cfg(test)]
use std::collections::HashSet;

mod buffered;
mod directory;
mod extents;
mod files;
mod mount;
mod names;
mod ranges;
mod rename;
#[cfg(test)]
use buffered::MAX_PREFETCH_SECTORS;
pub(crate) use buffered::{BufferedSectorReader, MAX_FAILED_REPEATS};
use directory::fid_list_len;
pub(crate) use directory::{MAX_DIR_DEPTH, MAX_TOTAL_DIR_ENTRIES, MAX_TOTAL_DIR_SECTORS};
#[cfg(test)]
use directory::{info_length, read_directory, walk_directory};
pub(crate) use extents::AbsExtent;
#[cfg(test)]
use extents::IcbExtent;
use extents::{MetaMap, ad_field};
pub(crate) use mount::{ANCHOR_LBA, has_anchor_tag};
use mount::{MetadataMirror, decode_metadata_file_extents, mount, open_volume};
#[cfg(test)]
use mount::{metadata_file_location, metadata_partition_map};
pub(crate) use names::{parse_dstring, parse_udf_name};
pub(crate) use ranges::merge_ranges;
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

    /// Convert a metadata-partition-relative LBA to an absolute sector number.
    /// `meta_lba` is disc-controlled, so the sum is checked to avoid a
    /// wrap-to-wrong-sector on a crafted ICB.
    pub(crate) fn meta_to_abs(&self, meta_lba: u32) -> Result<u32> {
        self.meta.to_abs(meta_lba)
    }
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
