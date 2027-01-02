#![doc = include_str!("../README.md")]

mod bytes;
mod directory;
mod dirimage;
mod error;
mod extents;
mod file;
mod file_sector_source;
mod files;
#[cfg(any(test, feature = "test-util"))]
pub mod fixture;
mod mount;
mod names;
mod ranges;
mod read;
mod rename;

pub use dirimage::DirImage;
#[doc(hidden)]
pub use dirimage::is_nav_pack;
pub use error::{Error, Result};
pub use extents::AbsExtent;
pub use file::{File, FileMap};
pub use file_sector_source::FileSectorSource;
#[doc(hidden)]
pub use mount::{ANCHOR_LBA, open_volume};
pub use mount::{VolumeDescriptor, volume_descriptors};
#[doc(hidden)]
pub use names::parse_udf_name;
#[doc(hidden)]
pub use ranges::merge_ranges;
pub use read::{Fault, Image, SectorRead};

use extents::MetaMap;
use mount::{MetadataMirror, mount};
use names::parse_dstring;
use read::read_sector;

/// For programs that write or patch images.
pub mod image {
    pub use crate::directory::{MAX_DIR_DEPTH, MAX_TOTAL_DIR_ENTRIES, MAX_TOTAL_DIR_SECTORS};
    pub use crate::rename::{
        NamePlan, NameRule, SectorBytePatch, descriptor_crc16, read_name_patches, tag_checksum,
    };

    /// Cap on a file read whole ([`UdfFs::read_file`](crate::UdfFs::read_file)); bounds the
    /// allocation a crafted ICB info_length/extent length can force.
    pub const MAX_FILE_BYTES: u64 = 64 * 1024 * 1024;

    /// Cap on a single directory's on-disc data, well above any legitimate BD-ROM
    /// directory, so a corrupt 30-bit allocation length can't force a huge alloc.
    pub const MAX_DIR_BYTES: u32 = 1024 * 1024;
}

/// The size of a sector, and of a block of the file system.
pub const SECTOR_BYTES: usize = 2048;
const SECTOR_BYTES_U64: u64 = SECTOR_BYTES as u64;

// Cap on the UDF-structure range `metadata_sector_ranges` lists from LBA 0 (64 MiB); real
// volume structures and metadata partitions are a few MiB, and both ends are disc-controlled.
const MAX_STRUCT_SECTORS: u32 = 32_768;

/// Cap on range tuples collected by one tree walk; real discs need a few thousand. Bounds the
/// memory a crafted extent chain shared by many entries can force.
#[doc(hidden)]
pub const MAX_WALK_RANGES: usize = 65_536;

/// Extents a walk keeps over all stream files together. Many File Entries can share one long
/// allocation-descriptor chain, so a per-file bound does not bound the walk.
#[doc(hidden)]
pub const MAX_STREAM_EXTENTS: usize = 4 * MAX_WALK_RANGES;

// Files larger than this are not listed by `metadata_sector_ranges` (MKB_RO.inf is ~134 MB).
const MAX_CACHED_FILE_BYTES: u64 = 50_000_000;

/// A [`UdfFs::metadata_sector_ranges_for`] byte limit that takes the whole file.
#[doc(hidden)]
pub const WHOLE_FILE: u64 = u64::MAX;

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
    volume_set_id: [u8; 128],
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
pub struct FileIndex<'a>(std::collections::HashMap<String, &'a DirEntry>);

impl<'a> FileIndex<'a> {
    /// The files (not subdirectories) of `dir`; empty when there is no such directory.
    pub fn of(dir: Option<&'a DirEntry>) -> Self {
        let mut map = std::collections::HashMap::new();
        for e in dir.into_iter().flat_map(|d| &d.entries) {
            if !e.is_dir {
                map.entry(e.name.to_ascii_uppercase()).or_insert(e);
            }
        }
        FileIndex(map)
    }

    /// The file named `name`, compared ASCII-case-insensitively.
    pub fn get(&self, name: &str) -> Option<&'a DirEntry> {
        self.0.get(&name.to_ascii_uppercase()).copied()
    }
}

/// Which partition of a volume to mount. A disc has one; UDF allows two.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Partition {
    /// The one that the volume says its files are in.
    #[default]
    Named,
    /// The one described last.
    Last,
    /// The one with this number.
    Number(u16),
}

impl UdfFs {
    /// The Volume Set Identifier of the Primary Volume Descriptor, as recorded.
    pub fn volume_set_id(&self) -> &[u8; 128] {
        &self.volume_set_id
    }

    /// Test hook: relocate the physical partition (ICBs stay put via the metadata map).
    #[cfg(any(test, feature = "test-util"))]
    pub fn set_partition_start(&mut self, start: u32) {
        self.partition_start = start;
    }

    /// Whether a folder's files are missing from the tree (damaged, or nested too deep).
    pub fn listing_incomplete(&self) -> bool {
        !self.incomplete.is_empty()
    }

    /// The File Entry sector of `dir` when its list is known to be cut short.
    pub fn cut_short(&self, dir: &DirEntry) -> Option<u32> {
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
    #[doc(hidden)]
    pub fn metadata_sectors(&self) -> u32 {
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
                .ok_or_else(|| Error::NotFound {
                    path: part.to_string(),
                })?;
        }
        current
            .entries
            .iter()
            .find(|e| !e.is_dir && e.name.eq_ignore_ascii_case(filename))
            .ok_or_else(|| Error::NotFound {
                path: path.to_string(),
            })
    }

    /// Convert a metadata-partition-relative LBA to an absolute sector number.
    /// `meta_lba` is disc-controlled, so the sum is checked to avoid a
    /// wrap-to-wrong-sector on a crafted ICB.
    #[doc(hidden)]
    pub fn meta_to_abs(&self, meta_lba: u32) -> Result<u32> {
        self.meta.to_abs(meta_lba)
    }
}

/// Mounts the file system and reads its directory tree, following the UDF pointer chain:
/// 1. AVDP (sector 256, else N-256 or N) → VDS location
/// 2. VDS (main, else reserve) → Partition Descriptor (physical partition start)
///    → Logical Volume Descriptor (FSD location + partition maps)
/// 3. Metadata partition file (else its mirror) → metadata content location
/// 4. FSD → root directory ICB
/// 5. Root directory → file tree
pub fn read_filesystem<R: SectorRead + ?Sized>(reader: &mut R) -> Result<UdfFs> {
    read_filesystem_sized(reader, 0)
}

/// [`read_filesystem`], with the size to use when the reader states none (a live drive).
pub fn read_filesystem_sized<R: SectorRead + ?Sized>(
    mut reader: &mut R,
    capacity: u32,
) -> Result<UdfFs> {
    let capacity = match reader.capacity_sectors() {
        0 => capacity,
        stated => stated,
    };
    mount(&mut reader, true, capacity, Partition::Named)
}

/// [`read_filesystem`] of one partition.
pub fn read_partition<R: SectorRead + ?Sized>(
    mut reader: &mut R,
    partition: Partition,
) -> Result<UdfFs> {
    let capacity = reader.capacity_sectors();
    mount(&mut reader, true, capacity, partition)
}

/// The mount of [`read_name_patches`](image::read_name_patches): no leaf sizes, no recorded backups.
#[doc(hidden)]
pub fn read_filesystem_inner<R: SectorRead + ?Sized>(mut reader: &mut R) -> Result<UdfFs> {
    mount(&mut reader, false, 0, Partition::Named)
}

#[cfg(test)]
#[path = "../../../src/spec/mod.rs"]
#[allow(dead_code)]
mod spec;
#[cfg(test)]
#[path = "../../../src/testlog.rs"]
mod testlog;

#[cfg(test)]
#[path = "lib_tests.rs"]
mod tests;

#[cfg(test)]
mod audit_tests;

#[cfg(test)]
mod file_tests;

#[cfg(test)]
mod select_tests;
