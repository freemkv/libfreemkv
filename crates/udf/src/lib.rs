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
#[doc(hidden)]
pub use names::parse_udf_name;
#[doc(hidden)]
pub use ranges::merge_ranges;
pub use read::{Fault, Image, SectorRead, read_up_to_bad};

use extents::MetaMap;
use mount::{MetadataMirror, mount};
use names::parse_dstring;
use read::read_sector;
use std::collections::{HashMap, HashSet};

/// For programs that write or patch images.
pub mod image {
    pub use crate::directory::MAX_TOTAL_DIR_SECTORS;
    pub(crate) use crate::directory::{MAX_DIR_DEPTH, MAX_TOTAL_DIR_ENTRIES};
    pub use crate::rename::{
        NamePlan, NameRule, SectorBytePatch, descriptor_crc16, read_name_patches, tag_checksum,
    };

    /// The most bytes [`UdfFs::read_file`](crate::UdfFs::read_file) reads: it holds the file in
    /// memory, and a disc may state any size.
    pub const MAX_FILE_BYTES: u64 = 64 * 1024 * 1024;

    // The most bytes one folder's list may have, far above any real one's.
    pub(crate) const MAX_DIR_BYTES: u32 = 1024 * 1024;
}

/// The size of a sector, and of a block of the file system.
pub const SECTOR_BYTES: usize = 2048;
const SECTOR_BYTES_U64: u64 = SECTOR_BYTES as u64;

// Cap on the UDF-structure range `metadata_sector_ranges` lists from LBA 0 (64 MiB); real
// volume structures and metadata partitions are a few MiB, and both ends are disc-controlled.
const MAX_STRUCT_SECTORS: u32 = 32_768;

/// The most ranges one walk over the tree collects. Real discs need a few thousand.
#[doc(hidden)]
pub const MAX_WALK_RANGES: usize = 65_536;

/// The most extents one walk keeps over all stream files together, as many files can share one
/// long list of them.
#[doc(hidden)]
pub const MAX_STREAM_EXTENTS: usize = 4 * MAX_WALK_RANGES;

// Files larger than this are not listed by `metadata_sector_ranges` (MKB_RO.inf is ~134 MB).
const MAX_CACHED_FILE_BYTES: u64 = 50_000_000;

/// A [`UdfFs::metadata_sector_ranges_for`] byte limit that takes the whole file, up to 50 MB.
#[doc(hidden)]
pub const WHOLE_FILE: u64 = u64::MAX;

// The most sectors of one extent of a Volume Descriptor Sequence that are read. A real one is
// short, and ends with a Terminating Descriptor.
const VDS_MAX_SECTORS: u32 = 32;

// The most pointers from one extent of a sequence to the next that are followed.
const VDS_MAX_POINTERS: usize = 100;

// Where the Main VDS usually is: read when the anchor's own extent is no use.
const VDS_FALLBACK_START: u32 = 32;

/// A mounted UDF file system: its tree, and where its files are.
#[derive(Debug)]
pub struct UdfFs {
    /// The root folder, with everything below it.
    pub root: DirEntry,
    /// The name of the volume (the Volume Identifier). After [`open_partition`] it is as recorded,
    /// with control characters and blanks at its ends.
    pub volume_id: String,
    volume_set_id: [u8; 128],
    partition_start: u32,
    /// Where the blocks of the metadata partition are: File Entries and folders count from its
    /// start. Without one (before UDF 2.50) it is the physical partition.
    meta: MetaMap,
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
    incomplete: HashSet<u32>,
}

/// A file or a folder of the tree.
#[derive(Debug, Clone)]
pub struct DirEntry {
    /// Its name; the root has none.
    pub name: String,
    /// Whether it is a folder.
    pub is_dir: bool,
    /// The block of its File Entry in the metadata partition, which may be in several pieces:
    /// not always [`UdfFs::metadata_start`] and so many sectors on.
    pub meta_lba: u32,
    /// The size in bytes that its File Entry states; 0 for a file whose File Entry is damaged. A
    /// folder that was read and states none, or more than it holds, has the length of its list.
    pub size: u64,
    /// What is in the folder; empty for a file.
    pub entries: Vec<DirEntry>,
}

impl DirEntry {
    fn child(&self, name: &str, is_dir: bool) -> Option<&DirEntry> {
        let wanted = |e: &&DirEntry| e.is_dir == is_dir && e.name.eq_ignore_ascii_case(name);
        self.entries.iter().find(wanted)
    }
}

/// A directory's files by ASCII-case-folded name, built once so repeated lookups are not
/// linear scans. The first entry of a name wins, as the path lookup finds it.
pub struct FileIndex<'a>(HashMap<String, &'a DirEntry>);

impl<'a> FileIndex<'a> {
    /// The files (not subdirectories) of `dir`; empty when there is no such directory.
    pub fn of(dir: Option<&'a DirEntry>) -> Self {
        let mut map = HashMap::new();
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

    /// The sector the physical partition starts at, which file data counts from.
    pub fn partition_start(&self) -> u32 {
        self.partition_start
    }

    /// The sector the metadata partition starts at: File Entries and folders are in it.
    pub fn metadata_start(&self) -> u32 {
        self.meta.start()
    }

    /// Sectors of the metadata partition's first extent: all of it unless the Metadata File is
    /// fragmented.
    #[doc(hidden)]
    pub fn metadata_sectors(&self) -> u32 {
        self.metadata_sectors
    }

    /// The folder at `path`, such as `/BDMV/PLAYLIST`, in any case. `/` is the root.
    pub fn find_dir(&self, path: &str) -> Option<&DirEntry> {
        let mut parts = path.split('/').filter(|p| !p.is_empty());
        parts.try_fold(&self.root, |dir, part| dir.child(part, true))
    }

    // The file at `path`. The error names the folder that is missing, or the whole path.
    fn entry_at(&self, path: &str) -> Result<&DirEntry> {
        let missing = |path: &str| Error::NotFound { path: path.into() };
        let trimmed = path.trim_matches('/');
        let (dirs, filename) = match trimmed.rsplit_once('/') {
            Some((dirs, name)) => (Some(dirs), name),
            None => (None, trimmed),
        };
        let mut current = &self.root;
        let parts = dirs.into_iter().flat_map(|d| d.split('/'));
        for part in parts.filter(|p| !p.is_empty()) {
            current = current.child(part, true).ok_or_else(|| missing(part))?;
        }
        current.child(filename, false).ok_or_else(|| missing(path))
    }

    /// The sector of a block of the metadata partition. `Err` for one that has none: behind a part
    /// of the partition that is not recorded, or past the last sector number.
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
    mount(&mut reader, true, capacity)
}

/// Mounts one partition and leaves its folders alone, `root` too: [`UdfFs::read_folder`] reads
/// each when you need it, which is quicker than the whole tree.
pub fn open_partition<R: SectorRead + ?Sized>(
    mut reader: &mut R,
    partition: Partition,
) -> Result<UdfFs> {
    let capacity = reader.capacity_sectors();
    mount::volume(&mut reader, true, capacity, partition)
}

/// The mount of [`read_name_patches`](image::read_name_patches): no leaf sizes, no recorded backups.
#[doc(hidden)]
pub fn read_filesystem_inner<R: SectorRead + ?Sized>(mut reader: &mut R) -> Result<UdfFs> {
    mount(&mut reader, false, 0)
}

#[cfg(test)]
#[path = "../../../tests/spec/mod.rs"]
#[allow(dead_code)]
mod spec;
#[cfg(test)]
#[path = "../../../tests/testlog.rs"]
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
