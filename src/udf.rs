//! The crate `udf` over a [`SectorSource`], with the errors of this crate.

pub use ::udf::UdfFs;
pub(crate) use ::udf::image::{
    MAX_DIR_BYTES, MAX_DIR_DEPTH, MAX_FILE_BYTES, MAX_TOTAL_DIR_ENTRIES, MAX_TOTAL_DIR_SECTORS,
    NameRule, SectorBytePatch, descriptor_crc16, tag_checksum,
};
pub(crate) use ::udf::{
    ANCHOR_LBA, AbsExtent, DirEntry, FileIndex, MAX_STREAM_EXTENTS, MAX_WALK_RANGES, WHOLE_FILE,
    merge_ranges, parse_dstring, parse_udf_name,
};

pub(crate) use crate::sector::buffered::{BufferedSectorReader, MAX_FAILED_REPEATS};

use crate::error::Result;
use crate::sector::SectorSource;
use ::udf::image::NamePlan;

/// Read the UDF filesystem from a Blu-ray disc, following the UDF pointer chain:
/// 1. AVDP (sector 256, else N-256 or N) → VDS location
/// 2. VDS (main, else reserve) → Partition Descriptor (physical partition start)
///    → Logical Volume Descriptor (FSD location + partition maps)
/// 3. Metadata partition file (else its mirror) → metadata content location
/// 4. FSD → root directory ICB
/// 5. Root directory → file tree
pub fn read_filesystem(reader: &mut dyn SectorSource) -> Result<UdfFs> {
    Ok(::udf::read_filesystem(reader)?)
}

/// [`read_filesystem`], with the size to use when the source states none (a live drive).
pub(crate) fn read_filesystem_sized(reader: &mut dyn SectorSource, capacity: u32) -> Result<UdfFs> {
    Ok(::udf::read_filesystem_sized(reader, capacity)?)
}

/// See [`::udf::image::read_name_patches`].
pub(crate) fn read_name_patches(
    reader: &mut dyn SectorSource,
    rules: &[NameRule],
) -> Result<Option<NamePlan>> {
    Ok(::udf::image::read_name_patches(reader, rules)?)
}

// Mounts to plan renames: no leaf sizes, no recorded backups.
pub(crate) fn read_filesystem_inner(reader: &mut dyn SectorSource) -> Result<UdfFs> {
    Ok(::udf::read_filesystem_inner(reader)?)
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
    let fs = ::udf::open_volume(&mut reads, true, capacity);
    let mut fs = reads.verdict(fs.map_err(Into::into))?;
    reader.prefetch(fs.metadata_start(), fs.metadata_sectors())?;
    let mut reads = crate::disc::ScanReads::buffered(reader);
    let tree = fs.read_tree(&mut reads, true);
    reads.verdict(tree.map_err(Into::into))?;
    Ok(fs)
}

#[cfg(test)]
#[path = "udf_fixture_tests.rs"]
pub(crate) mod fixture;
