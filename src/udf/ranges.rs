//! Sector ranges over the whole tree: the scan's prefetch plan and the non-stream sectors.

use super::directory::charge_dir_sectors;
use super::extents::AbsExtent;
use super::{
    DirEntry, MAX_CACHED_FILE_BYTES, MAX_DIR_BYTES, MAX_STRUCT_SECTORS, MAX_WALK_RANGES, UdfFs,
    WHOLE_FILE,
};
use crate::consts::SECTOR_BYTES_U64;
use crate::error::{Error, Result};
use crate::sector::SectorSource;
use std::collections::HashSet;

// What a walk for the prefetch plan has collected so far.
#[derive(Default)]
struct RangeWalk {
    ranges: Vec<(u32, u32)>,
    // File Entries whose extents were read.
    seen: HashSet<u32>,
    aed_sectors: u32,
}

impl UdfFs {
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
            self.take_aeds(&aeds, &mut aed_sectors, ranges)?;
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
                self.take_aeds(&aeds, &mut aed_sectors, &mut ranges)?;
                continue;
            }
            let exts = self.data_extents_abs(reader, e, &mut aeds);
            match exts {
                Ok(exts) if e.is_dir => ranges.extend(folder_ranges(e.meta_lba, &exts)),
                Ok(exts) => ranges.extend(recorded_ranges(&exts)),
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
            self.take_aeds(&aeds, &mut aed_sectors, &mut ranges)?;
        }
        ranges.sort_by_key(|r| r.0);
        Ok(merge_ranges(&ranges))
    }

    // Charges a File Entry's continuation blocks to a range walk and adds them to `ranges`.
    fn take_aeds(&self, aeds: &[u32], spent: &mut u32, ranges: &mut Vec<(u32, u32)>) -> Result<()> {
        self.charge_aeds(spent, aeds.len())?;
        ranges.extend(aeds.iter().map(|&a| (a, 1)));
        compact_ranges(ranges, self.meta.start())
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
        if let Err(e @ (Error::Halted | Error::SourceTerminated)) = read {
            return Err(e);
        }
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
}

// The sector ranges of the extents that hold recorded data.
fn recorded_ranges(exts: &[AbsExtent]) -> impl Iterator<Item = (u32, u32)> {
    exts.iter()
        .filter(|x| x.recorded && x.len > 0)
        .map(|x| (x.lba, u64::from(x.len).div_ceil(SECTOR_BYTES_U64) as u32))
}

// A folder's recorded extents as sector ranges. Empty when they hold more than a mount reads of
// one folder (MAX_DIR_BYTES): no mount reads them, and the length is the disc's own claim.
fn folder_ranges(icb_lba: u32, exts: &[AbsExtent]) -> Vec<(u32, u32)> {
    let ranges: Vec<(u32, u32)> = recorded_ranges(exts).collect();
    let sectors: u64 = ranges.iter().map(|r| u64::from(r.1)).sum();
    if sectors > u64::from(MAX_DIR_BYTES) / SECTOR_BYTES_U64 {
        tracing::warn!(target: "freemkv::udf", icb_lba, sectors, "folder's list is longer than a mount reads; left out of the ranges");
        return Vec::new();
    }
    ranges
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
