//! Sector ranges over the whole tree: the scan's prefetch plan and the non-stream sectors.

use super::directory::{charge_dir_sectors, damage_cost};
use super::extents::{AbsExtent, FileEntry};
use super::{
    DirEntry, MAX_CACHED_FILE_BYTES, MAX_STRUCT_SECTORS, MAX_WALK_RANGES, UdfFs, WHOLE_FILE,
};
use crate::error::{Error, Result};
use crate::image::MAX_DIR_BYTES;
use crate::{SECTOR_BYTES_U64, SectorRead};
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
    /// File Entry of every file are added, `STREAM` included. `Err` once reading is over
    /// ([`Fault::Ended`](crate::Fault::Ended)), or for a list too long for a real disc.
    pub fn metadata_sector_ranges<R: SectorRead + ?Sized>(
        &self,
        mut reader: &mut R,
    ) -> Result<Vec<(u32, u32)>> {
        self.all_metadata_ranges(&mut reader)
    }

    fn all_metadata_ranges(&self, reader: &mut dyn SectorRead) -> Result<Vec<(u32, u32)>> {
        let mut ranges = self.wanted_ranges(reader, &|_| Some(WHOLE_FILE))?;
        // The structures the mount read may lie anywhere.
        ranges.extend(self.structures());
        if self.metadata_sectors == 0 {
            self.push_tree_ranges(reader, &mut ranges)?;
        }
        Ok(sort_and_merge(ranges))
    }

    // The volume structures the mount read, and the Metadata File's File Entry: an image staged
    // without it has no metadata partition.
    fn structures(&self) -> impl Iterator<Item = (u32, u32)> + '_ {
        let meta_file = self.meta_file_lba.map(|lba| (lba, 1));
        self.mount_ranges.iter().copied().chain(meta_file)
    }

    // Without a metadata partition the structures, folders and File Entries lie anywhere.
    fn push_tree_ranges(
        &self,
        reader: &mut dyn SectorRead,
        ranges: &mut Vec<(u32, u32)>,
    ) -> Result<()> {
        let mut stack = vec![&self.root];
        let mut seen = HashSet::new();
        let mut aed_sectors = 0u32;
        while let Some(e) = stack.pop() {
            if e.is_dir {
                stack.extend(e.entries.iter().rev());
            }
            let Some(lba) = self.entry_sector(e) else {
                continue;
            };
            ranges.push((lba, 1));
            // A file's data is the caller's choice; a mount reads a folder's.
            if !e.is_dir || !seen.insert(e.meta_lba) {
                continue;
            }
            let mut aeds = Vec::new();
            match self.data_extents_abs(reader, e, &mut aeds) {
                Ok(exts) => ranges.extend(folder_ranges(e.meta_lba, &exts)),
                // Embedded data lives in the File Entry pushed above.
                Err(Error::EmbeddedData) => {}
                Err(e) if e.ends(reader) => return Err(e),
                Err(err) => {
                    self.charge_damage(reader, &err, &mut aed_sectors)?;
                    tracing::warn!(
                        target: "udf",
                        icb_lba = e.meta_lba,
                        error = %err,
                        "folder's extent list cannot be read; left out of the ranges"
                    );
                }
            }
            self.take_aeds(&aeds, &mut aed_sectors, ranges)?;
        }
        Ok(())
    }

    // The sector of a File Entry. None has the block that a damaged list may give: every read of
    // that entry fails.
    fn entry_sector(&self, e: &DirEntry) -> Option<u32> {
        let lba = self.meta_to_abs(e.meta_lba).ok();
        if lba.is_none() {
            tracing::warn!(target: "udf", name = ?e.name, icb_lba = e.meta_lba, "an entry is at no sector of the disc");
        }
        lba
    }

    // Sector 0 to `end`, with the volume structures. Where that is too far, the structures that the
    // mount read: both are the disc's own claims, as is the size of the metadata partition.
    fn ranges_to(&self, end: u32) -> Vec<(u32, u32)> {
        match end <= MAX_STRUCT_SECTORS {
            true => vec![(0, end)],
            false => self.structures().collect(),
        }
    }

    // The metadata partition. The later extents of a fragmented Metadata File have one cap for all.
    fn metadata_ranges(&self) -> Vec<(u32, u32)> {
        let first = self.metadata_sectors.min(MAX_STRUCT_SECTORS);
        let mut ranges = vec![(self.meta.start(), first)];
        let mut left = MAX_STRUCT_SECTORS;
        for &(start, n) in self.meta.extents.iter().skip(1) {
            let n = n.min(left);
            left -= n;
            ranges.push((start, n));
        }
        ranges.retain(|r| r.1 > 0);
        ranges
    }

    /// The part of [`Self::metadata_sector_ranges`] for the files that `wanted` accepts, by absolute
    /// path (e.g. `/BDMV/PLAYLIST/00000.mpls`): `wanted` returns how many bytes of the file to
    /// prefetch ([`WHOLE_FILE`] for all of it), or `None` to leave it out, File Entry unread. Of
    /// more than 50 MB only the File Entry is listed.
    #[doc(hidden)]
    pub fn metadata_sector_ranges_for<R: SectorRead + ?Sized>(
        &self,
        mut reader: &mut R,
        wanted: &dyn Fn(&str) -> Option<u64>,
    ) -> Result<Vec<(u32, u32)>> {
        self.wanted_ranges(&mut reader, wanted)
    }

    fn wanted_ranges(
        &self,
        reader: &mut dyn SectorRead,
        wanted: &dyn Fn(&str) -> Option<u64>,
    ) -> Result<Vec<(u32, u32)>> {
        // Through the end of the metadata partition, which has every directory.
        let meta_end = self.meta.start().saturating_add(self.metadata_sectors);
        let mut ranges = self.ranges_to(meta_end);
        ranges.extend(self.metadata_ranges());

        // Walk tree, collect ranges for each metadata file
        let mut walk = RangeWalk {
            ranges,
            ..Default::default()
        };
        self.collect_file_ranges(reader, &self.root, &mut String::new(), wanted, &mut walk)?;

        Ok(sort_and_merge(walk.ranges))
    }

    /// Every sector a scan of this filesystem reads that is NOT Clip AV stream data: the volume
    /// structures, the Metadata File, every directory and File Entry (stream files' included),
    /// and every file's data outside `/BDMV/STREAM` (any size).
    ///
    /// AACS BD Pre-recorded Book 0.953 §3.7: "the BEF shall be set to 0b for the sectors that
    /// do not correspond to Clip AV stream files under \BDMV\STREAM directory." A file outside
    /// it whose File Entry cannot be read fails the walk: a staged image would lack its data.
    #[doc(hidden)]
    pub fn non_stream_ranges<R: SectorRead + ?Sized>(
        &self,
        mut reader: &mut R,
    ) -> Result<Vec<(u32, u32)>> {
        self.ranges_outside_streams(&mut reader)
    }

    fn ranges_outside_streams(&self, reader: &mut dyn SectorRead) -> Result<Vec<(u32, u32)>> {
        let mut ranges = self.ranges_to(self.partition_start);
        ranges.extend(self.structures());
        ranges.push((self.meta.start(), 1));
        ranges.extend(self.metadata_ranges());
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
            let listed_empty = || e.is_dir && e.entries.is_empty() && self.cut_short(e).is_some();
            match self.entry_sector(e) {
                Some(lba) => ranges.push((lba, 1)),
                None if (in_stream && !e.is_dir) || listed_empty() => continue,
                None => return Err(Error::unread(self.meta.start())),
            }
            // Entries can share one ICB: read its extents once. A stream file's visit reads no data,
            // so it does not stand for a file outside the stream directory.
            if !seen.insert((e.meta_lba, !e.is_dir && in_stream)) {
                continue;
            }
            let mut aeds = Vec::new();
            if !e.is_dir && in_stream {
                // Only its descriptors are staged; an unmappable stream file is no obstacle.
                match self.extents_abs_noting(reader, e.meta_lba, &mut aeds) {
                    Ok(_) | Err(Error::EmbeddedData) => {}
                    Err(err) if err.ends(reader) => return Err(err),
                    Err(err) => {
                        self.charge_damage(reader, &err, &mut aed_sectors)?;
                        tracing::warn!(
                            target: "udf",
                            name = ?e.name,
                            icb_lba = e.meta_lba,
                            error = %err,
                            "a stream file's extents cannot be read; the ranges lack the rest of its descriptors"
                        );
                    }
                }
                self.take_aeds(&aeds, &mut aed_sectors, &mut ranges)?;
                continue;
            }
            let exts = self.data_extents_abs(reader, e, &mut aeds);
            match exts {
                Ok(exts) if e.is_dir => ranges.extend(folder_ranges(e.meta_lba, &exts)),
                Ok(exts) => ranges.extend(recorded_ranges(&exts)),
                // Embedded data lives in the File Entry already staged above.
                Err(Error::EmbeddedData) => {}
                // The mount lists such a folder empty, and so will a mount of the staged image.
                Err(err) if listed_empty() && !err.ends(reader) => {
                    self.charge_damage(reader, &err, &mut aed_sectors)?;
                    tracing::warn!(
                        target: "udf",
                        icb_lba = e.meta_lba,
                        error = %err,
                        "folder's extent list cannot be read; staged as the mount lists it, empty"
                    );
                }
                // An unread File Entry would stage a tree missing that file's data.
                Err(err) => return Err(err),
            }
            self.take_aeds(&aeds, &mut aed_sectors, &mut ranges)?;
        }
        Ok(sort_and_merge(ranges))
    }

    // Charges a File Entry's continuation blocks to a range walk and adds them to `ranges`.
    fn take_aeds(&self, aeds: &[u32], spent: &mut u32, ranges: &mut Vec<(u32, u32)>) -> Result<()> {
        self.charge_aeds(spent, aeds.len())?;
        ranges.extend(aeds.iter().map(|&a| (a, 1)));
        compact_ranges(ranges, self.meta.start())
    }

    /// Charges `n` continuation blocks to a walk's cap, MAX_TOTAL_DIR_SECTORS.
    #[doc(hidden)]
    pub fn charge_aeds(&self, spent: &mut u32, n: usize) -> Result<()> {
        charge_dir_sectors(spent, n as u32, &self.meta)
    }

    // Charges a read that failed to a range walk, as the mount does: each may be a long timeout.
    // What did read and makes no sense costs nothing.
    fn charge_damage(&self, reader: &dyn SectorRead, e: &Error, spent: &mut u32) -> Result<()> {
        let cost = match e {
            Error::Read(_) => damage_cost(e, reader).unwrap_or(0),
            _ => 0,
        };
        charge_dir_sectors(spent, cost, &self.meta)
    }

    // A directory's FID data is metadata-partition-relative, a file's physical-partition-relative.
    fn data_extents_abs(
        &self,
        reader: &mut dyn SectorRead,
        e: &DirEntry,
        aeds: &mut Vec<u32>,
    ) -> Result<Vec<AbsExtent>> {
        if !e.is_dir {
            return self.extents_abs_noting(reader, e.meta_lba, aeds);
        }
        self.read_icb_extents(reader, e.meta_lba, aeds)?
            .iter()
            .map(|x| Ok(x.at(self.meta_to_abs(x.lba)?)))
            .collect()
    }

    // `path` is `entry`'s absolute path ("" for the root), restored on return.
    fn collect_file_ranges(
        &self,
        reader: &mut dyn SectorRead,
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
        reader: &mut dyn SectorRead,
        child: &DirEntry,
        path: &mut String,
        wanted: &dyn Fn(&str) -> Option<u64>,
        walk: &mut RangeWalk,
    ) -> Result<()> {
        if child.is_dir {
            if child.name.eq_ignore_ascii_case("STREAM") {
                return Ok(());
            }
            return self.collect_file_ranges(reader, child, path, wanted, walk);
        }
        // A file the scan never reads is not prefetched (nor its File Entry read).
        let Some(limit) = wanted(path) else {
            return Ok(());
        };
        let Some(lba) = self.entry_sector(child) else {
            return Ok(());
        };
        walk.ranges.push((lba, 1));
        if child.size.min(limit) > MAX_CACHED_FILE_BYTES {
            return Ok(());
        }
        // Entries can share one File Entry: read its extents once.
        if !walk.seen.insert(child.meta_lba) {
            return Ok(());
        }
        let mut aeds = Vec::new();
        // A size not read at the mount is asked again.
        let mut size = child.size;
        let read = FileEntry::read(reader, lba).and_then(|fe| {
            if size == 0 && fe.is_entry() {
                size = fe.info_length();
            }
            fe.extents(reader, &self.meta, &mut aeds)
        });
        // A Stop or a gone source is no damage to one file.
        if let Err(e) = read.as_ref()
            && e.ends(reader)
        {
            return read.map(|_| ());
        }
        self.charge_aeds(&mut walk.aed_sectors, aeds.len())?;
        walk.ranges.extend(aeds.iter().map(|&a| (a, 1)));
        match read {
            Err(Error::EmbeddedData) => {}
            Err(e) => {
                self.charge_damage(reader, &e, &mut walk.aed_sectors)?;
                tracing::warn!(
                    target: "udf",
                    path = ?path,
                    icb_lba = child.meta_lba,
                    error = %e,
                    "a file's extents cannot be read; its data is left out of the ranges"
                );
            }
            Ok(_) if size.min(limit) > MAX_CACHED_FILE_BYTES => {}
            Ok(extents) => {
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
        tracing::warn!(target: "udf", icb_lba, sectors, "folder's list is longer than a mount reads; left out of the ranges");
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
    *ranges = sort_and_merge(std::mem::take(ranges));
    if ranges.len() > MAX_WALK_RANGES / 2 {
        return Err(Error::unread(meta_start));
    }
    Ok(())
}

// The disc order of `ranges`, each sector once.
fn sort_and_merge(mut ranges: Vec<(u32, u32)>) -> Vec<(u32, u32)> {
    ranges.sort_by_key(|r| r.0);
    merge_ranges(&ranges)
}

/// Merge overlapping or adjacent (start, count) ranges. Caller sorts by start
/// first; zero-length ranges are kept. None goes past the last sector number.
pub fn merge_ranges(ranges: &[(u32, u32)]) -> Vec<(u32, u32)> {
    let mut result: Vec<(u32, u32)> = Vec::new();
    for &(start, count) in ranges {
        // Saturating: both numbers are the disc's.
        let end = |r: (u32, u32)| r.0.saturating_add(r.1);
        match result.last_mut() {
            Some(last) if start <= end(*last) => {
                last.1 = end((start, count)).max(end(*last)) - last.0;
            }
            _ => result.push((start, end((start, count)) - start)),
        }
    }
    result
}
