//! The directory-tree walk: File Identifier Descriptors, its limits and what damage costs it.

use super::extents::{FileEntry, MetaMap};
use super::names::parse_udf_name;
use super::{DirEntry, MAX_DIR_BYTES, read_sector, rename};
use crate::bytes::{le16, le32};
use crate::consts::SECTOR_BYTES;
use crate::error::{Error, Result};
use crate::sector::SectorSource;
use std::collections::HashSet;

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

// Charges `n` sectors to a walk's cap on directory and descriptor sectors.
pub(super) fn charge_dir_sectors(dir_sectors: &mut u32, n: u32, meta: &MetaMap) -> Result<()> {
    *dir_sectors = dir_sectors.saturating_add(n);
    if *dir_sectors > MAX_TOTAL_DIR_SECTORS {
        return Err(Error::unread(meta.start()));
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

// `Walk::directory` from given counters, which get what it spent.
#[cfg(test)]
#[allow(clippy::too_many_arguments)]
pub(super) fn walk_directory(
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
    let mut walk = Walk::new(reader, meta, read_leaf_sizes);
    (walk.dir_sectors, walk.budget) = (*dir_sectors, *budget);
    walk.visited = std::mem::take(visited);
    let found = walk.directory(meta_lba, name, depth);
    (*dir_sectors, *budget) = (walk.dir_sectors, walk.budget);
    *visited = walk.visited;
    incomplete.append(&mut walk.incomplete);
    found
}

#[cfg(test)]
#[allow(clippy::too_many_arguments)]
pub(super) fn read_directory(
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

// Bytes of a directory's `have` that are its list: what lies past the information length is
// padding. 0 states none.
pub(super) fn fid_list_len(entry: &FileEntry, have: usize) -> usize {
    match usize::try_from(entry.info_length()).unwrap_or(usize::MAX) {
        0 => have,
        n => n.min(have),
    }
}

// One File Identifier Descriptor (ECMA-167 4/14.4) of a folder's list, as it states itself: its
// name may run past the list.
pub(super) struct Fid {
    pub(super) tag: u16,
    pub(super) flags: u8,
    icb_lba: u32,
    // Where in the list its name is, which ends it, and the next entry (4-byte aligned).
    pub(super) name: std::ops::Range<usize>,
    pub(super) next: usize,
}

impl Fid {
    pub(super) const TAG: u16 = 257;
    // Its fixed fields, which `at` needs.
    pub(super) const HEADER: usize = 38;

    pub(super) fn at(list: &[u8], pos: usize) -> Self {
        let fid = &list[pos..pos + Self::HEADER];
        let (l_fi, l_iu) = (usize::from(fid[19]), usize::from(le16(fid, 36)));
        let name = pos + Self::HEADER + l_iu;
        Fid {
            tag: le16(fid, 0),
            flags: fid[18],
            // FID ICB is a long_ad at offset 20: extent_length[20:24],
            // extent_location/LBA[24:28], partition_ref[28:30], implementation_use[30:36].
            icb_lba: le32(fid, 24),
            name: name..name + l_fi,
            next: pos + (Self::HEADER + l_iu + l_fi).next_multiple_of(4),
        }
    }

    // The parent's entry (bit 3), or a deleted one. ECMA-167 4/14.4.4 bit 2 = Deleted; its ICB may
    // be a zero-length extent (4/14.4.3) not pointing at a File Entry. Following it would fail
    // whole enumeration on a deleted dir, or fabricate a zero-byte entry for a file.
    pub(super) fn passed_over(&self) -> bool {
        self.flags & 0x0C != 0
    }
}

// What `visited` knows a folder by.
fn icb_key(meta: &MetaMap, icb_lba: u32) -> u64 {
    (u64::from(meta.start()) << 32) | u64::from(icb_lba)
}

// The directory-tree walk (up to MAX_DIR_DEPTH) and what it has spent of its tree-wide caps.
pub(super) struct Walk<'a> {
    reader: &'a mut dyn SectorSource,
    meta: &'a MetaMap,
    read_leaf_sizes: bool,
    // FIDs visited, and sectors read.
    budget: usize,
    dir_sectors: u32,
    // The folders opened, to detect ICB-LBA cycles.
    visited: HashSet<u64>,
    // The File Entry block of each folder whose files are left out.
    pub(super) incomplete: Vec<u32>,
}

impl<'a> Walk<'a> {
    pub(super) fn new(
        reader: &'a mut dyn SectorSource,
        meta: &'a MetaMap,
        read_leaf_sizes: bool,
    ) -> Self {
        Walk {
            reader,
            meta,
            read_leaf_sizes,
            budget: 0,
            dir_sectors: 0,
            visited: HashSet::new(),
            incomplete: Vec::new(),
        }
    }

    // The tree from the root directory's ICB. The root counts as visited, so that any FID pointing
    // back to it is detected as a cycle immediately.
    pub(super) fn root(&mut self, root_lba: u32) -> Result<DirEntry> {
        self.visited.insert(icb_key(self.meta, root_lba));
        self.directory(root_lba, "", 0)
    }

    // Whether `e` is damage that costs the walk one entry, within its caps; charges what it costs.
    fn absorbs(&mut self, e: &Error) -> bool {
        is_damage(e)
            && self.budget <= MAX_TOTAL_DIR_ENTRIES
            && charge_dir_sectors(&mut self.dir_sectors, damage_cost(e), self.meta).is_ok()
    }

    fn directory(&mut self, meta_lba: u32, name: &str, depth: u32) -> Result<DirEntry> {
        // Read ICB for this directory
        let entry = FileEntry::read(self.reader, self.meta.to_abs(meta_lba)?)?;
        let icb_abs = entry.abs;

        // What was read is no folder's File Entry. Below the root that costs the folder alone
        // (logged as a broken chain), and not what a drive that gives no answer costs
        // (`damage_cost`).
        let broken = || match depth {
            0 => Error::unread(icb_abs),
            _ => Error::UdfAdChainTooLong,
        };

        // Only tag 261/266 can be a dir's ICB; any other tag must fail: the caller lists the
        // folder empty and marks it incomplete. `read_icb_extents` is equally strict for files.
        if !entry.is_entry() {
            return Err(broken());
        }

        // EMBEDDED (AD type 3): FIDs are the descriptor field itself, not an extent.
        // Decoding it as a length/LBA pair would enumerate an unrelated sector,
        // silently yielding an EMPTY directory instead of an error.
        let dir_data = if entry.embeds() {
            entry.field().map_err(|_| broken())?.to_vec()
        } else {
            // Out-of-line: the FID list may span several ADs (only type 0 holds FIDs). Gather
            // every recorded extent into one buffer, following type-3 continuations.
            let mut seen_aeds: Vec<u32> = Vec::new();
            let mut chain = entry.chain(&mut seen_aeds);
            // The ICB's own allocation-descriptor field must fit inside its 2048-byte
            // sector: a disc-controlled L_EA large enough to push the first
            // descriptor past the sector end is corruption, not an out-of-bounds read.
            if chain.left > 0 && chain.at.saturating_add(chain.size) > SECTOR_BYTES {
                return Err(broken());
            }
            let meta = self.meta;
            let mut dir_data: Vec<u8> = Vec::new();
            let mut sectors_read: u32 = 0;
            while let Some(extent) = chain.next_extent(self.reader, |rel| {
                charge_dir_sectors(&mut self.dir_sectors, 1, meta)?;
                meta.to_abs(rel)
            })? {
                // Types 1/2 are unrecorded (4/14.14.1.1): no FID data there.
                if !extent.recorded {
                    continue;
                }
                // Bound total sectors READ (not bytes kept): each tiny extent still
                // costs a whole sector, and its length is a disc-controlled 30-bit value.
                let sector_count = extent.len.div_ceil(SECTOR_BYTES as u32);
                sectors_read = sectors_read.saturating_add(sector_count);
                if sectors_read > MAX_DIR_BYTES / SECTOR_BYTES as u32 {
                    return Err(Error::unread(meta.start()));
                }
                charge_dir_sectors(&mut self.dir_sectors, sector_count, meta)?;
                let base = dir_data.len();
                dir_data.resize(base + sector_count as usize * SECTOR_BYTES, 0);
                for (s, out) in (0u32..).zip(dir_data[base..].chunks_mut(SECTOR_BYTES)) {
                    let rel = (extent.lba.checked_add(s)).ok_or(Error::unread(meta.start()))?;
                    read_sector(self.reader, meta.to_abs(rel)?, out)?;
                }
                // Drop the sector padding so the next extent's FIDs follow directly.
                dir_data.truncate(base + extent.len as usize);
            }
            if chain.overran {
                tracing::warn!(target: "freemkv::udf", icb_abs, "directory's extent list overruns its sector; its files may be missing");
                self.incomplete.push(meta_lba);
            }
            dir_data
        };

        // Parse File Identifier Descriptors. `dir_data` holds exactly the declared
        // FID bytes (padding truncated above), so its length bounds the walk.
        let dir_end = dir_data.len();
        let info = entry.info_length();
        let declared = fid_list_len(&entry, dir_end);
        if info > dir_end as u64 {
            tracing::warn!(target: "freemkv::udf", icb_abs, info, held = dir_end, "directory's extents hold less than its information length; its files may be missing");
            self.incomplete.push(meta_lba);
        }
        let mut entries = Vec::new();
        let mut pos = 0;
        let mut at_zero = false;
        let mut last: Option<(usize, usize)> = None;
        // Entries the list names that cannot be listed.
        let (mut nameless, mut repeated) = (0usize, 0usize);

        // The list ends at its information length. `<=`: a header ending exactly at `dir_end` is
        // fully present. A name spilling past `dir_end` is corruption and is handled below.
        while pos < declared && pos + Fid::HEADER <= dir_end {
            let fid = Fid::at(&dir_data, pos);
            // Zero is trailing padding; anything else inside the declared length is corruption.
            if fid.tag == 0 {
                at_zero = true;
                break;
            }
            let listed = !fid.passed_over() && !fid.name.is_empty();
            let corrupt = match fid.tag {
                Fid::TAG if listed && fid.name.end > dir_end => Some("name overruns FID data"),
                Fid::TAG => None,
                _ => Some("bad FID tag"),
            };
            if let Some(what) = corrupt {
                tracing::warn!(target: "freemkv::udf", fid_tag = fid.tag, icb_abs, "corrupt directory: {what}");
                self.incomplete.push(meta_lba);
                // A subdirectory lists empty; the root keeps what parsed before the damage.
                if depth > 0 {
                    entries.clear();
                }
                break;
            }
            last = Some((pos, fid.name.end - pos));
            pos = fid.next;
            if !listed {
                continue;
            }
            let name = parse_udf_name(&dir_data[fid.name]);
            if name.is_empty() {
                nameless += 1;
                continue;
            }
            // Global entry budget: abort if a crafted disc tries to
            // enumerate an astronomically large tree.
            self.budget = self.budget.saturating_add(1);
            if self.budget > MAX_TOTAL_DIR_ENTRIES {
                return Err(Error::unread(self.meta.start()));
            }

            let icb_lba = fid.icb_lba;
            let is_dir = (fid.flags & 0x02) != 0;
            // Leaf FEs are read only for sizes, which only `read_name_patches` omits. A damaged
            // File Entry costs this entry only: a file of unknown size, or an empty folder.
            let size = match self.read_leaf_sizes || is_dir {
                true => read_file_size(self.reader, self.meta, icb_lba),
                false => Ok(0),
            };
            let unread = match &size {
                Err(e) if self.absorbs(e) => {
                    tracing::warn!(target: "freemkv::udf", ?name, icb_lba, code = e.code(), "File Entry unreadable; size unknown, listed as 0");
                    true
                }
                _ => false,
            };
            let mut child = DirEntry {
                name,
                is_dir,
                meta_lba: icb_lba,
                size: if unread { 0 } else { size? },
                entries: Vec::new(),
            };
            if is_dir && (unread || depth >= MAX_DIR_DEPTH) {
                if !unread {
                    tracing::warn!(target: "freemkv::udf", icb_lba, "folder nested too deep: its files are not listed");
                }
                self.incomplete.push(icb_lba);
            } else if is_dir && !self.visited.insert(icb_key(self.meta, icb_lba)) {
                // Cycle guard: an ICB LBA already opened as a directory (self-referential or
                // cross-linked dirs) keeps its name, and is not walked again.
                repeated += 1;
            } else if is_dir {
                // The depth cap guards against pathological nesting on a corrupt disc while
                // covering real BD-ROM nesting (e.g. BDMV/BACKUP/BDJO/*.bdjo is 3 levels deep).
                match self.directory(icb_lba, &child.name, depth + 1) {
                    Ok(subdir) => child = subdir,
                    // Lose only this folder, as Linux/libudfread do. The tree-wide caps
                    // still end the walk.
                    Err(e) if matches!(e, Error::UdfAdChainTooLong) || self.absorbs(&e) => {
                        tracing::warn!(target: "freemkv::udf", code = e.code(), icb_lba, "subdirectory listed empty");
                        self.incomplete.push(icb_lba);
                    }
                    Err(e) => return Err(e),
                }
            }
            entries.push(child);
        }

        // Where the last entry starts, when its CRC proves all of it was read.
        let proven = last.and_then(|(at, len)| {
            let entry = dir_data.get(at..at + len)?;
            let crc_len = usize::from(le16(entry, 10));
            (crc_len > 0 && 16 + crc_len >= len && rename::tag_intact(&dir_data[at..], crc_len))
                .then_some(at)
        });

        // An entry whose header the end of the list cuts off. Zeros, and bytes past the information
        // length, are padding.
        let cut = pos < declared
            && pos + Fid::HEADER > dir_end
            && dir_data[pos..declared].starts_with(&Fid::TAG.to_le_bytes());
        if cut || nameless > 0 || repeated > 0 {
            tracing::warn!(target: "freemkv::udf", icb_abs, cut, nameless, repeated, "directory names files that cannot be listed; they are missing from every copy");
            self.incomplete.push(meta_lba);
        }

        if list_lost_a_sector(&dir_data[..declared], pos, at_zero, proven) {
            tracing::warn!(target: "freemkv::udf", icb_abs, pos, "directory list breaks off in a blank sector; files after it are missing from every copy");
            self.incomplete.push(meta_lba);
        }

        Ok(DirEntry {
            name: name.to_string(),
            is_dir: true,
            meta_lba,
            size: declared as u64,
            entries,
        })
    }
}

/// Read file size (info_length) from a File Entry (261) or Extended File Entry (266) ICB.
fn read_file_size(reader: &mut dyn SectorSource, meta: &MetaMap, meta_lba: u32) -> Result<u64> {
    let entry = FileEntry::read(reader, meta.to_abs(meta_lba)?)?;
    if entry.is_entry() {
        return Ok(entry.info_length());
    }
    // The entry stays listed; its real size is unknown, and every read of it fails.
    tracing::warn!(target: "freemkv::udf", tag = entry.tag(), sector = entry.abs, "File Entry unreadable (bad tag); size unknown, listed as 0");
    Ok(0)
}
