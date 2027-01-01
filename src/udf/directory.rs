//! The directory-tree walk: File Identifier Descriptors, its limits and what damage costs it.

use super::extents::{MetaMap, read_aed};
use super::names::parse_udf_name;
use super::{DirEntry, MAX_DIR_BYTES, read_sector, rename};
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

// Blocks of allocation descriptors followed for one file or folder.
pub(super) const MAX_AD_BLOCKS: usize = 256;

// Charges `n` sectors to a walk's cap on directory and descriptor sectors.
pub(super) fn charge_dir_sectors(dir_sectors: &mut u32, n: u32, meta: &MetaMap) -> Result<()> {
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

// The File Entry's information length (ECMA-167 4/14.9, 4/14.17).
pub(super) fn info_length(icb: &[u8; SECTOR_BYTES]) -> u64 {
    u64::from_le_bytes([
        icb[56], icb[57], icb[58], icb[59], icb[60], icb[61], icb[62], icb[63],
    ])
}

// Bytes of a directory's `have` that are its list: what lies past the information length is
// padding. 0 states none.
pub(super) fn fid_list_len(icb: &[u8; SECTOR_BYTES], have: usize) -> usize {
    match usize::try_from(info_length(icb)).unwrap_or(usize::MAX) {
        0 => have,
        n => n.min(have),
    }
}

// Recursive UDF directory-tree walk (up to MAX_DIR_DEPTH); `budget` caps FIDs visited
// tree-wide, `dir_sectors` caps sectors read tree-wide, `visited` detects ICB-LBA cycles,
// `incomplete` gets the File Entry block of each folder whose files are left out.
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
