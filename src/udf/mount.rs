//! Mounting: the anchor, the volume descriptor sequence, the metadata partition and the
//! File Set Descriptor.

use super::directory::walk_directory;
use super::extents::MetaMap;
use super::names::parse_dstring;
use super::{DirEntry, UdfFs, VDS_FALLBACK_START, VDS_MAX_SECTORS, VDS_MIN_SECTORS, read_sector};
use crate::consts::{SECTOR_BYTES, SECTOR_BYTES_U64};
use crate::error::{Error, Result};
use crate::sector::SectorSource;
use std::collections::HashSet;

#[derive(Debug, Clone, Copy)]
pub(super) struct MetadataMirror {
    pub(super) location: u32,
    pub(super) duplicated: bool,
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
pub(super) fn mount(reader: &mut dyn SectorSource, scan: bool, capacity: u32) -> Result<UdfFs> {
    let mut fs = open_volume(reader, scan, capacity)?;
    fs.read_tree(reader, scan)?;
    Ok(fs)
}

impl UdfFs {
    // Reads the root directory and the tree below it. A `scan` reads leaf file sizes too.
    pub(super) fn read_tree(&mut self, reader: &mut dyn SectorSource, scan: bool) -> Result<()> {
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
pub(super) fn open_volume(
    reader: &mut dyn SectorSource,
    scan: bool,
    capacity: u32,
) -> Result<UdfFs> {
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
pub(super) fn decode_metadata_file_extents(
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
pub(super) fn metadata_file_location(lvd: &[u8; SECTOR_BYTES], map: usize) -> Option<u32> {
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

pub(super) fn metadata_partition_map(lvd: &[u8; SECTOR_BYTES], map: usize) -> bool {
    metadata_file_location(lvd, map).is_some() && lvd[map] == 2 && lvd[map + 1] == 64
}
