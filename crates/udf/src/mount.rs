//! Mounting: the anchor, the volume descriptor sequence, the metadata partition and the
//! File Set Descriptor.

use super::directory::Walk;
use super::extents::MetaMap;
use super::names::parse_dstring;
use super::rename::tag_intact;
use super::{
    DirEntry, Partition, UdfFs, VDS_FALLBACK_START, VDS_MAX_SECTORS, VDS_MIN_SECTORS, read_sector,
};
use crate::bytes::{le16, le32, le64};
use crate::error::{Error, Result};
use crate::{Fault, SECTOR_BYTES, SECTOR_BYTES_U64, SectorRead};
use std::collections::HashSet;

#[derive(Debug, Clone, Copy)]
pub(super) struct MetadataMirror {
    pub(super) location: u32,
    pub(super) duplicated: bool,
}

/// The usual sector of the anchor, which says where the volume is described (ECMA-167 3/8.4.2.1).
pub const ANCHOR_LBA: u32 = 256;

/// Whether `sector` starts with the anchor's descriptor tag (2).
fn has_anchor_tag(sector: &[u8]) -> bool {
    sector.starts_with(&[2, 0])
}

// The Anchor Volume Descriptor Pointer and its sector. ECMA-167 3/8.4.2.1 records it at two or
// more of 256, N-256 and N (N the last sector): the others are tried when 256 has none.
fn read_anchor(reader: &mut dyn SectorRead, capacity: u32) -> Result<(u32, [u8; SECTOR_BYTES])> {
    let mut avdp = [0u8; SECTOR_BYTES];
    let first = match read_sector(reader, ANCHOR_LBA, &mut avdp) {
        Ok(()) if has_anchor_tag(&avdp) => return Ok((ANCHOR_LBA, avdp)),
        // Read fine, no anchor: not a UDF disc unless a backup says otherwise.
        Ok(()) => Error::NotUdf,
        Err(e) if e.ends(reader) => return Err(e),
        Err(e) => e,
    };
    let last = capacity.saturating_sub(1);
    for lba in [last.saturating_sub(256), last] {
        // A backup names its own sector; file data at the end of a non-UDF image does not.
        if lba <= ANCHOR_LBA {
            continue;
        }
        let read = match read_sector(reader, lba, &mut avdp) {
            Err(e) if e.ends(reader) => return Err(e),
            read => read.is_ok(),
        };
        if read && has_anchor_tag(&avdp) && avdp[12..16] == lba.to_le_bytes() {
            tracing::warn!(target: "udf", lba, error = %first, "anchor at sector 256 unusable; using a backup anchor");
            return Ok((lba, avdp));
        }
    }
    Err(first)
}

/// A descriptor of the volume, as [`volume_descriptors`] gives it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum VolumeDescriptor {
    /// The names of the volume.
    Primary {
        /// The Volume Identifier.
        volume_id: String,
        /// The Volume Set Identifier, as recorded.
        volume_set_id: [u8; 128],
    },
    /// Where a partition is.
    Partition,
    /// How the partitions make a file system.
    LogicalVolume,
}

/// The intact descriptors of the main sequence, or of its `reserve` copy (ECMA-167 3/8.4.2), in
/// their order and each with its sequence number. A mount needs the reserve only when the main one
/// is damaged; some programs write another name into it. Where more than one sector does not read,
/// or the drive gives no answer, the descriptors up to there.
pub fn volume_descriptors<R: SectorRead + ?Sized>(
    mut reader: &mut R,
    reserve: bool,
) -> Result<Vec<(u32, VolumeDescriptor)>> {
    let capacity = reader.capacity_sectors();
    let (_, avdp) = read_anchor(&mut reader, capacity)?;
    let at = if reserve { 24 } else { 16 };
    let sectors = le32(&avdp, at).div_ceil(SECTOR_BYTES as u32);
    let start = le32(&avdp, at + 4);
    let mut found = Vec::new();
    let mut lost = 0;
    for lba in start..start.saturating_add(sectors.min(VDS_MAX_SECTORS)) {
        let mut desc = [0u8; SECTOR_BYTES];
        if let Err(e) = read_sector(&mut reader, lba, &mut desc) {
            if gives_up(e.fault(&reader), &mut lost) {
                match e.ends(&reader) {
                    true => return Err(e),
                    false => break,
                }
            }
            continue;
        }
        if !tag_intact(&desc, le16(&desc, 10).into()) {
            continue;
        }
        let descriptor = match le16(&desc, 0) {
            1 => {
                let mut volume_set_id = [0; 128];
                volume_set_id.copy_from_slice(&desc[72..200]);
                VolumeDescriptor::Primary {
                    volume_id: parse_dstring(&desc[24..56]),
                    volume_set_id,
                }
            }
            5 => VolumeDescriptor::Partition,
            6 => VolumeDescriptor::LogicalVolume,
            8 => break,
            _ => continue,
        };
        found.push((le32(&desc, 16), descriptor));
    }
    Ok(found)
}

// Whether a descriptor sequence is given up after a failed read, and how many it `lost`. One bad
// sector costs one descriptor. More, or a drive that gives no answer, cost a timeout each: the
// sequence has a copy.
fn gives_up(fault: Option<Fault>, lost: &mut u32) -> bool {
    *lost += 1;
    *lost > 1 || fault != Some(Fault::Sector)
}

// Mounts the volume. A `scan` reads leaf file sizes and takes the recorded backups; a mount for
// renaming does neither. A backup anchor needs the source's size, so `capacity` 0 tries none.
pub(super) fn mount(
    reader: &mut dyn SectorRead,
    scan: bool,
    capacity: u32,
    partition: Partition,
) -> Result<UdfFs> {
    let mut fs = volume(reader, scan, capacity, partition)?;
    fs.read_tree(reader, scan)?;
    Ok(fs)
}

impl UdfFs {
    /// The second half of a mount, after [`open_volume`]: the root directory and the tree below
    /// it. A `scan` reads leaf file sizes too.
    #[doc(hidden)]
    pub fn read_tree<R: SectorRead + ?Sized>(
        &mut self,
        mut reader: &mut R,
        scan: bool,
    ) -> Result<()> {
        let mut walk = Walk::new(&mut reader, &self.meta, scan);
        let root = walk.root(self.root.meta_lba)?;
        self.incomplete = walk.incomplete.into_iter().collect();
        self.root = root;
        Ok(())
    }
}

/// The mount up to the tree: the volume structures and the root directory's ICB. A caller can
/// prefetch the metadata partition before [`UdfFs::read_tree`].
pub fn open_volume<R: SectorRead + ?Sized>(
    mut reader: &mut R,
    scan: bool,
    capacity: u32,
) -> Result<UdfFs> {
    volume(&mut reader, scan, capacity, Partition::Named)
}

// What one Volume Descriptor Sequence holds, the newest of each (ECMA-167 3/8.4.3).
#[derive(Default)]
struct Sequence {
    // The names of the volume and of its set.
    names: Option<(String, [u8; 128])>,
    // The Logical Volume Descriptor.
    lvd: Option<[u8; SECTOR_BYTES]>,
    // Each partition: (number, sequence number, start). UDF 2.50 allows two.
    parts: Vec<(u16, u32, u32)>,
    // How many sectors did not read or are damaged, and whether that ended it.
    lost: u32,
    given_up: bool,
}

impl Sequence {
    // Puts the last error of a sector that did not read in `failed`. `Err` once reading is over.
    fn read(
        reader: &mut dyn SectorRead,
        (start, sectors): (u32, u32),
        failed: &mut Option<Error>,
    ) -> Result<Self> {
        let mut found = Sequence::default();
        let (mut newest, mut seen) = ([0u32; 2], [false; 2]);
        for lba in start..start.saturating_add(sectors) {
            let mut desc = [0u8; SECTOR_BYTES];
            if let Err(e) = read_sector(reader, lba, &mut desc) {
                if e.ends(reader) {
                    return Err(e);
                }
                found.given_up = gives_up(e.fault(reader), &mut found.lost);
                *failed = Some(e);
                if found.given_up {
                    break;
                }
                continue;
            }
            let seq = le32(&desc, 16);
            let kind = match le16(&desc, 0) {
                1 => 0,
                6 => 1,
                // Another partition's descriptor supersedes nothing.
                5 => {
                    let (number, start) = (le16(&desc, 22), le32(&desc, 188));
                    // None starts at sector 0: that descriptor is damaged, and as good as lost.
                    if start == 0 {
                        found.lost += 1;
                        continue;
                    }
                    found.parts.retain(|p| p.0 != number || p.1 > seq);
                    if !found.parts.iter().any(|p| p.0 == number) {
                        found.parts.push((number, seq, start));
                    }
                    continue;
                }
                // The Terminating Descriptor.
                8 => break,
                _ => continue,
            };
            // Behind a lost sector, which may have been the end, the reserve may follow.
            if seq < newest[kind] || (found.lost > 0 && seq == newest[kind] && seen[kind]) {
                continue;
            }
            (newest[kind], seen[kind]) = (seq, true);
            if kind == 0 {
                let mut set = [0; 128];
                set.copy_from_slice(&desc[72..200]);
                found.names = Some((parse_dstring(&desc[24..56]), set));
            } else {
                found.lvd = Some(desc);
            }
        }
        Ok(found)
    }

    // Takes from `other`, a later candidate, what is missing here. A Logical Volume Descriptor
    // counts with the partitions beside it.
    fn add(&mut self, mut other: Sequence) {
        let names = self.names.take().or(other.names.take());
        if self.lvd.is_none() && other.lvd.is_some() {
            std::mem::swap(self, &mut other);
        }
        self.names = names;
        // The last partition may be asked for. What is added goes first, except where a sector was
        // lost and the other sequence has all that is here: then the order is that of this copy.
        let own = std::mem::take(&mut self.parts);
        let of = |parts: &[(u16, u32, u32)], n: u16| parts.iter().find(|p| p.0 == n).copied();
        let copy = self.lost > 0 && own.iter().all(|p| of(&other.parts, p.0).is_some());
        let (more, order) = match copy {
            true => (&own, &other.parts),
            false => (&other.parts, &own),
        };
        self.parts = (more.iter().filter(|p| of(order, p.0).is_none()))
            .chain(order)
            .map(|p| of(&own, p.0).unwrap_or(*p))
            .collect();
    }

    // The number of the `wanted` partition: the Logical Volume Descriptor's map names it (ECMA-167
    // 3/10.7.2), or the caller does.
    fn number(&self, wanted: Partition) -> Option<u16> {
        let by_map =
            |lvd: &[u8; SECTOR_BYTES]| (lvd[440] == 1 && lvd[441] == 6).then(|| le16(lvd, 444));
        match wanted {
            Partition::Named => self.lvd.as_ref().and_then(by_map),
            Partition::Last => None,
            Partition::Number(n) => Some(n),
        }
    }

    // Where the `wanted` partition starts, and whether it is surely that one, as it has the number.
    fn partition(&self, wanted: Partition) -> Option<(u32, bool)> {
        let number = self.number(wanted);
        let sure = self.parts.iter().find(|p| Some(p.0) == number);
        let last = (self.parts.last()).filter(|_| !matches!(wanted, Partition::Number(_)));
        Some((sure.or(last)?.2, sure.is_some()))
    }
}

fn volume(
    reader: &mut dyn SectorRead,
    scan: bool,
    capacity: u32,
    partition: Partition,
) -> Result<UdfFs> {
    // Step 1: Anchor Volume Descriptor Pointer
    let (anchor, avdp) = read_anchor(reader, capacity)?;
    let mut mount_ranges = vec![(anchor, 1)];

    // Step 2: the Volume Descriptor Sequence (ECMA-167 3/10.2.1): the anchor's main extent, the
    // customary sector 32, then the anchor's reserve. A recorded extent counts only if its shape
    // is valid (>= 16 sectors, non-zero, non-wrapping).
    let extent = |at: usize| {
        let len = le32(&avdp, at);
        let lba = le32(&avdp, at + 4);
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

    let mut metadata_size_bytes: u32 = 0;
    // A read fault inside a sweep must not abort before the next candidate is
    // tried, but it must not vanish either: if no candidate yields a partition,
    // the fault is the honest answer rather than "not a UDF disc".
    let mut sweep_err = None;
    let mut mirror_err = None;

    let mut volume = Sequence::default();
    let (mut given_up, mut lost) = (Vec::new(), false);
    let mut candidates = std::collections::VecDeque::from(candidates);
    while let Some(candidate) = candidates.pop_front() {
        // It would end at the same sector, perhaps after another long timeout.
        if given_up.contains(&candidate.0) {
            continue;
        }
        mount_ranges.push(candidate);
        let sequence = Sequence::read(reader, candidate, &mut sweep_err)?;
        if sequence.given_up {
            given_up.push(candidate.0);
        }
        // A whole sequence makes up for what another one lost.
        let whole = sequence.lvd.is_some() && !sequence.parts.is_empty();
        lost = sequence.lost > 0 || (lost && !whole);
        // Then the reserve is the better source: any other disc's rest may be at sector 32.
        if lost && reserve.is_some() && candidates.back().copied() == reserve {
            candidates.rotate_right(1);
        }
        volume.add(sequence);
        // After a lost sector only what is surely there is enough: a later candidate may have the
        // rest. A fault is only surfaced below where the disc would otherwise read as not UDF.
        let enough = match volume.partition(partition) {
            Some((_, sure)) => volume.lvd.is_some() && (!lost || sure && volume.names.is_some()),
            None => false,
        };
        if enough {
            if Some(candidate) == reserve && Some(candidate) != recorded {
                tracing::warn!(target: "udf", lba = candidate.0, "main volume descriptor sequence damaged; using the reserve");
            }
            break;
        }
    }

    // Where a sector was lost, a partition of another number is not the one asked for.
    let wrong = |sure: bool| lost && !sure && volume.number(partition).is_some();
    let partition_start = match volume.partition(partition) {
        Some((start, sure)) if !wrong(sure) => start,
        // A failed read may work the next time; only sectors that did read make it no UDF disc.
        _ => return Err(sweep_err.unwrap_or(Error::NotUdf)),
    };
    let (volume_id, volume_set_id) = volume.names.unwrap_or((String::new(), [0; 128]));
    // Logical Volume Contents Use: FSD long_ad (length @248, block @252).
    let fsd_block = (volume.lvd.as_ref().map(|lvd| le32(lvd, 252))).filter(|&b| b != 0);

    // Step 3: the LVD's partition maps. A BD-ROM's (UDF 2.50) Type 2 "*UDF Metadata Partition" map
    // names the block of the Metadata File's File Entry; block 0 of the partition is the fallback.
    // Without one (older UDF: a single partition map) the physical partition is used directly.
    let mut meta = MetaMap::contiguous(partition_start);
    let mut meta_file_entry: Option<u32> = None;
    let mut meta_mirror = None;
    let lvd = volume
        .lvd
        .filter(|lvd| le32(lvd, 268) >= 2)
        .unwrap_or([0; SECTOR_BYTES]);
    // The partition maps start at offset 440: map 0 = Type 1 (physical), map 1 = Type 2 (metadata).
    let pm1_len = usize::from(lvd[441]);
    let pm2_map = 440 + pm1_len;
    if pm1_len > 0 && lvd.get(pm2_map) == Some(&2) {
        // UDF 2.50 2.2.10: trust offset 40 only for "*UDF Metadata Partition";
        // still try block 0 as fallback. Retain the relative mirror locator
        // even if adding the physical partition start would overflow.
        if metadata_partition_map(&lvd, pm2_map) {
            meta_mirror = Some(MetadataMirror {
                location: le32(&lvd, pm2_map + 44),
                duplicated: lvd[pm2_map + 58] & 1 != 0,
            });
        }
        let recorded =
            metadata_file_location(&lvd, pm2_map).and_then(|loc| partition_start.checked_add(loc));
        let mut meta_icb = [0u8; SECTOR_BYTES];
        // A failed read is kept: it is no proof that there is no File Entry.
        let mut last_err = None;
        let located = recorded.map(|l| (l, true));
        // The File Entry's sector, and what it says.
        let mut found = None;
        for (cand, by_map) in located.into_iter().chain([(partition_start, false)]) {
            let read = read_sector(reader, cand, &mut meta_icb).and_then(|()| {
                // 261 only where the map points: a plain File Entry may sit at block 0.
                let tag = le16(&meta_icb, 0);
                if tag != 266 && !(tag == 261 && by_map) {
                    return Ok(None);
                }
                decode_metadata_file_extents(&meta_icb, partition_start, cand, false).map(Some)
            });
            match read {
                Ok(Some(file)) => {
                    found = Some((cand, file));
                    break;
                }
                Ok(None) => {}
                Err(e) if e.ends(reader) => return Err(e),
                Err(e) => last_err = Some(e),
            }
        }
        // UDF 2.50 2.2.10: the Metadata Mirror File describes the same partition.
        let mirror = meta_mirror
            .filter(|m| scan && !matches!(m.location, 0 | u32::MAX))
            .and_then(|m| partition_start.checked_add(m.location));
        if found.is_none()
            && let Some(lba) = mirror
        {
            let mut icb = [0u8; SECTOR_BYTES];
            let read = read_sector(reader, lba, &mut icb).and_then(|()| match le16(&icb, 0) {
                261 | 266 => {
                    decode_metadata_file_extents(&icb, partition_start, lba, false).map(Some)
                }
                _ => Ok(None),
            });
            match read {
                Ok(Some(file)) => {
                    tracing::warn!(target: "udf", lba, "Metadata File Entry unusable; using the metadata mirror");
                    found = Some((lba, file));
                }
                Ok(None) => {}
                Err(e) if e.ends(reader) => return Err(e),
                Err(e) => mirror_err = Some(e),
            }
        }
        if found.is_none()
            && let Some(e) = last_err
        {
            return Err(e);
        }

        if let Some((lba, file)) = found {
            metadata_size_bytes = file.first_bytes;
            meta = file.map;
            meta_file_entry = Some(lba);
        } else if meta_icb.iter().all(|&b| b == 0)
            && let Some(start) =
                locate_metadata_by_fsd(reader, partition_start, fsd_block.unwrap_or(0))?
        {
            // An all-zero File Entry was never recorded: images of freemkv 1.8.0 to 1.8.4 lack it.
            // The partition is found by its File Set Descriptor.
            tracing::warn!(
                target: "udf",
                metadata_start = start,
                "Metadata File Entry is unrecorded; metadata partition located by its File Set Descriptor"
            );
            meta = MetaMap::contiguous(start);
        }
    }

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
            Ok(abs) if le16(&fsd, 0) == 256 => {
                mount_ranges.push((abs, 1));
                fsd_found = true;
                break;
            }
            Ok(_) => {}
            Err(e) if e.ends(reader) => return Err(e),
            Err(e) => fsd_err = Some(e),
        }
    }
    if !fsd_found {
        // A read fault is transient; "read fine, no FSD" is structurally not UDF.
        let fault = fsd_err.or(mirror_err).or(sweep_err);
        return Err(fault.unwrap_or(Error::NotUdf));
    }

    // Root Directory ICB: long_ad at FSD offset 400
    // long_ad = extent_length(4) + extent_location: lba(4) + part_ref(2) + impl_use(6)
    let root_lba = le32(&fsd, 404);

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
        volume_set_id,
        partition_start,
        meta,
        metadata_sectors,
        meta_file_lba: meta_file_entry,
        meta_mirror,
        mount_ranges,
        incomplete: HashSet::new(),
    })
}

// How far past the partition start a staged image's File Set Descriptor is searched for.
const FSD_SEARCH_SECTORS: u32 = 4096;

// The metadata partition's start, from a File Set Descriptor (tag 256) whose tag location
// (ECMA-167 3/7.2.8: the descriptor's own logical block) is `fsd_block`; contiguous from
// there. Only sectors at or after the partition start are searched. `None` if not found.
fn locate_metadata_by_fsd(
    reader: &mut dyn SectorRead,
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
        let read = reader.read_sectors(lba, &mut buf[..bytes], false);
        let held = read.map_err(Error::Read)?.min(bytes);
        for (i, s) in (0u32..).zip(buf[..held].as_chunks::<SECTOR_BYTES>().0) {
            if le16(s, 0) == 256 && le32(s, 12) == fsd_block {
                return Ok((lba + i).checked_sub(fsd_block));
            }
        }
        // The image ends here.
        if held < bytes {
            break;
        }
        lba += n;
    }
    Ok(None)
}

// Where the metadata partition is by its Metadata File, and the bytes of its first extent.
#[derive(Debug)]
pub(super) struct MetadataFile {
    // It has at least one extent.
    pub(super) map: MetaMap,
    pub(super) first_bytes: u32,
}

// Only recorded (type 0) ADs hold metadata. Reading (not `bounded`) keeps its historical permissive
// prefix; write targets require declared AD bounds and whole sectors within the file's length.
pub(super) fn decode_metadata_file_extents(
    fe: &[u8; SECTOR_BYTES],
    partition_start: u32,
    fe_lba: u32,
    bounded: bool,
) -> Result<MetadataFile> {
    let bad = Error::unread(fe_lba);
    let ea_at = match le16(fe, 0) {
        261 => 168,
        266 => 208,
        _ if bounded => return Err(bad),
        _ => 208,
    };
    let l_ea = le32(fe, ea_at) as usize;
    let l_ad = le32(fe, ea_at + 4) as usize;
    let ad_type = fe[34] & 0x07;
    let ad_size = match ad_type {
        0 => 8,
        1 => 16,
        3 => return Err(bad),
        _ if bounded => return Err(bad),
        2 => 20,
        _ => 8,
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
    let mut remaining = le64(fe, 56) / SECTOR_BYTES as u64;
    let mut extents = Vec::new();
    let mut first_bytes = 0;
    let mut open = !bounded;
    for i in 0..n {
        let o = ad_off + i * ad_size;
        let raw = le32(fe, o);
        let len = raw & 0x3FFF_FFFF;
        // Metadata lives only in recorded (type 0) ADs: a bad first AD is fatal, a later one ends
        // the map, and the blocks behind it are not where the last extent runs on.
        if raw >> 30 != 0 {
            if i == 0 {
                return Err(bad);
            }
            open &= len == 0;
            break;
        }
        if len == 0 && i > 0 {
            break;
        }
        let lba_off = if ad_size == 20 { o + 12 } else { o + 4 };
        let pos = le32(fe, lba_off);
        let abs = partition_start
            .checked_add(pos)
            .ok_or(Error::unread(partition_start))?;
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
    Ok(MetadataFile {
        map: MetaMap { extents, open },
        first_bytes,
    })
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
    Some(le32(lvd, map + 40))
}

pub(super) fn metadata_partition_map(lvd: &[u8; SECTOR_BYTES], map: usize) -> bool {
    metadata_file_location(lvd, map).is_some() && lvd[map] == 2 && lvd[map + 1] == 64
}
