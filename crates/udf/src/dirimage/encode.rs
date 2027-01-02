//! ECMA-167 / UDF 1.02 descriptor encoder.
//!
//! Turns a [`Layout`] — a directory tree with every
//! ICB, directory-data and file-data block already assigned — into the set
//! of metadata sectors a real UDF volume would carry. A pure function from
//! layout to sectors; nothing here touches the filesystem.
//!
//! What is emitted, in volume order:
//!
//! ```text
//! sector                  descriptor
//! 16, 17, 18              Volume Recognition Sequence: BEA01, NSR02, TEA01
//! 32…                     Main VDS — PVD, IUVD, PD, LVD, USD, TD
//! 48…                     Reserve VDS (byte-identical but for tag locations)
//! 64, 65                  Logical Volume Integrity Sequence — LVID, TD
//! 256                     Anchor Volume Descriptor Pointer
//! part_start + 0, +1      File Set Descriptor, TD
//! part_start + …          File Entries (ICBs) and directory data (FIDs)
//! last sector             Anchor Volume Descriptor Pointer (copy)
//! ```

use super::layout::{DirNode, Layout};
use crate::error::{Error, Result};
use crate::image::{descriptor_crc16 as crc16, tag_checksum};
use std::collections::BTreeMap;

pub(super) use crate::SECTOR_BYTES as SECTOR;

/// Descriptor version recorded in every tag. 2 = ECMA-167 2nd edition, which
/// is what UDF revisions up to and including 2.00 require.
const DESC_VERSION: u16 = 2;

/// UDF revision recorded in the domain EntityID suffix (1.02, BCD-ish u16).
const UDF_REVISION: u16 = 0x0102;

/// The synthesized metadata: absolute LBA → sector contents. Data sectors are
/// NOT here; they are served from the backing files.
pub(super) type MetaSectors = BTreeMap<u32, Box<[u8; SECTOR]>>;

// ECMA-167 descriptor CRC is CRC-16/XMODEM (zero seed, no reflection/XOR), not CCITT-FALSE.
// The tag covers buf[0..16]; tag_loc is absolute in volume space and partition-relative
// inside the partition. desc_len includes the tag.
fn finish_tag(buf: &mut [u8], tag_id: u16, tag_loc: u32, desc_len: usize) {
    buf[0..2].copy_from_slice(&tag_id.to_le_bytes());
    buf[2..4].copy_from_slice(&DESC_VERSION.to_le_bytes());
    let crc_len = desc_len - 16;
    let crc = crc16(&buf[16..desc_len]);
    buf[8..10].copy_from_slice(&crc.to_le_bytes());
    buf[10..12].copy_from_slice(&(crc_len as u16).to_le_bytes());
    buf[12..16].copy_from_slice(&tag_loc.to_le_bytes());
    buf[4] = tag_checksum(buf);
}

/// ECMA-167 1/7.2.1 charspec: type 0 (CS0) + "OSTA Compressed Unicode".
fn put_charspec(buf: &mut [u8]) {
    let id = b"OSTA Compressed Unicode";
    buf[1..1 + id.len()].copy_from_slice(id);
}

/// ECMA-167 1/7.4 EntityID: flags byte, 23 identifier bytes, 8 suffix bytes.
fn put_entity_id(buf: &mut [u8], id: &[u8], suffix: &[u8]) {
    buf[1..1 + id.len()].copy_from_slice(id);
    buf[24..24 + suffix.len()].copy_from_slice(suffix);
}

/// The `*OSTA UDF Compliant` domain EntityID suffix: UDF revision, domain
/// flags (0 = neither hard nor soft write-protected), reserved.
fn domain_suffix() -> [u8; 8] {
    let mut s = [0u8; 8];
    s[0..2].copy_from_slice(&UDF_REVISION.to_le_bytes());
    s
}

// No suffix: the image is made for no operating system (0 = undefined).
fn put_impl_id(buf: &mut [u8]) {
    put_entity_id(buf, b"*freemkv", &[]);
}

fn put_domain_id(buf: &mut [u8]) {
    put_entity_id(buf, b"*OSTA UDF Compliant", &domain_suffix());
}

/// OSTA CS0 d-string: a compression-ID byte, the characters, then the used
/// length in the FIELD'S LAST byte (ECMA-167 1/7.2.12 + UDF 2.1.3). An
/// all-zero field is the empty string.
pub(super) fn put_dstring(buf: &mut [u8], s: &str) {
    if s.is_empty() {
        return;
    }
    let encoded = encode_cs0(s);
    // Leave room for the trailing length byte.
    let room = buf.len() - 1;
    let n = encoded.len().min(room);
    buf[..n].copy_from_slice(&encoded[..n]);
    buf[buf.len() - 1] = n as u8;
}

// OSTA CS0: compression ID 8 (ASCII, one byte/char) else ID 16 (UTF-16BE). ASCII not Latin-1
// for the 8-bit form on purpose.
pub(super) fn encode_cs0(s: &str) -> Vec<u8> {
    if s.is_ascii() {
        let mut v = Vec::with_capacity(1 + s.len());
        v.push(8u8);
        v.extend_from_slice(s.as_bytes());
        v
    } else {
        let mut v = vec![16u8];
        for u in s.encode_utf16() {
            v.extend_from_slice(&u.to_be_bytes());
        }
        v
    }
}

/// ECMA-167 1/7.3 timestamp, 12 bytes: type 1, UTC. Always 1 January 2000, so that one folder
/// always gives the same image.
fn put_timestamp(buf: &mut [u8]) {
    buf[0..2].copy_from_slice(&0x1000u16.to_le_bytes());
    buf[2..4].copy_from_slice(&2000i16.to_le_bytes());
    buf[4] = 1;
    buf[5] = 1;
}

/// An extent: its length in bytes, then its block. An extent_ad (ECMA-167 3/7.1), a short_ad
/// (4/14.14.1) and a long_ad (4/14.14.2) in partition 0 all start so. The top two bits of an AD's
/// length are its type, 0 for recorded data.
fn put_ad(buf: &mut [u8], len_bytes: u32, lba: u32) {
    debug_assert!(len_bytes <= 0x3FFF_FFFF, "AD length must fit 30 bits");
    buf[0..4].copy_from_slice(&len_bytes.to_le_bytes());
    buf[4..8].copy_from_slice(&lba.to_le_bytes());
}

fn blank() -> Box<[u8; SECTOR]> {
    Box::new([0u8; SECTOR])
}

// ── Volume-space descriptors ────────────────────────────────────────────────

/// ECMA-167 2/9.1 Volume Structure Descriptor: the three-sector recognition
/// sequence an OS looks for before it will even consider the volume UDF.
fn volume_recognition(id: &[u8; 5]) -> Box<[u8; SECTOR]> {
    let mut s = blank();
    s[1..6].copy_from_slice(id);
    s[6] = 1; // structure version
    s
}

/// ECMA-167 3/10.1 Primary Volume Descriptor.
fn primary_volume(volume_id: &str, lba: u32, seq: u32) -> Box<[u8; SECTOR]> {
    let mut s = blank();
    s[16..20].copy_from_slice(&seq.to_le_bytes());
    put_dstring(&mut s[24..56], volume_id);
    s[56..58].copy_from_slice(&1u16.to_le_bytes()); // volume sequence number
    s[58..60].copy_from_slice(&1u16.to_le_bytes()); // max volume sequence number
    // UDF 2.2.2.1: level 2 for a volume set of one volume; the maximum stays 3.
    s[60..62].copy_from_slice(&2u16.to_le_bytes()); // interchange level
    s[62..64].copy_from_slice(&3u16.to_le_bytes()); // max interchange level
    s[64..68].copy_from_slice(&1u32.to_le_bytes()); // character set list
    s[68..72].copy_from_slice(&1u32.to_le_bytes()); // max character set list
    // UDF 2.2.2.5: the identifier starts with 8 characters that are unique. A fixed prefix will do
    // for a volume that never joins a set.
    put_dstring(&mut s[72..200], &format!("46524D4B{volume_id}"));
    put_charspec(&mut s[200..264]); // descriptor character set
    put_charspec(&mut s[264..328]); // explanatory character set
    put_timestamp(&mut s[376..388]);
    put_impl_id(&mut s[388..420]);
    finish_tag(&mut s[..], 1, lba, 512);
    s
}

/// ECMA-167 3/10.4 + UDF 2.2.7 Implementation Use Volume Descriptor
/// (`*UDF LV Info`), which the specification requires.
fn impl_use_volume(volume_id: &str, lba: u32, seq: u32) -> Box<[u8; SECTOR]> {
    let mut s = blank();
    s[16..20].copy_from_slice(&seq.to_le_bytes());
    put_entity_id(&mut s[20..52], b"*UDF LV Info", &domain_suffix());
    put_charspec(&mut s[52..116]); // LVI charset
    put_dstring(&mut s[116..244], volume_id); // logical volume identifier
    put_impl_id(&mut s[352..384]);
    finish_tag(&mut s[..], 4, lba, 512);
    s
}

/// ECMA-167 3/10.5 Partition Descriptor.
fn partition(part_start: u32, part_sectors: u32, lba: u32, seq: u32) -> Box<[u8; SECTOR]> {
    let mut s = blank();
    s[16..20].copy_from_slice(&seq.to_le_bytes());
    s[20..22].copy_from_slice(&1u16.to_le_bytes()); // partition flags: allocated
    put_entity_id(&mut s[24..56], b"+NSR02", &[]);
    // s[56..184] partition contents use = Partition Header Descriptor. All
    // zero: a read-only partition records no unallocated/freed space tables.
    s[184..188].copy_from_slice(&1u32.to_le_bytes()); // access type: read only
    s[188..192].copy_from_slice(&part_start.to_le_bytes());
    s[192..196].copy_from_slice(&part_sectors.to_le_bytes());
    put_impl_id(&mut s[196..228]);
    finish_tag(&mut s[..], 5, lba, 512);
    s
}

/// ECMA-167 3/10.6 Logical Volume Descriptor: where the File Set Descriptor is, and one partition.
fn logical_volume(
    volume_id: &str,
    fsd_lba: u32,
    integrity_lba: u32,
    integrity_sectors: u32,
    lba: u32,
    seq: u32,
) -> Box<[u8; SECTOR]> {
    let mut s = blank();
    s[16..20].copy_from_slice(&seq.to_le_bytes());
    put_charspec(&mut s[20..84]);
    put_dstring(&mut s[84..212], volume_id);
    s[212..216].copy_from_slice(&(SECTOR as u32).to_le_bytes()); // logical block size
    put_domain_id(&mut s[216..248]);
    // Logical volume contents use = long_ad of the File Set Descriptor,
    // partition-relative. One sector.
    put_ad(&mut s[248..264], SECTOR as u32, fsd_lba);
    s[264..268].copy_from_slice(&6u32.to_le_bytes()); // map table length
    s[268..272].copy_from_slice(&1u32.to_le_bytes()); // number of partition maps
    put_impl_id(&mut s[272..304]);
    put_ad(
        &mut s[432..440],
        integrity_sectors * SECTOR as u32,
        integrity_lba,
    );
    // ECMA-167 3/10.7.2 Type 1 partition map.
    s[440] = 1; // map type
    s[441] = 6; // map length
    s[442..444].copy_from_slice(&1u16.to_le_bytes()); // volume sequence number
    finish_tag(&mut s[..], 6, lba, 446);
    s
}

/// ECMA-167 3/10.8 Unallocated Space Descriptor with zero extents — the whole
/// volume is accounted for by the partition.
fn unallocated_space(lba: u32, seq: u32) -> Box<[u8; SECTOR]> {
    let mut s = blank();
    s[16..20].copy_from_slice(&seq.to_le_bytes());
    finish_tag(&mut s[..], 7, lba, 24);
    s
}

/// ECMA-167 3/10.9 Terminating Descriptor.
fn terminating(lba: u32) -> Box<[u8; SECTOR]> {
    let mut s = blank();
    finish_tag(&mut s[..], 8, lba, 512);
    s
}

/// ECMA-167 3/10.10 + UDF 2.2.6 Logical Volume Integrity Descriptor, closed.
fn integrity(
    part_sectors: u32,
    files: u32,
    dirs: u32,
    next_uid: u64,
    lba: u32,
) -> Box<[u8; SECTOR]> {
    let mut s = blank();
    put_timestamp(&mut s[16..28]);
    s[28..32].copy_from_slice(&1u32.to_le_bytes()); // integrity type: close
    // s[32..40] next integrity extent: none.
    s[40..48].copy_from_slice(&next_uid.to_le_bytes()); // logical volume contents use: next unique id
    s[72..76].copy_from_slice(&1u32.to_le_bytes()); // number of partitions
    s[76..80].copy_from_slice(&46u32.to_le_bytes()); // length of implementation use
    // s[80..84] free space: none.
    s[84..88].copy_from_slice(&part_sectors.to_le_bytes()); // size table
    put_impl_id(&mut s[88..120]);
    s[120..124].copy_from_slice(&files.to_le_bytes());
    s[124..128].copy_from_slice(&dirs.to_le_bytes());
    s[128..130].copy_from_slice(&UDF_REVISION.to_le_bytes()); // min read revision
    s[130..132].copy_from_slice(&UDF_REVISION.to_le_bytes()); // min write revision
    s[132..134].copy_from_slice(&UDF_REVISION.to_le_bytes()); // max write revision
    finish_tag(&mut s[..], 9, lba, 134);
    s
}

/// ECMA-167 3/10.2 Anchor Volume Descriptor Pointer.
fn anchor(main_lba: u32, reserve_lba: u32, vds_sectors: u32, lba: u32) -> Box<[u8; SECTOR]> {
    let mut s = blank();
    put_ad(&mut s[16..24], vds_sectors * SECTOR as u32, main_lba);
    put_ad(&mut s[24..32], vds_sectors * SECTOR as u32, reserve_lba);
    finish_tag(&mut s[..], 2, lba, 512);
    s
}

/// ECMA-167 4/14.1 File Set Descriptor: where the root folder is.
fn file_set(volume_id: &str, root_icb: u32, lba: u32) -> Box<[u8; SECTOR]> {
    let mut s = blank();
    put_timestamp(&mut s[16..28]);
    s[28..30].copy_from_slice(&3u16.to_le_bytes()); // interchange level
    s[30..32].copy_from_slice(&3u16.to_le_bytes()); // max interchange level
    s[32..36].copy_from_slice(&1u32.to_le_bytes()); // character set list
    s[36..40].copy_from_slice(&1u32.to_le_bytes()); // max character set list
    put_charspec(&mut s[48..112]);
    put_dstring(&mut s[112..240], volume_id);
    put_charspec(&mut s[240..304]);
    put_dstring(&mut s[304..336], volume_id);
    put_ad(&mut s[400..416], SECTOR as u32, root_icb);
    put_domain_id(&mut s[416..448]);
    finish_tag(&mut s[..], 256, lba, 512);
    s
}

// ── Partition-space descriptors ─────────────────────────────────────────────

/// UDF permission word: read + execute for owner, group and other. No write
/// bit anywhere — the volume is read-only.
const PERM_R_X: u32 = 0x0000_1000 | 0x0000_0400 | 0x0000_0080 | 0x0000_0020 | 0x4 | 0x1;

// ECMA-167 4/14.9 File Entry. extents are partition-relative (block, len) pairs, already split
// so none exceeds the 30-bit AD length field.
fn file_entry(
    is_dir: bool,
    info_len: u64,
    extents: &[(u32, u32)],
    link_count: u16,
    unique_id: u64,
    lba: u32,
) -> Result<Box<[u8; SECTOR]>> {
    let mut s = blank();
    // ICB tag (ECMA-167 4/14.6) at offset 16.
    s[20..22].copy_from_slice(&4u16.to_le_bytes()); // strategy type 4
    s[24..26].copy_from_slice(&1u16.to_le_bytes()); // max number of entries
    s[27] = if is_dir { 4 } else { 5 }; // file type: directory / byte sequence
    // s[28..34] parent ICB location: not recorded (permitted).
    // s[34..36] ICB flags: 0, short allocation descriptors.
    s[36..40].copy_from_slice(&u32::MAX.to_le_bytes()); // uid: not specified
    s[40..44].copy_from_slice(&u32::MAX.to_le_bytes()); // gid: not specified
    s[44..48].copy_from_slice(&PERM_R_X.to_le_bytes());
    s[48..50].copy_from_slice(&link_count.to_le_bytes());
    s[56..64].copy_from_slice(&info_len.to_le_bytes());
    let blocks: u64 = extents
        .iter()
        .map(|(_, len)| (*len as u64).div_ceil(SECTOR as u64))
        .sum();
    s[64..72].copy_from_slice(&blocks.to_le_bytes()); // logical blocks recorded
    put_timestamp(&mut s[72..84]); // access
    put_timestamp(&mut s[84..96]); // modification
    put_timestamp(&mut s[96..108]); // attribute
    s[108..112].copy_from_slice(&1u32.to_le_bytes()); // checkpoint
    put_impl_id(&mut s[128..160]);
    s[160..168].copy_from_slice(&unique_id.to_le_bytes());
    let l_ad = extents.len() * 8;
    // A short AD is 8 bytes, leaving room for 234 extents (~200 GiB) before an
    // Allocation Extent Descriptor chain would be needed; refuse rather than
    // write a truncated list.
    if 176 + l_ad > SECTOR {
        return Err(Error::DirImageTooLarge);
    }
    s[172..176].copy_from_slice(&(l_ad as u32).to_le_bytes());
    for (i, (elba, len)) in extents.iter().enumerate() {
        let off = 176 + i * 8;
        put_ad(&mut s[off..off + 8], *len, *elba);
    }
    finish_tag(&mut s[..], 261, lba, 176 + l_ad);
    Ok(s)
}

// File characteristics of a File Identifier Descriptor: a directory, and the parent's entry.
const FID_DIR: u8 = 0x02;
const FID_PARENT: u8 = 0x08;

// ECMA-167 4/14.4 File Identifier Descriptor, appended to buf. FIDs pack with no padding beyond
// the mandated 4-byte alignment and may span logical blocks.
fn push_fid(buf: &mut Vec<u8>, dir: &DirNode, name: &str, icb_lba: u32, chars: u8) {
    let start = buf.len();
    let is_parent = chars & FID_PARENT != 0;
    let name_field = match is_parent {
        true => Vec::new(),
        false => encode_cs0(name),
    };
    let l_fi = name_field.len();
    let len = super::layout::fid_len(name, is_parent);
    buf.resize(start + len, 0);
    let fid = &mut buf[start..];
    fid[16..18].copy_from_slice(&1u16.to_le_bytes()); // file version number
    fid[18] = chars;
    // The planner refuses a longer name.
    debug_assert!(
        l_fi <= u8::MAX as usize,
        "FID name length must fit one byte"
    );
    fid[19] = l_fi as u8;
    put_ad(&mut fid[20..36], SECTOR as u32, icb_lba);
    fid[38..38 + l_fi].copy_from_slice(&name_field);
    // The padding is a field of the descriptor (ECMA-167 4/14.4.9), so the checksum covers it.
    // ECMA-167 3/7.2.2 makes the tag location the block of the descriptor, and a FID that
    // spans two blocks records the block it STARTS in.
    let block = dir.data_lba + (start / SECTOR) as u32;
    finish_tag(fid, 257, block, len);
}

/// Serialize one directory's FID list (parent entry first, then children).
fn dir_fids(dir: &DirNode) -> Vec<u8> {
    let mut buf = Vec::new();
    push_fid(&mut buf, dir, "", dir.parent_icb_lba, FID_DIR | FID_PARENT);
    for sub in &dir.dirs {
        push_fid(&mut buf, dir, &sub.name, sub.icb_lba, FID_DIR);
    }
    for f in &dir.files {
        push_fid(&mut buf, dir, &f.name, f.icb_lba, 0);
    }
    buf
}

// ── Whole-image assembly ────────────────────────────────────────────────────

/// Volume-space block of the Volume Recognition Sequence.
const VRS_START: u32 = 16;
/// Volume-space block of the Main Volume Descriptor Sequence.
pub(super) const MAIN_VDS_START: u32 = 32;
/// Volume-space block of the Reserve Volume Descriptor Sequence.
pub(super) const RESERVE_VDS_START: u32 = 48;
/// Sectors reserved for each VDS. ECMA-167 3/10.2.1 requires an anchor to
/// record at least 16.
pub(super) const VDS_SECTORS: u32 = 16;
/// Volume-space block of the Logical Volume Integrity Sequence.
pub(super) const LVID_START: u32 = 64;
/// Sectors reserved for the integrity sequence (LVID + TD).
pub(super) const LVID_SECTORS: u32 = 2;
/// The mandatory anchor block (ECMA-167 3/10.2).
pub(super) use crate::ANCHOR_LBA;
/// First block a partition may start at. Everything above is volume space.
pub(super) const MIN_PART_START: u32 = 320;

/// Emit the six-descriptor Volume Descriptor Sequence at `start`.
fn write_vds(out: &mut MetaSectors, layout: &Layout, start: u32) {
    let vid = &layout.volume_id;
    out.insert(start, primary_volume(vid, start, 1));
    out.insert(start + 1, impl_use_volume(vid, start + 1, 2));
    out.insert(
        start + 2,
        partition(layout.part_start, layout.part_sectors, start + 2, 3),
    );
    out.insert(
        start + 3,
        logical_volume(vid, 0, LVID_START, LVID_SECTORS, start + 3, 4),
    );
    out.insert(start + 4, unallocated_space(start + 4, 5));
    out.insert(start + 5, terminating(start + 5));
}

/// Recursively emit one directory's File Entry and FID list, then its
/// children's.
fn write_dir(out: &mut MetaSectors, layout: &Layout, dir: &DirNode) -> Result<()> {
    let fids = dir_fids(dir);
    debug_assert_eq!(fids.len(), dir.data_bytes as usize);

    // Its own entry in the parent, and the parent entry of each subfolder (`layout::MAX_SUBDIRS`).
    let link_count = (dir.dirs.len() as u16).saturating_add(1);
    let fe = file_entry(
        true,
        fids.len() as u64,
        &[(dir.data_lba, fids.len() as u32)],
        link_count,
        dir.unique_id,
        dir.icb_lba,
    )?;
    out.insert(layout.part_start + dir.icb_lba, fe);

    for (i, chunk) in fids.chunks(SECTOR).enumerate() {
        let mut s = blank();
        s[..chunk.len()].copy_from_slice(chunk);
        out.insert(layout.part_start + dir.data_lba + i as u32, s);
    }

    for f in &dir.files {
        let extents: Vec<(u32, u32)> = f.extents.iter().map(|e| (e.lba, e.bytes)).collect();
        let fe = file_entry(false, f.size, &extents, 1, f.unique_id, f.icb_lba)?;
        out.insert(layout.part_start + f.icb_lba, fe);
    }

    for sub in &dir.dirs {
        write_dir(out, layout, sub)?;
    }
    Ok(())
}

/// Build every metadata sector of the synthesized volume.
pub(super) fn encode(layout: &Layout) -> Result<MetaSectors> {
    let mut out = MetaSectors::new();

    out.insert(VRS_START, volume_recognition(b"BEA01"));
    out.insert(VRS_START + 1, volume_recognition(b"NSR02"));
    out.insert(VRS_START + 2, volume_recognition(b"TEA01"));

    write_vds(&mut out, layout, MAIN_VDS_START);
    write_vds(&mut out, layout, RESERVE_VDS_START);

    out.insert(
        LVID_START,
        integrity(
            layout.part_sectors,
            layout.file_count,
            layout.dir_count,
            layout.next_unique_id,
            LVID_START,
        ),
    );
    out.insert(LVID_START + 1, terminating(LVID_START + 1));

    for lba in [ANCHOR_LBA, layout.total_sectors - 1] {
        out.insert(
            lba,
            anchor(MAIN_VDS_START, RESERVE_VDS_START, VDS_SECTORS, lba),
        );
    }

    // The Logical Volume Descriptor puts the File Set Descriptor in block 0 of the partition.
    out.insert(
        layout.part_start,
        file_set(&layout.volume_id, layout.root.icb_lba, 0),
    );
    out.insert(layout.part_start + 1, terminating(1));

    write_dir(&mut out, layout, &layout.root)?;
    Ok(out)
}

#[cfg(test)]
#[path = "encode_tests.rs"]
mod tests;
