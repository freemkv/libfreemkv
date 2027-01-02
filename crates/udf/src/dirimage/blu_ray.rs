//! A folder as a Blu-ray has it, for tests: UDF 2.50, its metadata in a partition of their own
//! that is written twice (UDF 2.50 2.2.10). Made from the UDF 1.02 image of the folder.

use super::DirImage;
use super::encode::{LVID_START, MAIN_VDS_START, MetaSectors, RESERVE_VDS_START, SECTOR};
use super::layout::{self, DirNode};
use crate::ANCHOR_LBA;
use crate::bytes::le16;
use crate::error::Result;
use crate::image::{descriptor_crc16, tag_checksum};
use std::path::Path;

const REVISION: [u8; 2] = 0x0250u16.to_le_bytes();

// Room for the metadata is given out in so many blocks. The first copy starts after as many, so
// that no block has the same number in both partitions.
const UNIT: u32 = 32;

// File types of the two copies (UDF 2.50 2.2.13).
const METADATA: u8 = 250;
const MIRROR: u8 = 251;

fn put(desc: &mut [u8], at: usize, value: u32) {
    desc[at..at + 4].copy_from_slice(&value.to_le_bytes());
}

// Gives a changed descriptor of `len` bytes its checksums, and the version that UDF 2.50 asks for.
fn seal(desc: &mut [u8], len: usize) {
    let crc = descriptor_crc16(&desc[16..len]);
    desc[2] = 3;
    desc[8..10].copy_from_slice(&crc.to_le_bytes());
    desc[10..12].copy_from_slice(&(len as u16 - 16).to_le_bytes());
    desc[4] = tag_checksum(desc);
}

// The same for one whose length has not changed.
fn reseal(desc: &mut [u8]) {
    seal(desc, 16 + usize::from(le16(desc, 10)));
}

fn at(meta: &mut MetaSectors, lba: u32) -> &mut [u8] {
    &mut meta.get_mut(&lba).expect("a planned descriptor")[..]
}

// The volume descriptors from `start` on, for a partition of `sectors` and the blocks of the file
// entries of both metadata files.
fn convert_volume(meta: &mut MetaSectors, start: u32, sectors: u32, files: [u32; 2]) {
    for lba in start..start + 6 {
        let desc = at(meta, lba);
        match le16(desc, 0) {
            4 => desc[44..46].copy_from_slice(&REVISION),
            5 => {
                desc[25..31].copy_from_slice(b"+NSR03");
                put(desc, 192, sectors);
            }
            6 => {
                desc[240..242].copy_from_slice(&REVISION);
                // The File Set Descriptor is in partition 1.
                desc[256] = 1;
                put(desc, 264, 6 + 64);
                put(desc, 268, 2);
                let map = &mut desc[446..510];
                (map[0], map[1]) = (2, 64);
                map[5..28].copy_from_slice(b"*UDF Metadata Partition");
                map[28..30].copy_from_slice(&REVISION);
                map[36] = 1;
                put(map, 40, files[0]);
                put(map, 44, files[1]);
                // No bitmap; the two copies are apart.
                put(map, 48, u32::MAX);
                put(map, 52, UNIT);
                map[56] = UNIT as u8;
                map[58] = 1;
                seal(desc, 510);
            }
            _ => {}
        }
        reseal(desc);
    }
}

// The Logical Volume Integrity Descriptor, with a second partition in its tables.
fn convert_integrity(meta: &mut MetaSectors, sectors: u32, blocks: u32) {
    let desc = at(meta, LVID_START);
    desc.copy_within(88..134, 96);
    put(desc, 72, 2);
    for (field, value) in [(80, 0), (84, 0), (88, sectors), (92, blocks)] {
        put(desc, field, value);
    }
    for field in [136, 138, 140] {
        desc[field..field + 2].copy_from_slice(&REVISION);
    }
    seal(desc, 142);
}

// Names in partition 1, where the metadata are; the data of the files stay in partition 0.
fn convert_folder(meta: &mut MetaSectors, part: u32, dir: &DirNode) {
    reseal(at(meta, part + dir.icb_lba));
    let list = part + dir.data_lba..part + dir.data_lba + dir.data_bytes.div_ceil(SECTOR as u32);
    let mut names = Vec::new();
    for lba in list.clone() {
        names.extend_from_slice(at(meta, lba));
    }
    let mut rest = &mut names[..dir.data_bytes as usize];
    while !rest.is_empty() {
        let len = 38 + usize::from(le16(rest, 36)) + usize::from(rest[19]);
        let (name, after) = std::mem::take(&mut rest).split_at_mut(len.next_multiple_of(4));
        name[28] = 1;
        reseal(name);
        rest = after;
    }
    for (lba, block) in list.zip(names.as_chunks::<SECTOR>().0) {
        at(meta, lba).copy_from_slice(block);
    }
    for file in &dir.files {
        let desc = at(meta, part + file.icb_lba);
        // Long allocation descriptors, which name their partition.
        desc[34] = 1;
        let end = 176 + 16 * file.extents.len();
        put(desc, 172, end as u32 - 176);
        let places = desc[176..end].as_chunks_mut::<16>().0;
        for (place, extent) in places.iter_mut().zip(&file.extents) {
            *place = [0; 16];
            put(place, 0, extent.bytes);
            put(place, 4, extent.lba);
        }
        seal(desc, end);
    }
    for sub in &dir.dirs {
        convert_folder(meta, part, sub);
    }
}

// The Extended File Entry in `block` of a metadata file, which has `blocks` blocks from `start` on.
fn metadata_file(kind: u8, block: u32, start: u32, blocks: u32) -> Box<[u8; SECTOR]> {
    let mut entry = Box::new([0u8; SECTOR]);
    let desc = &mut entry[..];
    let bytes = blocks * SECTOR as u32;
    desc[..2].copy_from_slice(&266u16.to_le_bytes());
    // Strategy 4, one entry.
    (desc[20], desc[24], desc[27]) = (4, 1, kind);
    desc[169..177].copy_from_slice(b"*freemkv");
    for (field, value) in [
        (12, block),
        (36, u32::MAX),
        (40, u32::MAX),
        (56, bytes),
        (64, bytes),
        (72, blocks),
        (128, 1),
        (212, 8),
        (216, bytes),
        (220, start),
    ] {
        put(desc, field, value);
    }
    seal(desc, 224);
    entry
}

/// The folder `root` as an image of UDF 2.50 with a Metadata Partition and its mirror.
pub fn blu_ray_image(root: &Path) -> Result<DirImage> {
    let plan = layout::plan(root)?;
    let mut image = DirImage::open(root)?;
    let part = plan.part_start;
    let blocks = (layout::metadata_block_count(&plan.root) as u32).next_multiple_of(UNIT);
    let first = image.ranges.first().map_or(u32::MAX, |r| r.start_lba);
    assert!(part + UNIT + blocks <= first, "too many files for a test");
    // Behind the files: the mirror, and then the entry of its file.
    let mirror = plan.part_sectors.next_multiple_of(UNIT);
    let sectors = mirror + blocks + 1;
    let meta = &mut image.meta;

    // The second of the three recognition descriptors.
    at(meta, 17)[1..6].copy_from_slice(b"NSR03");
    for start in [MAIN_VDS_START, RESERVE_VDS_START] {
        convert_volume(meta, start, sectors, [1, mirror + blocks]);
    }
    convert_integrity(meta, sectors, blocks);
    reseal(at(meta, LVID_START + 1));
    reseal(at(meta, ANCHOR_LBA));
    let old = image.total_sectors - 1;
    let mut anchor = meta.remove(&old).expect("the last anchor");
    put(&mut anchor[..], 12, part + sectors);
    reseal(&mut anchor[..]);
    meta.insert(part + sectors, anchor);
    image.total_sectors = part + sectors + 1;

    let set = at(meta, part);
    set[408] = 1;
    set[440..442].copy_from_slice(&REVISION);
    reseal(set);
    reseal(at(meta, part + 1));
    convert_folder(meta, part, &plan.root);

    let take = |n: u32| meta.remove(&(part + n));
    let moved: Vec<_> = (0..blocks).map(take).collect();
    for (n, block) in (0..).zip(moved) {
        let block = block.unwrap_or_else(|| Box::new([0; SECTOR]));
        meta.insert(part + UNIT + n, block.clone());
        meta.insert(part + mirror + n, block);
    }
    // Not in block 0, where a reader may look without having read the map.
    let end = mirror + blocks;
    meta.insert(part + 1, metadata_file(METADATA, 1, UNIT, blocks));
    meta.insert(part + end, metadata_file(MIRROR, end, mirror, blocks));
    Ok(image)
}
