use crate::fixture::{
    MemDisc, PART_START, dir, file_ads, file_with, mount, partition_descriptor, volume,
};
use crate::{
    Error, Partition, VolumeDescriptor, read_filesystem, read_partition, volume_descriptors,
};

fn disc() -> MemDisc {
    let root = dir(
        "",
        10,
        vec![file_with("F", 20, 500, vec![7; 5000], false)],
        vec![],
    );
    volume(&root)
}

// Partition 3 is described last and holds the files, partition 0 holds none.
#[test]
fn a_partition_is_chosen_by_number_or_place() {
    let mut disc = disc();
    disc.put_bytes(32, &partition_descriptor(0, 0, 9000));
    disc.put_bytes(34, &partition_descriptor(3, 0, PART_START));
    disc.put_bytes(35, &[8, 0]);
    for choice in [Partition::Last, Partition::Number(3)] {
        let fs = read_partition(&mut disc, choice).expect("mount");
        assert_eq!(fs.root.entries.len(), 1, "{choice:?}");
    }
    for choice in [Partition::Number(0), Partition::Number(4)] {
        let got = read_partition(&mut disc, choice).map(|_| ());
        assert!(matches!(got, Err(Error::NotUdf)), "{choice:?} {got:?}");
    }
}

#[test]
fn the_volume_set_identifier_is_given_as_recorded() {
    let mut disc = disc();
    let none = read_filesystem(&mut disc).expect("mount");
    assert_eq!(none.volume_set_id(), &[0; 128]);
    let set: Vec<u8> = (100..228).collect();
    let mut pvd = [0u8; 2048];
    pvd[0] = 1;
    pvd[72..200].copy_from_slice(&set);
    disc.put_bytes(34, &pvd);
    disc.put_bytes(35, &[8, 0]);
    let fs = read_filesystem(&mut disc).expect("mount");
    assert_eq!(fs.volume_set_id()[..], set[..]);
}

#[test]
fn both_copies_of_the_descriptors_can_be_read() {
    let mut disc = disc();
    let none = volume_descriptors(&mut disc, false).expect("none");
    assert!(none.is_empty());
    let mut anchor = [0u8; 2048];
    anchor[0] = 2;
    for (field, value) in [(16, 16 * 2048), (20, 32), (24, 16 * 2048), (28, 64u32)] {
        anchor[field..field + 4].copy_from_slice(&value.to_le_bytes());
    }
    disc.put_bytes(256, &anchor);
    for (start, set) in [(32, 0xAA), (64, 0xBB)] {
        for (lba, tag, number) in [
            (0, 1, 7),
            (1, 5, 8),
            (2, 6, 9),
            (3, 1, 10),
            (4, 8, 11),
            (5, 5, 12),
        ] {
            let mut block = [0u8; 2048];
            (block[0], block[16]) = (tag, number);
            if tag == 1 {
                block[72..200].fill(set);
            }
            block[4] = crate::image::tag_checksum(&block);
            // The fourth is damaged.
            block[4] ^= u8::from(lba == 3);
            disc.put_bytes(start + lba, &block);
        }
    }
    for (reserve, set) in [(false, 0xAA), (true, 0xBB)] {
        let primary = VolumeDescriptor::Primary {
            volume_id: String::new(),
            volume_set_id: [set; 128],
        };
        let want = [
            (7, primary),
            (8, VolumeDescriptor::Partition),
            (9, VolumeDescriptor::LogicalVolume),
        ];
        assert_eq!(volume_descriptors(&mut disc, reserve).expect("read"), want);
    }
    // A part of a sector is one of the sequence too.
    anchor[16..20].copy_from_slice(&(2 * 2048 + 1u32).to_le_bytes());
    disc.put_bytes(256, &anchor);
    let got = volume_descriptors(&mut disc, false).expect("read");
    assert_eq!(got.len(), 3);
}

#[test]
fn a_file_map_says_where_each_sector_is() {
    let ads = [(500, 4096), (600, 2048), (700, 3000)];
    let root = dir("", 10, vec![file_ads("F", 20, &ads, false)], vec![]);
    let (mut disc, _) = mount(&root);
    // The second extent was never recorded.
    let mut fe = crate::fixture::build_file_icb_ads(&ads, false);
    fe[224..228].copy_from_slice(&((1u32 << 30) | 2048).to_le_bytes());
    disc.put_bytes(PART_START + 20, &fe);
    disc.put_bytes(PART_START + 501, &[9; 2048]);
    let fs = read_filesystem(&mut disc).expect("mount");
    let entry = &fs.root.entries[0];
    let map = fs.file_map(&mut disc, entry).expect("map");
    assert_eq!(map.size(), 4096 + 2048 + 3000);
    assert!(map.inline().is_none());
    let lbas: Vec<_> = (0..7).map(|n| map.lba(n)).collect();
    let at = |lba| Some(PART_START + lba);
    let want = [at(500), at(501), None, at(700), at(701), None, None];
    assert_eq!(lbas, want);
    let mut buf = [1u8; 3 * 2048];
    // Up to the end of the run only.
    assert_eq!(
        map.read_sectors(&mut disc, 1, &mut buf).expect("read"),
        2048
    );
    assert_eq!(buf[..2049], [&[9u8; 2048][..], &[1]].concat());
    assert_eq!(
        map.read_sectors(&mut disc, 2, &mut buf).expect("hole"),
        2048
    );
    assert_eq!(buf[..2048], [0; 2048]);
    assert!(!fs.is_link(&mut disc, entry).expect("kind"));
}

#[test]
fn a_symbolic_link_is_told_from_a_file() {
    let mut disc = disc();
    let mut fe = crate::fixture::build_file_icb(5000, 500, false);
    fe[27] = 12;
    disc.put_bytes(PART_START + 20, &fe);
    let fs = read_filesystem(&mut disc).expect("mount");
    assert!(fs.is_link(&mut disc, &fs.root.entries[0]).expect("kind"));
}

// The size in the File Entry is the disc's word: what no extent covers reads as zeros, and the log
// says so.
#[test]
fn a_file_map_covers_a_size_past_the_extents() {
    let mut disc = disc();
    let mut fe = crate::fixture::build_file_icb_ads(&[(500, 2048)], false);
    fe[56..64].copy_from_slice(&5000u64.to_le_bytes());
    disc.put_bytes(PART_START + 20, &fe);
    let fs = read_filesystem(&mut disc).expect("mount");
    let entry = &fs.root.entries[0];
    let (map, events) = crate::testlog::capture(|| fs.file_map(&mut disc, entry).expect("map"));
    assert_eq!((map.size(), map.lba(1)), (5000, None));
    let warned = (events.iter()).any(|e| e.level == tracing::Level::WARN && e.target == "udf");
    assert!(warned, "{events:?}");
}

// A File Entry may hold more bytes than the file has.
#[test]
fn the_bytes_in_a_file_entry_end_with_the_file() {
    let mut disc = disc();
    let mut fe = [0u8; 2048];
    fe[0..2].copy_from_slice(&266u16.to_le_bytes());
    (fe[34], fe[56], fe[212]) = (3, 4, 10);
    fe[216..226].copy_from_slice(b"ABCDEFGHIJ");
    disc.put_bytes(PART_START + 20, &fe);
    let fs = read_filesystem(&mut disc).expect("mount");
    let map = fs.file_map(&mut disc, &fs.root.entries[0]).expect("map");
    assert_eq!(map.size(), 4);
    assert_eq!(map.inline(), Some(&b"ABCD"[..]));
}

// An extent that runs past the last sector number is damage, not a hole. What lies before it reads.
#[test]
fn a_file_with_an_extent_past_the_last_sector_number_has_no_map() {
    let mut disc = disc();
    let ads = [(500, 2048), (u32::MAX - PART_START, 4096)];
    let fe = crate::fixture::build_file_icb_ads(&ads, false);
    disc.put_bytes(PART_START + 20, &fe);
    let fs = read_filesystem(&mut disc).expect("mount");
    let got = fs.file_map(&mut disc, &fs.root.entries[0]).map(|_| ());
    assert!(matches!(got, Err(Error::Damaged { .. })), "{got:?}");
    let start = fs.read_file_prefix(&mut disc, "/F", 2048);
    assert_eq!(start.expect("the first extent"), [7; 2048]);
}

// Each failed read may be a long timeout, and the sequence has a copy.
#[test]
fn a_descriptor_sequence_that_does_not_read_is_given_up() {
    use crate::Fault;
    use crate::fixture::{FaultyDisc, anchor};
    let mut disc = disc();
    disc.put(256, anchor(256, Some(32), None));
    let mut partition = partition_descriptor(0, 7, PART_START);
    partition[4] = crate::image::tag_checksum(&partition);
    disc.put(40, partition);
    let mut read = |at: &[u32], fault| {
        let mut src = FaultyDisc::new(&mut disc, at, fault, 0);
        let found = volume_descriptors(&mut src, false).expect("anchor");
        (found.len(), src.failures)
    };
    let all: Vec<u32> = (32..48).collect();
    assert_eq!(read(&all, Fault::Sector), (0, 2));
    assert_eq!(read(&all, Fault::NoAnswer), (0, 1));
    assert_eq!(read(&[33], Fault::Sector), (1, 1));
}

// The space behind the file's end is no part of it, so damage there costs nothing.
#[test]
fn a_file_map_ends_with_the_file() {
    let mut disc = disc();
    let ads = [(500, 4096), (u32::MAX - PART_START, 4096)];
    let mut fe = crate::fixture::build_file_icb_ads(&ads, false);
    fe[56..64].copy_from_slice(&3000u64.to_le_bytes());
    disc.put_bytes(PART_START + 20, &fe);
    let fs = read_filesystem(&mut disc).expect("mount");
    let map = fs.file_map(&mut disc, &fs.root.entries[0]).expect("map");
    assert_eq!((map.size(), map.lba(1)), (3000, Some(PART_START + 501)));
}

// A partition that only the reserve still describes keeps its place in the order.
#[test]
fn the_last_partition_is_the_last_of_the_whole_sequence() {
    use crate::fixture::{FaultyDisc, anchor};
    let mut disc = disc();
    disc.put(256, anchor(256, Some(32), Some(1000)));
    disc.put(32, partition_descriptor(0, 0, 9000));
    disc.put(34, partition_descriptor(3, 0, PART_START));
    disc.put_bytes(35, &[8, 0]);
    for i in 0..4 {
        disc.put(1000 + i, disc.sector(32 + i));
    }
    let mut src = FaultyDisc::new(disc, &[32], crate::Fault::Sector, 0);
    let fs = read_partition(&mut src, Partition::Last).expect("mount");
    assert_eq!(fs.root.entries.len(), 1);
}
