use crate::fixture::{
    MemDisc, PART_START, build_file_icb, dir, file_ads, file_with, mount, partition_descriptor,
    volume,
};
use crate::image::tag_checksum;
use crate::{AbsExtent, Error, Partition, SectorRead, open_partition, read_filesystem};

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
        let fs = open_partition(&mut disc, choice).expect("mount");
        let files = fs.read_folder(&mut disc, &fs.root).expect("root");
        assert_eq!(files.len(), 1, "{choice:?}");
    }
    for choice in [Partition::Number(0), Partition::Number(4)] {
        let got = open_partition(&mut disc, choice).map(|_| ());
        assert!(matches!(got, Err(Error::NotUdf)), "{choice:?} {got:?}");
    }
}

// Deeper than the tree of a mount goes.
#[test]
fn a_folder_is_read_on_its_own() {
    let file = file_with("F", 30, 500, vec![7; 5000], false);
    let deepest = dir("D", 40, vec![file], vec![]);
    let below = (21..33).fold(deepest, |below, n| dir("D", 2 * n, vec![], vec![below]));
    let mut disc = volume(&dir("", 10, vec![], vec![below]));
    let fs = open_partition(&mut disc, Partition::Named).expect("mount");
    assert!(fs.root.entries.is_empty());
    let (mut at, mut folders) = (fs.root.clone(), 0);
    while at.is_dir {
        let mut entries = fs.read_folder(&mut disc, &at).expect("folder");
        assert_eq!(entries.len(), 1);
        at = entries.remove(0);
        folders += 1;
    }
    assert_eq!((folders, &at.name[..], at.size), (14, "F", 0));
    assert_eq!(fs.read_entry(&mut disc, &at).expect("file"), [7; 5000]);
}

#[test]
fn a_folder_s_list_counts_as_far_as_its_extents_go() {
    let files = [("A", 20), ("B", 21)];
    let files = files.map(|(name, icb)| file_with(name, icb, 500, vec![1], false));
    let mut disc = volume(&dir("", 10, files.into(), vec![]));
    // Three entries of 40 bytes, the parent's first.
    let mut list = [0u8; 2048];
    disc.read_sectors(PART_START + 11, &mut list, false)
        .expect("list");
    let mut garbage = list;
    garbage[120..].fill(0xEE);
    let both = Some(vec!["A".to_string(), "B".to_string()]);
    for (stated, held, list, want) in [
        (40u64, 120, list, both.clone()),
        (2048, 2048, list, both.clone()),
        (120, 2048, garbage, both),
        (2048, 2048, garbage, None),
        (2048, 2048, [0; 2048], Some(Vec::new())),
    ] {
        let mut icb = build_file_icb(held, 11, false);
        icb[56..64].copy_from_slice(&stated.to_le_bytes());
        disc.put_bytes(PART_START + 10, &icb);
        disc.put_bytes(PART_START + 11, &list);
        let fs = open_partition(&mut disc, Partition::Named).expect("mount");
        let entries = fs.read_folder(&mut disc, &fs.root).ok();
        let names = entries.map(|e| e.into_iter().map(|e| e.name).collect::<Vec<_>>());
        assert_eq!(names, want, "{stated} of {held}");
    }
}

// It starts at sector 0 with nothing at the usual place, and its parts are shorter than the 16
// sectors that ECMA-167 asks for.
#[test]
fn a_descriptor_sequence_goes_on_where_a_pointer_says() {
    let mut disc = disc();
    let mut block = |to: u32, tag: u8, fields: &[(usize, u32)], like: [u8; 2048]| {
        let mut block = like;
        block[0] = tag;
        for &(at, value) in fields {
            block[at..at + 4].copy_from_slice(&value.to_le_bytes());
        }
        block[4] = tag_checksum(&block);
        disc.put_bytes(to, &block);
    };
    let (none, partition) = ([0; 2048], partition_descriptor(0, 0, PART_START));
    block(256, 2, &[(16, 3 * 2048), (20, 0)], none);
    block(0, 6, &[(268, 1)], none);
    block(1, 3, &[(20, 2 * 2048), (24, 16)], none);
    block(2, 8, &[], none);
    block(16, 5, &[], partition);
    block(17, 8, &[], none);
    for usual in 32..35 {
        block(usual, 0, &[], none);
    }
    let fs = read_filesystem(&mut disc).expect("mount");
    assert_eq!(fs.root.entries.len(), 1);
    // Without its pointer it has no partition, and one that points to itself ends.
    for (sectors, at) in [(0u32, 16u32), (2, 1)] {
        let mut pointer = [0u8; 2048];
        pointer[0] = 3;
        pointer[20..24].copy_from_slice(&(sectors * 2048).to_le_bytes());
        pointer[24..28].copy_from_slice(&at.to_le_bytes());
        disc.put_bytes(1, &pointer);
        let got = read_filesystem(&mut disc).map(|_| ());
        assert!(matches!(got, Err(Error::NotUdf)), "{got:?}");
    }
}

// A path or a message takes neither of these.
#[test]
fn names_are_as_recorded_without_the_tree_and_plain_with_it() {
    let name = " a\u{1b}b \0";
    let mut disc = volume(&dir(
        "",
        10,
        vec![file_with(name, 20, 500, vec![1], false)],
        vec![],
    ));
    let mut pvd = [0u8; 2048];
    pvd[0] = 1;
    pvd[24..29].copy_from_slice(b"\x08 V\tL");
    pvd[55] = 5;
    disc.put_bytes(34, &pvd);
    disc.put_bytes(35, &[8, 0]);
    let mut fs = open_partition(&mut disc, Partition::Named).expect("mount");
    assert_eq!(fs.volume_id, " V\tL");
    let files = fs.read_folder(&mut disc, &fs.root).expect("root");
    assert_eq!(files[0].name, name);
    fs.read_tree(&mut disc, true).expect("tree");
    assert_eq!(
        (&fs.volume_id[..], &fs.root.entries[0].name[..]),
        ("VL", "ab")
    );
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
    let extent = |lba, sectors: u32, recorded| AbsExtent {
        lba,
        len: sectors * 2048,
        recorded,
    };
    let (first, last) = (PART_START + 500, PART_START + 700);
    let want = [
        extent(first, 2, true),
        extent(0, 1, false),
        extent(last, 2, true),
    ];
    assert_eq!(map.extents(), want);
    assert!(!map.is_link());
}

// Across the runs, and up to what does not read or the end of the file.
#[test]
fn a_file_map_reads_what_comes_before_a_bad_sector() {
    use crate::Fault;
    use crate::fixture::FaultyDisc;
    let ads = [(500, 4096), (600, 2048), (700, 3000)];
    let (mut disc, _) = mount(&dir("", 10, vec![file_ads("F", 20, &ads, false)], vec![]));
    let mut fe = crate::fixture::build_file_icb_ads(&ads, false);
    fe[224..228].copy_from_slice(&((1u32 << 30) | 2048).to_le_bytes());
    disc.put_bytes(PART_START + 20, &fe);
    disc.put_bytes(PART_START + 501, &[9; 2048]);
    disc.put_bytes(PART_START + 600, &[0xEE; 2048]);
    disc.put_bytes(PART_START + 700, &[7; 4096]);
    let fs = read_filesystem(&mut disc).expect("mount");
    let map = fs.file_map(&mut disc, &fs.root.entries[0]).expect("map");
    let mut buf = [1u8; 6 * 2048];
    let got = map.read_sectors(&mut disc, 1, &mut buf).expect("read");
    assert_eq!(got, 4 * 2048);
    let want = [9u8, 0, 7, 7, 1, 1].map(|byte| [byte; 2048]);
    assert_eq!(buf[..], *want.as_flattened());
    let mut src = FaultyDisc::new(disc, &[PART_START + 700], Fault::Sector, 0);
    let got = map.read_sectors(&mut src, 1, &mut buf).expect("before");
    assert_eq!(got, 2 * 2048);
    assert!(map.read_sectors(&mut src, 3, &mut buf).is_err());
    assert_eq!(map.read_sectors(&mut src, 5, &mut buf).expect("end"), 0);
}

#[test]
fn a_symbolic_link_is_told_from_a_file() {
    let mut disc = disc();
    let mut fe = crate::fixture::build_file_icb(5000, 500, false);
    fe[27] = 12;
    disc.put_bytes(PART_START + 20, &fe);
    let fs = read_filesystem(&mut disc).expect("mount");
    let map = fs.file_map(&mut disc, &fs.root.entries[0]).expect("map");
    assert!(map.is_link());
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
    let fs = open_partition(&mut src, Partition::Last).expect("mount");
    let files = fs.read_folder(&mut src, &fs.root).expect("root");
    assert_eq!(files.len(), 1);
}

#[test]
fn a_read_ends_before_a_bad_sector() {
    use crate::fixture::FaultyDisc;
    use crate::{Fault, read_up_to_bad};
    let mut disc = crate::fixture::MemDisc::new();
    for at in 0..30 {
        disc.put_bytes(at, &[at as u8 + 1; 2048]);
    }
    let mut src = FaultyDisc::new(disc, &[13], Fault::Sector, 0);
    let mut buf = [0u8; 30 * 2048];
    assert_eq!(
        read_up_to_bad(&mut src, 0, &mut buf).expect("13"),
        13 * 2048
    );
    assert!((0..13).all(|at| buf[at * 2048..][..2048] == [at as u8 + 1; 2048]));
    assert!(read_up_to_bad(&mut src, 13, &mut buf).is_err());
    assert_eq!(
        read_up_to_bad(&mut src, 14, &mut buf[..4096]).expect("2"),
        4096
    );
    assert_eq!(read_up_to_bad(&mut src, 13, &mut []).expect("none"), 0);
    // A drive that gives no answer is not asked for less.
    let mut src = FaultyDisc::new(src.inner, &[13], Fault::NoAnswer, 0);
    assert!(read_up_to_bad(&mut src, 0, &mut buf).is_err());
    assert_eq!(src.failures, 1);
}
