use crate::fixture::{MemDisc, PART_START, dir, file_ads, file_with, mount, volume};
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

fn partition(number: u16, start: u32) -> [u8; 2048] {
    let mut pd = [0u8; 2048];
    pd[0..2].copy_from_slice(&5u16.to_le_bytes());
    pd[22..24].copy_from_slice(&number.to_le_bytes());
    pd[188..192].copy_from_slice(&start.to_le_bytes());
    pd
}

// Partition 3 is described last and holds the files, partition 0 holds none.
#[test]
fn a_partition_is_chosen_by_number_or_place() {
    let mut disc = disc();
    disc.put_bytes(32, &partition(0, 9000));
    disc.put_bytes(34, &partition(3, PART_START));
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

// The size in the File Entry is the disc's word: what no extent covers reads as zeros.
#[test]
fn a_file_map_covers_a_size_past_the_extents() {
    let mut disc = disc();
    let mut fe = crate::fixture::build_file_icb_ads(&[(500, 2048)], false);
    fe[56..64].copy_from_slice(&5000u64.to_le_bytes());
    disc.put_bytes(PART_START + 20, &fe);
    let fs = read_filesystem(&mut disc).expect("mount");
    let map = fs.file_map(&mut disc, &fs.root.entries[0]).expect("map");
    assert_eq!((map.size(), map.lba(1)), (5000, None));
}
