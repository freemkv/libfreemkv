use super::fixture::{
    AfterFault, DirSpec, FaultyDisc, GenReader, MemDisc, PART_START, anchor, build_udf_skeleton,
    dir, efe, file_with, fs_of, lay_aed_chain, lay_dir, listed_dir, listed_file as file, mount,
    partition_descriptor, put_ad, stream_fs, volume,
};
use super::tests::walk;
use super::*;
use crate::directory::Walk;
use crate::image::{MAX_DIR_BYTES, MAX_FILE_BYTES, MAX_TOTAL_DIR_SECTORS, descriptor_crc16};

#[test]
fn metadata_ranges_clamp_a_hostile_metadata_size() {
    let fs = fs_of(1_000_000, 500_000, Vec::new());
    let ranges = fs
        .metadata_sector_ranges(&mut MemDisc::new())
        .expect("ranges");
    assert!(
        ranges.iter().all(|r| r.1 <= MAX_STRUCT_SECTORS),
        "no range may exceed the structure cap: {ranges:?}"
    );
    assert!(
        ranges.contains(&(1_000_000, MAX_STRUCT_SECTORS)),
        "the metadata start is covered: {ranges:?}"
    );
}

#[test]
fn range_walks_fail_instead_of_collecting_unbounded_extents() {
    // Each file declares the length its 228 one-sector extents hold.
    let files: Vec<DirEntry> = (1..=400)
        .map(|i| DirEntry {
            size: 228 * 2048,
            ..file(&format!("F{i}"), i)
        })
        .collect();
    let fs = fs_of(0, 1, files);
    let a = fs.metadata_sector_ranges(&mut GenReader::new(228));
    assert!(a.is_err(), "collect_file_ranges must cap its list");
    let b = fs.non_stream_ranges(&mut GenReader::new(228));
    assert!(b.is_err(), "non_stream_ranges must cap its list");
}

#[test]
fn range_walks_read_a_shared_icb_once() {
    let files: Vec<DirEntry> = (0..50).map(|i| file(&format!("F{i}"), 5)).collect();
    let fs = fs_of(0, 1, files);
    let mut r = GenReader::new(3);
    fs.metadata_sector_ranges(&mut r).expect("ranges");
    assert_eq!(r.reads[&5], 1, "shared ICB read once (collect_file_ranges)");
    let mut r = GenReader::new(3);
    fs.non_stream_ranges(&mut r).expect("ranges");
    assert_eq!(r.reads[&5], 1, "shared ICB read once (non_stream_ranges)");
}

// A File Entry that fails to read must fail the staging plan (else the staged image
// silently lacks that file's data); an embedded-data entry is skipped, its data
// already being in the staged File Entry.
#[test]
fn non_stream_ranges_fail_on_an_unread_entry_but_skip_embedded_data() {
    let fs = fs_of(0, 1, vec![file("A", 5), file("B", 6)]);
    let mut src = FaultyDisc::new(GenReader::new(1), &[6], Fault::NoAnswer, 0);
    let err = fs.non_stream_ranges(&mut src);
    assert!(matches!(err, Err(Error::Read(_))), "{err:?}");
    assert_eq!(src.reads.last(), Some(&6));

    let mut r = GenReader::new(1);
    let mut embedded = efe(100);
    embedded[34..36].copy_from_slice(&3u16.to_le_bytes());
    r.over.insert(6, embedded);
    fs.non_stream_ranges(&mut r)
        .expect("embedded data is not an error");
}

#[test]
fn file_extents_refuse_an_extent_that_ends_past_the_lba_space() {
    let fs = fs_of(0, 1, vec![file("F", 7)]);
    let mut r = GenReader::new(0);
    let mut e = efe(8);
    put_ad(&mut e, 0, 4096, u32::MAX);
    r.over.insert(7, e);
    assert!(fs.file_extents(&mut r, "/F").is_err());
    assert!(fs.file_extents_addressing(&mut r, "/F").is_err());
}

#[test]
fn vds_fault_after_the_partition_descriptor_is_not_a_verdict() {
    let mut disc = MemDisc::new();
    build_udf_skeleton(&mut disc, 10);
    // Block 0 of the partition is a File Entry, as on a metadata-partition disc.
    disc.put_bytes(PART_START, &266u16.to_le_bytes());
    let mut src = FaultyDisc::new(disc, &[33], Fault::NoAnswer, 0);
    let err = read_filesystem(&mut src).expect_err("fault must surface");
    assert!(matches!(err, Error::Read(_)), "{err:?}");
}

#[test]
fn single_partition_disc_with_an_unreadable_lvd_still_mounts() {
    let disc = fixture::volume(&dir("", 10, vec![], vec![]));
    let mut src = FaultyDisc::new(disc, &[33], Fault::NoAnswer, 0);
    let fs = read_filesystem(&mut src).expect("must still mount");
    assert_eq!(fs.partition_start, PART_START);
}

// Corrupt (non-FID) tag inside a subdirectory: that dir lists empty, the scan survives.
#[test]
fn a_corrupt_fid_tag_in_a_subdirectory_lists_it_empty() {
    let mut r = GenReader::new(0);
    lay_root(&mut r, &fid("DAB", 1000, true));
    let mut d = efe(8);
    put_ad(&mut d, 0, 128, 7);
    r.over.insert(1000, d);
    // One good entry, then the corrupt tag: the entry already parsed goes too.
    let mut bad = [0u8; 2048];
    let good = fid("DAB", 1001, false);
    bad[..good.len()].copy_from_slice(&good);
    bad[good.len()..good.len() + 2].copy_from_slice(&266u16.to_le_bytes());
    r.over.insert(7, bad);
    let root = walk(&mut r, 5).expect("subdirectory corruption must not fail the walk");
    assert_eq!(root.entries.len(), 1);
    assert!(root.entries[0].entries.is_empty());
}

#[test]
fn directory_walk_caps_sectors_read_across_subdirectories() {
    // Root lists 100 subdirectories; each declares a 1 MiB extent of no FIDs.
    let fids: Vec<u8> = (0..100u32)
        .flat_map(|k| fid(&format!("D{k:02}"), 1000 + k, true))
        .collect();
    let mut r = GenReader::new(0);
    lay_root(&mut r, &fids);
    for k in 0..100u32 {
        let mut d = efe(8);
        put_ad(&mut d, 0, MAX_DIR_BYTES, 100_000);
        r.over.insert(1000 + k, d);
    }
    // Zeroed data: each subdirectory lists empty, so only the tree-wide budget can trip.
    for s in 100_000..100_000 + MAX_DIR_BYTES / 2048 {
        r.over.insert(s, [0u8; 2048]);
    }
    let res = walk(&mut r, 5);
    assert!(res.is_err(), "tree-wide sector budget must trip");
    let data_reads: usize = (100_000..100_000 + MAX_DIR_BYTES / 2048)
        .map(|s| r.reads.get(&s).copied().unwrap_or(0))
        .sum();
    assert!(
        data_reads <= (MAX_TOTAL_DIR_SECTORS + MAX_DIR_BYTES / 2048) as usize,
        "sectors read must stay near the cap: {data_reads}"
    );
}

#[test]
fn non_stream_ranges_cover_structures_and_non_stream_data_only() {
    let mut r = GenReader::new(0);
    let mut a = efe(16);
    put_ad(&mut a, 0, 2048, 20);
    put_ad(&mut a, 1, 2048 | (1 << 30), 700);
    r.over.insert(300, a);
    let mut s = efe(8);
    put_ad(&mut s, 0, 10 * 2048, 9000);
    r.over.insert(103, s);
    let dir = listed_dir;
    let stream = dir("STREAM", 2, vec![file("00000.m2ts", 3)]);
    let bdmv = dir("BDMV", 1, vec![stream, file("a.bin", 4)]);
    let mut fs = fs_of(100, 8, vec![bdmv]);
    fs.meta = MetaMap {
        extents: vec![(100, 4), (300, 4)],
        open: true,
    };
    fs.partition_start = 50;
    assert_eq!(
        fs.non_stream_ranges(&mut r).expect("ranges"),
        vec![(0, 50), (70, 1), (100, 8), (300, 4)]
    );
}

#[test]
fn utf16_cs0_combines_surrogate_pairs() {
    // U+1F600 is D83D DE00.
    assert_eq!(
        parse_udf_name(&[16, 0, b'A', 0xD8, 0x3D, 0xDE, 0x00]),
        "A\u{1F600}"
    );
}

#[test]
fn cs0_names_carry_no_control_characters() {
    assert_eq!(
        parse_udf_name(&[8, b'a', 0x1B, b'[', b'2', b'J', b'b']),
        "a[2Jb"
    );
    assert_eq!(parse_udf_name(&[8, b'a', 0x7F, 0x9B, b'b']), "ab");
}

#[test]
fn read_file_fails_when_extents_cover_less_than_the_declared_size() {
    let mut r = GenReader::new(0);
    let mut icb = efe(8);
    put_ad(&mut icb, 0, 2048, 10);
    r.over.insert(5, icb);
    let mut f = file("F", 5);
    f.size = 8192;
    let fs = fs_of(0, 1, vec![f]);
    assert!(matches!(
        fs.read_file(&mut r, "/F"),
        Err(Error::Damaged { .. })
    ));
}

#[test]
fn non_stream_ranges_map_directory_data_through_the_metadata_partition() {
    let mut r = GenReader::new(0);
    let mut icb = efe(8);
    put_ad(&mut icb, 0, 2048, 3);
    r.over.insert(105, icb);
    let mut dir = file("D", 5);
    dir.is_dir = true;
    let mut fs = fs_of(100, 1, vec![dir]);
    fs.partition_start = 50;
    let ranges = fs.non_stream_ranges(&mut r).expect("ranges");
    let covers = |lba: u32| ranges.iter().any(|&(s, n)| (s..s + n).contains(&lba));
    assert!(
        covers(103),
        "directory data sits at metadata block 3: {ranges:?}"
    );
    assert!(!covers(53), "not at partition_start + 3: {ranges:?}");
}

#[test]
fn eight_bit_cs0_is_latin1() {
    assert_eq!(parse_udf_name(&[8, 0xE9, b'A']), "\u{e9}A");
}

// A FID naming `name` (8-bit CS0) at ICB `icb`, padded to four bytes.
fn fid(name: &str, icb: u32, is_dir: bool) -> Vec<u8> {
    let l_fi = name.len() + 1;
    let mut f = vec![0u8; (38 + l_fi).div_ceil(4) * 4];
    f[0..2].copy_from_slice(&257u16.to_le_bytes());
    f[18] = if is_dir { 0x02 } else { 0 };
    f[19] = l_fi as u8;
    f[24..28].copy_from_slice(&icb.to_le_bytes());
    f[38] = 8;
    f[39..39 + name.len()].copy_from_slice(name.as_bytes());
    f
}

// Lays a root directory (ICB at 5, data from sector 6) holding `fids`.
fn lay_root(r: &mut GenReader, fids: &[u8]) {
    let mut root = efe(8);
    put_ad(&mut root, 0, fids.len() as u32, 6);
    r.over.insert(5, root);
    for (i, c) in fids.chunks(2048).enumerate() {
        let mut s = [0u8; 2048];
        s[..c.len()].copy_from_slice(c);
        r.over.insert(6 + i as u32, s);
    }
}

#[test]
fn directory_walk_caps_allocation_blocks_across_subdirectories() {
    let fids: Vec<u8> = (0..100u32)
        .flat_map(|k| fid(&format!("D{k:02}"), 1000 + k, true))
        .collect();
    let mut r = GenReader::new(0);
    lay_root(&mut r, &fids);
    // Each subdirectory continues into one shared chain of 255 descriptor blocks.
    for k in 0..100u32 {
        let mut d = efe(8);
        put_ad(&mut d, 0, (3 << 30) | 2048, 2000);
        r.over.insert(1000 + k, d);
    }
    lay_aed_chain(&mut r);
    let res = walk(&mut r, 5);
    assert!(res.is_err(), "tree-wide sector budget must trip");
    let aed_reads: usize = (2000..2255u32)
        .map(|s| r.reads.get(&s).copied().unwrap_or(0))
        .sum();
    assert!(
        aed_reads <= MAX_TOTAL_DIR_SECTORS as usize,
        "descriptor blocks read must stay within the cap: {aed_reads}"
    );
}

#[test]
fn a_file_entry_with_a_bad_tag_is_warned_about() {
    let mut r = GenReader::new(0);
    lay_root(&mut r, &fid("DAB", 1000, false));
    r.over.insert(1000, [0u8; 2048]);
    let (root, events) = crate::testlog::capture(|| walk(&mut r, 5));
    assert_eq!(root.expect("walk").entries[0].size, 0);
    let warns = events
        .iter()
        .filter(|e| e.level == tracing::Level::WARN && e.field("sector").is_some())
        .count();
    assert_eq!(warns, 1, "{events:?}");
}

// `/BDMV/STREAM` holding `files`, over a contiguous metadata partition at 0.
#[test]
fn an_unrecorded_tail_past_the_file_length_is_not_a_hole() {
    let mut r = GenReader::new(0);
    let mut icb = efe(16);
    put_ad(&mut icb, 0, 4096, 10);
    put_ad(&mut icb, 1, (1 << 30) | 8192, 50);
    r.over.insert(7, icb);
    let mut f = file("F", 7);
    f.size = 4096;
    let mut fs = fs_of(0, 1, vec![f]);
    assert_eq!(fs.file_extents(&mut r, "/F").expect("tail"), vec![(10, 2)]);
    // The same space inside the file's length is a hole.
    fs.root.entries[0].size = 8192;
    assert!(matches!(
        fs.file_extents(&mut r, "/F"),
        Err(Error::Unrecorded { .. })
    ));
}

#[test]
fn a_short_read_is_an_error_not_zeros() {
    struct Short(GenReader, u32);
    impl SectorRead for Short {
        fn capacity_sectors(&self) -> u32 {
            0
        }

        fn read_sectors(&mut self, lba: u32, buf: &mut [u8], r: bool) -> std::io::Result<usize> {
            if lba == self.1 {
                return Ok(0);
            }
            self.0.read_sectors(lba, buf, r)
        }
    }
    let mut r = GenReader::new(0);
    let mut icb = efe(8);
    put_ad(&mut icb, 0, 2048, 10);
    r.over.insert(5, icb);
    let fs = fs_of(0, 1, vec![file("F", 5)]);
    let mut src = Short(r, 10);
    let got = fs.read_file(&mut src, "/F");
    assert!(matches!(got, Err(Error::Damaged { .. })), "{got:?}");
}

// `/BDMV/STREAM` with `n` files; its FID list starts at partition block 31.
fn damaged_stream_disc(n: u32) -> MemDisc {
    let names: Vec<String> = (0..n).map(|i| format!("{i:05}.m2ts")).collect();
    stream_disc(&names)
}

// `/BDMV/STREAM` holding files of these `names`, in order.
fn stream_disc(names: &[String]) -> MemDisc {
    use fixture::{dir, volume};
    let files = (0u32..)
        .zip(names)
        .map(|(i, name)| fixture::file(name, 100 + i, 1000 + i, 2048, true))
        .collect();
    let stream = dir("STREAM", 30, files, Vec::new());
    let bdmv = dir("BDMV", 20, Vec::new(), vec![stream]);
    volume(&dir("", 10, Vec::new(), vec![bdmv]))
}

fn break_off_events(disc: &mut MemDisc) -> usize {
    let (fs, events) = crate::testlog::capture(|| read_filesystem(disc));
    fs.expect("mount");
    events
        .iter()
        .filter(|e| {
            e.level == tracing::Level::WARN
                && e.target == "udf"
                && e.message().contains("breaks off")
        })
        .count()
}

#[test]
fn a_blank_directory_sector_is_warned_about() {
    let mut disc = damaged_stream_disc(80);
    disc.put_bytes(PART_START + 32, &[0u8; 2048]);
    assert_eq!(break_off_events(&mut disc), 1);

    // Zero padding up to a declared length of one sector is not damage.
    let mut disc = damaged_stream_disc(3);
    disc.put_bytes(PART_START + 30, &fixture::build_file_icb(2048, 31, false));
    assert_eq!(break_off_events(&mut disc), 0);
}

fn empty_root_disc() -> MemDisc {
    fixture::volume(&dir("", 10, vec![], vec![]))
}

#[test]
fn a_backup_anchor_mounts_a_disc_with_sector_256_unreadable() {
    let mount = |at: u32, tagged: u32| {
        let mut disc = empty_root_disc();
        disc.put_bytes(at, &anchor(tagged, None, None));
        read_filesystem(&mut FaultyDisc::new(disc, &[256], Fault::Sector, 5_000))
    };
    for at in [4_999, 4_743] {
        mount(at, at).unwrap_or_else(|e| panic!("anchor at {at}: {e:?}"));
    }
    let got = mount(4_999, 0);
    assert!(matches!(got, Err(Error::Read(_))), "{got:?}");
}

#[test]
fn the_reserve_descriptor_sequence_is_used() {
    let mut disc = empty_root_disc();
    disc.put_bytes(256, &anchor(256, Some(32), Some(1_000)));
    for (i, lba) in (32..35).enumerate() {
        disc.put(1_000 + i as u32, disc.sector(lba));
    }
    let fs = read_filesystem(&mut FaultyDisc::new(disc, &[32], Fault::Sector, 0)).expect("mount");
    assert_eq!(fs.partition_start, PART_START);
}

#[test]
fn a_bounded_prefix_of_a_file_past_the_size_cap_reads() {
    let mut r = GenReader::new(0);
    let mut icb = efe(8);
    put_ad(&mut icb, 0, 134_217_728, 10);
    r.over.insert(5, icb);
    let mut f = file("F", 5);
    f.size = 134_217_728;
    let fs = fs_of(0, 1, vec![f]);
    let got = fs.read_file_prefix(&mut r, "/F", 64).expect("prefix");
    assert_eq!(got.len(), 64);
    let mut read: Vec<u32> = r.reads.keys().copied().collect();
    read.sort_unstable();
    assert_eq!(read, [5, 10]);
}

#[test]
fn read_file_rejects_oversized_info_length() {
    // A file of that size that the disc does hold is refused before any data is read.
    let mut r = GenReader::new(0);
    let mut icb = efe(8);
    put_ad(&mut icb, 0, MAX_FILE_BYTES as u32 + 1, 10);
    r.over.insert(5, icb);
    let mut f = file("F", 5);
    f.size = MAX_FILE_BYTES + 1;
    let fs = fs_of(0, 1, vec![f]);
    let got = fs.read_file(&mut r, "/F");
    assert!(matches!(got, Err(Error::Damaged { .. })), "{got:?}");
    assert!(!r.reads.contains_key(&10));
}

#[test]
fn a_name_overrun_in_a_subdirectory_lists_it_empty() {
    let mut r = GenReader::new(0);
    lay_root(&mut r, &fid("DAB", 1000, true));
    let mut d = efe(8);
    put_ad(&mut d, 0, 128, 7);
    r.over.insert(1000, d);
    let mut data = [0u8; 2048];
    let good = fid("DAB", 1001, false);
    data[..good.len()].copy_from_slice(&good);
    let mut bad = fid("OVERRUN", 1002, false);
    bad[36..38].copy_from_slice(&60_000u16.to_le_bytes());
    data[good.len()..good.len() + bad.len()].copy_from_slice(&bad);
    r.over.insert(7, data);
    let root = walk(&mut r, 5).expect("a damaged subdirectory must not fail the walk");
    assert!(root.entries[0].entries.is_empty());
}

#[test]
fn non_stream_ranges_keep_data_a_stream_file_shares_with_another_file() {
    let mut r = GenReader::new(0);
    let mut icb = efe(8);
    put_ad(&mut icb, 0, 2048, 900);
    r.over.insert(3, icb);
    let dir = listed_dir;
    let stream = dir("STREAM", 2, vec![file("00000.m2ts", 3)]);
    let fs = fs_of(
        0,
        8,
        vec![dir("BDMV", 1, vec![stream]), file("copy.bin", 3)],
    );
    let ranges = fs.non_stream_ranges(&mut r).expect("ranges");
    let covered = ranges.iter().any(|&(s, n)| (s..s + n).contains(&900));
    assert!(covered, "{ranges:?}");
}

#[test]
fn a_blank_directory_sector_makes_the_listing_incomplete() {
    for (files, blank) in [(80, 32), (80, 33), (60, 32)] {
        let mut disc = damaged_stream_disc(files);
        disc.put_bytes(PART_START + blank, &[0u8; 2048]);
        let fs = read_filesystem(&mut disc).expect("mount");
        assert!(fs.listing_incomplete(), "{files} files, block {blank}");
    }
}

#[test]
fn zero_padding_of_a_directory_list_is_not_damage() {
    for (files, len) in [(3, 2048u64), (3, 3 * 2048), (78, 4 * 2048)] {
        let mut disc = damaged_stream_disc(files);
        disc.put_bytes(PART_START + 30, &fixture::build_file_icb(len, 31, false));
        assert_eq!(break_off_events(&mut disc), 0, "{files} files, {len} bytes");
        let fs = read_filesystem(&mut disc).expect("mount");
        assert!(!fs.listing_incomplete(), "{files} files, {len} bytes");
    }
}

// The last entry crosses a sector boundary: the blank sector takes the end of its name, or
// its name length.
#[test]
fn a_cut_last_entry_makes_the_listing_incomplete() {
    for first in [50, 78] {
        let mut names = vec![format!("{}.m2ts", "a".repeat(first - 5))];
        names.extend((0..36).map(|i| format!("{i:05}.m2ts")));
        names.push("zzzzz.m2ts".to_string());
        let mut disc = stream_disc(&names);
        disc.put_bytes(PART_START + 32, &[0u8; 2048]);
        let fs = read_filesystem(&mut disc).expect("mount");
        assert!(fs.listing_incomplete(), "first name of {first}");
    }
}

#[test]
fn bytes_past_the_information_length_are_not_damage() {
    let mut disc = damaged_stream_disc(3);
    // Parent entry 40 bytes, three files of 52.
    let mut icb = fixture::build_file_icb(2048, 31, false);
    icb[56..64].copy_from_slice(&196u64.to_le_bytes());
    disc.put_bytes(PART_START + 30, &icb);
    let mut list = [0u8; 2048];
    disc.read_sectors(PART_START + 31, &mut list, false)
        .expect("list");
    list[196..].fill(0xEE);
    disc.put_bytes(PART_START + 31, &list);
    let fs = read_filesystem(&mut disc).expect("mount");
    assert!(!fs.listing_incomplete());
    let stream = fs.find_dir("/BDMV/STREAM").expect("STREAM");
    assert_eq!(stream.entries.len(), 3);
}

#[test]
fn a_directory_whose_extent_list_overruns_is_incomplete() {
    let mut disc = MemDisc::new();
    build_udf_skeleton(&mut disc, 10);
    let entry = fid("A", 12, false);
    let mut root = efe(4096);
    put_ad(&mut root, 0, entry.len() as u32, 11);
    // Unrecorded extents to the end of the sector, and no terminator.
    for i in 1..229 {
        put_ad(&mut root, i, (1 << 30) | 2048, 0);
    }
    disc.put_bytes(PART_START + 10, &root);
    disc.put_bytes(PART_START + 11, &entry);
    disc.put_bytes(PART_START + 12, &fixture::build_file_icb(2048, 20, false));
    let fs = read_filesystem(&mut disc).expect("mount");
    assert_eq!(fs.root.entries.len(), 1);
    assert!(fs.listing_incomplete());
}

// Rewrites the sequence as: `first` at 32, the skeleton's LVD, `second`, a terminator.
fn two_partition_descriptors(first: [u8; 2048], second: [u8; 2048]) -> MemDisc {
    let mut disc = empty_root_disc();
    disc.put_bytes(32, &first);
    disc.put_bytes(34, &second);
    let mut td = [0u8; 2048];
    td[0..2].copy_from_slice(&8u16.to_le_bytes());
    disc.put_bytes(35, &td);
    disc
}

#[test]
fn a_superseded_partition_descriptor_is_ignored() {
    let mut disc = two_partition_descriptors(
        partition_descriptor(0, 5, PART_START),
        partition_descriptor(0, 1, 9_000),
    );
    let fs = read_filesystem(&mut disc).expect("mount");
    assert_eq!(fs.partition_start(), PART_START);
}

#[test]
fn later_metadata_extents_share_one_cap() {
    let mut fs = fs_of(0, 8, Vec::new());
    fs.meta = MetaMap {
        extents: vec![(0, 8), (1_000_000, 500_000), (2_000_000, 500_000)],
        open: true,
    };
    let ranges = fs
        .metadata_sector_ranges(&mut MemDisc::new())
        .expect("ranges");
    let total: u64 = ranges.iter().map(|r| u64::from(r.1)).sum();
    assert!(total <= 2 * u64::from(MAX_STRUCT_SECTORS), "{ranges:?}");
}

#[test]
fn a_small_file_does_not_prefetch_a_huge_extent() {
    let fs = fs_of(0, 1, vec![file("F", 5)]);
    let mut r = GenReader::new(0);
    let mut icb = efe(8);
    put_ad(&mut icb, 0, 0x3FFF_F800, 900);
    r.over.insert(5, icb);
    let ranges = fs.metadata_sector_ranges(&mut r).expect("ranges");
    assert!(ranges.contains(&(900, 1)), "{ranges:?}");
}

#[test]
fn range_walks_cap_shared_descriptor_chains() {
    let files = (0..100).map(|k| file(&format!("F{k}"), 1000 + k)).collect();
    let fs = fs_of(0, 1, files);
    let reader = || {
        let mut r = GenReader::new(0);
        lay_aed_chain(&mut r);
        for k in 0..100u32 {
            let mut d = efe(8);
            put_ad(&mut d, 0, (3 << 30) | 2048, 2000);
            r.over.insert(1000 + k, d);
        }
        r
    };
    let chain_reads = |r: &GenReader| -> usize {
        (2000..2255u32)
            .map(|s| r.reads.get(&s).copied().unwrap_or(0))
            .sum()
    };
    let cap = MAX_TOTAL_DIR_SECTORS as usize + 255;

    let mut r = reader();
    assert!(fs.metadata_sector_ranges(&mut r).is_err());
    assert!(chain_reads(&r) <= cap, "{}", chain_reads(&r));
    let mut r = reader();
    assert!(fs.non_stream_ranges(&mut r).is_err());
    assert!(chain_reads(&r) <= cap, "{}", chain_reads(&r));
}

// UDF 2.50 allows two prevailing Partition Descriptors: numbers do not compare across them.
#[test]
fn another_partitions_descriptor_supersedes_nothing() {
    let mut disc = two_partition_descriptors(
        partition_descriptor(1, 5, 9_000),
        partition_descriptor(2, 1, PART_START),
    );
    let fs = read_filesystem(&mut disc).expect("mount");
    assert_eq!(fs.partition_start(), PART_START);
}

#[test]
fn non_stream_ranges_go_on_past_a_folder_the_mount_lists_empty() {
    use fixture::volume;
    let dir = |name: &str, icb, subdirs| crate::fixture::dir(name, icb, vec![], subdirs);
    let jar = dir("JAR", 40, Vec::new());
    let bdmv = dir("BDMV", 20, vec![jar]);
    let mut disc = volume(&dir("", 10, vec![bdmv]));
    // A continuation block that is blank, not a descriptor; then a blank File Entry.
    let mut icb = fixture::build_file_icb(2048, 900, false);
    icb[216..220].copy_from_slice(&((3u32 << 30) | 2048).to_le_bytes());
    for entry in [icb, [0; 2048]] {
        disc.put(PART_START + 40, entry);
        let fs = read_filesystem(&mut disc).expect("mount");
        let ranges = fs.non_stream_ranges(&mut disc).expect("ranges");
        let at = PART_START + 40;
        assert!(
            ranges.iter().any(|&(s, n)| at >= s && at - s < n),
            "{ranges:?}"
        );
        let mut staged = disc.scoped(&ranges);
        let again = read_filesystem(&mut staged).expect("mount of the staged image");
        assert!(again.find_dir("/BDMV/JAR").expect("JAR").entries.is_empty());
        assert!(again.listing_incomplete());
    }
}

#[test]
fn a_file_past_the_information_length_is_not_listed() {
    let mut disc = damaged_stream_disc(4);
    // Parent entry 40 bytes, four files of 52; the list ends after the third.
    let mut icb = fixture::build_file_icb(248, 31, false);
    icb[56..64].copy_from_slice(&196u64.to_le_bytes());
    disc.put_bytes(PART_START + 30, &icb);
    let fs = read_filesystem(&mut disc).expect("mount");
    let stream = fs.find_dir("/BDMV/STREAM").expect("STREAM");
    assert_eq!(stream.entries.len(), 3);
    assert!(!fs.listing_incomplete());
}

#[test]
fn a_directory_shorter_than_its_information_length_is_incomplete() {
    let mut disc = damaged_stream_disc(3);
    let mut icb = fixture::build_file_icb(196, 31, false);
    icb[56..64].copy_from_slice(&4096u64.to_le_bytes());
    disc.put_bytes(PART_START + 30, &icb);
    let fs = read_filesystem(&mut disc).expect("mount");
    let stream = fs.find_dir("/BDMV/STREAM").expect("STREAM");
    assert_eq!(stream.entries.len(), 3);
    assert!(fs.listing_incomplete());
}

#[test]
fn the_partition_the_logical_volume_names_is_used() {
    let mut disc = two_partition_descriptors(
        partition_descriptor(0, 1, PART_START),
        partition_descriptor(1, 1, 9_000),
    );
    let mut lvd = [0u8; 2048];
    disc.read_sectors(33, &mut lvd, false).expect("lvd");
    // A type-1 partition map naming partition 0.
    lvd[440..446].copy_from_slice(&[1, 6, 1, 0, 0, 0]);
    disc.put_bytes(33, &lvd);
    let fs = read_filesystem(&mut disc).expect("mount");
    assert_eq!(fs.partition_start(), PART_START);
}

// The main sequence lost its Logical Volume Descriptor; the reserve, which names the file set
// off block 0, still has it.
#[test]
fn a_lost_volume_descriptor_is_read_from_the_reserve() {
    let mut disc = empty_root_disc();
    disc.put_bytes(256, &anchor(256, Some(32), Some(1_000)));
    let mut sequence = vec![0u8; 3 * 2048];
    disc.read_sectors(32, &mut sequence, false).unwrap();
    sequence[2048 + 252..2048 + 256].copy_from_slice(&5u32.to_le_bytes());
    disc.put_bytes(1_000, &sequence);
    disc.put_bytes(33, &[0; 2048]);
    let mut file_set = [0u8; 2048];
    disc.read_sectors(PART_START, &mut file_set, false).unwrap();
    disc.put_bytes(PART_START + 5, &file_set);
    disc.put_bytes(PART_START, &[0; 2048]);
    let fs = read_filesystem(&mut disc).expect("the reserve sequence mounts");
    assert_eq!(fs.partition_start(), PART_START);
}

// With no copy of it anywhere the partition is still mounted.
#[test]
fn a_volume_with_no_logical_volume_descriptor_still_mounts() {
    let mut disc = empty_root_disc();
    disc.put_bytes(33, &[0; 2048]);
    let fs = read_filesystem(&mut disc).expect("mounts on the partition alone");
    assert_eq!(fs.partition_start(), PART_START);
}

#[test]
fn a_folders_size_is_its_information_length() {
    let mut disc = empty_root_disc();
    // A 2,048-byte extent holding a 40-byte list: the parent entry alone.
    let mut icb = super::fixture::build_file_icb(40, 11, false);
    icb[216..220].copy_from_slice(&2048u32.to_le_bytes());
    disc.put_bytes(PART_START + 10, &icb);
    let fs = read_filesystem(&mut disc).expect("fs");
    assert_eq!(fs.root.size, 40);
}

#[test]
fn an_unreadable_stream_entry_of_an_image_is_no_obstacle() {
    let fs = stream_fs(vec![file("00001.m2ts", 100)]);
    let mut src = FaultyDisc::new(GenReader::new(1), &[100], Fault::Source, 5_000);
    fs.non_stream_ranges(&mut src).expect("ranges");
}

#[test]
fn a_far_metadata_partition_does_not_load_the_start_of_the_disc() {
    let mut fs = fs_of(1_000_000, 100, Vec::new());
    fs.mount_ranges = vec![(256, 1), (32, 32)];
    let ranges = fs
        .metadata_sector_ranges(&mut MemDisc::new())
        .expect("ranges");
    let total: u64 = ranges.iter().map(|r| u64::from(r.1)).sum();
    assert!(total <= 200, "{ranges:?}");
    assert!(ranges.contains(&(1_000_000, 100)), "{ranges:?}");
}

#[test]
fn a_fault_past_a_file_s_length_does_not_cost_the_file() {
    let mut r = GenReader::new(0);
    let mut icb = efe(8);
    put_ad(&mut icb, 0, 8192, 900);
    r.over.insert(5, icb);
    let mut f = file("F", 5);
    f.size = 3000;
    let fs = fs_of(0, 1, vec![f]);
    let mut src = FaultyDisc::new(r, &[903], Fault::Sector, 0);
    let got = fs.read_file(&mut src, "/F").expect("the data is whole");
    assert_eq!(got.len(), 3000);
}

#[test]
fn a_backup_anchor_mounts_an_image_whose_sector_256_fails() {
    for at in [4_999, 4_743] {
        let mut disc = empty_root_disc();
        disc.put_bytes(at, &anchor(at, None, None));
        let mut src = FaultyDisc::new(disc, &[256], Fault::Source, 5_000);
        read_filesystem(&mut src).unwrap_or_else(|e| panic!("anchor at {at}: {e:?}"));
    }
}

// A source that states no size is a live drive: its failed read ends the mount.
#[test]
fn a_failed_anchor_read_of_a_drive_ends_the_mount() {
    let mut disc = empty_root_disc();
    disc.put_bytes(4_999, &anchor(4_999, None, None));
    let mut src = FaultyDisc::new(disc, &[256], Fault::Ended, 0);
    let got = read_filesystem_sized(&mut src, 5_000).map(|_| ());
    assert!(matches!(got, Err(Error::Read(_))), "{got:?}");
    assert_eq!(src.reads, [256]);
}

#[test]
fn the_metadata_ranges_of_a_plain_partition_mount_on_their_own() {
    let ifo = file_with("VIDEO_TS.IFO", 30, 500, vec![7u8; 2048], false);
    let video_ts = dir("VIDEO_TS", 20, vec![ifo], vec![]);
    let root = dir("", 10, vec![], vec![video_ts]);
    let (mut disc, fs) = mount(&root);
    let ranges = fs.metadata_sector_ranges(&mut disc).expect("ranges");
    let mut scoped = disc.scoped(&ranges);
    let copy = read_filesystem(&mut scoped).expect("the ranges mount");
    let data = copy.read_file(&mut scoped, "/VIDEO_TS/VIDEO_TS.IFO");
    assert_eq!(data.expect("read"), vec![7u8; 2048]);
}

#[test]
fn the_ranges_hold_a_file_s_continuation_blocks() {
    let ifo = file_with("VIDEO_TS.IFO", 30, 500, vec![7u8; 2048], false);
    let video_ts = dir("VIDEO_TS", 20, vec![ifo], vec![]);
    let root = dir("", 10, vec![], vec![video_ts]);
    let mut disc = volume(&root);
    // The file's descriptors continue in a block of their own.
    let mut icb = [0u8; 2048];
    disc.read_sectors(PART_START + 30, &mut icb, false)
        .expect("read");
    icb[216..220].copy_from_slice(&((3u32 << 30) | 2048).to_le_bytes());
    icb[220..224].copy_from_slice(&900u32.to_le_bytes());
    disc.put_bytes(PART_START + 30, &icb);
    let mut aed = [0u8; 2048];
    aed[0..2].copy_from_slice(&258u16.to_le_bytes());
    aed[20..24].copy_from_slice(&8u32.to_le_bytes());
    aed[24..28].copy_from_slice(&2048u32.to_le_bytes());
    aed[28..32].copy_from_slice(&500u32.to_le_bytes());
    disc.put_bytes(PART_START + 900, &aed);

    let fs = read_filesystem(&mut disc).expect("fs");
    let ranges = fs.metadata_sector_ranges(&mut disc).expect("ranges");
    let mut scoped = disc.scoped(&ranges);
    let copy = read_filesystem(&mut scoped).expect("the ranges mount");
    let data = copy.read_file(&mut scoped, "/VIDEO_TS/VIDEO_TS.IFO");
    assert_eq!(data.expect("read"), vec![7u8; 2048]);
}

#[test]
fn a_folder_list_no_mount_reads_is_left_out_of_the_ranges() {
    let fs = fs_of(
        0,
        0,
        vec![DirEntry {
            name: "D".into(),
            is_dir: true,
            meta_lba: 7,
            size: 0,
            entries: vec![],
        }],
    );
    let mut r = GenReader::new(0);
    let mut icb = efe(8);
    put_ad(&mut icb, 0, 0x3FFF_F800, 900);
    r.over.insert(7, icb);
    let public = fs.metadata_sector_ranges(&mut r).expect("ranges");
    let staged = fs.non_stream_ranges(&mut r).expect("staging ranges");
    for ranges in [public, staged] {
        let total: u64 = ranges.iter().map(|r| u64::from(r.1)).sum();
        assert!(total < 1_000, "{ranges:?}");
    }
}

#[test]
fn the_ranges_hold_what_the_mount_read_outside_the_partition() {
    let mut fs = fs_of(300, 100, Vec::new());
    fs.mount_ranges = vec![(9_743, 1)];
    fs.meta_file_lba = Some(9_000);
    let ranges = fs
        .metadata_sector_ranges(&mut MemDisc::new())
        .expect("ranges");
    assert!(ranges.contains(&(9_743, 1)), "{ranges:?}");
    assert!(ranges.contains(&(9_000, 1)), "{ranges:?}");
}

#[test]
fn extents_shorter_than_the_file_are_reported() {
    let mut f = file("00001.m2ts", 100);
    f.size = 1_000_000;
    let fs = fs_of(0, 1, Vec::new());
    let mut r = GenReader::new(1);
    let (got, events) = crate::testlog::capture(|| fs.entry_extents(&mut r, &f, "/x"));
    assert_eq!(got.expect("extents").len(), 1);
    assert!(
        events
            .iter()
            .any(|e| e.level == tracing::Level::WARN && e.target == "udf"),
        "{events:?}"
    );
}

// A last entry crossing into the next sector may hold nothing but zeros there. Its CRC proves
// those are its own bytes; a blank sector anywhere else is still a lost one.
#[test]
fn a_last_entry_ending_in_zeros_is_not_a_lost_sector() {
    let first: Vec<u8> = (0..7u32)
        .flat_map(|i| fid(&"x".repeat(241), 1000 + i, false))
        .collect();
    assert_eq!(first.len(), 1960);
    // The last entry, its name ending in `tail`, with a CRC of `crc_len` bytes and a checksum.
    let last = |tail: [u8; 2], crc_len: u16| {
        let mut f = fid(&"y".repeat(50), 1007, false);
        f[38] = 16;
        for pair in f[39..87].chunks_mut(2) {
            pair.copy_from_slice(&[0, b'a']);
        }
        f[87..89].copy_from_slice(&tail);
        f[10..12].copy_from_slice(&crc_len.to_le_bytes());
        let crc = descriptor_crc16(&f[16..89]);
        f[8..10].copy_from_slice(&crc.to_le_bytes());
        f[4] = 0;
        f[4] = f[..16].iter().fold(0u8, |sum, &b| sum.wrapping_add(b));
        f
    };
    let walk = |list: &[u8], blank: bool| {
        let mut r = GenReader::new(0);
        lay_root(&mut r, list);
        if blank {
            r.over.insert(7, [0u8; 2048]);
        }
        let meta = MetaMap::contiguous(0);
        let mut walk = Walk::new(&mut r, &meta, false);
        let root = walk.root(5).expect("walk");
        (root.entries.len(), walk.incomplete)
    };
    let with = |tail: Vec<u8>| [first.clone(), tail].concat();

    let whole = with(last([0x4E, 0x00], 73));
    assert_eq!(whole.len(), 2052);
    assert_eq!(walk(&whole, false), (8, Vec::new()));

    // No CRC vouches for the zeros.
    assert_eq!(walk(&with(last([0x4E, 0x00], 0)), false).1, [5]);
    // The second sector held a name byte, and is lost.
    assert_eq!(walk(&with(last([0x4E, 0x01], 73)), true).1, [5]);
    // The second sector held more entries, and is lost.
    let more = [whole, fid("z", 1008, false)].concat();
    assert_eq!(walk(&more, true).1, [5]);
}

// One bad File Entry or list sector costs that folder's files, not the mount.
#[test]
fn a_folder_that_cannot_be_read_is_listed_empty() {
    for bad in [30, 31] {
        let mount = |fault: Fault| {
            let mut src = FaultyDisc::new(damaged_stream_disc(3), &[PART_START + bad], fault, 0);
            read_filesystem(&mut src)
        };
        let fs = mount(Fault::Sector).expect("one damaged folder");
        let stream = fs.find_dir("/BDMV/STREAM").expect("still listed");
        assert!(stream.entries.is_empty(), "{bad}");
        assert!(fs.cut_short(stream).is_some(), "{bad}");

        assert!(matches!(mount(Fault::Ended), Err(Error::Read(_))));
        assert!(mount(Fault::Source).is_err());
    }
}

// A File Entry that did not read at listing is asked again when the file is read.
#[test]
fn a_file_listed_without_its_size_is_read_whole() {
    let lay = |size: u64| {
        let mut r = GenReader::new(0);
        let mut icb = efe(8);
        put_ad(&mut icb, 0, 2048, 10);
        icb[56..64].copy_from_slice(&size.to_le_bytes());
        r.over.insert(5, icb);
        r
    };
    let mut entry = file("F", 5);
    entry.size = 0;
    let listed = entry.clone();
    let fs = fs_of(0, 1, vec![entry]);

    let mut r = lay(2048);
    assert_eq!(fs.read_file(&mut r, "/F").expect("read").len(), 2048);
    // A caller reading the listed size would take the file for an empty one.
    let got = fs.read_entry_limited(&mut r, &listed, Some(0));
    assert!(matches!(got, Err(Error::Damaged { .. })), "{got:?}");

    // A file that is empty stays empty.
    let mut r = lay(0);
    assert!(fs.read_file(&mut r, "/F").expect("read").is_empty());
    let got = fs.read_entry_limited(&mut r, &listed, Some(0));
    assert!(got.expect("empty").is_empty());
}

// A drive failing for good is given up on, not asked for every File Entry.
#[test]
fn a_walk_survives_one_lost_block_of_file_entries_and_no_failing_drive() {
    let mount = |bad: u32| {
        let at: Vec<u32> = (0..bad).map(|i| PART_START + 100 + i).collect();
        let mut src = FaultyDisc::new(damaged_stream_disc(80), &at, Fault::Sector, 0);
        let fs = read_filesystem(&mut src);
        let mut failed: Vec<u32> = src.reads.clone();
        failed.retain(|lba| at.contains(lba));
        failed.sort_unstable();
        failed.dedup();
        (fs, failed.len())
    };
    let (fs, _) = mount(32);
    let fs = fs.expect("one lost ECC block of File Entries");
    let stream = fs.find_dir("/BDMV/STREAM").expect("stream");
    assert_eq!(stream.entries.len(), 80);

    let (fs, failed) = mount(80);
    assert!(fs.is_err());
    assert!(failed < 80, "{failed}");
}

// Each File Entry the drive gives no answer for may cost a minute: a few end the walk.
#[test]
fn a_drive_that_hangs_on_file_entries_ends_the_walk_soon() {
    let mount = |bad: u32| {
        let at: Vec<u32> = (0..bad).map(|i| PART_START + 100 + i).collect();
        let mut src = FaultyDisc::new(damaged_stream_disc(40), &at, Fault::NoAnswer, 0);
        let fs = read_filesystem(&mut src);
        let mut failed: Vec<u32> = src.reads.clone();
        failed.retain(|lba| at.contains(lba));
        failed.sort_unstable();
        failed.dedup();
        (fs, failed.len())
    };
    assert!(mount(4).0.is_ok());
    let (fs, failed) = mount(40);
    assert!(fs.is_err());
    assert!(failed <= 10, "{failed}");
}

// Names a folder's list holds but that cannot be listed make the listing incomplete.
#[test]
fn entries_that_cannot_be_listed_make_the_listing_incomplete() {
    let mount = |list: &[u8]| {
        let mut disc = MemDisc::new();
        build_udf_skeleton(&mut disc, 10);
        let mut root = efe(8);
        put_ad(&mut root, 0, list.len() as u32, 11);
        disc.put_bytes(PART_START + 10, &root);
        disc.put_bytes(PART_START + 11, list);
        disc.put_bytes(PART_START + 12, &fixture::build_file_icb(2048, 20, false));
        disc.put_bytes(PART_START + 14, &fixture::build_file_icb(40, 15, false));
        disc.put_bytes(PART_START + 15, &fid("X", 12, false));
        read_filesystem(&mut disc).expect("mount")
    };

    let mut cut = fid("A", 12, false);
    cut.extend_from_slice(&fid("B", 12, false)[..20]);
    let fs = mount(&cut);
    assert!(fs.listing_incomplete(), "a cut last entry");
    assert_eq!(fs.root.entries.len(), 1);
    assert_eq!(fs.root.entries[0].name, "A");

    let fs = mount(&[fid("A", 12, false), fid("", 12, false)].concat());
    assert!(fs.listing_incomplete(), "an entry with no name");

    // A deleted entry that runs past the list hides what comes behind it, and only the parent has
    // no name.
    let mut deleted = fid("B", 12, false);
    deleted[18] = 4;
    deleted[36..38].copy_from_slice(&60_000u16.to_le_bytes());
    let mut unnamed = fid("", 12, false);
    unnamed[19] = 0;
    for bad in [deleted, unnamed] {
        let fs = mount(&[fid("A", 12, false), bad].concat());
        assert!(fs.listing_incomplete());
        assert_eq!(fs.root.entries.len(), 1);
    }

    let fs = mount(&[fid("D1", 14, true), fid("D2", 14, true)].concat());
    assert!(fs.listing_incomplete(), "a folder listed twice");
    let first = fs.find_dir("/D1").expect("D1");
    assert!(fs.cut_short(first).is_none(), "the first one is whole");
}

// A folder File Entry that reads but is none costs that folder, however many a lost block holds.
#[test]
fn a_lost_block_of_folder_entries_costs_those_folders_only() {
    let dir = |name: String, icb_lba: u32, files| DirSpec {
        name,
        icb_lba,
        dir_data_lba: icb_lba + 1,
        files,
        subdirs: vec![],
    };
    let mut subdirs: Vec<DirSpec> = (0..40u32)
        .map(|i| dir(format!("D{i:02}"), 200 + 2 * i, Vec::new()))
        .collect();
    let list = file_with("00000.mpls", 32, 5000, vec![1u8; 2048], false);
    subdirs.push(dir("PLAYLIST".into(), 30, vec![list]));
    let mut root = dir(String::new(), 10, Vec::new());
    root.subdirs = subdirs;
    let mut disc = MemDisc::new();
    build_udf_skeleton(&mut disc, 10);
    lay_dir(&mut disc, &root);
    for i in 0..40u32 {
        disc.put_bytes(PART_START + 200 + 2 * i, &[0u8; 2048]);
    }
    let fs = read_filesystem(&mut disc).expect("mount");
    let playlist = fs.find_dir("/PLAYLIST").expect("listed");
    assert_eq!(playlist.entries.len(), 1);
    for i in 0..40u32 {
        let lost = fs.find_dir(&format!("/D{i:02}")).expect("listed");
        assert!(fs.cut_short(lost).is_some());
    }
}

// The size of a file whose File Entry failed once at the mount is asked again for the ranges.
#[test]
fn the_ranges_hold_a_file_whose_size_came_late() {
    use fixture::{dir, volume};
    let ifo = file_with("VIDEO_TS.IFO", 30, 500, vec![7u8; 2048], false);
    let video_ts = dir("VIDEO_TS", 20, vec![ifo], Vec::new());
    let disc = volume(&dir("", 10, Vec::new(), vec![video_ts]));
    let mut src =
        FaultyDisc::new(disc, &[PART_START + 30], Fault::Sector, 0).after(AfterFault::Clears);
    let fs = read_filesystem(&mut src).expect("mount");
    let ranges = fs.metadata_sector_ranges(&mut src).expect("ranges");
    let at = PART_START + 500;
    assert!(
        ranges.iter().any(|&(s, n)| (s..s + n).contains(&at)),
        "{ranges:?}"
    );
}

// A file left out of the ranges because its extents cannot be read is said.
#[test]
fn a_file_left_out_of_the_ranges_is_said() {
    let fs = fs_of(0, 1, vec![file("F", 5)]);
    let mut src = FaultyDisc::new(MemDisc::new(), &[5], Fault::Sector, 0);
    let (ranges, events) = crate::testlog::capture(|| fs.metadata_sector_ranges(&mut src));
    ranges.expect("ranges");
    let warns = events
        .iter()
        .filter(|e| e.level == tracing::Level::WARN && e.target == "udf")
        .count();
    assert_eq!(warns, 1, "{events:?}");
}

#[test]
fn a_gone_source_ends_the_range_walk() {
    let files: Vec<DirEntry> = (0..10)
        .map(|k| file(&format!("F{k}"), 1000 + k * 100))
        .collect();
    let fs = fs_of(0, 1, files);
    let mut src = FaultyDisc::new(MemDisc::new(), &[1000], Fault::Ended, 0).after(AfterFault::Dead);
    let (got, events) = crate::testlog::capture(|| fs.metadata_sector_ranges(&mut src));
    assert!(matches!(got, Err(Error::Read(_))), "{got:?}");
    assert_eq!(src.reads.len(), 1);
    assert!(
        !events
            .iter()
            .any(|e| e.level == tracing::Level::WARN && e.target == "udf"),
        "{events:?}"
    );
}

// A partition far into the disc: what lies before it is not loaded, and its size is the disc's own
// claim.
#[test]
fn the_non_stream_ranges_of_a_hostile_disc_are_capped() {
    let mut fs = fs_of(1_000_000, 500_000, Vec::new());
    fs.partition_start = 900_000;
    fs.meta = MetaMap {
        extents: vec![(1_000_000, 500_000), (2_000_000, 500_000)],
        open: true,
    };
    fs.mount_ranges = vec![(256, 1)];
    let ranges = fs.non_stream_ranges(&mut GenReader::new(0)).expect("ran");
    let total: u64 = ranges.iter().map(|r| u64::from(r.1)).sum();
    assert!(total <= 2 * u64::from(MAX_STRUCT_SECTORS) + 1, "{ranges:?}");
    assert!(ranges.contains(&(256, 1)), "{ranges:?}");
}

// A File Entry block that no sector has costs its own file or folder, except where an image would
// lack a file that the disc has.
#[test]
fn an_entry_at_an_impossible_block_costs_the_ranges_nothing_else() {
    let at = |sectors, entries| {
        let mut fs = fs_of(10, sectors, entries);
        fs.partition_start = 100;
        fs
    };
    let bad = || file("BAD", u32::MAX);
    for sectors in [0, 1] {
        let fs = at(sectors, vec![bad(), file("GOOD", 5)]);
        let mut r = GenReader::new(1);
        let ranges = fs.metadata_sector_ranges(&mut r).expect("ranges");
        let data = 100 + 15 * 1000;
        assert!(ranges.contains(&(data, 1)), "{sectors}: {ranges:?}");
        assert!(fs.non_stream_ranges(&mut r).is_err(), "{sectors}");
    }
    let folder = listed_dir("LOST", u32::MAX, Vec::new());
    let stream = listed_dir("STREAM", 51, vec![bad()]);
    let bdmv = listed_dir("BDMV", 50, vec![stream, folder]);
    let mut fs = at(1, vec![bdmv]);
    fs.incomplete = [u32::MAX].into_iter().collect();
    fs.non_stream_ranges(&mut GenReader::new(0))
        .expect("a stream file and an empty folder");
}

// The File Entry of a folder may be a file's too: the folder's list is still wanted.
#[test]
fn a_file_does_not_hide_the_list_of_a_folder_with_the_same_file_entry() {
    let mut fs = fs_of(0, 0, vec![file("F", 5), listed_dir("D", 5, Vec::new())]);
    fs.partition_start = 100;
    let mut r = GenReader::new(0);
    let mut icb = efe(8);
    put_ad(&mut icb, 0, 2048, 7);
    r.over.insert(5, icb);
    let ranges = fs.metadata_sector_ranges(&mut r).expect("ranges");
    let covers = |lba: u32| ranges.iter().any(|&(s, n)| lba >= s && lba - s < n);
    assert!(covers(7), "{ranges:?}");
}

// The image goes without what could not be read of a stream file's descriptors, and says so.
#[test]
fn a_stream_file_whose_descriptors_are_lost_is_said() {
    let fs = stream_fs(vec![file("00000.m2ts", 70)]);
    let mut r = GenReader::new(0);
    let mut icb = efe(8);
    put_ad(&mut icb, 0, (3 << 30) | 2048, 80);
    r.over.insert(70, icb);
    r.over.insert(80, [0; 2048]);
    let (ranges, events) = crate::testlog::capture(|| fs.non_stream_ranges(&mut r));
    ranges.expect("ranges");
    let warned = (events.iter()).any(|e| e.level == tracing::Level::WARN && e.target == "udf");
    assert!(warned, "{events:?}");
}

#[test]
fn a_rename_says_when_the_list_it_searched_is_cut_short() {
    let rule = |from: &'static str, to: &'static str| {
        let dir = "/BDMV/STREAM";
        [crate::image::NameRule { dir, from, to }]
    };
    let mut disc = damaged_stream_disc(80);
    disc.put(PART_START + 32, [0; 2048]);
    let fs = read_filesystem(&mut disc).expect("mount");
    let (plan, events) =
        crate::testlog::capture(|| fs.name_plan(&mut disc, &rule("00079.m2ts", "99999.m2ts")));
    assert!(plan.expect("plan").is_empty());
    let warned = (events.iter()).any(|e| e.level == tracing::Level::WARN && e.target == "udf");
    assert!(warned, "{events:?}");

    // A name that differs in case alone is not in its own way. The parent's entry has 40 bytes.
    let mut disc = damaged_stream_disc(1);
    let mut list = disc.sector(PART_START + 31);
    list[44] = crate::image::tag_checksum(&list[40..]);
    disc.put(PART_START + 31, list);
    let fs = read_filesystem(&mut disc).expect("mount");
    let plan = fs
        .name_plan(&mut disc, &rule("00000.m2ts", "00000.M2TS"))
        .expect("plan");
    let written: Vec<u8> = plan.patches.iter().map(|p| p.value).collect();
    assert_eq!(written, *b"MTS");
}

#[test]
fn a_path_may_have_empty_parts() {
    let mut disc = damaged_stream_disc(1);
    let fs = read_filesystem(&mut disc).expect("mount");
    let got = fs.file_start_lba(&mut disc, "//BDMV//STREAM///00000.m2ts");
    assert_eq!(got.expect("found"), PART_START + 1000);
}

// A file that lists as empty is asked for its size with its extents, in one read.
#[test]
fn a_file_entry_is_read_once_per_file() {
    let mut r = GenReader::new(1);
    r.over.insert(5, efe(0));
    let mut entry = file("F", 5);
    entry.size = 0;
    let fs = fs_of(0, 1, vec![entry]);
    assert!(fs.read_file(&mut r, "/F").expect("empty").is_empty());
    assert_eq!(r.reads[&5], 1);
}

// A failed read may be a long timeout, so a walk for the ranges gives up as a mount does.
#[test]
fn range_walks_give_up_on_a_drive_that_gives_no_answer() {
    let mut r = GenReader::new(0);
    let mut icb = efe(8);
    put_ad(&mut icb, 0, (3 << 30) | 2048, 5000);
    let files: Vec<DirEntry> = (100..200).map(|i| file(&format!("F{i}"), i)).collect();
    r.over.extend((100..200).map(|i| (i, icb)));
    let mut src = FaultyDisc::new(r, &[5000], Fault::NoAnswer, 0);

    let fs = fs_of(0, 1, files.clone());
    assert!(fs.metadata_sector_ranges(&mut src).is_err());
    assert!(src.failures <= 8, "{}", src.failures);

    src.failures = 0;
    assert!(
        stream_fs(files.clone())
            .non_stream_ranges(&mut src)
            .is_err()
    );
    assert!(src.failures <= 8, "{}", src.failures);

    // A few cost no more than themselves.
    let few = stream_fs(files[..3].to_vec());
    few.non_stream_ranges(&mut src).expect("ranges");
}

// A lost block can hold many File Entries. They read as zeros from an image, in no time.
#[test]
fn blank_file_entries_do_not_end_the_range_walks() {
    let files: Vec<DirEntry> = (100..132).map(|i| file(&format!("F{i}"), i)).collect();
    let mut r = GenReader::new(0);
    r.over.extend((100..132).map(|i| (i, [0; 2048])));
    (fs_of(0, 1, files.clone()).metadata_sector_ranges(&mut r)).expect("the read-ahead");
    (stream_fs(files).non_stream_ranges(&mut r)).expect("the staging");
}

// Without a metadata partition the lists of the folders are added one by one. One that does not
// read is left out, and a drive that gives no answer for many ends the walk.
#[test]
fn folders_that_do_not_read_are_left_out_of_the_ranges() {
    for (count, fits) in [(3, true), (40, false)] {
        let folders = (100..100 + count).map(|i| listed_dir(&format!("D{i}"), i, Vec::new()));
        let fs = fs_of(0, 0, folders.collect());
        let at: Vec<u32> = (100..100 + count).collect();
        let mut src = FaultyDisc::new(GenReader::new(0), &at, Fault::NoAnswer, 0);
        let (got, events) = crate::testlog::capture(|| fs.metadata_sector_ranges(&mut src));
        assert_eq!(got.is_ok(), fits, "{count}: {got:?}");
        assert!(src.failures <= 9, "{count}: {}", src.failures);
        let warned = (events.iter()).any(|e| e.level == tracing::Level::WARN && e.target == "udf");
        assert!(warned, "{events:?}");
    }
}

// A reader that does not say what an error means: the sector is bad, and the rest is read.
#[test]
fn an_error_means_a_bad_sector_where_the_reader_says_nothing() {
    let image = Image::new(std::io::Cursor::new(Vec::<u8>::new())).expect("image");
    let error = std::io::Error::other("unknown");
    assert_eq!(image.fault(&error), Fault::Sector);
}
