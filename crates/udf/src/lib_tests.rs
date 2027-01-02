use super::*;
use crate::directory::Walk;
use crate::extents::IcbExtent;
use crate::image::{MAX_DIR_BYTES, MAX_DIR_DEPTH, MAX_FILE_BYTES, MAX_TOTAL_DIR_ENTRIES};
use crate::mount::{decode_metadata_file_extents, metadata_file_location, metadata_partition_map};
use fixture::{
    FaultyDisc, MemDisc, PART_START, anchor, fs_of, listed_dir, partition_descriptor, push_fid,
};

// Allocation descriptors of (type, length, block), each of 8 (short), 16 (long) or 20 bytes
// (extended, where other numbers stand before the block).
fn ad_field(size: usize, ads: &[(u32, u32, u32)]) -> Vec<u8> {
    let one = |&(kind, len, lba): &(u32, u32, u32)| {
        let mut ad = vec![0u8; size];
        let at = if size == 20 { 12 } else { 4 };
        ad[4..at].fill(0xDE);
        ad[..4].copy_from_slice(&((kind << 30) | len).to_le_bytes());
        ad[at..at + 4].copy_from_slice(&lba.to_le_bytes());
        ad
    };
    ads.iter().flat_map(one).collect()
}

fn short_ads(ads: &[(u32, u32, u32)]) -> Vec<u8> {
    ad_field(8, ads)
}

// A File Entry (tag 261, ECMA-167 4/14.9, or 266, 4/14.17) whose flags say `kind`: L_EA bytes of
// 0xA5, then `field` as far as the sector holds it, and L_AD its length.
fn entry(tag: u16, kind: u8, l_ea: usize, info: u64, field: &[u8]) -> [u8; 2048] {
    let mut s = [0u8; 2048];
    s[0..2].copy_from_slice(&tag.to_le_bytes());
    s[34] = kind;
    s[56..64].copy_from_slice(&info.to_le_bytes());
    let at = if tag == 266 { 208 } else { 168 };
    s[at..at + 4].copy_from_slice(&(l_ea as u32).to_le_bytes());
    s[at + 4..at + 8].copy_from_slice(&(field.len() as u32).to_le_bytes());
    s.iter_mut().skip(at + 8).take(l_ea).for_each(|b| *b = 0xA5);
    (s.iter_mut().skip(at + 8 + l_ea).zip(field)).for_each(|(to, from)| *to = *from);
    s
}

fn build_efe(info: u64, ads: &[(u32, u32, u32)]) -> [u8; 2048] {
    entry(266, 0, 0, info, &short_ads(ads))
}

fn build_efe_long(info: u64, ads: &[(u32, u32, u32)]) -> [u8; 2048] {
    entry(266, 1, 0, info, &ad_field(16, ads))
}

// A file of `info` bytes with one extent.
fn build_efe_icb(info: u64, len: u32, lba: u32) -> [u8; 2048] {
    build_efe(info, &[(0, len, lba)])
}

// A folder's entry, with one short descriptor.
fn build_dir_icb_tagged(tag: u16, l_ea: usize, len: u32, lba: u32) -> [u8; 2048] {
    entry(tag, 0, l_ea, 0, &short_ads(&[(0, len, lba)]))
}

// A folder's entry whose flags say `kind`. Only an embedded list's length is known here; 0 states
// none.
fn build_dir_icb_flagged(kind: u8, field: &[u8]) -> [u8; 2048] {
    let info = if kind == 3 { field.len() as u64 } else { 0 };
    entry(266, kind, 0, info, field)
}

// An Allocation Extent Descriptor (ECMA-167 4/14.5): its tag, L_AD at 20, descriptors from 24.
fn build_cont_block(ads: &[(u32, u32, u32)]) -> [u8; 2048] {
    let (mut s, ads) = ([0u8; 2048], short_ads(ads));
    s[0..2].copy_from_slice(&258u16.to_le_bytes());
    s[20..24].copy_from_slice(&(ads.len() as u32).to_le_bytes());
    s[24..24 + ads.len()].copy_from_slice(&ads);
    s
}

fn fs_with(part_start: u32, meta_start: u32, entries: Vec<DirEntry>) -> UdfFs {
    let mut fs = fs_of(meta_start, 0, entries);
    fs.partition_start = part_start;
    fs
}

fn file_entry(name: &str, meta_lba: u32, size: u64) -> DirEntry {
    DirEntry {
        size,
        ..fixture::listed_file(name, meta_lba)
    }
}

// A file system with only `/F`.
fn fs_with_file(meta_lba: u32, size: u64) -> UdfFs {
    fs_with(0, 0, vec![file_entry("F", meta_lba, size)])
}

// The list entries of files, by name and File Entry block.
fn fids(files: &[(&str, u32)]) -> Vec<u8> {
    let mut list = Vec::new();
    for &(name, icb) in files {
        push_fid(&mut list, name, icb, false, false, 0);
    }
    list
}

// A list of exactly one sector, with FIRST.CLPI.
fn full_sector() -> Vec<u8> {
    let mut list = Vec::new();
    push_fid(&mut list, "", 5, true, true, 0);
    push_fid(&mut list, "FIRST.CLPI", 7, false, false, 1959);
    assert_eq!(list.len(), 2048);
    list
}

// The folder whose File Entry is `icb`, with these bytes at these blocks.
fn walk_over(icb: [u8; 2048], parts: &[(u32, &[u8])]) -> Result<DirEntry> {
    let mut disc = MemDisc::new();
    disc.put(5, icb);
    for (lba, bytes) in parts {
        disc.put_bytes(*lba, bytes);
    }
    walk(&mut disc, 5)
}

// The folder whose File Entry is at `lba`, read as the root of a tree.
pub(super) fn walk(reader: &mut dyn SectorRead, lba: u32) -> Result<DirEntry> {
    Walk::new(reader, &MetaMap::contiguous(0), true).root(lba)
}

// `(lba, len)` of each extent of the file at block 5.
fn extents_of(fs: &UdfFs, reader: &mut MemDisc) -> Result<Vec<(u32, u32)>> {
    let extents = fs.read_icb_extents(reader, 5, &mut Vec::new())?;
    Ok(extents.iter().map(|e| (e.lba, e.len)).collect())
}

// The data of a file starts at its first recorded extent.
#[test]
fn file_start_lba_skips_a_leading_unrecorded_extent() {
    let mut disc = MemDisc::new();
    disc.put(5, build_efe(4096, &[(1, 2048, 900), (0, 2048, 40)]));
    let fs = fs_with(1000, 0, vec![file_entry("VIDEO_TS.IFO", 5, 4096)]);
    let got = fs.file_start_lba(&mut disc, "/VIDEO_TS.IFO");
    assert_eq!(got.expect("it has data"), 1040);

    // None was recorded: the error names the File Entry.
    disc.put(5, build_efe(2048, &[(1, 2048, 900)]));
    let got = fs.file_start_lba(&mut disc, "/VIDEO_TS.IFO");
    assert!(matches!(got, Err(Error::Damaged { lba: 5 })), "{got:?}");
}

// Each entry type has its descriptors at its own place, behind its extended attributes; the last
// one may end with the sector.
#[test]
fn icb_extents_reads_both_entry_types_at_their_own_descriptor_offsets() {
    let ads = [(0, 8192, 4096), (0, 2048, 16384)];
    let fs = fs_with(0, 0, vec![]);
    for (tag, room) in [(261u16, 2048 - 176), (266, 2048 - 216)] {
        for l_ea in [0, 88, room - 16] {
            let mut reader = MemDisc::new();
            reader.put(5, entry(tag, 0, l_ea, 10240, &short_ads(&ads)));
            let got = extents_of(&fs, &mut reader)
                .unwrap_or_else(|e| panic!("tag {tag}, L_EA {l_ea}: {e:?}"));
            assert_eq!(got, [(4096, 8192), (16384, 2048)], "tag {tag}, L_EA {l_ea}");
        }
    }
}

// L_AD ends the list: nothing behind it is a descriptor, and one past the entry is damage.
#[test]
fn icb_extents_reads_no_further_than_the_stated_list() {
    let fs = fs_with(0, 0, vec![]);
    let mut reader = MemDisc::new();
    let mut icb = build_efe(2048, &[(0, 2048, 4096), (0, 2048, 999_999)]);
    icb[212] = 8;
    reader.put(5, icb);
    let got = extents_of(&fs, &mut reader).expect("extents");
    assert_eq!(got, [(4096, 2048)]);

    for tag in [261u16, 266] {
        let mut ads = short_ads(&[(0, 2048, 4096)]);
        ads.resize(4000, 0);
        reader.put(5, entry(tag, 0, 0, 2048, &ads));
        let got = extents_of(&fs, &mut reader);
        assert!(matches!(got, Err(Error::Damaged { .. })), "{tag} {got:?}");
    }
}

// ECMA-167 4/12: a descriptor of length 0 ends the list, whatever its type.
#[test]
fn icb_extents_stop_at_a_zero_length_descriptor() {
    let fs = fs_with(1000, 100, vec![]);
    for kind in 0..4 {
        let mut reader = MemDisc::new();
        let ads = [(0, 2048, 10), (kind, 0, 50), (0, 4096, 999)];
        reader.put(105, build_efe(2048, &ads));
        reader.put(150, build_cont_block(&[(0, 4096, 700)]));
        let got = extents_of(&fs, &mut reader).expect("extents");
        assert_eq!(got, [(10, 2048)], "type {kind}");
    }
}

// A descriptor of type 3 points at a block of the metadata partition with more of them.
#[test]
fn icb_extents_follow_type3_continuation() {
    let mut reader = MemDisc::new();
    reader.put(105, build_efe(6144, &[(0, 4096, 10), (3, 2048, 50)]));
    reader.put(150, build_cont_block(&[(0, 2048, 20), (3, 2048, 51)]));
    reader.put(151, build_cont_block(&[(0, 2048, 30), (0, 4096, 40)]));
    let got = extents_of(&fs_with(1000, 100, vec![]), &mut reader).expect("extents");
    assert_eq!(got, [(10, 4096), (20, 2048), (30, 2048), (40, 4096)]);
}

/// per spec; do not change without a spec citation — KS-20, KS-21 ECMA-167 4/14.14.1.1:
/// "The 30 least significant bits … the length"; "1 Extent not recorded but allocated".
#[test]
fn udf_extent_type_bits() {
    use crate::spec::keys::{KS_20_UDF_EXTENT_LENGTH, KS_21_UDF_EXTENT_TYPE};
    assert!(
        KS_20_UDF_EXTENT_LENGTH
            .text
            .starts_with("The 30 least significant bits")
    );
    assert!(
        KS_20_UDF_EXTENT_LENGTH
            .text
            .contains("2 most significant bits")
    );
    let t = KS_21_UDF_EXTENT_TYPE.text;
    assert!(t.starts_with("0 Extent recorded and allocated / 1 Extent not recorded"));
    assert!(t.ends_with("3 The extent is the next extent of allocation descriptors"));
    let big = 0x3FFF_F800; // type 0 with the top length bits set: length, not type
    let icb = build_efe(
        big as u64 + 2048 + 4096,
        &[(0, big, 10), (1, 2048, 20), (3, 2048, 50)],
    );
    let mut reader = MemDisc::new();
    reader.put(105, icb);
    reader.put(150, build_cont_block(&[(0, 4096, 30)]));
    let fs = fs_with(0, 100, vec![]);
    let got = fs
        .read_icb_extents(&mut reader, 5, &mut Vec::new())
        .expect("extents");
    let want = [(10, big, true), (20, 2048, false), (30, 4096, true)];
    let want: Vec<IcbExtent> = want
        .iter()
        .map(|&(lba, len, recorded)| IcbExtent { lba, len, recorded })
        .collect();
    assert_eq!(
        got, want,
        "type 0 read, type 1 kept unrecorded, type 3 chained"
    );
}

// The long descriptors of a large .m2ts: 16 bytes each.
#[test]
fn icb_extents_long_ad_returns_all_extents_not_just_first() {
    let ads = [
        (0, 0x3FFF_F800, 100),
        (0, 0x3FFF_F800, 600_000),
        (0, 0x3FFF_F800, 1_100_000),
        (0, 0x1000_0000, 1_600_000),
    ];
    let mut reader = MemDisc::new();
    reader.put(5, build_efe_long(4_000_000_000, &ads));
    let got = extents_of(&fs_with(0, 0, vec![]), &mut reader).expect("extents");
    assert_eq!(got, ads.map(|(_, len, lba)| (lba, len)));
}

// merge_ranges takes HALF-OPEN (start, count) ranges: two touch exactly
// when the next start equals the previous exclusive end. Merging across a
// real gap wrongly folds a nav/UDF/padding sector into content.
#[test]
fn merge_ranges_keeps_a_genuine_one_sector_gap() {
    // [0,5) and [6,9): sector 5 is in neither. The ranges are NOT adjacent.
    assert_eq!(
        merge_ranges(&[(0, 5), (6, 3)]),
        vec![(0, 5), (6, 3)],
        "sector 5 is in neither input range, so the two must stay disjoint"
    );
    // Exactly touching ([0,5) then [5,3)) still merges — that is adjacency.
    assert_eq!(
        merge_ranges(&[(0, 5), (5, 3)]),
        vec![(0, 8)],
        "start == exclusive end is a true touch and must still merge"
    );
}

#[test]
fn merge_ranges_saturates_near_u32_max() {
    // Adjacent ranges near u32::MAX must not panic (debug) or wrap.
    let ranges = [(u32::MAX - 1, 2), (u32::MAX, 5)];
    let merged = merge_ranges(&ranges);
    // No panic; result is a single merged range starting at the first.
    assert_eq!(merged.len(), 1);
    assert_eq!(merged[0], (u32::MAX - 1, 1));
}

// The space behind the information length is no part of the file, recorded or not.
#[test]
fn a_small_file_with_a_tail_past_the_cap_reads() {
    for kind in [0, 1] {
        let ads = [(0, 2048, 100), (kind, 0x3FFF_F800, 200_000)];
        let mut reader = MemDisc::new();
        reader.put(10, build_efe(10, &ads));
        reader.put(100, [0xCD; 2048]);
        let fs = fs_with_file(10, 10);
        let got = fs.read_file(&mut reader, "/F").expect("the file is whole");
        assert_eq!(got, [0xCD; 10], "type {kind}");
    }
}

// A folder may be MAX_DIR_BYTES long and not a sector more: the length is the disc's own claim.
#[test]
fn a_directory_is_read_up_to_the_size_cap() {
    let mut fids = Vec::new();
    push_fid(&mut fids, "00000.M2TS", 7, false, false, 0);
    for tag in [261u16, 266] {
        for len in [MAX_DIR_BYTES, MAX_DIR_BYTES + 2048, 0x0100_0000] {
            let mut reader = MemDisc::new();
            reader.put(5, build_dir_icb_tagged(tag, 0, len, 60));
            reader.put_bytes(60, &fids);
            reader.put(7, build_efe_icb(4, 2048, 0));
            match walk(&mut reader, 5) {
                Ok(got) if len == MAX_DIR_BYTES => assert_eq!(child_names(&got), ["00000.M2TS"]),
                Err(Error::Damaged { .. }) if len > MAX_DIR_BYTES => {}
                got => panic!("tag {tag}, {len} bytes: {got:?}"),
            }
        }
    }
}

// ECMA-167 4/14.14.3: an extended_ad has 20 bytes and its block at 12.
#[test]
fn icb_extents_extended_ad_uses_20byte_stride_and_lba_at_off12() {
    let ads = [
        (0, 2048, 0x0102_0304),
        (0, 2048, 0x0506_0708),
        (0, 4096, 0x090A_0B0C),
    ];
    let mut reader = MemDisc::new();
    reader.put(5, entry(266, 2, 0, 8192, &ad_field(20, &ads)));
    let got = extents_of(&fs_with(0, 0, vec![]), &mut reader).expect("extents");
    assert_eq!(got, ads.map(|(_, len, lba)| (lba, len)));
}

// Embedded data is no list of descriptors. An empty file may be recorded so, and has no extents.
#[test]
fn icb_extents_refuse_embedded_data() {
    let fs = fs_with(0, 0, vec![]);
    let mut reader = MemDisc::new();
    reader.put(5, entry(266, 3, 0, 8, &short_ads(&[(0, 2048, 999)])));
    let got = extents_of(&fs, &mut reader);
    assert!(matches!(got, Err(Error::EmbeddedData)), "{got:?}");
    reader.put(5, entry(266, 3, 0, 0, &[]));
    assert!(extents_of(&fs, &mut reader).expect("empty").is_empty());
}

// A descriptor of type 2 (neither recorded nor allocated) takes room in the file, as type 1 does.
#[test]
fn icb_extents_keep_an_unallocated_extent() {
    let mut reader = MemDisc::new();
    let ads = [(0, 2048, 10), (2, 2048, 20), (0, 2048, 30)];
    reader.put(5, build_efe(6144, &ads));
    let got = fs_with(0, 0, vec![]).extents_abs_at(&mut reader, 5);
    let want = ads.map(|(kind, len, lba)| AbsExtent {
        lba,
        len,
        recorded: kind == 0,
    });
    assert_eq!(got.expect("extents"), want);
}

// `file_extents` has no way to say that a part is not recorded, so it gives no list.
#[test]
fn file_extents_refuses_a_file_with_an_unrecorded_extent() {
    let mut reader = MemDisc::new();
    let ads = [(0, 2048, 10), (1, 2048, 20), (0, 2048, 30)];
    reader.put(5, build_efe(6144, &ads));
    let got = fs_with_file(5, 6144).file_extents(&mut reader, "/F");
    assert!(matches!(got, Err(Error::Unrecorded { .. })), "{got:?}");
}

// A continuation block that names itself: an error, and not the part of the file read so far.
#[test]
fn a_looping_descriptor_chain_is_an_error() {
    let mut reader = MemDisc::new();
    reader.put(5, build_efe(2048, &[(0, 2048, 10), (3, 2048, 50)]));
    reader.put(50, build_cont_block(&[(0, 2048, 20), (3, 2048, 50)]));
    let got = extents_of(&fs_with(0, 0, vec![]), &mut reader);
    assert!(matches!(got, Err(Error::TooManyDescriptors)), "{got:?}");
}

// Compression ID 16 is big-endian UTF-16. An odd byte at the end is no character.
#[test]
fn parse_udf_name_utf16be_uses_both_bytes_of_each_dchar_and_stops_on_an_odd_tail() {
    let raw = [16u8, 0x4E, 0x2D, 0x00, b'A', 0x42];
    assert_eq!(parse_udf_name(&raw), "\u{4E2D}A");
}

// One damaged File Entry costs its file the size, not the walk. A hung drive ends it.
#[test]
fn a_damaged_file_entry_lists_its_file_with_size_zero() {
    let list = fids(&[("CLPI", 7)]);
    let walk = |at: u32, fault: Fault| {
        let mut reader = FaultyDisc::new(MemDisc::new(), &[at], fault, 0);
        let icb = build_dir_icb_tagged(266, 0, list.len() as u32, 60);
        reader.inner.put(5, icb);
        reader.inner.put_bytes(60, &list);
        reader.inner.put(7, build_efe_icb(123, 2048, 0));
        walk(&mut reader, 5)
    };
    for (at, size) in [(1_000, 123), (7, 0)] {
        let root = walk(at, Fault::NoAnswer).expect("the walk goes on");
        assert_eq!(child_names(&root), ["CLPI"]);
        assert_eq!(root.entries[0].size, size);
    }
    assert!(matches!(walk(7, Fault::Ended), Err(Error::Read(_))));
}

// ECMA-167 4/14.4.3: the parent's entry and a deleted one are no children, even with a name. The
// block a deleted one names may hold anything.
#[test]
fn read_directory_passes_over_parent_and_deleted_entries() {
    let mut list = Vec::new();
    for (name, flag) in [("PARENT", 0x08), ("OLDDIR", 0x04), ("LIVE.MPLS", 0)] {
        let at = list.len();
        push_fid(&mut list, name, 0, flag != 0, false, 0);
        list[at + 18] |= flag;
    }
    let icb = build_dir_icb_tagged(266, 0, list.len() as u32, 60);
    let got = walk_over(icb, &[(60, &list)]).expect("the folder reads");
    assert_eq!(child_names(&got), ["LIVE.MPLS"]);
}

// A d-string (ECMA-167 1/7.2.12): what its last byte counts, as a file name is encoded.
#[test]
fn dstrings_are_as_long_as_their_last_byte_says() {
    let wide = [16, 0x4E, 0x2D, 0x00, b'A', 0x00, 0x00, 0x00, b'B', 0x43];
    for (content, used, want) in [
        (&b"\x08VOL\0\0X"[..], 4, "VOL"),
        // A zero pair is padding, and the odd byte at the end no character.
        (&wide[..], 10, "\u{4E2D}AB"),
        (&[8, 0xC4, 0][..], 3, "\u{c4}"),
        // More than the field has.
        (&b"\x08A"[..], 200, ""),
        (&b"\x08A"[..], 0, ""),
    ] {
        let mut field = [0u8; 32];
        field[..content.len()].copy_from_slice(content);
        field[31] = used;
        assert_eq!(parse_dstring(&field), want, "{content:?}");
    }
}

// Embedded data stands where descriptors would, may end with the sector, and is as long as the
// information length says: the rest is padding.
#[test]
fn read_file_reads_embedded_data() {
    let bytes: Vec<u8> = (0..2048 - 176).map(|i| (i % 251) as u8 + 1).collect();
    for (tag, room) in [(261u16, 2048 - 176), (266, 2048 - 216)] {
        for (l_ea, held, size) in [(0, 48, 48), (24, 48, 48), (0, room, room), (0, 64, 20)] {
            let mut reader = MemDisc::new();
            reader.put(5, entry(tag, 3, l_ea, size as u64, &bytes[..held]));
            let got = fs_with_file(5, size as u64)
                .read_file(&mut reader, "/F")
                .unwrap_or_else(|e| panic!("tag {tag}, L_EA {l_ea}, {held}: {e:?}"));
            assert_eq!(got, bytes[..size], "tag {tag}, L_EA {l_ea}, {held}");
        }
    }
}

// Attributes (L_EA) or data (L_AD) that run past the entry are damage, not a shorter file.
#[test]
fn embedded_data_that_runs_past_the_entry_is_refused() {
    for (at, value) in [(208, 2000u32), (212, 4000)] {
        let mut icb = entry(266, 3, 0, 64, &[0xAB; 64]);
        icb[at..at + 4].copy_from_slice(&value.to_le_bytes());
        let mut reader = MemDisc::new();
        reader.put(5, icb);
        let fs = fs_with_file(5, 64);
        let got = fs.read_file(&mut reader, "/F");
        assert!(matches!(got, Err(Error::Damaged { .. })), "{at} {got:?}");
        let got = fs.file_map(&mut reader, &fs.root.entries[0]);
        assert!(got.is_err(), "{at} {got:?}");
    }
}

#[test]
fn short_embedded_file_only_satisfies_prefixes_present_in_the_payload() {
    for tag in [261, 266] {
        for l_ea in [0, 24] {
            let payload = [0x5a; 8];
            let mut reader = MemDisc::new();
            reader.put(5, entry(tag, 3, l_ea, 64, &payload));
            let fs = fs_with_file(5, 64);
            for limit in [0, 1, 8] {
                assert_eq!(
                    fs.read_file_prefix(&mut reader, "/F", limit).unwrap(),
                    payload[..limit],
                    "tag {tag}, attributes {l_ea}, prefix {limit}"
                );
            }
            for limit in [9, 64, 65, usize::MAX] {
                assert!(
                    matches!(
                        fs.read_file_prefix(&mut reader, "/F", limit),
                        Err(Error::Damaged { .. })
                    ),
                    "tag {tag}, attributes {l_ea}, prefix {limit} must reject missing bytes"
                );
            }
            assert!(matches!(
                fs.read_file(&mut reader, "/F"),
                Err(Error::Damaged { .. })
            ));
        }
    }
}

// A name that is in two folders is found in the one the path names.
#[test]
fn file_start_lba_descends_only_through_directories_that_match_the_path() {
    let index = |lba| vec![file_entry("INDEX.BDMV", lba, 2048)];
    let entries = vec![
        listed_dir("AACS", 0, index(6)),
        listed_dir("BDMV", 0, index(7)),
    ];
    let mut reader = MemDisc::new();
    reader.put(6, build_efe_icb(2048, 2048, 111));
    reader.put(7, build_efe_icb(2048, 2048, 222));
    let got = fs_with(1000, 0, entries).file_start_lba(&mut reader, "/BDMV/INDEX.BDMV");
    assert_eq!(got.expect("the path resolves"), 1000 + 222);
}

#[test]
fn read_file_accepts_a_file_exactly_at_the_size_ceiling() {
    // `MAX_FILE_BYTES` bounds what an unbounded read may allocate. A file
    // exactly at the ceiling is admissible: rejecting it makes the largest
    // legal read indistinguishable from a corrupt disc.
    let cap = MAX_FILE_BYTES as u32;
    let mut reader = MemDisc::new();
    reader.put(5, build_efe(MAX_FILE_BYTES, &[(0, cap, 40)]));
    let fs = fs_with_file(5, MAX_FILE_BYTES);

    let got = fs
        .read_file(&mut reader, "/F")
        .expect("a file exactly at the ceiling must be readable");
    assert_eq!(got.len(), MAX_FILE_BYTES as usize);
}

#[test]
fn read_file_sums_extent_lengths_rather_than_combining_them_some_other_way() {
    // Two extents of 16 MiB make a file of 32 MiB, which is within the cap.
    const EXT: u32 = 16 * 1024 * 1024;
    let mut reader = MemDisc::new();
    reader.put(
        5,
        build_efe(2 * EXT as u64, &[(0, EXT, 100), (0, EXT, 20_000)]),
    );
    let fs = fs_with_file(5, 2 * EXT as u64);

    let got = fs
        .read_file(&mut reader, "/F")
        .expect("32 MiB across two extents is under the 64 MiB ceiling");
    assert_eq!(got.len(), 2 * EXT as usize);
}

// The prefetch plan: the structures, every File Entry outside STREAM, and the recorded extents of
// each file up to 50 MB.
#[test]
fn metadata_sector_ranges_covers_the_structure_and_each_small_files_extents() {
    const PART: u32 = 1000;
    let mut fs = fs_of(
        PART,
        4,
        vec![
            listed_dir("BDMV", 1, vec![file_entry("INDEX.BDMV", 10, 4096)]),
            listed_dir("STREAM", 2, vec![file_entry("00000.M2TS", 11, 2048)]),
            file_entry("EXACT.BIN", 12, 50_000_000),
            file_entry("HUGE.BIN", 13, 50_000_001),
            file_entry("SPARSE.BIN", 14, 6144),
        ],
    );
    fs.partition_start = PART;
    let mut reader = MemDisc::new();
    reader.put(PART + 10, build_efe_icb(4096, 4096, 500));
    reader.put(PART + 11, build_efe_icb(2048, 2048, 600));
    reader.put(PART + 12, build_efe_icb(50_000_000, 2048, 800));
    reader.put(PART + 13, build_efe_icb(50_000_001, 2048, 850));
    reader.put(
        PART + 14,
        build_efe(6144, &[(1, 4096, 700), (0, 2048, 900)]),
    );
    // Block 1011, the File Entry of the STREAM file, is in no range.
    assert_eq!(
        fs.metadata_sector_ranges(&mut reader).expect("the plan"),
        [
            (0, 1004),
            (1010, 1),
            (1012, 3),
            (1500, 2),
            (1800, 1),
            (1900, 1)
        ]
    );
}

// `wanted` sees each file's whole path. Of one it refuses nothing is listed, and its File Entry is
// not read.
#[test]
fn metadata_sector_ranges_leave_out_the_files_wanted_refuses() {
    const PART: u32 = 1000;
    let backup = listed_dir("BACKUP", 2, vec![file_entry("index.bdmv", 20, 2048)]);
    let files = vec![file_entry("index.bdmv", 10, 2048), backup];
    let mut fs = fs_of(PART, 4, vec![listed_dir("BDMV", 1, files)]);
    fs.partition_start = PART;
    let mut reader = FaultyDisc::new(MemDisc::new(), &[], Fault::Sector, 0);
    reader.inner.put(PART + 10, build_efe_icb(2048, 2048, 500));
    reader.inner.put(PART + 20, build_efe_icb(2048, 2048, 600));
    let seen = std::cell::RefCell::new(Vec::new());
    let ranges = fs
        .metadata_sector_ranges_for(&mut reader, &|p| {
            seen.borrow_mut().push(p.to_string());
            (!p.contains("/BACKUP/")).then_some(WHOLE_FILE)
        })
        .expect("the plan is built");
    assert_eq!(
        *seen.borrow(),
        ["/BDMV/index.bdmv", "/BDMV/BACKUP/index.bdmv"]
    );
    assert_eq!(ranges, [(0, 1004), (1010, 1), (1500, 1)]);
    assert!(!reader.reads.contains(&(PART + 20)), "{:?}", reader.reads);
}

// A byte limit from `wanted` takes the whole sectors that cover so many bytes, across extents.
#[test]
fn metadata_sector_ranges_honour_a_head_byte_limit() {
    const PART: u32 = 1000;
    let mut fs = fs_of(PART, 4, vec![file_entry("00001.clpi", 10, 10240)]);
    fs.partition_start = PART;
    let mut reader = MemDisc::new();
    let ads = [(0, 4096, 500), (0, 6144, 700)];
    reader.put(PART + 10, build_efe(10240, &ads));
    for (limit, data) in [
        (60, &[(1500, 1)][..]),
        (5000, &[(1500, 2), (1700, 1)][..]),
        (WHOLE_FILE, &[(1500, 2), (1700, 3)][..]),
    ] {
        let got = fs.metadata_sector_ranges_for(&mut reader, &|_| Some(limit));
        let want = [&[(0, 1004), (1010, 1)][..], data].concat();
        assert_eq!(got.expect("the plan is built"), want, "{limit}");
    }
}

// The entry that reaches the cap is listed; one more ends the walk.
#[test]
fn the_entry_budget_ends_the_walk() {
    let mut fids = Vec::new();
    push_fid(&mut fids, "LAST.M2TS", 7, false, false, 0);
    let mut reader = MemDisc::new();
    reader.put(5, build_dir_icb_tagged(266, 0, fids.len() as u32, 60));
    reader.put_bytes(60, &fids);
    reader.put(7, build_efe_icb(7, 2048, 0));
    let meta = MetaMap::contiguous(0);
    let mut listed = |spent: usize| {
        let mut walk = Walk::new(&mut reader, &meta, true);
        walk.budget = spent;
        walk.root(5)
    };
    let got = listed(MAX_TOTAL_DIR_ENTRIES - 1).expect("within the cap");
    assert_eq!(child_names(&got), ["LAST.M2TS"]);
    let got = listed(MAX_TOTAL_DIR_ENTRIES);
    assert!(matches!(got, Err(Error::Damaged { .. })), "{got:?}");
}

// A block that is no File Entry does not make an empty folder; a File Entry without a list does.
#[test]
fn read_directory_rejects_an_icb_whose_tag_is_not_a_file_entry() {
    let got = walk_over(entry(258, 0, 0, 0, &short_ads(&[(0, 2048, 60)])), &[]);
    assert!(matches!(got, Err(Error::Damaged { lba: 5 })), "{got:?}");
    let got = walk_over(build_dir_icb_tagged(266, 0, 2048, 60), &[]).expect("empty");
    assert!(got.entries.is_empty());
}

#[test]
fn read_file_unrecorded_extent_contributes_zeros_and_does_not_shift_later_extents() {
    // ECMA-167 4/14.14.1.1: type 1 = "allocated but not recorded" — logical
    // zeros that STILL OCCUPY file byte space. Dropping the descriptor slides
    // later extents down by the hole's length with no error at all.
    let icb = build_efe(
        3 * 2048,
        &[
            (0, 2048, 10), // recorded
            (1, 2048, 20), // allocated but NOT recorded
            (0, 2048, 30), // recorded, after the hole
        ],
    );
    let mut reader = MemDisc::new();
    reader.put(5, icb);
    reader.put(10, [0xAAu8; 2048]);
    // LBA 20 is deliberately given NON-zero bytes: an unrecorded extent's
    // sectors must never be read, so 0xBB must not appear in the output.
    reader.put(20, [0xBBu8; 2048]);
    reader.put(30, [0xCCu8; 2048]);

    let fs = fs_with_file(5, 3 * 2048);
    let data = fs.read_file(&mut reader, "/F").expect("file reads");

    assert_eq!(data.len(), 6144, "the hole occupies file space");
    assert!(data[0..2048].iter().all(|&b| b == 0xAA));
    assert!(
        data[2048..4096].iter().all(|&b| b == 0x00),
        "an unrecorded extent reads as zeros, not as whatever is on the media"
    );
    assert!(
        data[4096..6144].iter().all(|&b| b == 0xCC),
        "the extent after the hole must land at byte 4096, not 2048"
    );
}

// A disc with one file, INDEX.BDMV. Its descriptor sequence is at 32: partition, logical volume,
// terminator.
fn one_file_disc() -> MemDisc {
    let file = fixture::file("INDEX.BDMV", 12, 13, 2048, false);
    fixture::volume(&fixture::dir("", 10, vec![file], vec![]))
}

fn assert_one_file(disc: &mut MemDisc) {
    let fs = read_filesystem(disc).expect("the disc mounts");
    assert_eq!(fs.partition_start(), PART_START);
    assert_eq!(child_names(&fs.root), ["INDEX.BDMV"]);
}

// The descriptor sequence is where the anchor says, which need not be sector 32.
#[test]
fn read_filesystem_follows_the_avdp_main_vds_extent_pointer() {
    let mut disc = one_file_disc();
    disc.put(256, anchor(256, Some(300), None));
    for i in 0..3 {
        disc.put(300 + i, disc.sector(32 + i));
        disc.put(32 + i, [0; 2048]);
    }
    assert_one_file(&mut disc);
}

// The usual place is read as far as a sequence may go, also when the anchor names that place with
// a shorter extent.
#[test]
fn a_recorded_vds_narrower_than_the_customary_window_still_gets_the_wider_sweep() {
    let mut disc = one_file_disc();
    disc.put(256, anchor(256, Some(VDS_FALLBACK_START), None));
    for i in 0..3 {
        disc.put(50 + i, disc.sector(32 + i));
        disc.put(32 + i, [0; 2048]);
    }
    assert_one_file(&mut disc);
}

// A volume with a metadata partition (UDF 2.50, 2.2.10): what may be wrong with it on a disc.
struct MetaVol {
    // The types of the two partition maps, and the length of the first (6).
    pm1_type: u8,
    pm1_len: u8,
    pm2_type: u8,
    // What the second map says it is.
    ident: &'static [u8],
    // The block of the Metadata File's File Entry by that map, and where it really is.
    meta_file_loc: u32,
    meta_fe_at: u32,
    l_ea: usize,
    // The one extent of the Metadata File, which is the metadata partition: bytes and block.
    meta_bytes: u32,
    meta_pos: u32,
    // A File Entry of the same kind at this block, for another partition.
    decoy_meta_fe: Option<u32>,
}

// A conformant UDF 2.50 metadata-partition volume with the Metadata File FE where the
// partition map says it is.
fn conformant_meta_vol() -> MetaVol {
    MetaVol {
        pm1_type: 1,
        pm1_len: 6,
        pm2_type: 2,
        ident: b"*UDF Metadata Partition",
        meta_file_loc: 9,
        meta_fe_at: 9,
        l_ea: 8,
        meta_bytes: 0x0102_0800, // 16 910 336 bytes == exactly 8257 sectors
        meta_pos: 0x0203_0405,
        decoy_meta_fe: None,
    }
}

/// Metadata-partition-relative LBAs of the tree inside the Metadata File.
const MV_ROOT_ICB: u32 = 3;
const MV_ROOT_DATA: u32 = 4;
const MV_FILE_ICB: u32 = 5;
const MV_VOLUME_ID: &str = "FREEMKV-META";
const MV_FILE_SIZE: u64 = 100;

// A File Set Descriptor whose root folder is at block `root`.
fn file_set(root: u32) -> [u8; 2048] {
    let mut s = [0u8; 2048];
    s[0..2].copy_from_slice(&256u16.to_le_bytes());
    s[404..408].copy_from_slice(&root.to_le_bytes());
    s
}

// The Metadata File's File Entry, with these descriptors.
fn put_meta_fe(disc: &mut MemDisc, spec: &MetaVol, ads: &[(u32, u32, u32)]) {
    let fe = entry(266, 0, spec.l_ea, 0, &short_ads(ads));
    disc.put(PART_START + spec.meta_fe_at, fe);
}

// The disc that `spec` describes, and the sector its metadata partition starts at.
fn build_meta_vol(spec: &MetaVol) -> (MemDisc, u32) {
    let mut disc = MemDisc::new();
    disc.put(256, anchor(256, None, None));

    // The Volume Identifier is a d-string of 32 bytes at 24.
    let mut pvd = [0u8; 2048];
    pvd[0] = 1;
    pvd[24] = 8;
    pvd[25..25 + MV_VOLUME_ID.len()].copy_from_slice(MV_VOLUME_ID.as_bytes());
    pvd[55] = 1 + MV_VOLUME_ID.len() as u8;
    disc.put(32, pvd);
    disc.put(33, partition_descriptor(0, 0, PART_START));

    // ECMA-167 3/10.6: the number of partition maps at 268, the maps from 440, each with its type
    // and length first. The second is written first: after one of length 0 both are in one place.
    let mut lvd = [0u8; 2048];
    lvd[0] = 6;
    lvd[268] = 2;
    let map2 = 440 + spec.pm1_len as usize;
    lvd[map2] = spec.pm2_type;
    lvd[map2 + 1] = 64;
    lvd[map2 + 5..map2 + 5 + spec.ident.len()].copy_from_slice(spec.ident);
    lvd[map2 + 40..map2 + 44].copy_from_slice(&spec.meta_file_loc.to_le_bytes());
    lvd[440] = spec.pm1_type;
    lvd[441] = spec.pm1_len;
    disc.put(34, lvd);
    disc.put_bytes(35, &[8, 0]);

    put_meta_fe(&mut disc, spec, &[(0, spec.meta_bytes, spec.meta_pos)]);
    if let Some(block) = spec.decoy_meta_fe {
        let decoy = build_efe(0, &[(0, 0x0011_2233, spec.meta_pos + 1000)]);
        disc.put(PART_START + block, decoy);
    }

    let mut lay_tree = |start: u32, [root, list, icb]: [u32; 3], name: &str, size: u64| {
        let fids = fids(&[(name, icb)]);
        disc.put(start, file_set(root));
        let folder = build_dir_icb_tagged(266, 0, fids.len() as u32, list);
        disc.put(start + root, folder);
        disc.put_bytes(start + list, &fids);
        disc.put(start + icb, build_efe_icb(size, size as u32, 20));
    };
    // Another tree where the physical partition starts: a reader that misses the metadata partition
    // mounts it, and is found out by its name.
    if spec.meta_fe_at != 0 {
        lay_tree(PART_START, [40, 41, 42], "FALLBACK.BDMV", 777);
    }
    let meta_start = PART_START + spec.meta_pos;
    let blocks = [MV_ROOT_ICB, MV_ROOT_DATA, MV_FILE_ICB];
    lay_tree(meta_start, blocks, "INDEX.BDMV", MV_FILE_SIZE);
    (disc, meta_start)
}

// A failed read of the Metadata File's File Entry is no proof that the disc is not UDF, although
// the other place for it reads and holds none.
#[test]
fn a_read_fault_locating_the_metadata_file_is_not_reported_as_a_non_udf_disc() {
    let (disc, _) = build_meta_vol(&conformant_meta_vol());
    let mut reader = FaultyDisc::new(disc, &[PART_START + 9], Fault::NoAnswer, 0);
    let got = read_filesystem(&mut reader);
    assert!(matches!(got, Err(Error::Read(_))), "{got:?}");
}

// The tree a scan sees, by name and size, for comparing two mounts of one volume.
fn tree_of(e: &DirEntry) -> Vec<(String, bool, u64)> {
    let mut out = vec![(e.name.clone(), e.is_dir, e.size)];
    for c in &e.entries {
        out.extend(tree_of(c));
    }
    out
}

// An image that holds only the `non_stream_ranges` of a disc mounts to the same tree: also one of
// freemkv 1.8.0 to 1.8.4, which lacks the File Entry of the Metadata File.
#[test]
fn a_staged_image_rescans_to_the_same_filesystem() {
    let spec = MetaVol {
        meta_file_loc: 0,
        meta_fe_at: 0,
        meta_pos: 32,
        ..conformant_meta_vol()
    };
    let (mut disc, meta_start) = build_meta_vol(&spec);
    let fs = read_filesystem(&mut disc).expect("the full volume mounts");
    let scope = fs.non_stream_ranges(&mut disc).expect("scope");
    let mut staged = disc.scoped(&scope);
    assert_eq!(staged.sector(PART_START), disc.sector(PART_START));
    let mut old = disc.scoped(&scope);
    old.put(PART_START, [0; 2048]);
    for image in [&mut staged, &mut old] {
        let again = read_filesystem(image).expect("the staged image mounts");
        assert_eq!(again.metadata_start(), meta_start);
        assert_eq!(tree_of(&again.root), tree_of(&fs.root));
    }
}

// The partition map says where the Metadata File's File Entry is, which need not be block 0.
#[test]
fn read_filesystem_locates_the_metadata_file_where_the_partition_map_records_it() {
    let (mut disc, meta_start) = build_meta_vol(&conformant_meta_vol());
    let fs = read_filesystem(&mut disc).expect("the disc mounts");
    assert_eq!(fs.partition_start(), PART_START);
    assert_eq!(fs.metadata_start(), meta_start);
    assert_eq!(fs.metadata_sectors(), 8257); // 16 910 336 / 2048
    assert_eq!(fs.volume_id, MV_VOLUME_ID);
    assert_eq!(child_names(&fs.root), ["INDEX.BDMV"]);
    assert_eq!(fs.root.entries[0].size, MV_FILE_SIZE);
}

// One byte more than 8257 sectors: the last sector belongs to the partition too.
#[test]
fn read_filesystem_counts_a_partial_final_metadata_sector() {
    let (mut disc, meta_start) = build_meta_vol(&MetaVol {
        meta_bytes: 16_910_337,
        ..conformant_meta_vol()
    });
    let fs = read_filesystem(&mut disc).expect("the disc mounts");
    assert_eq!(fs.metadata_start(), meta_start);
    assert_eq!(fs.metadata_sectors(), 8258);
}

// The Metadata File is looked for at block 0 too: when the map names an empty block, and when the
// second map is of another kind, where the place is another field.
#[test]
fn read_filesystem_falls_back_to_block_zero_for_the_metadata_file() {
    let wrong_place = MetaVol {
        meta_file_loc: 999,
        meta_fe_at: 0,
        ..conformant_meta_vol()
    };
    let sparable = MetaVol {
        ident: b"*UDF Sparable Partition",
        decoy_meta_fe: Some(9),
        meta_fe_at: 0,
        ..conformant_meta_vol()
    };
    for spec in [wrong_place, sparable] {
        let (mut disc, meta_start) = build_meta_vol(&spec);
        let fs = read_filesystem(&mut disc).expect("the disc mounts");
        assert_eq!(fs.metadata_start(), meta_start);
        assert_eq!(child_names(&fs.root), ["INDEX.BDMV"]);
    }
}

// The descriptor of the Metadata File starts in its File Entry and ends six bytes behind it.
#[test]
fn read_filesystem_refuses_a_metadata_file_whose_descriptor_runs_off_the_file_entry() {
    let (mut disc, _) = build_meta_vol(&MetaVol {
        l_ea: 1830,
        ..conformant_meta_vol()
    });
    let got = read_filesystem(&mut disc);
    assert!(matches!(got, Err(Error::Damaged { .. })), "{got:?}");
}

// Behind a partition map of length 0 no second one can be found.
#[test]
fn read_filesystem_ignores_a_zero_length_first_partition_map() {
    let (mut disc, _) = build_meta_vol(&MetaVol {
        pm1_type: 2,
        pm1_len: 0,
        ..conformant_meta_vol()
    });
    let fs = read_filesystem(&mut disc).expect("the disc mounts");
    assert_eq!(fs.metadata_start(), PART_START);
    assert_eq!(child_names(&fs.root), ["FALLBACK.BDMV"]);
}

// A folder that names the root as its child does not list the root again.
#[test]
fn read_filesystem_seeds_the_cycle_guard_with_the_metadata_relative_root_key() {
    let (mut disc, meta_start) = build_meta_vol(&conformant_meta_vol());
    let mut list = Vec::new();
    push_fid(&mut list, "LOOP", MV_ROOT_ICB, true, false, 0);
    disc.put_bytes(meta_start + MV_ROOT_DATA, &list);
    let fs = read_filesystem(&mut disc).expect("the disc mounts");
    assert_eq!(child_names(&fs.root), ["LOOP"]);
    assert!(fs.root.entries[0].entries.is_empty());
}

// What stands behind the Terminating Descriptor is not of the sequence.
#[test]
fn read_filesystem_stops_the_volume_descriptor_sweep_at_the_terminating_descriptor() {
    let mut disc = one_file_disc();
    disc.put(35, partition_descriptor(0, 9, PART_START + 4096));
    assert_one_file(&mut disc);
}

// A descriptor sequence said to start at sector 0 does not stand before the usual place.
#[test]
fn read_filesystem_ignores_an_anchor_whose_main_vds_extent_starts_at_block_zero() {
    let mut disc = one_file_disc();
    disc.put(256, anchor(256, Some(0), None));
    disc.put(5, partition_descriptor(0, 9, 9_000));
    disc.put(6, disc.sector(33));
    disc.put(7, disc.sector(34));
    assert_one_file(&mut disc);
}

/// Names of the children `read_directory` reported, in order.
fn child_names(d: &DirEntry) -> Vec<String> {
    d.entries.iter().map(|e| e.name.clone()).collect()
}

// The list of a folder may be in its File Entry, or behind a long or extended descriptor.
#[test]
fn read_directory_reads_every_kind_of_descriptor() {
    let list = fids(&[("INDEX.BDMV", 7)]);
    let ads = [(0, list.len() as u32, 60)];
    for (kind, field) in [
        (1, ad_field(16, &ads)),
        (2, ad_field(20, &ads)),
        (3, list.clone()),
    ] {
        let got = walk_over(build_dir_icb_flagged(kind, &field), &[(60, &list)]);
        let got = got.unwrap_or_else(|e| panic!("type {kind}: {e:?}"));
        assert_eq!(child_names(&got), ["INDEX.BDMV"], "type {kind}");
        assert_eq!(got.size, list.len() as u64, "type {kind}");
    }
}

// A folder's list over several extents: joined without the padding of a sector, continued in
// another block, past an extent that is not recorded, and to the first empty one.
#[test]
fn read_directory_joins_the_extents_of_its_list() {
    let (full, short) = (full_sector(), fids(&[("FIRST.CLPI", 7)]));
    let (second, ghost) = (fids(&[("SECOND.CLPI", 8)]), fids(&[("GHOST.CLPI", 9)]));
    let tail = (0, second.len() as u32, 61);
    let more = build_cont_block(&[tail]);
    for (first, ads, both) in [
        (&full, vec![(3, 2048, 50)], true),
        (&full, vec![(1, 2048, 62), tail], true),
        (&full, vec![(2, 2048, 62), tail], true),
        (&short, vec![tail], true),
        (&full, vec![(1, 0, 0), tail], false),
    ] {
        let ads = [&[(0, first.len() as u32, 60)][..], &ads[..]].concat();
        let icb = build_dir_icb_flagged(0, &short_ads(&ads));
        let parts: [(u32, &[u8]); 4] = [(50, &more), (60, first), (61, &second), (62, &ghost)];
        let got = walk_over(icb, &parts).unwrap_or_else(|e| panic!("{ads:?}: {e:?}"));
        let want = ["FIRST.CLPI", "SECOND.CLPI"];
        let (want, len) = match both {
            true => (&want[..], first.len() + second.len()),
            false => (&want[..1], first.len()),
        };
        assert_eq!(child_names(&got), want, "{ads:?}");
        assert_eq!(got.size, len as u64, "{ads:?}");
    }
}

#[test]
fn a_looping_descriptor_chain_fails_a_directory() {
    let icb = build_dir_icb_flagged(0, &short_ads(&[(0, 2048, 60), (3, 2048, 50)]));
    let more = build_cont_block(&[(0, 40, 61), (3, 2048, 50)]);
    let got = walk_over(icb, &[(50, &more), (60, &full_sector())]);
    assert!(matches!(got, Err(Error::TooManyDescriptors)), "{got:?}");
}

// What the last sector holds past the length of the list is no entry.
#[test]
fn read_directory_ignores_fid_bytes_past_the_declared_directory_length() {
    let list = fids(&[("A", 7), ("GHOST", 8)]);
    let icb = build_dir_icb_tagged(266, 0, 40, 60);
    let got = walk_over(icb, &[(60, &list)]).expect("the folder reads");
    assert_eq!(child_names(&got), ["A"]);
}

// A damaged entry ends the list of the root and keeps what came before it: one whose tag is wrong
// in its high byte alone, and one whose name would be far behind the list.
#[test]
fn a_damaged_entry_ends_the_root_directory() {
    for (at, value) in [(0, 513u16), (36, 60_000)] {
        let mut list = fids(&[("REAL.MPLS", 7)]);
        let bad = list.len() + at;
        list.extend(fids(&[("AFTER", 8), ("LAST", 9)]));
        list[bad..bad + 2].copy_from_slice(&value.to_le_bytes());
        let icb = build_dir_icb_tagged(266, 0, 2048, 60);
        let got = walk_over(icb, &[(60, &list)]).expect("damage ends the list only");
        assert_eq!(child_names(&got), ["REAL.MPLS"], "{value}");
    }
}

// A name may end with the last byte of the list.
#[test]
fn read_directory_keeps_a_fid_name_that_ends_exactly_at_the_buffer_end() {
    let mut list = Vec::new();
    push_fid(&mut list, "", 5, true, true, 1959);
    push_fid(&mut list, "ENDSATEND", 7, false, false, 0);
    assert_eq!(list.len(), 2048);
    let icb = build_dir_icb_tagged(266, 0, 2048, 60);
    let got = walk_over(icb, &[(60, &list)]).expect("the folder reads");
    assert_eq!(child_names(&got), ["ENDSATEND"]);
}

// The folder at the cap is listed, and not opened.
#[test]
fn read_directory_stops_descending_at_the_nesting_cap() {
    let mut reader = MemDisc::new();
    for n in 0..MAX_DIR_DEPTH + 4 {
        let mut list = Vec::new();
        push_fid(&mut list, "D", 101 + n, true, false, 0);
        let icb = build_dir_icb_tagged(266, 0, list.len() as u32, 200 + n);
        reader.put(100 + n, icb);
        reader.put_bytes(200 + n, &list);
    }
    let root = walk(&mut reader, 100).expect("a deep tree is read to the cap");
    let chain = std::iter::successors(Some(&root), |dir| dir.entries.first());
    assert_eq!(chain.clone().count(), MAX_DIR_DEPTH as usize + 2);
    assert!(chain.last().is_some_and(|dir| dir.is_dir));
}

// An entry's implementation use stands before its name, and the next entry behind both.
#[test]
fn read_directory_advances_past_a_fids_implementation_use_area() {
    let mut list = Vec::new();
    push_fid(&mut list, "AAAAA", 7, false, false, 4);
    push_fid(&mut list, "BBBBB", 8, false, false, 4);
    let icb = build_dir_icb_tagged(266, 0, list.len() as u32, 60);
    let got = walk_over(icb, &[(60, &list)]).expect("the folder reads");
    assert_eq!(child_names(&got), ["AAAAA", "BBBBB"]);
}

// A descriptor may end with its sector, not behind it.
#[test]
fn a_directorys_descriptor_must_be_in_its_sector() {
    let list = fids(&[("TIGHT.CLPI", 7)]);
    for (tag, room) in [(266u16, 2048 - 216), (261, 2048 - 176)] {
        let read = |l_ea| {
            let icb = build_dir_icb_tagged(tag, l_ea, list.len() as u32, 60);
            walk_over(icb, &[(60, &list)])
        };
        let got = read(room - 8).unwrap_or_else(|e| panic!("tag {tag}: {e:?}"));
        assert_eq!(child_names(&got), ["TIGHT.CLPI"]);
        let got = read(room - 4);
        assert!(
            matches!(got, Err(Error::Damaged { lba: 5 })),
            "{tag} {got:?}"
        );
    }
}

// Every byte of a descriptor's length and block counts.
#[test]
fn read_directory_reads_every_byte_of_the_short_ad_length_and_location() {
    let list = fids(&[("BYTEWISE.CLPI", 7)]);
    for tag in [261u16, 266] {
        let icb = build_dir_icb_tagged(tag, 0, 0x0002_012C, 0x0102_033C);
        let got = walk_over(icb, &[(0x0102_033C, &list)]);
        let got = got.unwrap_or_else(|e| panic!("tag {tag}: {e:?}"));
        assert_eq!(got.size, 0x0002_012C, "tag {tag}");
        assert_eq!(child_names(&got), ["BYTEWISE.CLPI"], "tag {tag}");
    }
}

// Each 1-byte extent costs a full sector read; without a cap on sectors read,
// hundreds of tiny extents bypass MAX_DIR_BYTES (which counts only bytes kept).
#[test]
fn read_directory_caps_sector_reads_across_many_tiny_extents() {
    let mut icb_ads = vec![(0u32, 1u32, 60u32); 228];
    icb_ads.push((3, 2048, 50));
    let mut cont_a = vec![(0u32, 1u32, 60u32); 252];
    cont_a.push((3, 2048, 51));
    let cont_b = vec![(0u32, 1u32, 60u32); 252];
    let mut reader = MemDisc::new();
    reader.put(5, build_dir_icb_flagged(0, &short_ads(&icb_ads)));
    reader.put(50, build_cont_block(&cont_a));
    reader.put(51, build_cont_block(&cont_b));
    let res = walk(&mut reader, 5);
    assert!(
        res.is_err(),
        "732 one-byte extents read 732 sectors past the 512-sector budget"
    );
}

// A continuation block with another tag, or a list longer than the block, cannot be followed.
#[test]
fn icb_extents_reject_a_damaged_continuation_block() {
    for (at, value) in [(0, 0u16), (20, 2025)] {
        let mut more = build_cont_block(&[(0, 2048, 20)]);
        more[at..at + 2].copy_from_slice(&value.to_le_bytes());
        let mut reader = MemDisc::new();
        reader.put(5, build_efe(4096, &[(0, 2048, 10), (3, 2048, 50)]));
        reader.put(50, more);
        let got = extents_of(&fs_with(0, 0, vec![]), &mut reader);
        assert!(got.is_err(), "{at}: {got:?}");
    }
}

// The Metadata File's first AD defines metadata_start; an unrecorded (1/2) or
// continuation (3) AD holds no metadata there, so it must not be mounted.
#[test]
fn read_filesystem_rejects_a_metadata_file_whose_first_extent_is_not_recorded() {
    for t in [1u32, 2, 3] {
        let spec = conformant_meta_vol();
        let (mut disc, _) = build_meta_vol(&spec);
        put_meta_fe(&mut disc, &spec, &[(t, spec.meta_bytes, spec.meta_pos)]);
        let res = read_filesystem(&mut disc);
        assert!(res.is_err(), "type {t} first metadata AD mounted");
    }
}

// A Metadata File in two extents: blocks 0 to 3 in the first, the others in the second.
#[test]
fn read_filesystem_maps_metadata_blocks_through_every_metadata_file_extent() {
    let spec = conformant_meta_vol();
    let (mut disc, meta_start) = build_meta_vol(&spec);
    let pos2 = spec.meta_pos + 100_000;
    for block in [MV_ROOT_DATA, MV_FILE_ICB] {
        disc.put(
            PART_START + pos2 + block - 4,
            disc.sector(meta_start + block),
        );
        disc.put(meta_start + block, [0; 2048]);
    }
    let ads = [(0, 4 * 2048, spec.meta_pos), (0, 4 * 2048, pos2)];
    put_meta_fe(&mut disc, &spec, &ads);
    let fs = read_filesystem(&mut disc).expect("the disc mounts");
    assert_eq!(child_names(&fs.root), ["INDEX.BDMV"]);
    assert_eq!(fs.root.entries[0].size, MV_FILE_SIZE);
}

// ECMA-167 3/10.6.13: the Logical Volume Descriptor says where the File Set Descriptor is.
#[test]
fn read_filesystem_reads_the_fsd_where_the_lvd_records_it() {
    let (mut disc, meta_start) = build_meta_vol(&conformant_meta_vol());
    disc.put(meta_start, [0; 2048]);
    disc.put(meta_start + 2, file_set(MV_ROOT_ICB));
    let mut lvd = disc.sector(34);
    lvd[248..256].copy_from_slice(&short_ads(&[(0, 2048, 2)]));
    lvd[256] = 1; // in partition 1
    disc.put(34, lvd);
    let fs = read_filesystem(&mut disc).expect("the disc mounts");
    assert_eq!(child_names(&fs.root), ["INDEX.BDMV"]);
}

// A subdirectory whose descriptors cannot be followed is listed empty.
#[test]
fn read_directory_lists_a_subdirectory_with_a_broken_ad_chain_as_empty() {
    let mut list = Vec::new();
    push_fid(&mut list, "BACKUP", 9, true, false, 0);
    push_fid(&mut list, "INDEX.BDMV", 7, false, false, 0);
    let broken = build_dir_icb_flagged(0, &short_ads(&[(3, 2048, 50)]));
    let icb = build_dir_icb_tagged(266, 0, list.len() as u32, 60);
    let got = walk_over(icb, &[(9, &broken), (60, &list)]).expect("the parent reads");
    assert_eq!(child_names(&got), ["BACKUP", "INDEX.BDMV"]);
    assert!(got.entries[0].is_dir && got.entries[0].entries.is_empty());
}

// ── decode_metadata_file_extents ────────────────────────────────────────────

const MD_PART: u32 = 1000;
const MD_FE_LBA: u32 = 77;

fn md_decode(fe: &[u8; 2048], bounded: bool) -> Result<(Vec<(u32, u32)>, u32)> {
    let file = decode_metadata_file_extents(fe, MD_PART, MD_FE_LBA, bounded)?;
    Ok((file.map.extents, file.first_bytes))
}

fn md_read(fe: &[u8; 2048]) -> Result<(Vec<(u32, u32)>, u32)> {
    md_decode(fe, false)
}

fn md_bounded(fe: &[u8; 2048]) -> Result<(Vec<(u32, u32)>, u32)> {
    md_decode(fe, true)
}

fn assert_bad(r: Result<(Vec<(u32, u32)>, u32)>) {
    match r {
        Err(Error::Damaged { lba }) => assert_eq!(lba, MD_FE_LBA),
        other => panic!("expected Damaged, got {other:?}"),
    }
}

#[test]
fn metadata_extents_short_ads_are_absolute_and_rounded_up() {
    let fe = build_efe(0, &[(0, 4096, 10), (0, 3000, 30)]);
    assert_eq!(md_read(&fe).unwrap(), (vec![(1010, 2), (1030, 2)], 4096));
}

#[test]
fn metadata_extents_first_ad_may_be_empty_a_later_empty_ad_ends_the_map() {
    let fe = build_efe(0, &[(0, 0, 10)]);
    assert_eq!(md_read(&fe).unwrap(), (vec![(1010, 0)], 0));
    let fe = build_efe(0, &[(0, 2048, 10), (0, 0, 20), (0, 2048, 30)]);
    assert_eq!(md_read(&fe).unwrap(), (vec![(1010, 1)], 2048));
}

#[test]
fn metadata_extents_hold_only_recorded_ads() {
    assert_bad(md_read(&build_efe(0, &[(1, 2048, 10)])));
    let fe = build_efe(0, &[(0, 2048, 10), (1, 2048, 20), (0, 2048, 30)]);
    assert_eq!(md_read(&fe).unwrap(), (vec![(1010, 1)], 2048));
}

#[test]
fn metadata_extents_position_overflow_is_refused() {
    let fe = build_efe(0, &[(0, 2048, u32::MAX)]);
    match md_read(&fe) {
        Err(Error::Damaged { lba }) => assert_eq!(lba, MD_PART),
        other => panic!("expected Damaged, got {other:?}"),
    }
}

#[test]
fn metadata_extents_read_path_honours_l_ad_but_keeps_the_first_ad() {
    let mut fe = build_efe(0, &[(0, 2048, 10), (0, 2048, 20)]);
    fe[212..216].copy_from_slice(&0u32.to_le_bytes());
    assert_eq!(
        md_read(&fe).unwrap().0,
        vec![(1010, 1)],
        "L_AD 0 still reads one AD"
    );
    fe[212..216].copy_from_slice(&8u32.to_le_bytes());
    assert_eq!(
        md_read(&fe).unwrap().0,
        vec![(1010, 1)],
        "L_AD names one AD"
    );
    fe[212..216].copy_from_slice(&16u32.to_le_bytes());
    assert_eq!(md_read(&fe).unwrap().0.len(), 2);
}

#[test]
fn metadata_extents_read_path_clamps_l_ad_to_the_sector() {
    let ads: Vec<(u32, u32, u32)> = (0..229).map(|i| (0, 2048, i + 1)).collect();
    let mut fe = build_efe(0, &ads);
    fe[212..216].copy_from_slice(&u32::MAX.to_le_bytes());
    let (ex, _) = md_read(&fe).unwrap();
    assert_eq!(ex.len(), 229, "(2048 - 216) / 8 descriptors fit");
    assert_eq!(ex[228], (MD_PART + 229, 1));
}

#[test]
fn metadata_extents_ad_types() {
    // Type 3 (embedded) never carries extents.
    let mut fe = build_efe(0, &[(0, 2048, 10)]);
    fe[34] = 3;
    assert_bad(md_read(&fe));
    assert_bad(md_bounded(&fe));
    // Unknown types read as short ADs on the read path, and are refused when bounded.
    fe[34] = 5;
    assert_eq!(md_read(&fe).unwrap().0, vec![(1010, 1)]);
    assert_bad(md_bounded(&fe));
    // Type 2 (extended AD, 20 bytes, position at +12) only on the read path.
    let mut fe = build_efe(0, &[]);
    fe[34] = 2;
    fe[212..216].copy_from_slice(&20u32.to_le_bytes());
    fe[216..220].copy_from_slice(&4096u32.to_le_bytes());
    fe[228..232].copy_from_slice(&55u32.to_le_bytes());
    assert_eq!(md_read(&fe).unwrap(), (vec![(1055, 2)], 4096));
    assert_bad(md_bounded(&fe));
}

#[test]
fn metadata_extents_reject_an_ea_region_past_the_sector() {
    let mut fe = build_efe(0, &[(0, 2048, 10)]);
    fe[208..212].copy_from_slice(&5000u32.to_le_bytes());
    assert_bad(md_read(&fe));
    fe[208..212].copy_from_slice(&u32::MAX.to_le_bytes());
    assert_bad(md_read(&fe));
    // The first AD must fit exactly: one byte more of EA pushes it off the end.
    fe[208..212].copy_from_slice(&(2048u32 - 216 - 8).to_le_bytes());
    assert!(md_read(&fe).is_ok());
    fe[208..212].copy_from_slice(&(2048u32 - 216 - 7).to_le_bytes());
    assert_bad(md_read(&fe));
}

#[test]
fn metadata_extents_bounded_tags_and_l_ad() {
    let fe = build_efe(2048, &[(0, 2048, 10)]);
    assert_eq!(md_bounded(&fe).unwrap(), (vec![(1010, 1)], 2048));
    let mut bad_tag = fe;
    bad_tag[0..2].copy_from_slice(&100u16.to_le_bytes());
    assert_bad(md_bounded(&bad_tag));
    let mut zero = fe;
    zero[212..216].copy_from_slice(&0u32.to_le_bytes());
    assert_bad(md_bounded(&zero));
    let mut ragged = fe;
    ragged[212..216].copy_from_slice(&7u32.to_le_bytes());
    assert_bad(md_bounded(&ragged));
    let mut past = fe;
    past[212..216].copy_from_slice(&(2048u32 - 216 + 8).to_le_bytes());
    assert_bad(md_bounded(&past));
    // L_AD reaching exactly the end of the sector is in bounds.
    let mut exact = fe;
    exact[212..216].copy_from_slice(&(2048u32 - 216).to_le_bytes());
    assert!(md_bounded(&exact).is_ok());
}

#[test]
fn metadata_extents_bounded_tag_261_has_its_ads_at_176() {
    let fe = entry(261, 0, 0, 2048, &short_ads(&[(0, 2048, 9)]));
    assert_eq!(md_bounded(&fe).unwrap(), (vec![(1009, 1)], 2048));
}

#[test]
fn metadata_extents_bounded_clip_to_the_information_length() {
    // Three sectors recorded across two ADs; the second AD's run is clipped to what is left.
    let fe = build_efe(3 * 2048, &[(0, 2048, 10), (0, 8192, 20)]);
    assert_eq!(md_bounded(&fe).unwrap().0, vec![(1010, 1), (1020, 2)]);
    // A single AD longer than the file is clipped.
    let fe = build_efe(2048, &[(0, 8192, 10)]);
    assert_eq!(md_bounded(&fe).unwrap().0, vec![(1010, 1)]);
    // Remaining runs out after the first AD: the second is never read.
    let fe = build_efe(2048, &[(0, 2048, 10), (0, 2048, 20)]);
    assert_eq!(md_bounded(&fe).unwrap().0, vec![(1010, 1)]);
}

#[test]
fn metadata_extents_bounded_stop_at_a_partial_or_empty_sector() {
    let fe = build_efe(5 * 2048, &[(0, 3000, 10), (0, 2048, 20)]);
    assert_eq!(
        md_bounded(&fe).unwrap().0,
        vec![(1010, 1)],
        "ragged length ends the map"
    );
    let fe = build_efe(5 * 2048, &[(0, 100, 10), (0, 2048, 20)]);
    assert!(
        md_bounded(&fe).unwrap().0.is_empty(),
        "under a sector ends the map"
    );
}

#[test]
fn metadata_extents_bounded_long_ads_must_address_partition_zero() {
    let mut fe = build_efe_long(2048, &[(0, 2048, 10)]);
    assert_eq!(md_bounded(&fe).unwrap().0, vec![(1010, 1)]);
    fe[216 + 8] = 1;
    assert!(
        md_bounded(&fe).unwrap().0.is_empty(),
        "another partition's AD ends the map"
    );
    let mut fe = build_efe_long(2048, &[(0, 2048, 10)]);
    fe[216 + 9] = 1;
    assert!(md_bounded(&fe).unwrap().0.is_empty());
}

fn lvd_with_map(map: usize) -> [u8; SECTOR_BYTES] {
    let mut l = [0u8; SECTOR_BYTES];
    l[map] = 2;
    l[map + 1] = 64;
    l[map + 5..map + 28].copy_from_slice(b"*UDF Metadata Partition");
    l[map + 40..map + 44].copy_from_slice(&0x0102_0304u32.to_le_bytes());
    l
}

#[test]
fn metadata_file_location_needs_the_whole_64_byte_map_in_the_sector() {
    let last = SECTOR_BYTES - 64;
    let l = lvd_with_map(last);
    assert_eq!(metadata_file_location(&l, last), Some(0x0102_0304));
    assert_eq!(metadata_file_location(&l, last + 1), None);
    assert_eq!(metadata_file_location(&l, usize::MAX), None);
}

#[test]
fn metadata_partition_map_checks_type_length_and_identifier() {
    let l = lvd_with_map(100);
    assert!(metadata_partition_map(&l, 100));
    let mut t = l;
    t[100] = 1;
    assert!(!metadata_partition_map(&t, 100), "not a Type 2 map");
    let mut n = l;
    n[101] = 63;
    assert!(!metadata_partition_map(&n, 100), "not 64 bytes long");
    let mut id = l;
    id[105] = b'X';
    assert!(
        !metadata_partition_map(&id, 100),
        "not the metadata identifier"
    );
}

// The index finds what a path finds: a name in any case, the first of two, and no folder.
#[test]
fn file_index_matches_the_path_lookup() {
    let entries = vec![
        listed_dir("SSIF", 2, vec![]),
        file_entry("00001.m2ts", 10, 1),
        file_entry("00001.M2TS", 11, 2),
    ];
    let dir = listed_dir("STREAM", 1, entries);
    let idx = FileIndex::of(Some(&dir));
    assert_eq!(idx.get("00001.M2ts").map(|e| e.size), Some(1));
    assert!(idx.get("ssif").is_none());
    assert!(idx.get("00002.m2ts").is_none());
    assert!(FileIndex::of(None).get("00001.m2ts").is_none());
}

// The disc of `conformant_meta_vol` with a copy of the Metadata File's File Entry at block 500,
// where its partition map says the mirror is.
fn mirrored_meta_vol() -> (MemDisc, u32) {
    let (mut disc, meta_start) = build_meta_vol(&conformant_meta_vol());
    let mut lvd = disc.sector(34);
    lvd[446 + 44..446 + 48].copy_from_slice(&500u32.to_le_bytes());
    disc.put(34, lvd);
    disc.put(PART_START + 500, disc.sector(PART_START + 9));
    (disc, meta_start)
}

#[test]
fn the_metadata_mirror_mounts_a_disc_with_a_bad_metadata_file_entry() {
    let (disc, meta_start) = mirrored_meta_vol();
    let mut src = FaultyDisc::new(disc, &[PART_START + 9], Fault::Sector, 0);
    let fs = read_filesystem(&mut src).expect("mount through the mirror");
    assert_eq!(fs.metadata_start(), meta_start);
}

#[test]
fn a_stop_at_the_metadata_mirror_ends_the_mount() {
    let (disc, _) = mirrored_meta_vol();
    let stopped = FaultyDisc::new(disc, &[PART_START + 500], Fault::Ended, 0);
    let mut src = FaultyDisc::new(stopped, &[PART_START + 9], Fault::Sector, 0);
    let got = read_filesystem(&mut src).map(|_| ());
    assert!(matches!(got, Err(Error::Read(_))), "{got:?}");
    assert_eq!(src.inner.reads.last(), Some(&(PART_START + 500)));
}

// A mirror that could not be read is a fault, not proof that the disc is not UDF.
#[test]
fn a_mirror_read_fault_is_not_a_verdict() {
    let (mut disc, _) = mirrored_meta_vol();
    disc.put(PART_START + 9, [0xEE; 2048]);
    disc.put(PART_START, [0xEE; 2048]);
    let mut src = FaultyDisc::new(disc, &[PART_START + 500], Fault::Sector, 0);
    let got = read_filesystem(&mut src).map(|_| ());
    assert!(matches!(got, Err(Error::Read(_))), "{got:?}");
}

#[test]
fn a_metadata_file_recorded_as_a_standard_file_entry_mounts() {
    let spec = conformant_meta_vol();
    let (mut disc, meta_start) = build_meta_vol(&spec);
    let ads = short_ads(&[(0, spec.meta_bytes, spec.meta_pos)]);
    let fe = entry(261, 0, 0, spec.meta_bytes.into(), &ads);
    disc.put(PART_START + 9, fe);
    let fs = read_filesystem(&mut disc).expect("mount");
    assert_eq!(fs.metadata_start(), meta_start);
}

// A File Entry with the right tag may still make no sense. The mirror is for that too.
#[test]
fn the_mirror_mounts_a_disc_whose_metadata_file_entry_makes_no_sense() {
    let (mut disc, meta_start) = mirrored_meta_vol();
    let mut fe = disc.sector(PART_START + 9);
    fe[208..212].copy_from_slice(&1830u32.to_le_bytes());
    disc.put(PART_START + 9, fe);
    let fs = read_filesystem(&mut disc).expect("mount through the mirror");
    assert_eq!(fs.metadata_start(), meta_start);
}

// Behind a part of the Metadata File that is not recorded, or is listed in another block, no
// sector is known: the list of the root folder, in block 4, is not where the first part runs on.
#[test]
fn a_block_behind_the_known_part_of_the_metadata_partition_has_no_sector() {
    let spec = conformant_meta_vol();
    for kind in [1, 2, 3] {
        let (mut disc, _) = build_meta_vol(&spec);
        let ads = [(0, 4 * 2048, spec.meta_pos), (kind, 4 * 2048, 90_000)];
        put_meta_fe(&mut disc, &spec, &ads);
        let got = read_filesystem(&mut disc).map(|_| ());
        assert!(
            matches!(got, Err(Error::Damaged { .. })),
            "type {kind}: {got:?}"
        );
    }
}

// Sector 32 has the name of the volume and nothing else that the mount needs.
#[test]
fn one_bad_sector_does_not_end_a_descriptor_sequence() {
    let (mut disc, meta_start) = build_meta_vol(&conformant_meta_vol());
    let mut copy = MemDisc::new();
    for lba in 32..36 {
        copy.put(lba, disc.sector(lba));
    }
    let mut src = FaultyDisc::new(disc, &[32], Fault::Sector, 0);
    let fs = read_filesystem(&mut src).expect("the rest is enough");
    assert_eq!(fs.metadata_start(), meta_start);
    assert_eq!(fs.volume_id, "");

    // The reserve sequence still has the name.
    disc = src.inner;
    disc.put(256, anchor(256, Some(32), Some(1000)));
    for lba in 32..36 {
        disc.put(1000 + lba - 32, copy.sector(lba));
    }
    let mut src = FaultyDisc::new(disc, &[32], Fault::Sector, 0);
    let fs = read_filesystem(&mut src).expect("the reserve has all of it");
    assert_eq!(fs.volume_id, MV_VOLUME_ID);
}

// Gives the disc a reserve sequence at 1000, a copy of what the main one is now.
fn add_reserve(disc: &mut MemDisc) {
    disc.put(256, anchor(256, Some(32), Some(1000)));
    for i in 0..5 {
        disc.put(1000 + i, disc.sector(32 + i));
    }
}

// Each of these sectors has another place to look when it is only damaged.
#[test]
fn a_stop_ends_the_mount_at_that_read() {
    let (_, meta_start) = build_meta_vol(&conformant_meta_vol());
    let file_set = meta_start + 6;
    for at in [256, 33, PART_START + 9, file_set, meta_start + 3] {
        let (mut disc, _) = build_meta_vol(&conformant_meta_vol());
        let mut lvd = disc.sector(34);
        lvd[252] = 6;
        disc.put(34, lvd);
        disc.put(file_set, disc.sector(meta_start));
        add_reserve(&mut disc);
        let mut src = FaultyDisc::new(disc, &[at], Fault::Ended, 0);
        let got = read_filesystem(&mut src).map(|_| ());
        assert!(matches!(got, Err(Error::Read(_))), "{at}: {got:?}");
        assert_eq!(src.reads.last(), Some(&at));
    }
}

// The newest Primary and Logical Volume Descriptors count, in whatever order they come.
#[test]
fn a_superseded_volume_descriptor_is_ignored() {
    let (mut disc, meta_start) = build_meta_vol(&conformant_meta_vol());
    for lba in [32, 34] {
        let mut newest = disc.sector(lba);
        newest[16] = 2;
        disc.put(lba, newest);
    }
    let mut old_name = disc.sector(32);
    (old_name[16], old_name[25]) = (1, b'X');
    disc.put(35, old_name);
    let mut old_maps = [0u8; 2048];
    (old_maps[0], old_maps[16]) = (6, 1);
    disc.put(36, old_maps);
    disc.put_bytes(37, &[8, 0]);
    let fs = read_filesystem(&mut disc).expect("mount");
    assert_eq!(fs.volume_id, MV_VOLUME_ID);
    assert_eq!(fs.metadata_start(), meta_start);
}

// The Logical Volume Descriptor is kept from the sweep, and the File Entry of a folder from its
// parent's list.
#[test]
fn a_mount_reads_each_structure_once() {
    let (disc, _) = build_meta_vol(&conformant_meta_vol());
    let mut src = FaultyDisc::new(disc, &[], Fault::Sector, 0);
    read_filesystem(&mut src).expect("mount");
    assert_eq!(src.reads.iter().filter(|&&lba| lba == 34).count(), 1);

    let folder = fixture::dir("D", 20, vec![], vec![]);
    let disc = fixture::volume(&fixture::dir("", 10, vec![], vec![folder]));
    let mut src = FaultyDisc::new(disc, &[], Fault::Sector, 0);
    read_filesystem(&mut src).expect("mount");
    let entry = PART_START + 20;
    assert_eq!(src.reads.iter().filter(|&&lba| lba == entry).count(), 1);
}

// An image of freemkv 1.8.0 to 1.8.4 may end before the whole range that is searched.
#[test]
fn a_short_image_without_the_metadata_file_entry_mounts() {
    let (mut disc, meta_start) = build_meta_vol(&MetaVol {
        meta_file_loc: 0,
        meta_fe_at: 0,
        meta_pos: 32,
        ..conformant_meta_vol()
    });
    disc.put(PART_START, [0; 2048]);
    let bytes: Vec<u8> = (0..PART_START + 60).flat_map(|i| disc.sector(i)).collect();
    let mut image = Image::new(std::io::Cursor::new(bytes)).expect("image");
    let fs = read_filesystem(&mut image).expect("mount");
    assert_eq!(fs.metadata_start(), meta_start);
}

// 255 further blocks of descriptors are followed, one more is too many.
#[test]
fn a_descriptor_chain_has_a_longest_length() {
    for (blocks, fits) in [(255, true), (256, false)] {
        let mut reader = MemDisc::new();
        reader.put(5, build_efe(2048, &[(3, 2048, 100)]));
        for i in 0..blocks - 1 {
            reader.put(100 + i, build_cont_block(&[(3, 2048, 101 + i)]));
        }
        reader.put(99 + blocks, build_cont_block(&[(0, 2048, 7)]));
        match extents_of(&fs_with(0, 0, vec![]), &mut reader) {
            Ok(got) if fits => assert_eq!(got, [(7, 2048)]),
            Err(Error::TooManyDescriptors) if !fits => {}
            got => panic!("{blocks}: {got:?}"),
        }
    }
}

#[test]
fn a_range_ends_at_the_last_sector_number() {
    let past = [(5, 2), (0xFFFF_FF00, 524_287)];
    assert_eq!(merge_ranges(&past), [(5, 2), (0xFFFF_FF00, 0xFF)]);
}

// A bad sector behind all that the mount needs changes nothing: the reserve may have another name.
// It is read once, as the next read may take as long to fail.
#[test]
fn a_sequence_that_has_everything_is_not_read_again() {
    for fault in [Fault::Sector, Fault::NoAnswer] {
        let (mut disc, meta_start) = build_meta_vol(&conformant_meta_vol());
        add_reserve(&mut disc);
        let mut other_name = disc.sector(1000);
        other_name[25] = b'X';
        disc.put(1000, other_name);
        let mut src = FaultyDisc::new(disc, &[35], fault, 0);
        let fs = read_filesystem(&mut src).expect("mount");
        assert_eq!(fs.volume_id, MV_VOLUME_ID, "{fault:?}");
        assert_eq!(fs.metadata_start(), meta_start, "{fault:?}");
        assert_eq!(src.failures, 1, "{fault:?}");
    }
}

// What a sequence has counts, and the next one only adds to it.
#[test]
fn a_damaged_reserve_replaces_nothing_of_the_main_sequence() {
    let (mut disc, meta_start) = build_meta_vol(&conformant_meta_vol());
    disc.put(36, disc.sector(35));
    disc.put(35, partition_descriptor(1, 0, 9_000));
    add_reserve(&mut disc);
    disc.put(1001, [0; 2048]);
    // The name is lost in the main one only, and the partition in the reserve only.
    let mut src = FaultyDisc::new(disc, &[32], Fault::Sector, 0);
    let fs = read_filesystem(&mut src).expect("mount");
    assert_eq!(fs.metadata_start(), meta_start);
    assert_eq!(fs.volume_id, MV_VOLUME_ID);
}

// A sequence that is given up would end at the same sector in the longer search from its start.
#[test]
fn a_sequence_that_gives_no_answer_is_asked_once() {
    let (mut disc, meta_start) = build_meta_vol(&conformant_meta_vol());
    add_reserve(&mut disc);
    let mut src = FaultyDisc::new(disc, &[33], Fault::NoAnswer, 0);
    let fs = read_filesystem(&mut src).expect("the reserve");
    assert_eq!(fs.metadata_start(), meta_start);
    assert_eq!(src.failures, 1);

    let mut src = FaultyDisc::new(src.inner, &[33, 1001], Fault::NoAnswer, 0);
    let got = read_filesystem(&mut src).map(|_| ());
    assert!(matches!(got, Err(Error::Read(_))), "{got:?}");
    assert_eq!(src.failures, 2);
}

// At sector 32 is the name of another volume: what was lost comes from the reserve first.
#[test]
fn a_lost_name_comes_from_the_reserve_wherever_the_main_sequence_is() {
    let (mut disc, meta_start) = build_meta_vol(&conformant_meta_vol());
    for i in 0..4 {
        let sector = disc.sector(32 + i);
        disc.put(1000 + i, sector);
        disc.put(2000 + i, sector);
        disc.put(32 + i, [0; 2048]);
    }
    let mut other_name = disc.sector(1000);
    other_name[25] = b'X';
    disc.put(32, other_name);
    disc.put(256, anchor(256, Some(1000), Some(2000)));
    let mut src = FaultyDisc::new(disc, &[1000], Fault::Sector, 0);
    let fs = read_filesystem(&mut src).expect("mount");
    assert_eq!(fs.volume_id, MV_VOLUME_ID);
    assert_eq!(fs.metadata_start(), meta_start);
}

// Partition 1 is in the same place, so a mount of it would not fail.
#[test]
fn another_partition_does_not_stand_for_a_lost_one() {
    let (mut disc, _) = build_meta_vol(&conformant_meta_vol());
    disc.put(36, disc.sector(35));
    disc.put(35, partition_descriptor(1, 0, PART_START));
    let mut src = FaultyDisc::new(disc, &[33], Fault::Sector, 0);
    let got = read_filesystem(&mut src).map(|_| ());
    assert!(matches!(got, Err(Error::Read(_))), "{got:?}");
}

#[test]
fn a_partition_at_sector_0_is_looked_for_in_the_reserve() {
    let (mut disc, meta_start) = build_meta_vol(&conformant_meta_vol());
    disc.put(36, disc.sector(35));
    disc.put(35, partition_descriptor(1, 0, 9_000));
    add_reserve(&mut disc);
    disc.put(33, partition_descriptor(0, 0, 0));
    let fs = read_filesystem(&mut disc).expect("the reserve");
    assert_eq!(fs.metadata_start(), meta_start);
}

// The volume names partition 0, which never was. The reserve shows that no sector hides it.
#[test]
fn a_wrong_partition_number_is_no_lost_partition() {
    let (mut disc, meta_start) = build_meta_vol(&conformant_meta_vol());
    disc.put(33, partition_descriptor(7, 0, PART_START));
    add_reserve(&mut disc);
    let mut src = FaultyDisc::new(disc, &[35], Fault::Sector, 0);
    let fs = read_filesystem(&mut src).expect("mount");
    assert_eq!(fs.metadata_start(), meta_start);
}

// The anchor names no sequence. The search from sector 32 misses the end of the main one, and comes
// to the reserve at 48.
#[test]
fn a_search_that_runs_into_the_reserve_keeps_the_name() {
    let (mut disc, _) = build_meta_vol(&conformant_meta_vol());
    for i in 0..4 {
        disc.put(48 + i, disc.sector(32 + i));
    }
    let mut other_name = disc.sector(48);
    other_name[25] = b'X';
    disc.put(48, other_name);
    let mut src = FaultyDisc::new(disc, &[35], Fault::Sector, 0);
    let fs = read_filesystem(&mut src).expect("mount");
    assert_eq!(fs.volume_id, MV_VOLUME_ID);
}
