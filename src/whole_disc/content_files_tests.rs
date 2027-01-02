//! Content files of a listing, and what damage costs the rename.

use super::*;
use crate::udf::fixture::{
    self, FaultyDisc, GenReader, MemDisc, PART_START, bad_sector, dir, efe, failed_read_call,
    lay_aed_chain, listed_file as file, put_ad, stream_fs, volume,
};
use crate::udf::{DirEntry, MAX_TOTAL_DIR_SECTORS, read_filesystem};

// `/BDMV/STREAM` with 80 files, its list cut short after the first sector.
fn damaged_stream_disc() -> MemDisc {
    let files = (0..80)
        .map(|i| fixture::file(&format!("{i:05}.m2ts"), 100 + i, 1000 + i, 2048, true))
        .collect();
    let bdmv = dir("BDMV", 20, vec![], vec![dir("STREAM", 30, files, vec![])]);
    let mut disc = volume(&dir("", 10, vec![], vec![bdmv]));
    disc.put_bytes(PART_START + 32, &[0u8; 2048]);
    disc
}

fn empty_root_disc() -> MemDisc {
    volume(&dir("", 10, vec![], vec![]))
}

#[test]
fn a_cut_short_listing_hides_streams() {
    let fs = read_filesystem(&mut damaged_stream_disc()).expect("mount");
    assert!(fs.listing_incomplete());
    assert!(hidden_streams(&fs).is_some());
}

#[test]
fn content_files_share_one_file_entry_and_keep_same_named_files_apart() {
    let fs = stream_fs(vec![
        file("00001.m2ts", 100),
        file("00001.M2TS", 101),
        file("00002.m2ts", 100),
    ]);
    let mut r = GenReader::new(3);
    let files = content_files_in(&fs, &mut r).expect("content files");
    assert_eq!(files.len(), 2, "{files:?}");
    assert_ne!(files[0], files[1]);
    assert_eq!(r.reads[&100], 1);
}

#[test]
fn an_embedded_content_file_is_skipped() {
    let fs = stream_fs(vec![file("00001.m2ts", 100), file("00002.m2ts", 101)]);
    let mut r = GenReader::new(1);
    let mut embedded = efe(4);
    embedded[34..36].copy_from_slice(&3u16.to_le_bytes());
    r.over.insert(100, embedded);
    let files = content_files_in(&fs, &mut r).expect("content files");
    assert_eq!(files.len(), 1);
}

#[test]
fn content_files_cap_their_total_extents() {
    let files = (0..1200)
        .map(|i| file(&format!("{i:05}.m2ts"), 100 + i))
        .collect();
    let fs = stream_fs(files);
    let got = content_files_in(&fs, &mut GenReader::new(228));
    assert!(
        matches!(got, Err(Error::DiscRead { .. })),
        "{:?}",
        got.map(|f| f.len())
    );
}

#[test]
fn content_files_in_keeps_what_a_damaged_directory_still_lists() {
    let mut disc = damaged_stream_disc();
    let fs = read_filesystem(&mut disc).expect("mount");
    let files = content_files_in(&fs, &mut disc).expect("content files");
    assert!(!files.is_empty() && files.len() < 80, "{}", files.len());
}

#[test]
fn content_files_cap_shared_descriptor_chains() {
    let files = (0..100)
        .map(|k| file(&format!("{k:05}.m2ts"), 1000 + k))
        .collect();
    let fs = stream_fs(files);
    let mut r = GenReader::new(0);
    lay_aed_chain(&mut r);
    for k in 0..100u32 {
        let mut d = efe(8);
        put_ad(&mut d, 0, (3 << 30) | 2048, 2000);
        r.over.insert(1000 + k, d);
    }
    let got = content_files_in(&fs, &mut r);
    assert!(got.is_err(), "{:?}", got.map(|f| f.len()));
    let aed_reads: usize = (2000..2255u32)
        .map(|s| r.reads.get(&s).copied().unwrap_or(0))
        .sum();
    assert!(
        aed_reads <= MAX_TOTAL_DIR_SECTORS as usize + 255,
        "{aed_reads}"
    );
}

#[test]
fn content_files_keep_their_order_when_entries_are_shared() {
    let ssif = DirEntry {
        name: "SSIF".into(),
        is_dir: true,
        meta_lba: 52,
        size: 0,
        entries: vec![file("00001.ssif", 100)],
    };
    let fs = stream_fs(vec![file("00002.m2ts", 100), file("00001.m2ts", 101), ssif]);
    let files = content_files_in(&fs, &mut GenReader::new(1)).expect("files");
    assert_eq!(files, vec![vec![(101_000, 1)], vec![(100_000, 1)]]);
}

#[test]
fn a_backup_mount_that_fails_is_reported_as_failed() {
    let mut disc = empty_root_disc();
    disc.put_bytes(256, &[0u8; 2048]);
    let mut anchor = [0u8; 2048];
    anchor[0] = 2;
    anchor[12..16].copy_from_slice(&4_999u32.to_le_bytes());
    disc.put_bytes(4_999, &anchor);
    let src = FaultyDisc::new(disc, &[PART_START + 10], bad_sector, 5_000);
    let reader = raw_whole_disc_reader(src);
    let (got, events) =
        crate::testlog::capture(|| prepare_decrypted_names(reader, true, 5_000, None));
    assert!(got.is_ok());
    assert!(
        events
            .iter()
            .any(|e| e.level == tracing::Level::WARN && e.field("code").is_some()),
        "{events:?}"
    );
    assert!(
        !events
            .iter()
            .any(|e| e.message().contains("mounts only by")),
        "{events:?}"
    );
}

#[test]
fn an_image_with_a_bad_anchor_is_copied_without_the_rename() {
    let disc = FaultyDisc::new(empty_root_disc(), &[256], failed_read_call, 5_000);
    let reader = raw_whole_disc_reader(disc);
    let (got, events) =
        crate::testlog::capture(|| prepare_decrypted_names(reader, true, 5_000, None));
    let err = got.err();
    assert!(err.is_none(), "{err:?}");
    assert!(
        events.iter().any(|e| e.level == tracing::Level::WARN),
        "{events:?}"
    );
}
