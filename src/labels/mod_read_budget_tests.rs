use super::*;
use crate::udf::fixture::{
    DirSpec, FaultyDisc, FileSpec, MemDisc, PART_START, bad_sector, build_file_icb,
    build_udf_skeleton, file, file_with, lay_dir,
};

const DATA: u32 = 10_000;
// 512 MiB: the most one pass may read of a folder.
pub(super) const MAX_SECTORS: usize = 512 * 512;

fn disc_of(folder: &str, files: Vec<FileSpec>) -> (FaultyDisc<MemDisc>, UdfFs) {
    let dir = |name: &str, icb, data, files, subdirs| DirSpec {
        name: name.to_string(),
        icb_lba: icb,
        dir_data_lba: data,
        files,
        subdirs,
    };
    let (parent, leaf) = folder.rsplit_once('/').unwrap_or(("", folder));
    let mut node = dir(leaf, 30, 5000, files, vec![]);
    if !parent.is_empty() {
        node = dir(parent, 14, 15, vec![], vec![node]);
    }
    let bdmv = dir("BDMV", 12, 13, vec![], vec![node]);
    let root = dir("", 10, 11, vec![], vec![bdmv]);
    let mut disc = MemDisc::new();
    build_udf_skeleton(&mut disc, 10);
    lay_dir(&mut disc, &root);
    let udf = crate::udf::read_filesystem(&mut disc).expect("fs");
    (FaultyDisc::new(disc, &[], bad_sector, 0), udf)
}

// `/BDMV/<folder>` listing `names`, all one file of `size` bytes that starts with `head`.
pub(super) fn repeats(
    folder: &str,
    names: &[String],
    head: &[u8],
    size: u64,
) -> (FaultyDisc<MemDisc>, UdfFs) {
    let one = |name: &String| {
        let mut f = file_with(name, 40, DATA, head.to_vec(), true);
        f.size = size;
        f
    };
    disc_of(folder, names.iter().map(one).collect())
}

// Twelve names of one 64 MiB file: 768 MiB when each is read.
pub(super) fn twelve(ext: &str) -> Vec<String> {
    (0..12).map(|n| format!("{n:05}{ext}")).collect()
}

pub(super) fn data_sectors(disc: &FaultyDisc<MemDisc>) -> usize {
    disc.reads
        .iter()
        .filter(|&&l| l >= PART_START + DATA)
        .count()
}

#[test]
fn the_mpls_labels_read_a_bounded_amount() {
    let (mut disc, udf) = repeats("PLAYLIST", &twelve(".mpls"), b"", 64 << 20);
    assert!(mpls_universal::parse(&mut disc, &udf).is_none());
    assert!(
        data_sectors(&disc) <= MAX_SECTORS,
        "{}",
        data_sectors(&disc)
    );
}

#[test]
fn the_chapter_summary_reads_a_bounded_amount() {
    let (mut disc, udf) = repeats("PLAYLIST", &twelve(".mpls"), b"", 64 << 20);
    assert!(collect_chapter_summary(&mut disc, &udf).is_empty());
    assert!(
        data_sectors(&disc) <= MAX_SECTORS,
        "{}",
        data_sectors(&disc)
    );
}

#[test]
fn the_clip_audit_reads_a_bounded_amount() {
    let (mut disc, udf) = repeats("PLAYLIST", &twelve(".mpls"), b"", 64 << 20);
    assert!(clpi_audit::audit(&mut disc, &udf).rows.is_empty());
    assert!(
        data_sectors(&disc) <= MAX_SECTORS,
        "{}",
        data_sectors(&disc)
    );
}

#[test]
fn the_disc_titles_read_a_bounded_amount() {
    let letter = |n: u8| char::from(b'a' + n);
    let names: Vec<String> = (0..600u16)
        .map(|n| {
            let (hi, lo) = (letter((n / 26) as u8), letter((n % 26) as u8));
            format!("bdmt_a{hi}{lo}.xml")
        })
        .collect();
    // Not UTF-8, so no time goes into parsing it.
    let (mut disc, udf) = repeats("META/DL", &names, &[0xE9], 1 << 20);
    assert!(bdmt::parse(&mut disc, &udf).is_none());
    assert!(
        data_sectors(&disc) <= MAX_SECTORS,
        "{}",
        data_sectors(&disc)
    );
}

#[test]
fn a_file_of_absurd_size_does_not_end_the_pass() {
    let audio = [(0x1100, crate::consts::coding_type::AC3, "eng")];
    let good = clpi_orphan_tests::build_mpls_items(&[(b"00001", 7000, &audio)]);
    let files = vec![
        file("00000.mpls", 40, DATA, 1 << 40, true),
        file_with("00001.mpls", 41, 9000, good, true),
    ];
    let (mut disc, udf) = disc_of("PLAYLIST", files);
    let r = mpls_universal::parse(&mut disc, &udf).expect("labels");
    assert_eq!(r.labels.len(), 1);
}

// Twelve folders under `/BDMV/JAR` name one manifest that states 64 MiB and holds a sector less.
#[test]
fn a_menu_manifest_that_never_reads_costs_a_bounded_amount() {
    let dir = |name: &str, icb, files, subdirs| DirSpec {
        name: name.to_string(),
        icb_lba: icb,
        dir_data_lba: icb + 1,
        files,
        subdirs,
    };
    let copies = (0..12u32)
        .map(|n| {
            let manifest = file("playlists.xml", 40, DATA, 64 << 20, true);
            dir(&format!("{n:05}"), 100 + 2 * n, vec![manifest], vec![])
        })
        .collect();
    let bdmv = dir("BDMV", 12, vec![], vec![dir("JAR", 30, vec![], copies)]);
    let root = dir("", 10, vec![], vec![bdmv]);
    let mut disc = MemDisc::new();
    build_udf_skeleton(&mut disc, 10);
    lay_dir(&mut disc, &root);
    let mut icb = build_file_icb(64 << 20, DATA, true);
    icb[216..220].copy_from_slice(&((64u32 << 20) - 2048).to_le_bytes());
    disc.put_bytes(PART_START + 40, &icb);
    let udf = crate::udf::read_filesystem(&mut disc).expect("fs");
    let mut disc = FaultyDisc::new(disc, &[], bad_sector, 0);
    assert!(read_jar_file(&mut disc, &udf, "playlists.xml").is_none());
    assert!(
        data_sectors(&disc) <= MAX_SECTORS,
        "{}",
        data_sectors(&disc)
    );
}
