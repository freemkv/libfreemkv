//! A Blu-ray's scan, as far as the labels and the drive.

use super::*;
use crate::udf::fixture::*;
use titles::test_util::bluray::{
    StnItem, build_clpi, build_mpls_items, disc_with_jar, stored_zip_of, two_playlist_bd_fs,
};

const LABELS_LBA: u32 = PART_START + 31_000;

const NAV_INDEX_LBA: u32 = PART_START + 31_100;

// Two titles of two clips each and the authoring tool's label list (at LABELS_LBA) for the
// first one, plus an index.bdmv (at NAV_INDEX_LBA) that starts nothing.
fn labelled_two_clip_disc() -> MemDisc {
    let feature: StnItem = (
        b"00001",
        7000,
        &[(0x1100, 0x81, "eng"), (0x1101, 0x81, "eng")],
    );
    let logo: StnItem = (b"00002", 60, &[]);
    // This title's own streams come from its longer first clip, so the feature's tracks sit
    // one slot later than the label list says.
    let longer: StnItem = (b"00003", 7100, &[(0x1200, 0x81, "fra")]);
    let playlists = [
        file_with(
            "00800.mpls",
            120,
            30_000,
            build_mpls_items(&[feature, logo]),
            false,
        ),
        file_with(
            "00801.mpls",
            121,
            30_100,
            build_mpls_items(&[longer, feature]),
            false,
        ),
    ];
    let xml = br#"<playlists><playlist name="Feature" id="00800" aud="eng,eng" aud_com1_idx="1"/></playlists>"#;
    let clips = 1..=3u32;
    let streams = clips.clone().map(|n| {
        file(
            &format!("{n:05}.m2ts"),
            100 + n,
            5000 * n,
            1000 * 2048,
            true,
        )
    });
    let clipinf = clips.map(|n| {
        file_with(
            &format!("{n:05}.clpi"),
            110 + n,
            20_000 + n,
            build_clpi(4000),
            false,
        )
    });
    let jar = dir(
        "00000",
        32,
        vec![file_with("playlists.xml", 130, 31_000, xml.to_vec(), false)],
        vec![],
    );
    let bdmv = dir(
        "BDMV",
        20,
        vec![file_with(
            "index.bdmv",
            131,
            31_100,
            b"INDX0200".to_vec(),
            false,
        )],
        vec![
            dir("STREAM", 22, streams.collect(), vec![]),
            dir("CLIPINF", 24, clipinf.collect(), vec![]),
            dir("PLAYLIST", 26, playlists.into(), vec![]),
            dir("JAR", 30, vec![], vec![jar]),
        ],
    );
    volume(&dir("", 10, vec![], vec![bdmv]))
}

// A whole scan binds the authoring tool's labels by the clip that carries each stream, on
// titles of several clips too. Only the scan knows those clips, so the record it keeps has to
// last from the title pass to the label pass.
#[test]
fn a_scan_binds_labels_on_titles_of_several_clips() {
    let mut disc = labelled_two_clip_disc();
    let scanned = Disc::scan_image(&mut disc, 500_000, &ScanOptions::default()).expect("scan");
    let purposes = |id: u16| -> Vec<(u16, LabelPurpose)> {
        let title = scanned.titles.iter().find(|t| t.playlist_id == id);
        title
            .expect("both playlists are titles")
            .audio_streams()
            .map(|a| (a.pid, a.purpose))
            .collect()
    };
    let (main, commentary) = (LabelPurpose::Normal, LabelPurpose::Commentary);
    assert_eq!(purposes(800), [(0x1100, main), (0x1101, commentary)]);
    assert_eq!(
        purposes(801),
        [(0x1200, main), (0x1100, main), (0x1101, commentary)]
    );
}

// `src`'s scan as `Disc::scan_image` runs it once the filesystem is read.
fn scan_faulty(src: &mut FaultyDisc<MemDisc>, udf: udf::UdfFs) -> Result<Disc> {
    Disc::scan_fs(src, 500_000, &ScanOptions::default(), udf)
}

// 00801.mpls, 00001.clpi and the File Entry of 00001.m2ts in `two_playlist_bd_fs`, with the
// titles left without them.
const BD_TITLE_SOURCES: [(u32, usize); 3] = [
    (PART_START + 40_000, 1),
    (PART_START + 8_000, 2),
    (PART_START + 100, 0),
];

// A sector that hangs the drive is damage: like a bad sector, or a bad range of an image file,
// it costs only the titles that need it.
#[test]
fn a_hanging_sector_under_a_playlist_or_a_clip_costs_only_its_titles() {
    let scan = |lba: u32, fault: fn() -> Error, sectors: u32| {
        let mut disc = MemDisc::new();
        let udf = two_playlist_bd_fs(&mut disc);
        let mut src = FaultyDisc::new(disc, &[lba], fault, sectors);
        scan_faulty(&mut src, udf).map(|d| d.titles.len())
    };
    for (lba, left) in BD_TITLE_SOURCES {
        for fault in BUS_FAULTS.into_iter().chain([bad_sector as fn() -> Error]) {
            let r = scan(lba, fault, 0);
            assert!(matches!(r, Ok(n) if n == left), "{lba}: {r:?}");
        }
        let image = scan(lba, failed_read_call, 500_000);
        assert_eq!(image.ok(), Some(left), "{lba}: image");
    }
}

// A bus that dies there ends the scan with its error: dropping the titles would hand back a
// shorter list that looks complete.
#[test]
fn a_dead_bus_under_a_playlist_or_a_clip_ends_the_scan() {
    for (lba, _) in BD_TITLE_SOURCES {
        for fault in BUS_FAULTS {
            let mut disc = MemDisc::new();
            let udf = two_playlist_bd_fs(&mut disc);
            let mut src = FaultyDisc::new(disc, &[lba], fault, 0).after(AfterFault::Dead);
            let r = scan_faulty(&mut src, udf).map(|d| d.titles.len());
            assert!(
                matches!(&r, Err(e) if e.code() == fault().code()),
                "{lba}: {r:?}"
            );
        }
    }
}

// A sector that hangs the drive under the labels or the disc's own navigation costs a label or
// a hint, never a title, and is logged. A dead bus there, and a Stop, end the scan.
#[test]
fn a_hanging_sector_under_the_labels_or_the_navigation_keeps_the_titles() {
    let scan = |lba: u32, fault: fn() -> Error, after: AfterFault| {
        let mut disc = labelled_two_clip_disc();
        let udf = udf::read_filesystem(&mut disc).expect("fs");
        let mut src = FaultyDisc::new(disc, &[lba], fault, 0).after(after);
        scan_faulty(&mut src, udf).map(|d| d.titles.len())
    };
    for lba in [LABELS_LBA, NAV_INDEX_LBA] {
        for fault in BUS_FAULTS {
            let (r, events) = crate::testlog::capture(|| scan(lba, fault, AfterFault::SameSectors));
            assert!(matches!(r, Ok(2)), "{lba}: {r:?}");
            let code = fault().code().to_string();
            assert!(
                events.iter().any(|e| e.level == tracing::Level::WARN
                    && e.field("lba") == Some(lba.to_string().as_str())
                    && e.field("error_code") == Some(code.as_str())),
                "{lba}: {events:?}"
            );
            let r = scan(lba, fault, AfterFault::Dead);
            assert!(
                matches!(&r, Err(e) if e.code() == fault().code()),
                "{lba}: {r:?}"
            );
        }
        let r = scan(lba, || Error::Halted, AfterFault::SameSectors);
        assert!(matches!(r, Err(Error::Halted)), "{lba}: {r:?}");
    }
}

// A jar past 64 KiB, which is also tried in place.
fn large_jar() -> Vec<u8> {
    stored_zip_of(&[
        ("assets/bg.png".to_string(), vec![0x5A; 200 * 1024]),
        ("com/dbp/B.class".to_string(), Vec::new()),
    ])
}

// A damaged jar is tried once more, in place. After a Stop, or when the drive is gone, it is not:
// each read of a dead drive can be a timeout.
#[test]
fn a_damaged_jar_is_tried_in_place_unless_reading_is_over() {
    type Fail = fn() -> Error;
    let bad = PART_START + 4000 + 40;
    let cases: [(Fail, u32, bool); 6] = [
        (bad_sector, 0, true),
        (failed_read_call, 500_000, true), // an image file
        (failed_read_call, 0, false),
        (timed_out, 0, false),
        (unplugged, 0, false),
        (|| Error::Halted, 0, false),
    ];
    for (fault, sectors, again) in cases {
        let (disc, udf) = disc_with_jar(large_jar());
        let mut disc = FaultyDisc::new(disc, &[bad], fault, sectors);
        titles::labels::apply(&mut disc, &udf, &mut []);
        // In place the jar's directory is read first, which is behind the bad sector.
        let failed = disc.failed_at.expect("the jar is read");
        let in_place = disc.reads[failed..].iter().any(|&l| l > bad);
        assert_eq!(in_place, again, "{:?}, {sectors} sectors", fault());
    }
}

#[test]
fn a_prefetched_jar_is_not_read_again() {
    let jar = large_jar();
    let sectors = jar.len().div_ceil(2048) as u32;
    let (disc, udf) = disc_with_jar(jar);
    let mut disc = FaultyDisc::new(disc, &[], bad_sector, 0);
    let mut buffered = udf::BufferedSectorReader::new(&mut disc, 32);
    let start = PART_START + 4000;
    buffered
        .prefetch_ranges(&[(start, sectors)])
        .expect("prefetch");
    buffered.inner_mut().reads.clear();
    let (_, events) =
        crate::testlog::capture(|| titles::labels::apply(&mut buffered, &udf, &mut []));
    let found = events.iter().any(|e| e.field("parser") == Some("dbp"));
    assert!(found, "{events:?}");
    let again = |l: &&u32| (start..start + sectors).contains(*l);
    assert_eq!(buffered.inner_mut().reads.iter().filter(again).count(), 0);
}
