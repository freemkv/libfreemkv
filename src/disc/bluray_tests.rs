//! A Blu-ray's scan, as far as the labels and the drive.

use super::*;
use crate::labels::clpi_orphan_tests::{StnItem, build_mpls_items};
use crate::labels::{StreamId, StreamLabel, StreamLabelType};
use crate::udf::fixture::*;
use titles::test_util::bluray::{build_clpi, two_playlist_bd_fs};

// The titles of a disc with these playlists (file name, play items) over three clips, in this order,
// with `labels` bound to them.
fn titles_labelled(playlists: &[(&str, &[StnItem<'_>])], labels: &[StreamLabel]) -> Vec<DiscTitle> {
    let clips = [("00010", 5000), ("00020", 9000), ("00030", 13_000)];
    let streams = clips
        .iter()
        .zip(100..)
        .map(|((name, lba), icb)| file(&format!("{name}.m2ts"), icb, *lba, 100 * 2048, true));
    let clipinf = clips.iter().zip(110..).map(|((name, lba), icb)| {
        file_with(
            &format!("{name}.clpi"),
            icb,
            lba + 1000,
            build_clpi(400),
            false,
        )
    });
    let lists = playlists.iter().zip(120..).map(|((name, items), icb)| {
        file_with(name, icb, 20_000 + 10 * icb, build_mpls_items(items), false)
    });
    let bdmv = dir(
        "BDMV",
        20,
        vec![],
        vec![
            dir("STREAM", 22, streams.collect(), vec![]),
            dir("CLIPINF", 24, clipinf.collect(), vec![]),
            dir("PLAYLIST", 26, lists.collect(), vec![]),
        ],
    );
    let (mut disc, udf) = mount(&dir("", 10, vec![], vec![bdmv]));
    let mut scan = titles::scan(&mut disc, &udf).expect("scan");
    let names: Vec<_> = scan.titles.iter().map(|t| t.playlist.as_str()).collect();
    assert!(
        names.iter().eq(playlists.iter().map(|(name, _)| name)),
        "{names:?}"
    );
    crate::labels::apply_labels(labels, &mut scan.titles, &scan.playlists);
    scan.titles
}

fn audio_name(stream_id: Option<StreamId>, slot: u16, lang: &str, variant: &str) -> StreamLabel {
    StreamLabel {
        stream_id,
        stream_number: slot,
        stream_type: StreamLabelType::Audio,
        language: lang.into(),
        name: String::new(),
        purpose: LabelPurpose::Normal,
        qualifier: LabelQualifier::None,
        codec_hint: String::new(),
        variant: variant.into(),
    }
}

// `(PID, label)` of each audio track.
fn audio_labels(t: &DiscTitle) -> Vec<(u16, String)> {
    t.audio_streams()
        .map(|a| (a.pid, a.label.to_string()))
        .collect()
}

/// Two playlists share the long clip and each adds a short one of its own that reuses a PID
/// for another stream. The anchor's label for that PID stays with the anchor's short clip.
#[test]
fn an_anchor_label_does_not_reach_another_clips_stream_on_the_same_pid() {
    let vendor = [
        audio_name(None, 1, "eng", "Main"),
        audio_name(None, 2, "fra", "Dub"),
        audio_name(None, 3, "eng", "Commentary"),
    ];
    let feature: StnItem = (
        b"00010",
        7000,
        &[(0x1100, 0x83, "eng"), (0x1101, 0x81, "fra")],
    );
    let titles = titles_labelled(
        &[
            (
                "00800.mpls",
                &[feature, (b"00020", 60, &[(0x1103, 0x81, "eng")])],
            ),
            (
                "00801.mpls",
                &[feature, (b"00030", 60, &[(0x1103, 0x81, "spa")])],
            ),
        ],
        &vendor,
    );
    let anchor = audio_labels(&titles[0]);
    assert_eq!(
        anchor,
        [
            (0x1100, "(Main) Dolby TrueHD".to_string()),
            (0x1101, "(Dub) Dolby Digital 5.1".to_string()),
            (0x1103, "(Commentary) Dolby Digital 5.1".to_string()),
        ]
    );
    let other = audio_labels(&titles[1]);
    assert_eq!(
        other[..2],
        anchor[..2],
        "the shared clip's streams keep theirs"
    );
    assert_eq!(other[2], (0x1103, String::new()), "another clip's stream");
}

/// The longest PlayItem may list no usable stream: its title's streams come from the item
/// that does, and a label naming that clip binds to them.
#[test]
fn a_label_binds_by_the_clip_that_supplied_the_streams_not_the_longest_clip() {
    let id = |clip: &str| {
        Some(StreamId {
            clip_id: clip.into(),
            pid: 0x1100,
        })
    };
    let labels = [
        audio_name(id("00010"), 1, "eng", "Longest"),
        audio_name(id("00020"), 1, "eng", "Supplier"),
    ];
    let items: [StnItem; 2] = [
        (b"00010", 7000, &[]),
        (b"00020", 600, &[(0x1100, 0x81, "eng")]),
    ];
    let titles = titles_labelled(&[("00800.mpls", &items)], &labels);
    assert_eq!(
        audio_labels(&titles[0]),
        [(0x1100, "(Supplier) Dolby Digital 5.1".to_string())]
    );
}

/// A short intro in front of the feature does not name the feature's streams.
#[test]
fn a_label_binds_by_the_feature_clip_behind_a_short_intro() {
    let id = |clip: &str| {
        Some(StreamId {
            clip_id: clip.into(),
            pid: 0x1100,
        })
    };
    let labels = [
        audio_name(id("00010"), 1, "eng", "Intro"),
        audio_name(id("00020"), 1, "eng", "Feature"),
    ];
    let items: [StnItem; 2] = [
        (b"00010", 20, &[(0x1100, 0x81, "eng")]),
        (b"00020", 7000, &[(0x1100, 0x83, "eng")]),
    ];
    let titles = titles_labelled(&[("00800.mpls", &items)], &labels);
    assert_eq!(
        audio_labels(&titles[0]),
        [(0x1100, "(Feature) Dolby TrueHD".to_string())]
    );
}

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
