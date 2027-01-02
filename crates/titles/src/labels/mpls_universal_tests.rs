use super::super::bdj_feature::tests::{build_disc_with, shown};
use super::*;
use crate::labels::has_extension;
use crate::test_util::bluray::build_mpls_items;
use crate::testlog::capture;
use udf::Fault;
use udf::fixture::FaultyDisc;

fn audio(pid: u16, coding_type: u8, format: u8, rate: u8, language: &str) -> StreamEntry {
    StreamEntry {
        stream_type: 2,
        pid,
        coding_type,
        audio_format: format,
        audio_rate: rate,
        language: language.to_string(),
        ..StreamEntry::default()
    }
}

fn pg(pid: u16, language: &str) -> StreamEntry {
    StreamEntry {
        stream_type: 3,
        ..audio(pid, 0x90, 0, 0, language)
    }
}

// A playlist over one clip, so that each label has the identity it is bound by.
fn playlist(clip: &str, streams: Vec<StreamEntry>) -> PlaylistStreams {
    PlaylistStreams {
        clips: Some(crate::mpls::StreamClips::all_in(clip.into())),
        streams,
    }
}

fn labels_of(playlists: &[PlaylistStreams]) -> Vec<StreamLabel> {
    let (mut labels, mut seen) = (Vec::new(), HashSet::new());
    for playlist in playlists {
        add_stream_labels(playlist, &mut labels, &mut seen);
    }
    labels
}

fn ids(labels: &[StreamLabel]) -> Vec<(&str, u16)> {
    let ids = labels
        .iter()
        .map(|l| l.stream_id.as_ref().expect("a stream"));
    ids.map(|id| (id.clip_id.as_str(), id.pid)).collect()
}

#[test]
fn the_streams_of_a_playlist_become_labels() {
    let eng = || audio(0x1100, 0x83, 12, 1, "eng");
    let fra = || audio(0x1101, 0x81, 6, 1, "fra");
    let with = |stream_type: u8, secondary: bool, entry: StreamEntry| StreamEntry {
        stream_type,
        secondary,
        ..entry
    };
    for (what, streams, want) in [
        (
            "audio",
            vec![eng(), fra()],
            "A1 eng [TrueHD] 'English', A2 fra [AC-3 5.1] 'French'",
        ),
        (
            "subtitles",
            vec![pg(0x1200, "eng"), pg(0x1201, "spa"), pg(0x1202, "fra")],
            "S1 eng [PG] 'English', S2 spa [PG] 'Spanish', S3 fra [PG] 'French'",
        ),
        (
            "one language and codec twice",
            vec![eng(), audio(0x1101, 0x83, 12, 1, "eng")],
            "A1 eng [TrueHD] 'English', A2 eng [TrueHD] 'English'",
        ),
        (
            "a language without a name",
            vec![audio(0x1100, 0x83, 6, 1, "xyz")],
            "A1 xyz [TrueHD]",
        ),
        // The title has no such stream either, so it holds no slot.
        (
            "padding",
            vec![eng(), audio(0x1102, 0, 0, 0, ""), fra()],
            "A1 eng [TrueHD] 'English', A2 fra [AC-3 5.1] 'French'",
        ),
        (
            "a PiP subtitle",
            vec![
                pg(0x1200, "eng"),
                with(3, true, pg(0x1B00, "eng")),
                pg(0x1201, "fra"),
            ],
            "S1 eng [PG] 'English', S2 fra [PG] 'French'",
        ),
        // What a real table can have: the title takes it as a subtitle.
        (
            "a PG stream among the audio",
            vec![
                eng(),
                with(2, false, pg(0x1200, "spa")),
                fra(),
                pg(0x1201, "deu"),
            ],
            "A1 eng [TrueHD] 'English', S1 spa [PG] 'Spanish', A2 fra [AC-3 5.1] 'French', \
             S2 deu [PG] 'German'",
        ),
        (
            "secondary audio",
            vec![with(5, true, audio(0x1A00, 0x83, 3, 1, "eng"))],
            "A1 eng [TrueHD 2.0] 'English'",
        ),
        (
            "a menu and a Dolby Vision layer",
            vec![
                with(4, false, pg(0x1400, "eng")),
                with(7, false, audio(0x1011, 0x24, 0, 0, "")),
            ],
            "",
        ),
    ] {
        assert_eq!(
            shown(&labels_of(&[playlist("00001", streams)])),
            want,
            "{what}"
        );
    }

    let no_play_item = crate::mpls::Playlist {
        streams: vec![eng()],
        ..Default::default()
    };
    assert!(labels_of(&[no_play_item.into()]).is_empty());
}

// A stream is a PID in a clip, and its number the slot in its own playlist.
#[test]
fn a_stream_has_one_label_across_playlists() {
    let eng = || audio(0x1100, 0x83, 12, 1, "eng");
    let labels = labels_of(&[
        playlist("00001", vec![eng(), audio(0x1101, 0x81, 6, 1, "fra")]),
        playlist("00001", vec![eng(), audio(0x1102, 0x82, 6, 1, "deu")]),
        playlist("00002", vec![eng()]),
    ]);
    assert_eq!(
        shown(&labels),
        "A1 eng [TrueHD] 'English', A2 fra [AC-3 5.1] 'French', A2 deu [DTS 5.1] 'German', \
         A1 eng [TrueHD] 'English'"
    );
    assert_eq!(
        ids(&labels),
        [
            ("00001", 0x1100),
            ("00001", 0x1101),
            ("00001", 0x1102),
            ("00002", 0x1100),
        ]
    );
}

// The stream list is a union over the play items: a stream is named by the clip whose table
// lists it, so one PID in two short clips stays two streams.
#[test]
fn a_unioned_stream_is_named_by_the_clip_that_carries_it() {
    let playlist = |extra: &[u8; 5], lang| {
        let feature = [(0x1100, 0x83, "eng")];
        let short = [(0x1100, 0x81, "eng"), (0x1103, 0x81, lang)];
        let items = [(b"00010", 7000, &feature[..]), (extra, 60, &short[..])];
        crate::mpls::parse(&build_mpls_items(&items))
            .expect("mpls")
            .into()
    };
    let labels = labels_of(&[playlist(b"00020", "eng"), playlist(b"00030", "spa")]);
    let languages: Vec<&str> = labels.iter().map(|l| l.language.as_str()).collect();
    assert_eq!(languages, ["eng", "eng", "spa"]);
    assert_eq!(
        ids(&labels),
        [("00010", 0x1100), ("00020", 0x1103), ("00030", 0x1103)]
    );
}

#[test]
fn retained_labels_are_capped() {
    let playlists: Vec<PlaylistStreams> = (0..MAX_MPLS_LABELS + 50)
        .map(|i| playlist(&format!("{i:05}"), vec![audio(0x1100, 0x81, 6, 1, "eng")]))
        .collect();
    assert_eq!(labels_of(&playlists).len(), MAX_MPLS_LABELS);
}

// Each playlist is over a clip of its own, so no stream is one of another playlist.
#[test]
fn a_cut_of_the_labels_is_logged_once() {
    let most = MAX_MPLS_LABELS as u16;
    for (stream_counts, warnings) in [
        (&[most][..], 0),
        (&[most + 1], 1),
        (&[most, 1], 1),
        (&[most + 1, 1], 1),
    ] {
        let mut kept = Playlists::default();
        let mut names = Vec::new();
        for (id, &count) in (800..).zip(stream_counts) {
            let item = crate::mpls::PlayItem {
                clip_id: format!("{id:05}"),
                ..Default::default()
            };
            let streams = (1..=count).map(|pid| audio(pid, 0x81, 6, 1, "eng"));
            let playlist = crate::mpls::Playlist {
                play_items: vec![item],
                streams: streams.collect(),
                ..Default::default()
            };
            names.push(format!("{id:05}.mpls"));
            kept.keep(&names[names.len() - 1], playlist);
        }
        let files = names.iter().map(|name| (name.as_str(), vec![0]));
        let (mut disc, udf) = build_disc_with(files.collect(), vec![], vec![], vec![]);
        let (got, events) = capture(|| parse(&mut disc, &udf, &kept));
        assert_eq!(got.expect("labels").labels.len(), MAX_MPLS_LABELS);
        let warned = events.iter().filter(|e| e.level == tracing::Level::WARN);
        assert_eq!(warned.count(), warnings, "{stream_counts:?}");
    }
}

#[test]
fn more_streams_than_a_slot_number_holds_do_not_overflow() {
    for entry in [audio(0x1100, 0x81, 6, 1, "eng"), pg(0x1200, "eng")] {
        let streams = vec![entry; usize::from(u16::MAX) + 2];
        assert_eq!(labels_of(&[playlist("00001", streams)]).len(), 1);
    }
}

#[test]
fn every_coding_type_with_a_name() {
    for (coding_type, want) in [
        (0x02, "MPEG-2"),
        (0x1B, "H.264"),
        (0x24, "HEVC"),
        (0x80, "LPCM"),
        (0x81, "AC-3"),
        (0x82, "DTS"),
        (0x83, "TrueHD"),
        (0x84, "AC-3+"),
        (0x85, "DTS-HD HR"),
        (0x86, "DTS-HD MA"),
        (0x90, "PG"),
        (0x91, "IG"),
        (0xA1, "AC-3+ Secondary"),
        (0xA2, "DTS-HD Secondary"),
        (0x00, ""),
        (0xFF, ""),
    ] {
        assert_eq!(codec_name(coding_type), want, "{coding_type:#04x}");
    }
}

#[test]
fn an_audio_hint_has_the_channels_and_rate_that_are_stated() {
    for (coding_type, format, rate, want) in [
        (0x83, 1, 1, "TrueHD mono"),
        (0x83, 3, 1, "TrueHD 2.0"),
        (0x81, 6, 1, "AC-3 5.1"),
        (0x82, 6, 1, "DTS 5.1"),
        // It may be 7.1.
        (0x83, 6, 1, "TrueHD"),
        (0x86, 6, 1, "DTS-HD MA"),
        (0x83, 12, 1, "TrueHD"),
        (0x83, 0, 1, "TrueHD"),
        (0x83, 6, 4, "TrueHD 96kHz"),
        (0x83, 12, 4, "TrueHD 96kHz"),
        (0x83, 6, 14, "TrueHD 96kHz"),
        (0x83, 6, 5, "TrueHD 192kHz"),
        (0x83, 6, 12, "TrueHD 192kHz"),
        (0x83, 3, 4, "TrueHD 2.0 96kHz"),
        (0x00, 6, 1, ""),
    ] {
        let entry = audio(0x1100, coding_type, format, rate, "eng");
        let hint = build_codec_hint(StreamLabelType::Audio, &entry);
        assert_eq!(hint, want, "{coding_type:#04x} {format} {rate}");
    }
    let entry = audio(0x1200, 0x90, 1, 4, "eng");
    assert_eq!(build_codec_hint(StreamLabelType::Subtitle, &entry), "PG");
}

#[test]
fn a_language_code_has_an_english_name() {
    for (code, want) in [
        ("eng", "English"),
        ("fra", "French"),
        ("fre", "French"),
        ("spa", "Spanish"),
        ("deu", "German"),
        ("ger", "German"),
        ("jpn", "Japanese"),
        ("zho", "Chinese"),
        ("chi", "Chinese"),
        ("kor", "Korean"),
        ("por", "Portuguese"),
        ("rus", "Russian"),
        ("ara", "Arabic"),
        ("xyz", ""),
        ("zz", ""),
        ("", ""),
    ] {
        assert_eq!(language_display_name(code), want, "{code}");
    }
    for (raw, want) in [("  ENG  ", "eng"), (" XYZ ", "xyz"), ("   ", "")] {
        assert_eq!(normalize_language(raw), want);
    }
}

// A multi-byte character at the place where the extension would start is no panic.
#[test]
fn a_file_extension_is_matched_in_any_case() {
    for (name, want) in [
        ("0.mpls", true),
        ("00000.MPLS", true),
        ("Movie.MpLs", true),
        ("f\u{FFFD}.mpls", true),
        ("", false),
        ("a", false),
        (".mpl", false),
        ("file.clpi", false),
        ("na\u{FFFD}me", false),
        ("ab\u{FFFD}cd", false),
    ] {
        assert_eq!(has_extension(name, ".mpls"), want, "{name}");
    }
}

// A playlist over `clip` with one English AC-3 stream.
fn mpls(clip: &[u8; 5], pid: u16) -> Vec<u8> {
    build_mpls_items(&[(clip, 7000, &[(pid, 0x81, "eng")])])
}

#[test]
fn parse_skips_a_bad_playlist_and_a_repeated_stream() {
    let playlists = vec![
        ("00800.mpls", mpls(b"00001", 0x1100)),
        ("00801.mpls", b"not an mpls".to_vec()),
        ("00802.mpls", mpls(b"00001", 0x1100)),
    ];
    let (mut disc, udf) = build_disc_with(playlists, vec![], vec![], vec![]);
    let got = parse(&mut disc, &udf, &Playlists::default()).expect("labels");
    assert_eq!(ids(&got.labels), [("00001", 0x1100)]);
    assert_eq!(got.confidence, crate::labels::Confidence::Low);
    assert_eq!(got.evidence, crate::labels::EvidenceKind::Structural);
}

// What the title scan kept is not read again.
#[test]
fn parse_reuses_the_playlists_the_scan_kept() {
    let (first, second) = (mpls(b"00001", 0x1100), mpls(b"00002", 0x1101));
    let playlists = vec![
        ("00800.mpls", first.clone()),
        ("00802.mpls", second.clone()),
    ];
    let (mut disc, udf) = build_disc_with(playlists, vec![], vec![], vec![]);
    let mut labels = |kept: &[(&str, &[u8])]| {
        let mut playlists = Playlists::default();
        for (name, data) in kept {
            playlists.keep(name, crate::mpls::parse(data).expect("mpls"));
        }
        parse(&mut disc, &udf, &playlists).expect("labels").labels
    };
    let fresh = labels(&[]);
    assert_eq!(ids(&fresh), [("00001", 0x1100), ("00002", 0x1101)]);
    let same = labels(&[("00800.mpls", &first), ("00802.mpls", &second)]);
    assert_eq!(format!("{same:?}"), format!("{fresh:?}"));
    let other = labels(&[("00800.mpls", &mpls(b"00777", 0x1500))]);
    assert_eq!(ids(&other), [("00777", 0x1500), ("00002", 0x1101)]);
}

// One has a bad sector, the other is no playlist.
#[test]
fn a_playlist_the_scan_could_not_read_is_not_read_again() {
    let playlists = vec![
        ("00800.mpls", mpls(b"00001", 0x1100)),
        ("00801.mpls", mpls(b"00002", 0x1101)),
        ("00802.mpls", b"not an mpls".to_vec()),
    ];
    let (mut disc, udf) = build_disc_with(playlists, vec![], vec![], vec![]);
    let bad = udf
        .file_extents(&mut disc, "/BDMV/PLAYLIST/00801.mpls")
        .expect("extents")[0]
        .0;
    let mut disc = FaultyDisc::new(disc, &[bad], Fault::Sector, 0);
    let (_, kept) = crate::bluray::scan_bluray_titles(&mut disc, &udf).expect("scan");
    disc.reads.clear();
    let got = parse(&mut disc, &udf, &kept).expect("labels");
    assert_eq!(ids(&got.labels), [("00001", 0x1100)]);
    assert_eq!(disc.reads, [0u32; 0], "by the labels");
    let mut budget = crate::labels::ReadBudget::new();
    for id in [801, 802] {
        assert!(playlist_slots(&mut disc, &udf, &mut budget, &kept, id).is_none());
    }
    assert_eq!(disc.reads, [0u32; 0], "by playlist_slots");
}
