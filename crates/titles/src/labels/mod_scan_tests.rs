// Labels bound to the titles of a scan, which knows the clip of each stream.

use super::apply_tests::{audio_label, named, sub_label};
use super::*;
use crate::test_util::bluray::{StnItem, build_clpi, build_mpls_items, mpls, play_item, stn_entry};
use udf::fixture::*;

// The titles of a disc with these playlists (file name, content) over three clips, in this order,
// with `labels` bound to them.
fn titles_labelled(playlists: &[(&str, Vec<u8>)], labels: &[StreamLabel]) -> Vec<DiscTitle> {
    let clips = [("00010", 5000), ("00020", 9000), ("00030", 13_000)];
    let streams = clips
        .iter()
        .zip(100..)
        .map(|((name, lba), icb)| file(&format!("{name}.m2ts"), icb, *lba, 100 * 2048, true));
    let clipinf = clips.iter().zip(110..).map(|((name, lba), icb)| {
        let clpi = build_clpi(400);
        file_with(&format!("{name}.clpi"), icb, lba + 1000, clpi, false)
    });
    let lists = playlists
        .iter()
        .zip(120..)
        .map(|((name, list), icb)| file_with(name, icb, 20_000 + 10 * icb, list.clone(), false));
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
    let mut scan = crate::scan(&mut disc, &udf).expect("scan");
    let names: Vec<_> = scan.titles.iter().map(|t| t.playlist.as_str()).collect();
    assert!(
        names.iter().eq(playlists.iter().map(|(name, _)| name)),
        "{names:?}"
    );
    apply_labels(labels, &mut scan.titles, &scan.playlists);
    scan.titles
}

// The `(PID, label)` of each audio track of those titles, of playlists given by their play items.
fn scan_labelled(
    playlists: &[(&str, &[StnItem<'_>])],
    labels: &[StreamLabel],
) -> Vec<Vec<(u16, String)>> {
    let lists = playlists
        .iter()
        .map(|(name, items)| (*name, build_mpls_items(items)));
    let titles = titles_labelled(&lists.collect::<Vec<_>>(), labels);
    let tracks = |t: &DiscTitle| {
        t.audio_streams()
            .map(|a| (a.pid, a.label.to_string()))
            .collect::<Vec<_>>()
    };
    titles.iter().map(tracks).collect()
}

/// Two playlists share the long clip and each adds a short one of its own that reuses a PID
/// for another stream. The anchor's label for that PID stays with the anchor's short clip.
#[test]
fn an_anchor_label_does_not_reach_another_clips_stream_on_the_same_pid() {
    let vendor = [
        audio_label(1, "eng", "", "Main"),
        audio_label(2, "fra", "", "Dub"),
        audio_label(3, "eng", "", "Commentary"),
    ];
    let feature: StnItem = (
        b"00010",
        7000,
        &[(0x1100, 0x83, "eng"), (0x1101, 0x81, "fra")],
    );
    let own: StnItem = (b"00020", 60, &[(0x1103, 0x81, "eng")]);
    let other: StnItem = (b"00030", 60, &[(0x1103, 0x81, "spa")]);
    let titles = scan_labelled(
        &[
            ("00800.mpls", &[feature, own]),
            ("00801.mpls", &[feature, other]),
        ],
        &vendor,
    );
    let mut want = [
        (0x1100, "(Main) Dolby TrueHD".to_string()),
        (0x1101, "(Dub) Dolby Digital 5.1".to_string()),
        (0x1103, "(Commentary) Dolby Digital 5.1".to_string()),
    ];
    assert_eq!(titles[0], want);
    want[2].1.clear();
    assert_eq!(titles[1], want, "the shared clip's streams keep theirs");
}

/// A label that names a clip binds to the streams that clip supplied: not the longest clip when
/// that one lists no usable stream, and not a short intro in front of the feature.
#[test]
fn a_label_binds_by_the_clip_that_supplied_the_streams() {
    let labels =
        ["00010", "00020"].map(|clip| named(audio_label(1, "eng", "", clip), clip, 0x1100));
    let ac3 = [(0x1100, 0x81, "eng")];
    let truehd = [(0x1100, 0x83, "eng")];
    let silent: [StnItem; 2] = [(b"00010", 7000, &[]), (b"00020", 600, &ac3)];
    let intro: [StnItem; 2] = [(b"00010", 20, &ac3), (b"00020", 7000, &truehd)];
    for (items, want) in [
        (silent, "(00020) Dolby Digital 5.1"),
        (intro, "(00020) Dolby TrueHD"),
    ] {
        let titles = scan_labelled(&[("00800.mpls", &items)], &labels);
        assert_eq!(titles[0], [(0x1100, want.to_string())]);
    }
}

/// A menu counts every entry of the playlist's list: the labels behind one that is no track of
/// its own still fit.
#[test]
fn a_label_finds_its_track_behind_an_entry_that_is_none() {
    let vendor = [
        audio_label(1, "eng", "", "Main"),
        audio_label(2, "eng", "", "Again"),
        audio_label(3, "fra", "", "Dub"),
        audio_label(4, "eng", "", "Commentary"),
    ];
    let want = [
        (0x1100, "(Main) Dolby TrueHD".to_string()),
        (0x1101, "(Dub) Dolby Digital 5.1".to_string()),
        (0x1102, "(Commentary) Dolby Digital 5.1".to_string()),
    ];
    for (what, pid, coding_type) in [
        ("a repeat", 0x1100, 0x83),
        ("no PID", 0, 0x83),
        ("an impossible PID", 0x1FFF, 0x83),
        ("padding", 0x1105, 0),
        ("a menu", 0x1400, 0x91),
        ("a subtitle", 0x1200, 0x90),
    ] {
        let streams = [
            (0x1100, 0x83, "eng"),
            (pid, coding_type, "eng"),
            (0x1101, 0x81, "fra"),
            (0x1102, 0x81, "eng"),
        ];
        let items: [StnItem; 1] = [(b"00010", 7000, &streams)];
        let titles = scan_labelled(&[("00800.mpls", &items)], &vendor);
        assert_eq!(titles[0], want, "{what}");
    }
}

/// A subtitle that a playlist lists among the audio is a subtitle track, but no number of the
/// menu's subtitles is its own: it gets no label, and the ones behind it keep theirs.
#[test]
fn a_subtitle_among_the_audio_takes_no_label_of_another() {
    use LabelQualifier::{Forced, None as Plain, Sdh};
    let vendor = [
        audio_label(1, "eng", "", "Main"),
        audio_label(2, "jpn", "", "Other"),
        audio_label(3, "fra", "", "Dub"),
        sub_label(1, "eng", Sdh),
        sub_label(2, "fra", Forced),
    ];
    let entries = [
        stn_entry(0x1100, b"\x83\x61eng"),
        stn_entry(0x1210, b"\x90jpn"),
        stn_entry(0x1101, b"\x81\x61fra"),
        stn_entry(0x1200, b"\x90eng"),
        stn_entry(0x1201, b"\x90fra"),
    ];
    let counts = [0, 3, 2, 0, 0, 0, 0, 0];
    let item = play_item(b"00010", 0..7000 * 45_000, counts, &entries);
    let titles = titles_labelled(&[("00800.mpls", mpls(&[item], &[]))], &vendor);
    let tracks: Vec<_> = (titles[0].streams.iter())
        .map(|s| match s {
            Stream::Audio(a) => (a.pid, &*a.label, Plain),
            Stream::Subtitle(s) => (s.pid, "", s.qualifier),
            Stream::Video(v) => (v.pid, "", Plain),
        })
        .collect();
    let want = [
        (0x1100, "(Main) Dolby TrueHD", Plain),
        (0x1210, "", Plain),
        (0x1101, "(Dub) Dolby Digital 5.1", Plain),
        (0x1200, "", Sdh),
        (0x1201, "", Forced),
    ];
    assert_eq!(tracks, want);
}
