use super::bdj_feature::tests::{build_class, build_disc_with};
use super::*;
use crate::AudioStream;
use crate::test_util::{audio_stream, bluray::stored_zip_of};
use udf::fixture::*;

// A disc with this `/BDMV/JAR` and the playlist 00800: a menu-walk hint must name a real one.
fn disc_of(jar_files: Vec<FileSpec>, jar_dirs: Vec<DirSpec>) -> (MemDisc, UdfFs) {
    let playlist = file_with("00800.mpls", 42, 4100, vec![0u8; 16], true);
    let dirs = vec![
        dir("JAR", 30, jar_files, jar_dirs),
        dir("PLAYLIST", 40, vec![playlist], vec![]),
    ];
    mount(&dir("", 10, vec![], vec![dir("BDMV", 20, vec![], dirs)]))
}

// A jar that holds a manifest that names 00800 as the feature.
fn menu_jar() -> FileSpec {
    let xml = br#"<playlists>
            <playlist name="Feature" id="00800" aud="eng,fra,spa" duration="7000" />
            <playlist name="Preview" id="00050" aud="eng" duration="90" />
        </playlists>"#;
    let jar = stored_zip_of(&[
        ("com/studio/Menu.class", Vec::new()), // an entry, not a parseable class
        ("00000/playlists.xml", xml.to_vec()),
    ]);
    file_with("00000.jar", 32, 4000, jar, true)
}

fn jar_only_disc() -> (MemDisc, UdfFs) {
    disc_of(vec![menu_jar()], vec![])
}

// Playlist `id` of `secs` seconds, with an English and a French track, the second one `secondary`.
fn two_track_title(id: u16, secs: f64, secondary: bool) -> DiscTitle {
    let french = AudioStream {
        language: "fra".into(),
        secondary,
        ..audio_stream(0x1101, Codec::Ac3)
    };
    DiscTitle {
        playlist: format!("{id:05}.mpls"),
        playlist_id: id,
        duration_secs: secs,
        streams: vec![
            Stream::Audio(audio_stream(0x1100, Codec::Ac3)),
            Stream::Audio(french),
        ],
        ..DiscTitle::empty()
    }
}

/// A jar-only disc — no loose manifest, no vendor labels, no parser matches — still yields a
/// feature hint: the menu walk runs whether there are labels (or titles) or not.
#[test]
fn apply_returns_hint_for_a_jar_only_disc_with_no_labels() {
    let (mut disc, udf) = jar_only_disc();
    let hint = apply(&mut disc, &udf, &mut []).expect("a jar-only disc still yields a hint");
    assert_eq!(hint, FeaturePlaylistHint::for_playlist(800));
}

/// A hint of the winning parser is returned as it is: the menu walk, which would name 00800
/// (see above), does not replace it.
#[test]
fn resolve_feature_hint_returns_winner_hint_over_menu_walk() {
    let (mut disc, udf) = jar_only_disc();
    let winner = Some(FeaturePlaylistHint::for_playlist(42));
    let kept = Playlists::default();
    let got = resolve_feature_hint(&mut disc, &udf, winner.clone(), &[], &kept);
    assert_eq!(got, winner);
}

// A manifest that lists no language still states which playlist is the feature.
#[test]
fn a_manifest_without_languages_still_names_the_feature() {
    let hint_of = |name: &str, xml: &str| {
        let manifest = file_with(name, 34, 4000, xml.as_bytes().to_vec(), true);
        let folder = dir("00000", 32, vec![manifest], vec![]);
        let (mut disc, udf) = disc_of(vec![], vec![folder]);
        apply(&mut disc, &udf, &mut []).and_then(|h| h.playlist_id)
    };
    let paramount = r#"<playlist name="Feature" id="00800" duration="7000"/>"#;
    let fox = r#"<dcx><disc><playlist id="00800" name="feature" durs="7628"/></disc></dcx>"#;
    assert_eq!(hint_of("playlists.xml", paramount), Some(800));
    assert_eq!(hint_of("dcx.xml", fox), Some(800));
    // A playlist that is not on the disc is no hint.
    let absent = paramount.replace("00800", "00222");
    assert_eq!(hint_of("playlists.xml", &absent), None);
}

// A manifest with labels may name a playlist that is not on the disc: the labels stay, and
// another manifest or the menu walk names the feature.
#[test]
fn a_manifest_naming_an_absent_playlist_gives_its_labels_alone() {
    let absent = r#"<playlist name="Feature" id="00222" aud="eng,fra" aud_com1_idx="1"/>"#;
    let fox = r#"<dcx><disc><playlist id="00800" name="feature" durs="7628"/></disc></dcx>"#;
    let manifest = |name: &str, n: u32, xml: &str| {
        file_with(name, 36 + n, 4050 + n, xml.as_bytes().to_vec(), true)
    };
    for (what, jars, mut loose) in [
        ("the menu walk", vec![menu_jar()], vec![]),
        ("a losing parser", vec![], vec![manifest("dcx.xml", 1, fox)]),
    ] {
        loose.push(manifest("playlists.xml", 0, absent));
        let (mut disc, udf) = disc_of(jars, vec![dir("00000", 34, loose, vec![])]);
        let mut titles = [two_track_title(800, 7000.0, false)];
        let hint = apply(&mut disc, &udf, &mut titles);
        let purposes: Vec<_> = titles[0].audio_streams().map(|a| a.purpose).collect();
        let want = [LabelPurpose::Normal, LabelPurpose::Commentary];
        assert_eq!(purposes, want, "{what}");
        assert_eq!(hint.and_then(|h| h.playlist_id), Some(800), "{what}");
    }
}

// The menu names two playlists that do not parse: what the scan says of them decides.
#[test]
fn the_menu_walk_goes_by_the_scans_lengths_and_primary_audio() {
    let class = build_class(&["00800.mpls", "00801.mpls"]);
    let jar = stored_zip_of(&[("com/studio/MainXlet.class", class)]);
    let lists = ["00800.mpls", "00801.mpls"].map(|name| (name, vec![0u8; 16]));
    let (mut disc, udf) = build_disc_with(lists.to_vec(), vec![("00000.jar", jar)], vec![], vec![]);
    // The feature runs 1.5 times as long as the next and has two primary tracks.
    for (next, secondary, want) in [
        (4000.0, false, Some(800)),
        (5000.0, false, None),
        (4000.0, true, None),
    ] {
        let titles = [
            two_track_title(800, 7000.0, secondary),
            two_track_title(801, next, false),
        ];
        let hint = resolve_feature_hint(&mut disc, &udf, None, &titles, &Playlists::default());
        let id = hint.and_then(|h| h.playlist_id);
        assert_eq!(id, want, "{next} {secondary}");
    }
}
