use super::*;
use crate::test_util::bluray::stored_zip_of;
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

// A disc whose one jar holds a manifest that names 00800 as the feature.
fn jar_only_disc() -> (MemDisc, UdfFs) {
    let xml = br#"<playlists>
            <playlist name="Feature" id="00800" aud="eng,fra,spa" duration="7000" />
            <playlist name="Preview" id="00050" aud="eng" duration="90" />
        </playlists>"#;
    let jar = stored_zip_of(&[
        ("com/studio/Menu.class", Vec::new()), // an entry, not a parseable class
        ("00000/playlists.xml", xml.to_vec()),
    ]);
    disc_of(vec![file_with("00000.jar", 32, 4000, jar, true)], vec![])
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
