use super::*;
use crate::test_util::bluray::build_mpls_items;
use udf::fixture::*;

// With no playlist kept from a scan.
fn extract(
    reader: &mut dyn SectorRead,
    udf: &UdfFs,
) -> (Vec<StreamLabel>, Option<FeaturePlaylistHint>) {
    super::extract(reader, udf, &Playlists::default())
}

#[test]
fn panic_message_escapes_control_characters() {
    let p = std::panic::catch_unwind(|| panic!("bad \x1b[31m disc")).unwrap_err();
    assert_eq!(panic_message(p.as_ref()), "bad \\u{1b}[31m disc");
}

// `/BDMV/JAR/<n>/<name>` for each file, plus a one-playlist `/BDMV/PLAYLIST` when asked.
fn jar_dir_disc(files: &[(&str, &[u8])], playlist: bool) -> (MemDisc, UdfFs) {
    let folders = (0u32..)
        .zip(files)
        .map(|(n, (name, body))| {
            let file = file_with(name, 100 + n, 2000 + n * 16, body.to_vec(), true);
            dir(&format!("{n:05}"), 40 + 2 * n, vec![file], vec![])
        })
        .collect();
    let mut subdirs = vec![dir("JAR", 30, vec![], folders)];
    if playlist {
        let mpls = build_mpls_items(&[(b"00001", 7000, &[(0x1100, 0x81, "eng")])]);
        let file = file_with("00800.mpls", 120, 3000, mpls, true);
        subdirs.push(dir("PLAYLIST", 50, vec![file], vec![]));
    }
    mount(&dir("", 10, vec![], vec![dir("BDMV", 20, vec![], subdirs)]))
}

const DCX: &[u8] = br#"<dcx><disc>
    <playlist id="00800" name="feature" durs="7000"><audio id="01" lang="eng"/></playlist>
</disc></dcx>"#;

// A framework winner keeps its own labels and hint, and the MPLS floor adds the stream it named
// no label for. The floor as the winner is not merged into itself.
#[test]
fn extract_merges_the_mpls_floor_into_a_framework_winner() {
    for (files, vendor, hint) in [(&[("dcx.xml", DCX)][..], 1, Some(800)), (&[], 0, None)] {
        let (mut disc, udf) = jar_dir_disc(files, true);
        let (labels, got) = extract(&mut disc, &udf);
        let (floor, own): (Vec<_>, Vec<_>) =
            labels.into_iter().partition(|l| l.stream_id.is_some());
        assert_eq!((own.len(), floor.len()), (vendor, 1));
        assert_eq!(got.and_then(|h| h.playlist_id), hint);
    }
}

// The menu art names languages only when no playlist names a stream: the floor wins the tie.
#[test]
fn menu_art_counts_only_without_the_playlist_floor() {
    let files: [(&str, &[u8]); 1] = [("Feature_UHD01_Ger_Composite1.png", b"x")];
    for (playlist, want) in [(false, ("deu", false)), (true, ("eng", true))] {
        let (mut disc, udf) = jar_dir_disc(&files, playlist);
        let (labels, _) = extract(&mut disc, &udf);
        let got: Vec<_> = labels
            .iter()
            .map(|l| (l.language.as_str(), l.stream_id.is_some()))
            .collect();
        assert_eq!(got, [want]);
    }
}

#[test]
fn a_losing_parsers_feature_hint_is_kept() {
    let project: &[u8] = b"FPL_Main\0eng_MLP_\0";
    let files = [("bluray_project.bin", project), ("dcx.xml", DCX)];
    let (mut disc, udf) = jar_dir_disc(&files, true);
    let (_, hint) = extract(&mut disc, &udf);
    assert_eq!(hint.and_then(|h| h.playlist_id), Some(800));
}

// The first copy of a manifest that reads non-empty wins; names match without case.
#[test]
fn read_jar_file_skips_empty_copies_and_matches_names_without_case() {
    let files: [(&str, &[u8]); 2] = [("playlists.xml", b""), ("PLAYLISTS.XML", b"<p/>")];
    let (mut disc, udf) = jar_dir_disc(&files, false);
    let got = read_jar_file(&mut disc, &udf, "playlists.xml");
    assert_eq!(got.as_deref(), Some(&b"<p/>"[..]));
}

#[test]
fn label_text_from_any_parser_is_printable_and_bounded() {
    for lang_id in [
        "eng_\x1b[2J".to_string(),
        format!("eng_{}", "x".repeat(5_000)),
    ] {
        let sp = format!(
            "<AudioStreamInfos><ID>a0</ID><LangInfoID>{lang_id}</LangInfoID></AudioStreamInfos>"
        );
        let (mut disc, udf) = jar_dir_disc(&[("streamproperties.xml", sp.as_bytes())], false);
        let (labels, _) = extract(&mut disc, &udf);
        assert!(!labels.is_empty());
        for l in &labels {
            assert!(!l.variant.chars().any(char::is_control), "{:?}", l.variant);
            assert!(l.variant.len() <= 256, "{} bytes", l.variant.len());
        }
    }
}

#[test]
fn labels_and_streams_agree_on_a_language_only_when_both_state_it() {
    // Compatible (no contradiction) and agreeing (the same one, stated).
    for (a, b, compatible, agree) in [
        // The /B and /T spellings of ISO 639-2.
        ("fre", "fra", true, true),
        ("ger", "deu", true, true),
        ("CHI", "zho", true, true),
        ("fre", "deu", false, false),
        // `und` states no language.
        ("eng", "und", true, false),
        ("UND", "fra", true, false),
        ("und", "und", true, false),
        // Two specific codes of one general language are two languages.
        ("cmn", "yue", false, false),
        ("YUE", "cmn", false, false),
        ("nob", "nno", false, false),
        ("NNO", "nob", false, false),
        // A specific code and its general one, in either order and spelling, are one.
        ("cmn", "chi", true, true),
        ("zho", "yue", true, true),
        ("NOR", "nob", true, true),
        ("nor", "nno", true, true),
        // A withdrawn code and the /B spelling of its language.
        ("mol", "rum", true, true),
    ] {
        assert_eq!(languages_compatible(a, b), compatible, "{a} vs {b}");
        assert_eq!(languages_agree(a, b), agree, "{a} vs {b}");
    }
}
