use super::super::bdj_feature::tests::{build_disc_with, shown, utf16};
use super::super::{FeaturePlaylistHint, stated_duration_secs};
use super::*;

#[test]
fn a_cell_of_a_list_is_the_slot_of_its_stream() {
    for (attributes, want) in [
        (r#"aud="eng,,fra""#, "A1 eng, A3 fra"),
        (r#"aud="eng,,fra,,spa""#, "A1 eng, A3 fra, A5 spa"),
        (r#"sub="eng,fra""#, "S1 eng, S2 fra"),
        (
            r#"aud="eng,,fra,spa" aud_com1_idx="2""#,
            "A1 eng, A3 fra Commentary, A4 spa",
        ),
        (
            r#"aud="eng,,fra" aud_com1_idx=" 2 ""#,
            "A1 eng, A3 fra Commentary",
        ),
        (
            r#"sub="eng,eng,zho,ces,dan" sub_com1_idx="1,3""#,
            "S1 eng, S2 eng Commentary, S3 zho, S4 ces Commentary, S5 dan",
        ),
        (
            r#"sub="eng,fra,spa,deu" sub_com1_idx="2,3""#,
            "S1 eng, S2 fra, S3 spa Commentary, S4 deu Commentary",
        ),
        (
            r#"sub="eng,,fra" forced_sub="0,0,3""#,
            "S1 eng, S3 fra Forced",
        ),
        (
            r#"sub="eng,,fra,,spa" forced_sub="0,0,0,0,3""#,
            "S1 eng, S3 fra, S5 spa Forced",
        ),
        (
            r#"sub="eng,cat,jpn,cat,jpn" forced_sub="0,0,0,2,3""#,
            "S1 eng, S2 cat, S3 jpn, S4 cat Forced, S5 jpn Forced",
        ),
        (
            r#"sub="eng,fra,spa" forced_sub="0, 3 , 1 ""#,
            "S1 eng, S2 fra Forced, S3 spa",
        ),
        // 1: a full track that holds forced segments too.
        (
            r#"sub="eng,ces,deu" forced_sub="0,1,1""#,
            "S1 eng, S2 ces, S3 deu",
        ),
        // No known value, and a cell that is not there.
        (
            r#"sub="eng,fra,spa,ita,deu" forced_sub="4,x,,-1""#,
            "S1 eng, S2 fra, S3 spa, S4 ita, S5 deu",
        ),
    ] {
        let labels = labels_from_feature(&format!("<playlist {attributes} />"));
        assert_eq!(shown(&labels), want, "{attributes}");
    }
}

#[test]
fn an_index_that_names_no_cell_changes_nothing() {
    let past: Vec<String> = (65_535..115_535).map(|i| i.to_string()).collect();
    for hostile in [past.join(","), "9999999,".repeat(75_535)] {
        let feature = format!(r#"<playlist sub="a,b,c,d" sub_com1_idx="0,2,{hostile}" />"#);
        let labels = labels_from_feature(&feature);
        assert_eq!(
            shown(&labels),
            "S1 a Commentary, S2 b, S3 c Commentary, S4 d"
        );
    }
}

#[test]
fn stream_numbers_stop_at_u16_max() {
    let cells = vec!["eng"; usize::from(u16::MAX) + 2].join(",");
    let labels = labels_from_feature(&format!(r#"<playlist aud="{cells}" sub="{cells}" />"#));
    let (audio, subtitles) = labels.split_at(usize::from(u16::MAX));
    for (kind, labels) in [
        (StreamLabelType::Audio, audio),
        (StreamLabelType::Subtitle, subtitles),
    ] {
        assert!(labels.iter().all(|l| l.stream_type == kind));
        assert!(labels.iter().map(|l| l.stream_number).eq(1..=u16::MAX));
    }
}

#[test]
fn a_stream_list_cannot_run_into_the_next_playlist() {
    let doc = r#"
        <playlist name="Feature" aud="eng,fra" sub="eng,spa" forced_sub="0,1"/>
        <playlist name="Bonus" aud="deu,ita,jpn" sub="deu,ita,jpn"/>"#;
    let labels = labels_from_feature(find_feature_playlist(doc).expect("feature"));
    assert_eq!(shown(&labels), "A1 eng, A2 fra, S1 eng, S2 spa");

    let unterminated = r#"
        <playlist name="Feature" aud="eng,fra">
        <playlist name="Bonus" aud="deu,ita,jpn"/>"#;
    assert!(find_feature_playlist(unterminated).is_none());
}

// The playlist named by a document of playlists with these attributes.
fn assert_feature(playlists: &[&str], want: Option<u16>) {
    let doc: String = playlists
        .iter()
        .map(|p| format!("<playlist {p} />"))
        .collect();
    let want = want.map(FeaturePlaylistHint::for_playlist);
    assert_eq!(feature_hint(&doc), want, "{doc}");
}

#[test]
fn an_exact_name_is_the_feature() {
    for (playlists, want) in [
        (
            &[
                r#"name="Feature" id="00001" duration="600" aud="eng""#,
                r#"name="Feature" id="00002" duration="7000" aud="eng""#,
            ][..],
            Some(2),
        ),
        (
            &[
                r#"name="Feature" id="00800" aud="eng""#,
                r#"name="Feature" id="00801" aud="eng,fra""#,
            ],
            Some(801),
        ),
        // It need not list any audio.
        (
            &[
                r#"name="feature" id="00800""#,
                r#"name="Bonus" id="00900" aud="eng,fra""#,
            ],
            Some(800),
        ),
        // Less than a minute long it is a decoy.
        (&[r#"name="Feature" id="00800" duration="60""#], Some(800)),
        (&[r#"name="Feature" id="00800" duration="59""#], None),
        (
            &[
                r#"name="Feature" id="00243" aud="eng,fra,spa" duration="2""#,
                r#"name="MainMovie" id="00800" aud="eng,fra,spa" duration="7000""#,
            ],
            Some(800),
        ),
        // An id that names no playlist.
        (&[r#"name="Feature" id="70000" aud="eng""#], None),
        (&[r#"name="Feature" id="menu" aud="eng""#], None),
        (&[r#"name="Feature" aud="eng""#], None),
        (&[], None),
    ] {
        assert_feature(playlists, want);
    }
    assert_eq!(feature_hint("<root />"), None);
    for key in ["duration", "durs", "dur", "runtime", "length", "len"] {
        let decoy = format!(r#"name="Feature" id="00001" {key}="10""#);
        let feature = format!(r#"name="Feature" id="00800" {key}="7000""#);
        assert_feature(&[&decoy, &feature], Some(800));
    }
}

#[test]
fn a_name_with_the_word_feature_comes_next() {
    for (playlists, want) in [
        // A decoy of two seconds with the same audio comes first, and a full tie follows.
        (
            &[
                r#"name="_Start_Angle" id="00243" aud="eng,fra,spa" duration="2""#,
                r#"name="_Feature" id="00800" aud="eng,fra,spa" duration="7000""#,
                r#"name="Feature_A" id="00801" aud="eng,fra,spa" duration="7000""#,
            ][..],
            800,
        ),
        (
            &[
                r#"name="_Feature" id="00800" aud="eng,fra" duration="6000""#,
                r#"name="Feature_B" id="00802" aud="eng,fra" duration="8000""#,
            ],
            802,
        ),
        // 45.5 seconds, not 45,500.
        (
            &[
                r#"name="_Feature_A" id="00050" aud="eng,fra" duration="45.500""#,
                r#"name="_Feature_B" id="00800" aud="eng,fra" duration="7384""#,
            ],
            800,
        ),
        (
            &[
                r#"name="Feature_B" id="00050" aud="eng,fra,spa" duration="30""#,
                r#"name="MainMovie" id="00800" aud="eng,fra,spa" duration="7000""#,
            ],
            800,
        ),
        // It must list some audio.
        (
            &[
                r#"name="_Feature" id="00001" duration="9000""#,
                r#"name="MainMovie" id="00800" aud="eng,fra" duration="7000""#,
            ],
            800,
        ),
    ] {
        assert_feature(playlists, Some(want));
    }
    for name in ["Featurette", "Bonus_Features", "FeatureCommentary"] {
        let extra = format!(r#"name="{name}" id="00100" aud="eng" duration="900""#);
        let movie = r#"name="MainMovie" id="00800" aud="eng,fra,spa,deu" duration="7000""#;
        assert_feature(&[movie, &extra], Some(800));
    }
}

#[test]
fn the_most_audio_comes_last() {
    for (playlists, want) in [
        (
            &[
                r#"name="Preview" id="00001" aud="eng""#,
                r#"name="MainMovie" id="00002" aud="eng,fra,spa,deu""#,
                r#"name="Short" id="00003" aud="eng,fra""#,
            ][..],
            2,
        ),
        (
            &[
                r#"name="Menu" id="00001" duration="600" aud="eng,fra""#,
                r#"name="Other" id="00002" duration="7000" aud="eng,fra""#,
            ],
            2,
        ),
        (
            &[
                r#"name="A" id="00001" aud="eng,fra""#,
                r#"name="B" id="00002" aud="deu,spa""#,
            ],
            1,
        ),
        // Empty cells are no audio.
        (
            &[
                r#"name="Junk" id="00001" aud=",,,,,""#,
                r#"name="Movie" id="00002" aud="eng,fra""#,
            ],
            2,
        ),
    ] {
        assert_feature(playlists, Some(want));
    }
}

// A word of a camel-case name counts too; with an extras word it is no feature.
#[test]
fn a_name_is_judged_by_its_words() {
    for name in [
        "MainFeature",
        "FeatureFilm",
        "TheatricalFeature",
        "ExtendedFeature",
        "_Feature",
        "Feature_A",
    ] {
        assert!(names_feature(name), "{name}");
    }
    for name in [
        "Feature_Trailer",
        "FeatureCommentary",
        "BonusFeature",
        "Featurette",
        "Feature_Promo",
        "FeaturePreview",
        "Feature_Making",
        "FeatureDeletedScenes",
        "BehindTheFeature",
        "FeatureInterview",
        "FeatureRecap",
        "SneakFeature",
    ] {
        assert!(!names_feature(name), "{name}");
    }
    // A word at the very end of a huge name still counts.
    let mut name = "a.".repeat(1 << 20);
    assert!(!names_feature(&name));
    name.push_str("feature");
    assert!(names_feature(&name));
}

#[test]
fn a_duration_is_a_number_of_seconds() {
    for (value, want) in [
        ("7000", Some(7000)),
        ("7628", Some(7628)),
        ("45.500", Some(45)),
        ("45.5 s", Some(45)),
        ("0", None),
        ("-1", None),
        ("1:57:48", None),
        ("1.5h", None),
        ("1.30.00", None),
        ("1.30:00", None),
    ] {
        let element = format!(r#"<p d="{value}"/>"#);
        assert_eq!(stated_duration_secs(&element, &["d"]), want, "{value}");
    }
    assert_eq!(stated_duration_secs(r#"<p name="x"/>"#, &["d"]), None);
}

#[test]
fn parse_surfaces_the_feature_playlist() {
    let xml = r#"<playlist name="Feature" id="00800" aud="eng" duration="7000" />"#;
    for (encoding, xml) in [("UTF-8", xml.as_bytes().to_vec()), ("UTF-16", utf16(xml))] {
        let (playlists, loose) = (vec![("00800.mpls", vec![0])], vec![("playlists.xml", xml)]);
        let (mut disc, udf) = build_disc_with(playlists, vec![], vec![], loose);
        let got = parse(&mut disc, &udf).expect(encoding);
        assert_eq!(shown(&got.labels), "A1 eng");
        assert_eq!(got.confidence, crate::labels::Confidence::High);
        let hint = got.feature_playlist.expect("hint");
        assert_eq!(hint.playlist_id, Some(800));
        assert_eq!(hint.filename.as_deref(), Some("00800.mpls"));
    }
}
