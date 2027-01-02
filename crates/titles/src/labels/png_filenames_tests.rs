use super::*;

#[test]
fn a_language_comes_only_from_a_marked_composite_name() {
    for (name, want) in [
        ("Feature_UHD01_Eng_Composite1.png", Some("eng")),
        ("Feature_UHD01_Ger_Composite2.png", Some("deu")),
        ("AltFeature_UHD01_FRE_Composite2.png", Some("fra")),
        ("KeyComposite4.png", None),
        ("LoadingComposite1.png", None),
        ("FourKWarningsComposite1_bt2020_HDR.png", None),
        ("Fast9_UPK75_Composite1.png", None),
        // A token that is no known language.
        ("Movie_UHD01_Zzz_Composite1.png", None),
        // The marker without the asset suffix.
        ("Feature_UHD01_Eng_Background.png", None),
        ("Feature_UHD01_Eng.png", None),
    ] {
        assert_eq!(filename_lang(name), want, "{name}");
    }
}

fn entry(name: &str, is_dir: bool, entries: Vec<DirEntry>) -> DirEntry {
    DirEntry {
        name: name.to_string(),
        is_dir,
        meta_lba: 0,
        size: 0,
        entries,
    }
}

// The files directly in the folders count, each language once, in the order of the names.
#[test]
fn every_menu_language_gets_one_numbered_label() {
    let file = |name: &str| entry(name, false, vec![]);
    let nested = entry("x", true, vec![file("A_UHD01_Ita_Composite1.png")]);
    let folders = [
        entry(
            "00001",
            true,
            vec![
                file("Feature_UHD01_Ger_Composite1.png"),
                file("LoadingComposite1.png"),
                nested,
            ],
        ),
        entry(
            "00002",
            true,
            vec![
                file("Feature_UHD01_Eng_Composite2.png"),
                file("Feature_UHD01_Eng_Composite1.png"),
            ],
        ),
        file("A_UHD01_Spa_Composite1.png"),
    ];
    let got: Vec<_> = labels_from_folders(&folders)
        .into_iter()
        .map(|l| (l.stream_type, l.stream_number, l.language))
        .collect();
    let audio = StreamLabelType::Audio;
    let want = [("eng", 1), ("deu", 2)].map(|(code, slot)| (audio, slot, code.to_string()));
    assert_eq!(got, want);

    let other = [entry("00000", true, vec![file("disc.properties")])];
    assert!(labels_from_folders(&other).is_empty());
}
