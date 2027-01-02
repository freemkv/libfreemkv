use super::apply_tests::audio_label;
use super::*;

#[test]
fn name_words_splits_camel_case_but_not_all_caps() {
    fn words(s: &str) -> Vec<&str> {
        name_words(s).collect()
    }
    assert_eq!(words("MAIN_FEATURE"), ["MAIN", "FEATURE"]);
    assert_eq!(words("FEATURE_A"), ["FEATURE", "A"]);
    assert_eq!(words("Feature_TRAILER"), ["Feature", "TRAILER"]);
    assert_eq!(words("MainFeature_A"), ["Main", "Feature", "A"]);
    assert_eq!(words("FeatureHD"), ["Feature", "HD"]);
}

// A name may be huge: its words come one at a time. A collected list knows its length.
#[test]
fn name_words_are_not_collected() {
    assert_eq!(name_words(&"a.".repeat(1000)).size_hint().1, None);
}

// The order breaks ties: hand-vetted parsers, then the frameworks found by their package, the
// playlist floor, and last the menu art, which only counts when the floor is empty.
#[test]
fn parsers_registry_order_locked() {
    let names: Vec<&str> = PARSERS.iter().map(|(n, _, _)| *n).collect();
    assert_eq!(
        names,
        [
            "paramount",
            "criterion",
            "pixelogic",
            "ctrm",
            "dbp",
            "deluxe",
            "fox",
            "mpls_universal",
            "png_filenames",
        ]
    );
}

#[test]
fn feature_playlist_hint_matches_on_id_or_filename() {
    let hint = |playlist_id, filename: Option<&str>| FeaturePlaylistHint {
        playlist_id,
        filename: filename.map(str::to_string),
    };
    let both = hint(Some(222), Some("00222.mpls"));
    assert!(both.matches(222, "99999.mpls"), "the number");
    assert!(both.matches(1, "00222.MPLS"), "the filename, in any case");
    assert!(!both.matches(1, "00001.mpls"), "neither");
    let number = hint(Some(5), None);
    assert!(number.matches(5, "anything.mpls"));
    assert!(!number.matches(6, "00005.mpls"));

    assert!(!both.is_empty() && !number.is_empty());
    assert!(!hint(None, Some("00222.mpls")).is_empty());
    assert!(FeaturePlaylistHint::default().is_empty());
}

// The most confident result with labels wins, the first of several.
#[test]
fn the_best_result_is_the_first_most_confident_one_with_labels() {
    use Confidence::{High, Low, Medium};
    for (results, want) in [
        (&[(Medium, 1), (Medium, 1)][..], Some(0)),
        (&[(Low, 1), (High, 1), (Medium, 1)], Some(1)),
        (&[(High, 0), (Low, 1)], Some(1)),
        (&[], None),
    ] {
        let results: Vec<(&'static str, ParseResult)> = results
            .iter()
            .map(|&(confidence, labels)| {
                let labels = vec![audio_label(1, "eng", "", ""); labels];
                ("", ParseResult::authored(labels, confidence))
            })
            .collect();
        assert_eq!(best_index(&results, |r| !r.labels.is_empty()), want);
    }
}
