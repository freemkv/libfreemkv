use super::super::NO_STN_SLOT;
use super::super::bdj_feature::tests::{LOOSE_ICB, cut_list, loose_disc, shown, utf16};
use super::*;
use crate::labels::Confidence::{self, High, Medium};
use udf::Fault;
use udf::fixture::FaultyDisc;

// One stream of `streamproperties.xml`.
fn info(kind: &str, id: &str, lang: &str, content: &str, qualifier: &str) -> String {
    format!(
        "<{kind}StreamInfos><ID>{id}</ID><LangInfoID>{lang}</LangInfoID>\
         <Content>{content}</Content><Qualifier>{qualifier}</Qualifier></{kind}StreamInfos>"
    )
}

// `playbackconfig.xml` with these rows of a list, a number and an id.
fn config(rows: &[(&str, &str, &str)]) -> String {
    let row = |(list, number, id): &(&str, &str, &str)| {
        format!("<{list}><StreamID>{number}</StreamID><StreamInfo_ID>{id}</StreamInfo_ID></{list}>")
    };
    rows.iter().map(row).collect()
}

#[test]
fn a_stream_states_its_language_purpose_and_qualifier() {
    for (kind, lang, content, qualifier, want) in [
        ("Audio", "ENG", "Normal", "", "A0 eng"),
        ("Audio", "por_BP", "Normal", "", "A0 por (BP)"),
        ("Audio", "eng", "commentary", "", "A0 eng Commentary"),
        ("Audio", "eng", "COMMENTARY", "", "A0 eng Commentary"),
        ("Audio", "eng", "Normal", "DS", "A0 eng DescriptiveService"),
        ("Subtitle", "eng", "Normal", "sdh", "S0 eng Sdh"),
        ("Subtitle", "eng", "Normal", "SDH", "S0 eng Sdh"),
        ("Subtitle", "", "", "WAT", "S0 "),
    ] {
        let xml = format!("<root>{}</root>", info(kind, "1", lang, content, qualifier));
        let infos = parse_stream_infos(&xml);
        assert_eq!(infos.len(), 1, "{xml}");
        assert_eq!(infos[0].id, "1");
        assert_eq!(shown(&[infos[0].label.clone()]), want, "{xml}");
    }
}

// It takes in the one behind it, and keeps its own fields.
#[test]
fn an_unterminated_element_can_only_shorten_the_list() {
    let open = |id, lang| format!("<AudioStreamInfos><ID>{id}</ID><LangInfoID>{lang}</LangInfoID>");
    let whole = |id, lang| open(id, lang) + "</AudioStreamInfos>";
    let infos =
        parse_stream_infos(&(whole("a0", "ENG") + &open("a1", "FRA") + &whole("a2", "DEU")));
    let got: Vec<(&str, &str)> = infos
        .iter()
        .map(|i| (i.id.as_str(), i.label.language.as_str()))
        .collect();
    assert_eq!(got, [("a0", "eng"), ("a1", "fra")]);
    assert!(parse_stream_infos(&open("a0", "ENG")).is_empty());
}

#[test]
fn stream_infos_are_capped_per_type() {
    let sp = info("Audio", "a", "ENG", "", "").repeat(5000);
    assert_eq!(parse_stream_infos(&sp).len(), 4096);
}

#[test]
fn the_number_map_has_the_numbers_of_both_lists() {
    let pc = config(&[
        ("AudioStreams", "0", "no stream"),
        ("AudioStreams", "2", "a"),
        ("SubtitlesStreams", "3", "s"),
    ]);
    let mut map = NumberMap::default();
    parse_playback_config(&format!("<root>{pc}</root>"), &mut map);
    let want = [("a", 2), ("s", 3)].map(|(id, n)| HashMap::from([(id.to_string(), n)]));
    assert_eq!(map, want);
}

// A stream with this id: a subtitle if it starts with `s`.
fn stream(id: &str) -> StreamInfo {
    let kind = if id.starts_with('s') {
        StreamLabelType::Subtitle
    } else {
        StreamLabelType::Audio
    };
    StreamInfo {
        id: id.to_string(),
        label: StreamLabel::slot(kind, NO_STN_SLOT, "eng"),
    }
}

#[test]
fn a_stream_has_its_mapped_number_or_the_next_free_one() {
    for (ids, mapped, want) in [
        (
            &["a0", "a1", "s0"][..],
            &[] as &[(&str, u16)],
            &[1, 2, 1][..],
        ),
        (&["a0", "s0", "a1", "s1"], &[], &[1, 1, 2, 2]),
        (&["a0", "a1"], &[("a0", 5), ("a1", 9)], &[5, 9]),
        (&["a0", "a1", "a2"], &[("a1", 1)], &[2, 1, 3]),
        // Two claims of one number: the second stream gets none.
        (
            &["a0", "a1", "a2"],
            &[("a0", 1), ("a1", 1)],
            &[1, NO_STN_SLOT, 2],
        ),
        // The claim of a subtitle is none on an audio number.
        (&["a0", "s0"], &[("s0", 1)], &[1, 1]),
    ] {
        let infos: Vec<StreamInfo> = ids.iter().map(|id| stream(id)).collect();
        let mut map = NumberMap::default();
        for &(id, number) in mapped {
            map[tag(&stream(id).label)].insert(id.to_string(), number);
        }
        assert_eq!(assign_stream_numbers(&infos, &map), want, "{ids:?}");
    }
}

#[test]
fn no_number_is_given_twice_when_they_run_out() {
    // The map claims 1 to 500 and the last number.
    let claimed: Vec<u16> = (1..=500).chain([u16::MAX]).collect();
    let mut map = NumberMap::default();
    map[0] = claimed.iter().map(|n| (format!("a{n}"), *n)).collect();
    let mut infos: Vec<StreamInfo> = claimed.iter().map(|n| stream(&format!("a{n}"))).collect();
    infos.extend((501..=u16::MAX).map(|n| stream(&format!("unmapped{n}"))));
    let numbers = assign_stream_numbers(&infos, &map);
    let want = claimed
        .into_iter()
        .chain(501..u16::MAX)
        .chain([NO_STN_SLOT]);
    assert!(numbers.into_iter().eq(want));
}

#[test]
fn every_number_of_a_type_can_be_given() {
    let infos: Vec<StreamInfo> = (1..=u16::MAX).map(|n| stream(&format!("a{n}"))).collect();
    let numbers = assign_stream_numbers(&infos, &NumberMap::default());
    assert!(numbers.into_iter().eq(1..=u16::MAX));
}

// What `parse` gives for these two files.
fn parsed(sp: &str, pc: Option<&str>) -> Option<(String, Confidence)> {
    parsed_bytes(sp.as_bytes(), pc.map(str::as_bytes))
}

fn parsed_bytes(sp: &[u8], pc: Option<&[u8]>) -> Option<(String, Confidence)> {
    let mut files = vec![("streamproperties.xml", sp)];
    files.extend(pc.map(|pc| ("playbackconfig.xml", pc)));
    let (mut disc, udf) = loose_disc(&files);
    let got = parse(&mut disc, &udf)?;
    Some((shown(&got.labels), got.confidence))
}

#[test]
fn parse_numbers_the_streams_by_the_map() {
    let eng_fra = info("Audio", "a0", "ENG", "", "") + &info("Audio", "a1", "FRA", "", "");
    // The ids of the two lists are counted apart.
    let same_ids = info("Audio", "1", "ENG", "", "")
        + &info("Audio", "2", "ENG", "COMMENTARY", "")
        + &info("Subtitle", "1", "ENG", "", "")
        + &info("Subtitle", "2", "FRA", "", "");
    for (sp, pc, want) in [
        (
            &eng_fra,
            config(&[("AudioStreams", "2", "a0"), ("AudioStreams", "1", "a1")]),
            "A2 eng, A1 fra",
        ),
        (
            &eng_fra,
            config(&[("AudioStreams", "2", "a0"), ("AudioStreams", "2", "a1")]),
            "A2 eng",
        ),
        // 0 names no stream: that one gets the next number.
        (
            &eng_fra,
            config(&[("AudioStreams", "1", "a0"), ("AudioStreams", "0", "a1")]),
            "A1 eng, A2 fra",
        ),
        (
            &same_ids,
            config(&[
                ("AudioStreams", "1", "1"),
                ("AudioStreams", "2", "2"),
                ("SubtitlesStreams", "2", "1"),
                ("SubtitlesStreams", "1", "2"),
            ]),
            "A1 eng, A2 eng Commentary, S2 eng, S1 fra",
        ),
    ] {
        assert_eq!(parsed(sp, Some(&pc)), Some((want.to_string(), High)));
    }
}

#[test]
fn either_file_may_be_utf16() {
    let sp = info("Audio", "a0", "ENG", "", "") + &info("Audio", "a1", "FRA", "", "");
    let pc = config(&[("AudioStreams", "2", "a0"), ("AudioStreams", "1", "a1")]);
    let want = Some(("A2 eng, A1 fra".to_string(), High));
    let got = parsed_bytes(&utf16(&sp), Some(pc.as_bytes()));
    assert_eq!(got, want, "streamproperties.xml");
    let got = parsed_bytes(sp.as_bytes(), Some(&utf16(&pc)));
    assert_eq!(got, want, "playbackconfig.xml");
}

#[test]
fn an_empty_element_holds_its_place_in_file_order() {
    let sp = info("Audio", "a0", "ENG_US", "", "")
        + "<AudioStreamInfos></AudioStreamInfos>"
        + &info("Audio", "a2", "FRA", "COMMENTARY", "")
        + &info("Subtitle", "s0", "", "", "WAT")
        + &info("Subtitle", "s1", "ENG", "", "SDH");
    let want = "A1 eng (US), A2 , A3 fra Commentary, S1 , S2 eng Sdh";
    assert_eq!(parsed(&sp, None), Some((want.to_string(), High)));
}

// Two English audio streams, a commentary one of them, and a French one.
fn two_english_one_french() -> String {
    info("Audio", "a0", "ENG", "", "")
        + &info("Audio", "a1", "ENG", "COMMENTARY", "")
        + &info("Audio", "a2", "FRA", "", "")
}

#[test]
fn a_lost_map_leaves_only_the_labels_a_language_can_prove() {
    let sp = two_english_one_french() + &info("Subtitle", "s0", "ENG", "", "");
    let subtitle = ("SubtitlesStreams", "1", "s0");
    let other_ids = [("AudioStreams", "1", "x0"), ("AudioStreams", "2", "x1")];
    for (pc, want, confidence) in [
        // Empty, zero-filled, without an entry, with entries of no stream here.
        ("", "A3 fra, S1 eng", Medium),
        ("\0\0\0\0\0\0\0\0", "A3 fra, S1 eng", Medium),
        (
            "<PlaybackConfig></PlaybackConfig>",
            "A3 fra, S1 eng",
            Medium,
        ),
        (&config(&other_ids), "A3 fra, S1 eng", Medium),
        // Lost for one type.
        (
            &config(&[("AudioStreams", "x", "a0"), subtitle]),
            "A3 fra, S1 eng",
            Medium,
        ),
        // The list is there, with a namespace prefix.
        (
            &("<x:AudioStreams></x:AudioStreams>".to_string() + &config(&[subtitle])),
            "A3 fra, S1 eng",
            Medium,
        ),
        // A type it does not list is not lost.
        (
            &config(&[subtitle]),
            "A1 eng, A2 eng Commentary, A3 fra, S1 eng",
            High,
        ),
    ] {
        let want = Some((want.to_string(), confidence));
        assert_eq!(parsed(&sp, Some(pc)), want, "{pc:?}");
    }
}

#[test]
fn guessed_numbers_keep_no_label_the_language_check_cannot_reject() {
    for (first, second) in [
        ("ENG", ""),
        ("ENG", "UND"),
        ("FRE", "FRA"),
        // A general code, and one of the languages it covers.
        ("ZHO", "CMN"),
    ] {
        let sp =
            info("Audio", "a0", first, "", "") + &info("Audio", "a1", second, "COMMENTARY", "");
        assert_eq!(parsed(&sp, Some("")), None, "{first} {second:?}");
    }
}

// The cut list may hide `playbackconfig.xml`.
#[test]
fn a_map_hidden_by_a_cut_folder_list_is_a_lost_map() {
    let sp = two_english_one_french();
    let (mut disc, _) = loose_disc(&[("streamproperties.xml", sp.as_bytes())]);
    let udf = cut_list(&mut disc, LOOSE_ICB);
    let got = parse(&mut disc, &udf).expect("labels");
    assert_eq!(shown(&got.labels), "A3 fra");
    assert_eq!(got.confidence, Medium);
}

#[test]
fn a_map_that_cannot_be_read_is_a_lost_map() {
    let sp = two_english_one_french();
    let pc = config(&[("AudioStreams", "1", "a0")]);
    let (mut disc, udf) = loose_disc(&[
        ("streamproperties.xml", sp.as_bytes()),
        ("playbackconfig.xml", pc.as_bytes()),
    ]);
    let at = udf
        .file_extents(&mut disc, "/BDMV/JAR/00000/playbackconfig.xml")
        .expect("extents")[0]
        .0;
    let mut disc = FaultyDisc::new(disc, &[at], Fault::Sector, 0);
    let got = parse(&mut disc, &udf).expect("labels");
    assert_eq!(shown(&got.labels), "A3 fra");
    assert_eq!(got.confidence, Medium);
}
