use super::super::bdj_feature::tests::{loose_disc, shown};
use super::*;
use crate::labels::Confidence::{self, High, Medium};
use crate::testlog::capture;
use udf::Fault;
use udf::fixture::{FaultyDisc, PART_START};

#[test]
fn a_row_of_the_stream_list_states_its_stream() {
    for (row, want) in [
        ("id1,audio_production,1,eng", "A1 eng"),
        ("id2,audio_commentary,3,eng", "A3 eng Commentary"),
        ("id3,audio_ime,2,jpn", "A2 jpn Ime"),
        ("id4,subtitle_production,1,eng", "S1 eng"),
        ("id5,subtitle_commentary,4,eng", "S4 eng Commentary"),
        ("id6,subtitle_narrative,1,eng", "S1 eng Forced"),
        ("id7,subtitle_dual,1,eng", "S1 eng"),
        ("id8,subtitle_bonus,2,eng", "S2 eng"),
        ("id9,subtitle_ime,3,jpn", "S3 jpn Ime"),
        ("id0,subtitle_ime_narrative,2,kor", "S2 kor Ime Forced"),
        ("id,audio_production,2,eng,eda", "A2 eng Descriptive"),
        ("id,audio_production,1,eng,MLP", "A1 eng [TrueHD]"),
        ("id,audio_production,0,eng", ""),
        ("id,audio_production,N/A,eng", ""),
        ("id,audio_production,1", ""),
        ("id,audio_bonus_extended,1,eng", ""),
        ("# this is a comment", ""),
        ("#id,audio_production,1,eng", ""),
    ] {
        let labels = parse_language_streams_text(row);
        assert_eq!(shown(&labels), want, "{row}");
    }
    for region in ["csp", "cs", "lsp", "ls", "cf", "pf", "bp", "pp"] {
        let row = format!("id,audio_production,1,por,{region}");
        let want = format!("A1 por ({region})");
        // Fields past the last known one change nothing.
        for row in [row.clone(), row + &",".repeat(10_000)] {
            assert_eq!(shown(&parse_language_streams_text(&row)), want);
        }
    }
}

#[test]
fn a_row_without_a_label_does_not_shift_the_numbers() {
    let labels = parse_language_streams_text(
        "id,audio_production,4,eng\n\
         id,audio_bonus_extended,5,eng\n\
         id,audio_production,0,fra\n\
         #id,audio_production,6,fra\n\
         id,audio_production,7,fra\n\
         id,subtitle_production\n\
         id,subtitle_narrative,9,deu\n",
    );
    assert_eq!(shown(&labels), "A4 eng, A7 fra, S9 deu Forced");
}

#[test]
fn a_button_states_its_stream() {
    for (text, want) in [
        ("audio_1.streamNumber = 3\naudio_1.name = Foo", "A3  'Foo'"),
        ("audio_1.audioStream=4", "A4 "),
        (
            "subtitle_1.subtitleStream=5\nsubtitle_1.subtitleLanguage=fra",
            "S5 fra",
        ),
        // The class is enough.
        (
            "menuBtn7.class=SubtitleButton\nmenuBtn7.streamNumber=1\nmenuBtn7.name=English SDH",
            "S1  Sdh 'English SDH'",
        ),
        (
            "audio_1.class=AudioButton\naudio_1.streamNumber=2\naudio_1.audioLanguage=eng\n\
             audio_1.name=Director's Commentary",
            "A2 eng Commentary 'Director's Commentary'",
        ),
        (
            "audio_1.streamNumber=2\naudio_1.name=Commenter Pro Track",
            "A2  'Commenter Pro Track'",
        ),
        (
            "audio_1.streamNumber=3\naudio_1.name=English Descriptive Audio",
            "A3  Descriptive 'English Descriptive Audio'",
        ),
        // Only a subtitle track is SDH, and the prefix `audio_` goes before the class.
        (
            "audio_1.class=AudioButton\naudio_1.streamNumber=5\naudio_1.name=English SDH (track?)",
            "A5  'English SDH (track?)'",
        ),
        (
            "audio_1.class=SubtitleButton\naudio_1.streamNumber=6\naudio_1.name=English SDH",
            "A6  'English SDH'",
        ),
        // It names both streams of a choice: its own type counts.
        (
            "subtitle_3.subtitleStream=3\nsubtitle_3.subtitleLanguage=fra\n\
             subtitle_3.audioStream=1\nsubtitle_3.audioLanguage=eng\nsubtitle_3.name=Forced",
            "S3 fra Forced 'Forced'",
        ),
        // `streamNumber` goes first, and the other type still tells the language.
        ("audio_1.audioStream=7\naudio_1.streamNumber=2", "A2 "),
        (
            "audio_1.streamNumber=1\naudio_1.subtitleLanguage=fra",
            "A1 fra",
        ),
        (
            "subtitle_1.streamNumber=1\nsubtitle_1.audioLanguage=deu",
            "S1 deu",
        ),
        (
            "audio_1.streamNumber=1\naudio_1.subtitleLanguage=fra\naudio_1.audioLanguage=eng",
            "A1 eng",
        ),
        ("subtitle_3.audioStream=1\nsubtitle_3.name=English", ""),
        ("audio_2.subtitleStream=4\naudio_2.name=French", ""),
        ("audio_1.class=AudioButton\naudio_1.streamNumber=0", ""),
        ("other_1.class=SomeOtherButton\nother_1.streamNumber=2", ""),
        ("#audio_1.class=AudioButton\n#audio_1.streamNumber=9", ""),
        ("!subtitle_3.streamNumber=1\n!subtitle_3.name=English", ""),
    ] {
        assert_eq!(shown(&parse_menu_base_text(text)), want, "{text}");
    }
}

#[test]
fn a_commentary_segment_of_the_prefix_states_the_purpose() {
    for (prefixes, want) in [
        (
            &[
                "audio_commentary",
                "audio_commentary_1",
                "comm",
                "audio_comm",
                "comm_track_1",
            ][..],
            "A2  Commentary 'Track 2'",
        ),
        (
            &[
                "common",
                "audio_common_1",
                "community",
                "community_1",
                "recommit_1",
                "audio_1",
            ],
            "A2  'Track 2'",
        ),
    ] {
        for p in prefixes {
            let text = format!("{p}.class=AudioButton\n{p}.streamNumber=2\n{p}.name=Track 2\n");
            assert_eq!(shown(&parse_menu_base_text(&text)), want, "{p}");
        }
    }
}

#[test]
fn buttons_are_sorted_by_type_number_and_prefix() {
    let labels = parse_menu_base_text(
        "a_sub.class=SubtitleButton\na_sub.streamNumber=1\n\
         b_aud.class=AudioButton\nb_aud.streamNumber=1\n\
         c_aud.class=AudioButton\nc_aud.streamNumber=2\n\
         d_aud.class=AudioButton\nd_aud.streamNumber=1\nd_aud.name=Low\n",
    );
    assert_eq!(shown(&labels), "A1 , A1  'Low', A2 , S1 ");

    // In reverse, and so many that the order of a hash map cannot be right by luck.
    let text: String = (0..64)
        .rev()
        .map(|i| format!("audio_{i:02}.streamNumber=2\naudio_{i:02}.name=N{i:02}\n"))
        .collect();
    let labels = parse_menu_base_text(&text);
    let want = (0..64).map(|i| format!("N{i:02}"));
    assert!(labels.into_iter().map(|l| l.name).eq(want));
}

#[test]
fn what_is_kept_of_a_file_is_bounded() {
    let count = MAX_CTRM_LABELS + 100;
    let buttons: String = (0..count)
        .map(|i| format!("audio_{i}.streamNumber=1\n"))
        .collect();
    assert_eq!(parse_menu_base_text(&buttons).len(), MAX_CTRM_LABELS);
    let rows = "x,audio_production,1,eng\n".repeat(count);
    assert_eq!(parse_language_streams_text(&rows).len(), MAX_CTRM_LABELS);

    let mut text = String::from("audio_1.streamNumber=1\n");
    for i in 0..(MAX_PROPS_PER_PREFIX + 50) {
        text.push_str(&format!("audio_1.junk{i}=x\n"));
    }
    // Past the cap a new key is not kept, one that is there still changes.
    text.push_str("audio_1.name=Late\naudio_1.streamNumber=2\n");
    assert_eq!(shown(&parse_menu_base_text(&text)), "A2 ");

    let name = "x".repeat(1 << 20);
    let labels = parse_menu_base_text(&format!("audio_1.streamNumber=1\naudio_1.name={name}\n"));
    assert!(labels[0].name.len() <= 256, "{}", labels[0].name.len());
}

#[test]
fn a_unicode_escape_in_a_name_is_decoded() {
    for (value, want) in [
        (r"Fran\u00e7ais", "Fran\u{e7}ais"),
        (r"\ud83d\ude00", "\u{1F600}"),
        (r"a\u00e", r"a\u00e"),
        (r"a\users", r"a\users"),
        (r"\ud83d", r"\ud83d"),
        (r"a\\u00e7", r"a\\u00e7"),
    ] {
        let text = format!("audio_1.streamNumber=1\naudio_1.name={value}\n");
        assert_eq!(parse_menu_base_text(&text)[0].name, want, "{value}");
    }
}

const STREAMS: &str = "language_streams.txt";
const BUTTONS: &str = "menu_base.prop";

// What `parse` gives for these files.
fn parsed(files: &[(&str, &str)]) -> Option<(String, Confidence)> {
    let files: Vec<_> = files
        .iter()
        .map(|(n, body)| (*n, body.as_bytes()))
        .collect();
    let (mut disc, udf) = loose_disc(&files);
    let got = parse(&mut disc, &udf)?;
    Some((shown(&got.labels), got.confidence))
}

#[test]
fn the_buttons_add_names_and_streams_to_the_stream_list() {
    for (streams, buttons, want) in [
        (
            "1,audio_commentary,2,eng",
            "audio_2.streamNumber=2\naudio_2.name=Director\naudio_2.audioLanguage=eng",
            "A2 eng Commentary 'Director'",
        ),
        // The first button of a slot names it; a stream only a button has comes last.
        (
            "1,audio_production,1,eng",
            "audio_1.streamNumber=1\naudio_1.name=A\naudio_1b.streamNumber=1\naudio_1b.name=B\n\
             audio_2.streamNumber=2\naudio_2.name=C",
            "A1 eng 'A', A2  'C'",
        ),
        (
            "1,audio_production,2,eng",
            "audio_1.streamNumber=1\naudio_1.name=One\naudio_2.streamNumber=2\naudio_2.name=Two",
            "A2 eng 'Two', A1  'One'",
        ),
        // No name from another language, but from a later button of the same one.
        (
            "1,audio_production,2,eng",
            "audio_2.streamNumber=2\naudio_2.name=Francais\naudio_2.audioLanguage=fra",
            "A2 eng",
        ),
        (
            "1,subtitle_production,2,eng",
            "subtitle_a.streamNumber=2\nsubtitle_a.subtitleLanguage=fra\n\
             subtitle_a.name=Francais\n\
             subtitle_aa.streamNumber=2\nsubtitle_aa.name=Other\n\
             subtitle_b.streamNumber=2\nsubtitle_b.subtitleLanguage=eng\n\
             subtitle_b.name=English SDH",
            "S2 eng Sdh 'English SDH'",
        ),
        // A name says what the stream list cannot.
        (
            "1,subtitle_production,1,eng",
            "subtitle_1.streamNumber=1\nsubtitle_1.name=English SDH",
            "S1 eng Sdh 'English SDH'",
        ),
        (
            "1,audio_production,1,eng",
            "audio_1.streamNumber=1\naudio_1.name=Descriptive Audio",
            "A1 eng Descriptive 'Descriptive Audio'",
        ),
        (
            "1,audio_production,1,eng",
            "audio_1.streamNumber=1\naudio_1.name=Isolated Score",
            "A1 eng Score 'Isolated Score'",
        ),
        // The list states forced itself: a name neither gives it nor takes it.
        (
            "1,subtitle_production,1,eng",
            "subtitle_1.streamNumber=1\nsubtitle_1.name=English Forced",
            "S1 eng 'English Forced'",
        ),
        (
            "1,subtitle_narrative,1,eng",
            "subtitle_1.streamNumber=1\nsubtitle_1.name=English SDH",
            "S1 eng Forced 'English SDH'",
        ),
        // The list states commentary itself: a name or a prefix neither takes nor gives it.
        (
            "1,audio_commentary,1,eng",
            "audio_1.streamNumber=1\naudio_1.name=Isolated Score",
            "A1 eng Commentary 'Isolated Score'",
        ),
        (
            "1,audio_production,1,eng",
            "audio_commentary_off.streamNumber=1",
            "A1 eng",
        ),
        (
            "1,subtitle_production,1,eng",
            "subtitle_1.streamNumber=1\nsubtitle_1.name=English Descriptive Service",
            "S1 eng Descriptive DescriptiveService 'English Descriptive Service'",
        ),
    ] {
        let got = parsed(&[(STREAMS, streams), (BUTTONS, buttons)]);
        assert_eq!(got, Some((want.to_string(), High)), "{streams} {buttons}");
    }
}

#[test]
fn one_file_alone_gives_its_labels() {
    let streams = (STREAMS, "1,audio_production,1,eng\n");
    let buttons = (BUTTONS, "audio_1.streamNumber=1\naudio_1.name=Foo\n");
    for (files, want, confidence) in [
        (&[streams][..], "A1 eng", High),
        (&[buttons], "A1  'Foo'", High),
        // One that is there and gives nothing is a loss.
        (&[streams, (BUTTONS, "")], "A1 eng", Medium),
        (&[(STREAMS, ""), buttons], "A1  'Foo'", Medium),
    ] {
        let want = Some((want.to_string(), confidence));
        assert_eq!(parsed(files), want, "{files:?}");
    }
}

#[test]
fn a_latin1_menu_base_keeps_its_labels() {
    let body = b"audio_1.streamNumber=1\naudio_1.name=Fran\xE7ais\naudio_1.audioLanguage=fra\n";
    let (mut disc, udf) = loose_disc(&[(BUTTONS, body)]);
    let got = parse(&mut disc, &udf).expect("labels");
    assert_eq!(shown(&got.labels), "A1 fra 'Fran\u{e7}ais'");
}

#[test]
fn a_label_manifest_read_error_is_logged() {
    let (disc, udf) = loose_disc(&[(BUTTONS, b"audio_1.streamNumber=1\n")]);
    let mut disc = FaultyDisc::new(disc, &[PART_START + 2000], Fault::Sector, 0);
    let (got, events) = capture(|| parse(&mut disc, &udf));
    assert!(got.is_none());
    assert!(
        events.iter().any(|e| e.level == tracing::Level::WARN
            && e.field("error").is_some()
            && e.fields.iter().any(|(_, v)| v.contains(BUTTONS))),
        "{events:?}"
    );
}

#[test]
fn an_unknown_stream_type_is_reported() {
    for (second, unknown) in [
        ("7,subtitle_sdh,2,eng", Some("subtitle_sdh")),
        // A row of another kind describes no stream.
        ("3,video_main,1,eng", None),
    ] {
        let body = format!("1,audio_production,1,eng\n{second}\n");
        let (got, events) = capture(|| parsed(&[(STREAMS, &body)]));
        assert_eq!(got, Some(("A1 eng".to_string(), High)));
        let told: Vec<_> = events
            .iter()
            .filter(|e| e.level == tracing::Level::WARN)
            .filter_map(|e| e.field("first"))
            .collect();
        match unknown {
            Some(kind) => assert!(told.len() == 1 && told[0].contains(kind), "{events:?}"),
            None => assert!(told.is_empty(), "{events:?}"),
        }
    }
}
