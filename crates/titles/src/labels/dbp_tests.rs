use super::super::Confidence::{High, Medium};
use super::super::bdj_feature::tests::{build_class, build_disc_with, shown};
use super::*;
use crate::test_util::audio_stream;
use crate::test_util::bluray::{disc_with_jar, stored_zip_of};
use crate::{AudioStream, Codec, DiscTitle, Stream};
use std::io::Cursor;

const ATMOS: &str = "LTextField,Audio1,English Dolby Atmos,Fontstrip_Composite,296,763,275,25,left";

fn archive(name: &str, class: &[u8]) -> zip::ZipArchive<Cursor<Vec<u8>>> {
    let jar = stored_zip_of(&[(name, class.to_vec())]);
    zip::ZipArchive::new(Cursor::new(jar)).expect("valid zip")
}

// The labels of a class with these string constants.
fn scanned(constants: &[&str]) -> String {
    let mut jar = archive("com/dbp/Menu.class", &build_class(constants));
    let mut budget = u64::MAX;
    shown(&scan_jar(&mut jar, &mut budget, &mut false))
}

#[test]
fn a_text_field_names_its_stream() {
    for (constants, want) in [
        (
            &[
                "com/dbp/Whatever",
                ATMOS,
                "RTextField,Audio2,English Descriptive Audio,Fontstrip_Composite,296,803",
                "RTextField,Audio3,Spanish 5.1 Dolby Digital,Fontstrip_Composite,296,843",
                "ATextField,Subtitle0,None,Fontstrip_Composite,1312,843",
                "HTextField,Subtitle1,English SDH,Fontstrip_Composite,1312,763",
                "DTextField,Subtitle2,Spanish,Fontstrip_Composite,1312,803",
            ][..],
            "A1 eng 'English Dolby Atmos', A2 eng Descriptive 'English Descriptive Audio', \
             A3 spa 'Spanish 5.1 Dolby Digital', S1 eng Sdh 'English SDH', S2 spa 'Spanish'",
        ),
        // The number is the slot, whatever fields are missing or cannot be read.
        (
            &[
                "LTextField,Audio4,French 5.1 Dolby Digital,x",
                "HTextField,SubtitleX,German,x",
                "HTextField,Subtitle3,English SDH,x",
            ],
            "A4 fra 'French 5.1 Dolby Digital', S3 eng Sdh 'English SDH'",
        ),
        (
            &[
                "xTextField,Audio1,English Director's Commentary,x",
                "xTextField,Audio2,Brazilian Portuguese 5.1,x",
                "xTextField,Audio3,Klingon Dolby Atmos,x",
                "xTextField,Subtitle1,English RNIB,x",
            ],
            "A1 eng Commentary 'English Director's Commentary', \
             A2 por (Brazilian) 'Brazilian Portuguese 5.1', A3  'Klingon Dolby Atmos', \
             S1 eng DescriptiveService 'English RNIB'",
        ),
        // The last one of a slot counts.
        (
            &["xTextField,Audio1,English,x", "xTextField,Audio1,Spanish,x"],
            "A1 spa 'Spanish'",
        ),
        // No slot, no text, no text field.
        (
            &[
                "xTextField,Audio0,English,x",
                "xTextField,Audio1,,x",
                "xTextField,Audio2",
                "xTextField,Subtitle1, ,x",
                "GraphicButton,SU_Audio",
                "AudioMenu",
                "CommentaryMenuAlternateScenes",
                "PrimaryAudioControl",
            ],
            "",
        ),
    ] {
        assert_eq!(scanned(constants), want);
    }
}

// A variant takes the place of the name in the label, so the object audio has to come with it.
#[test]
fn the_object_audio_of_a_track_is_shown_beside_its_variant() {
    for (text, codec, want) in [
        ("English Dolby Atmos", Codec::TrueHd, "English Dolby Atmos"),
        (
            "Castilian Spanish Dolby Digital",
            Codec::Ac3,
            "(Castilian) Dolby Digital 2.0",
        ),
        // This codec carries none.
        (
            "Castilian Spanish Dolby Atmos",
            Codec::Ac3,
            "(Castilian) Dolby Digital 2.0",
        ),
        (
            "Castilian Spanish Dolby Atmos",
            Codec::TrueHd,
            "(Castilian) Dolby Atmos",
        ),
        (
            "Castilian Spanish DTS:X",
            Codec::DtsHdMa,
            "(Castilian) DTS:X",
        ),
    ] {
        let label = make_label(1, text.to_string(), StreamLabelType::Audio);
        let track = AudioStream {
            language: label.language.as_str().into(),
            ..audio_stream(0x1100, codec)
        };
        let mut titles = [DiscTitle {
            duration_secs: 7200.0,
            streams: vec![Stream::Audio(track)],
            ..DiscTitle::empty()
        }];
        let kept = crate::mpls::Playlists::default();
        crate::labels::apply_labels(&[label], &mut titles, &kept);
        let shown: Vec<&str> = titles[0].audio_streams().map(|a| &*a.label).collect();
        assert_eq!(shown, [want], "{text} on {codec:?}");
    }
}

#[test]
fn what_is_kept_of_the_fields_is_bounded() {
    let mut fields = TextFields::default();
    for (slot, len) in [(1, 256), (2, 257), (3, 65_535)] {
        fields.collect(&format!("xTextField,Audio{slot},{},x", "A".repeat(len)));
    }
    assert_eq!(Vec::from_iter(fields.audio.keys().copied()), [1]);

    for slot in 1..=600 {
        fields.collect(&format!("xTextField,Subtitle{slot},English,x"));
    }
    assert!(fields.subtitle.keys().copied().eq(1..=512));
    // A slot that is there still changes.
    fields.collect("xTextField,Subtitle1,Spanish,x");
    assert_eq!(fields.subtitle[&1], "Spanish");
}

// Any other BD-J disc can have a text field too.
#[test]
fn only_a_jar_of_the_framework_is_read() {
    for (name, dbp) in [
        ("com/other/Menu.class", false),
        ("com/dbp/Menu.class", true),
    ] {
        let (mut disc, udf) = disc_with_jar(stored_zip_of(&[(name, build_class(&[ATMOS]))]));
        assert_eq!(detect(&mut disc, &udf), dbp, "{name}");
        let labels = parse(&mut disc, &udf).map(|r| shown(&r.labels));
        let want = dbp.then(|| "A1 eng 'English Dolby Atmos'".to_string());
        assert_eq!(labels, want, "{name}");
    }
}

#[test]
fn one_inflate_budget_covers_every_jar() {
    let class = build_class(&[ATMOS]);
    let len = class.len() as u64;
    let mut budget = len + len / 2;
    for (left, labels) in [(len / 2, 1), (0, 0)] {
        let mut jar = archive("com/dbp/A.class", &class);
        let found = scan_jar(&mut jar, &mut budget, &mut false);
        assert_eq!((budget, found.len()), (left, labels));
    }
}

// The entries are stored, so the jar itself is over the 64 MiB that are read whole.
#[test]
fn a_jar_over_64_mib_is_parsed_in_place() {
    let jar = stored_zip_of(&[
        ("assets/bg.png", vec![0u8; 65 * 1024 * 1024]),
        ("com/dbp/B.class", build_class(&[ATMOS])),
    ]);
    let (mut disc, udf) = disc_with_jar(jar);
    let got = parse(&mut disc, &udf).expect("labels");
    assert_eq!(got.labels.len(), 1);
}

// `jar` with a byte of the last `text` in it flipped, so that its class fails the CRC check.
fn damaged(mut jar: Vec<u8>, text: &str) -> Vec<u8> {
    let at = memchr::memmem::rfind(&jar, text.as_bytes()).expect("stored class");
    jar[at] ^= 1;
    jar
}

#[test]
fn labels_from_a_partly_read_disc_are_not_high_confidence() {
    let good = stored_zip_of(&[
        ("com/dbp/A.class", build_class(&[ATMOS])),
        (
            "com/dbp/B.class",
            build_class(&["xTextField,Audio2,English,x"]),
        ),
    ]);
    for (jars, count, want) in [
        (vec![("00000.jar", good.clone())], 2, High),
        (
            vec![("00000.jar", damaged(good.clone(), "Audio2"))],
            1,
            Medium,
        ),
        (
            vec![("00000.jar", b"junk".to_vec()), ("00001.jar", good)],
            2,
            Medium,
        ),
    ] {
        let (mut disc, udf) = build_disc_with(vec![], jars, vec![], vec![]);
        let r = parse(&mut disc, &udf).expect("labels");
        assert_eq!((r.labels.len(), r.confidence), (count, want));
    }
}

#[test]
fn a_lost_class_without_labels_is_logged() {
    let jar = stored_zip_of(&[("com/dbp/A.class", build_class(&[ATMOS]))]);
    let (mut disc, udf) = disc_with_jar(damaged(jar, "Audio1"));
    let (got, events) = crate::testlog::capture(|| parse(&mut disc, &udf));
    assert!(got.is_none());
    assert!(
        events
            .iter()
            .any(|e| e.level == tracing::Level::WARN && e.message().starts_with("dbp:")),
        "{events:?}"
    );
}
