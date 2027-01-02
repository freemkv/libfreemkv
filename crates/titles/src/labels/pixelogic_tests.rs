use super::super::bdj_feature::tests::{loose_disc, shown};
use super::*;
use crate::labels::Confidence;

#[test]
fn a_token_states_its_stream() {
    for (token, want) in [
        ("eng_MLP_", "A0 eng [TrueHD]"),
        ("eng_AC3_", "A0 eng [Dolby Digital]"),
        ("eng_AC_", "A0 eng [Dolby Digital]"),
        ("eng_DDL_", "A0 eng [Dolby Digital Plus]"),
        ("eng_WAV_", "A0 eng [PCM]"),
        ("eng_DTS_", "A0 eng [DTS]"),
        ("eng_ADLG_", "A0 eng"),
        ("eng_ATRI_", "A0 eng"),
        ("eng_MLP_ACOM_US_", "A0 eng (US) [TrueHD] Commentary"),
        ("eng_AC3_ADES_", "A0 eng [Dolby Digital] Descriptive"),
        ("eng_SDLG_", "S0 eng"),
        ("eng_TXT_", "S0 eng"),
        ("fra_STRI_", "S0 fra"),
        ("eng_PGSTREAM1_", "S0 eng"),
        ("eng_SCOM_", "S0 eng Commentary"),
        ("eng_SDH_", "S0 eng Sdh"),
        ("eng_FOR_", "S0 eng Forced"),
        ("jpn_DUB_", "S0 jpn Forced"),
        // A codec is the stronger sign.
        ("eng_MLP_SDH_", "A0 eng [TrueHD] Sdh"),
        ("eng_AC3_SDH_", "A0 eng [Dolby Digital] Sdh"),
        // The case counts only in the language.
        ("eng_mlp_us_", "A0 eng (US) [TrueHD]"),
        ("eng_ac3_acom_", "A0 eng [Dolby Digital] Commentary"),
        ("eng_sdh_", "S0 eng Sdh"),
        ("jpn_dub_", "S0 jpn Forced"),
    ] {
        let mut unknown = UnknownParts::default();
        let label = parse_token(token, &mut unknown).expect(token);
        assert_eq!(shown(&[label]), want, "{token}");
        assert!(unknown.is_empty(), "{token}: {unknown:?}");
    }
    for region in REGIONS {
        let token = format!("eng_MLP_{region}_");
        let label = parse_token(&token, &mut UnknownParts::default()).expect(region);
        assert_eq!(label.variant, *region);
    }
}

// The stream keeps what the other components say of it.
#[test]
fn an_unknown_component_is_recorded_by_name() {
    let mut unknown = UnknownParts::default();
    let label = parse_token("eng_MLP_FUTUREFLAG_FOR_", &mut unknown).expect("label");
    assert_eq!(shown(&[label]), "A0 eng [TrueHD] Forced");
    assert_eq!(Vec::from_iter(&unknown.seen), ["FUTUREFLAG"]);
}

#[test]
fn a_token_without_a_stream_type_or_language_gives_no_label() {
    for token in [
        "eng_UNKNOWN_",
        "deu_Warning",
        "fra_CF_",
        "XX_MLP_",
        "ENG_MLP_",
        "engl_MLP_",
        "en_MLP_",
    ] {
        let label = parse_token(token, &mut UnknownParts::default());
        assert!(label.is_none(), "{token}");
    }
}

// What has the shape of a token holds a stream slot.
#[test]
fn a_stream_token_opens_with_a_language() {
    for (s, want) in [
        ("eng_SDH_", Some(("eng", "SDH_"))),
        ("fra_CF_", Some(("fra", "CF_"))),
        ("eng_", Some(("eng", ""))),
        ("eng", None),
        ("AR_169", None),
        ("Video Stream 1", None),
        ("entry-markEa9", None),
    ] {
        assert_eq!(stream_token(s), want, "{s}");
    }
}

// The labels of a section with these strings, divided by `|`, after its tag.
fn section(strings: &str) -> (String, UnknownParts) {
    let mut unknown = UnknownParts::default();
    let labels = section_labels(strings.split('|'), &mut unknown);
    (shown(&labels), unknown)
}

#[test]
fn each_entry_of_a_section_holds_its_stream_slot() {
    for (strings, want, unknown) in [
        (
            "Audio Stream 1|Audio Stream 2|Audio Stream 3|eng_ACOM_",
            "A4 eng Commentary",
            &[] as &[&str],
        ),
        // The two lists are counted apart.
        (
            "Audio Stream 1|Audio Stream 2|eng_ADLG_|PG Stream 1|PG Stream 2|eng_SDH_|fra_SDH_",
            "A3 eng, S3 eng Sdh, S4 fra Sdh",
            &[],
        ),
        // A forced track has a slot of its own, beside the full one.
        (
            "PG Stream 1|eng_SDLG_|eng_TXT_FOR_|fra_CF_TXT_FOR_|jpn_DUB_|spa_TXT_FOR_",
            "S2 eng, S3 eng Forced, S4 fra (CF) Forced, S5 jpn Forced, S6 spa Forced",
            &[],
        ),
        // A token that gives no label holds a slot of the list it stands in.
        (
            "PG Stream 1|fra_CF_|jpn_ZZQ_|eng_SDH_",
            "S4 eng Sdh",
            &["ZZQ"],
        ),
        (
            "Audio Stream 1|deu_Warning|eng_ADLG_",
            "A3 eng",
            &["WARNING"],
        ),
        ("eng_ADLG_|eng_|eng_ACOM_", "A1 eng, A3 eng Commentary", &[]),
        ("eng_SDH_|fra_CF_|spa_SDH_", "S1 eng Sdh, S3 spa Sdh", &[]),
        // The shape of a real UHD feature.
        (
            "Video Stream 1|AR_169|Audio Stream 1|eng_ADES_|fra_CF_|fra_PF_|Audio Stream 5|\
             Audio Stream 6|spa_CS_|Audio Stream 8|spa_LS_|PG Stream 1|eng_SDH_|fra_CF_|fra_PF_|\
             PG Stream 5|PG Stream 6|spa_CS_|PG Stream 8|PG Stream 9|spa_LS_|eng_TXT_FOR_|\
             fra_CF_TXT_FOR_|fra_PF_TXT_FOR_|deu_TXT_FOR_|ita_TXT_FOR_|spa_CS_TXT_FOR_|jpn_DUB_|\
             spa_LS_TXT_FOR_",
            "A2 eng Descriptive, S2 eng Sdh, S11 eng Forced, S12 fra (CF) Forced, \
             S13 fra (PF) Forced, S14 deu Forced, S15 ita Forced, S16 spa (CS) Forced, \
             S17 jpn Forced, S18 spa (LS) Forced",
            &[],
        ),
    ] {
        let (labels, got) = section(strings);
        assert_eq!(labels, want, "{strings}");
        assert_eq!(Vec::from_iter(&got.seen), unknown, "{strings}");
    }
}

#[test]
fn a_section_ends_where_the_next_one_starts() {
    for tag in ["SEG_Trailer", "SF_Something", "FPL_Other"] {
        let (labels, _) = section(&format!("eng_ADLG_|{tag}|fra_AC3_|spa_AC3_"));
        assert_eq!(labels, "A1 eng", "{tag}");
    }

    // The next section has no tag: it opens with a video slot this one has listed. The name of
    // its card stands before that slot, so it is still counted here.
    let (labels, unknown) = section(
        "Video Stream 1|AR_169|Audio Stream 1|eng_ADES_|PG Stream 1|eng_SDH_|deu_Warning|\
         Video Stream 1|AR_169|fra_ND|Video Stream 1|AR_169|eng_AC",
    );
    assert_eq!(labels, "A2 eng Descriptive, S2 eng Sdh");
    assert_eq!(Vec::from_iter(&unknown.seen), ["WARNING"]);

    // Another video slot is the section's own.
    let (labels, _) = section("Video Stream 1|Video Stream 2|AR_169|Audio Stream 1|eng_ACOM_");
    assert_eq!(labels, "A2 eng Commentary");
}

#[test]
fn the_slots_of_a_section_are_bounded() {
    let most = usize::from(MAX_STREAMS_PER_TYPE);
    for (entry, count, token, want) in [
        (
            "Audio Stream 1|",
            most - 1,
            "eng_ACOM_",
            "A512 eng Commentary",
        ),
        ("Audio Stream 1|", most, "eng_ACOM_", ""),
        ("Audio Stream 1|", most + 8, "eng_ACOM_", ""),
        // A full list does not end the other one.
        ("Audio Stream 1|", most, "eng_SDH_", "S1 eng Sdh"),
        ("PG Stream 1|", most, "fra_ADLG_", "A1 fra"),
    ] {
        let (labels, _) = section(&(entry.repeat(count) + token));
        assert_eq!(labels, want, "{count} {entry}");
    }
    for (count, want) in [(MAX_VIDEO_SLOTS, "A1 eng"), (MAX_VIDEO_SLOTS + 1, "")] {
        let videos: String = (0..count).map(|i| format!("Video Stream {i}|")).collect();
        assert_eq!(section(&(videos + "eng_ADLG_")).0, want, "{count}");
    }
}

#[test]
fn the_report_of_unknown_parts_is_bounded() {
    let most = MAX_REPORTED_UNKNOWN;
    for (distinct, listed, truncated) in [
        (2, 2, "false"),
        (most, most, "false"),
        (most + 1, most, "true"),
        (10_000, most, "true"),
    ] {
        let mut unknown = UnknownParts::default();
        for i in 0..distinct {
            unknown.record(&format!("PART{i}"));
        }
        // One already listed is counted, and leaves nothing out.
        unknown.record("PART0");
        assert_eq!(unknown.seen.len(), listed);
        assert_eq!(unknown.total, distinct + 1);
        let ((), events) = crate::testlog::capture(|| unknown.report());
        let told = events.iter().find_map(|e| e.field("truncated"));
        assert_eq!(told, Some(truncated), "{distinct}");
    }
}

// Two bytes per character: a cut at a byte could split one.
#[test]
fn a_long_unknown_part_is_cut_at_a_character() {
    let mut unknown = UnknownParts::default();
    unknown.record(&"é".repeat(500));
    assert_eq!(Vec::from_iter(unknown.seen), ["é".repeat(MAX_UNKNOWN_LEN)]);
}

fn parse_blob(blob: &[u8]) -> Option<ParseResult> {
    let (mut disc, udf) = loose_disc(&[("bluray_project.bin", blob)]);
    parse(&mut disc, &udf)
}

#[test]
fn an_unknown_component_lowers_the_confidence() {
    let known = parse_blob(b"FPL_Main\0Audio Stream 1\0eng_MLP_\0").expect("labels");
    assert_eq!(known.confidence, Confidence::High);
    let unknown = parse_blob(b"FPL_Main\0Audio Stream 1\0eng_MLP_NEWFLAG_\0").expect("labels");
    assert_eq!(unknown.confidence, Confidence::Medium);
}

// The playlist of the feature goes before a menu segment, wherever it stands.
#[test]
fn a_feature_list_behind_many_strings_is_read() {
    let junk = b"abcd\0".repeat(70_000);
    let fpl: &[u8] = b"FPL_Main\0Audio Stream 1\0eng_ACOM_\0";
    let menu: &[u8] = b"SEG_MainFeature\0eng_ADLG_\0spa_ADLG_\0";
    for (blob, want) in [
        ([junk.as_slice(), fpl].concat(), "A2 eng Commentary"),
        ([menu, &junk, fpl].concat(), "A2 eng Commentary"),
        (menu.to_vec(), "A1 eng, A2 spa"),
    ] {
        assert_eq!(shown(&parse_blob(&blob).expect("labels").labels), want);
    }
}

// A marker starts a section only at the start of a string.
#[test]
fn a_marker_inside_a_longer_string_starts_no_section() {
    assert!(parse_blob(b"XFPL_Main\0eng_MLP_\0").is_none());
}

// The section is there, and no entry of it says more than a language and a region.
#[test]
fn a_section_without_a_label_gives_no_result() {
    assert!(parse_blob(b"FPL_Main\0Audio Stream 1\0fra_CF_\0").is_none());
}
