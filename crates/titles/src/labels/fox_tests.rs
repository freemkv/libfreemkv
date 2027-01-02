use super::super::FeaturePlaylistHint;
use super::super::bdj_feature::tests::{build_disc_with, shown, utf16};
use super::*;

// The manifest of a real disc, only its chapter marks cut short.
const FOX_DCX_SAMPLE: &str = r#"<dcx>
	<disc>
		<properties region="ABC" regioncheckon="false" parentallevel="PG" hdronlydisc="true" bootstrap.bdjo="88888"
		            vstaskenabled="false" defaultversion="1" topmenushowmarkid="0" topmenuloopmarkid="0"/>

		<playlist id="00001" lang="eng" name="topmenu"/>
		<playlist id="00100" lang="eng" name="foxlogo"/>
		<playlist id="00300" lang="eng" name="copyright"/> <!-- English -->
		<playlist id="00600" name="black" lang="eng"/>

		<playlist id="00800" lang="eng" name="feature" vers="1" durs="7628">
			<audio id="01" lang="eng" type="feature"/>
			<audio id="02" lang="eng" type="rnib"/>
			<audio id="03" lang="spa" dial="lat" type="feature"/>
			<audio id="04" lang="fra" dial="par" type="feature"/>
			<audio id="05" lang="dan" type="feature"/>
			<audio id="06" lang="nld" type="feature"/>
			<audio id="07" lang="fin" type="feature"/>
			<audio id="08" lang="deu" type="feature"/>
			<audio id="09" lang="ita" type="feature"/>
			<audio id="10" lang="nor" type="feature"/>
			<audio id="11" lang="swe" type="feature"/>
			<subtitle id="01" lang="eng" type="feature" form="sdh"/>
			<subtitle id="02" lang="spa" dial="lat" type="embed"/>
			<subtitle id="03" lang="fra" dial="par" type="embed"/>
			<subtitle id="04" lang="dan" type="embed"/>
			<subtitle id="05" lang="nld" type="embed"/>
			<subtitle id="06" lang="fin" type="feature"/>
			<subtitle id="07" lang="deu" type="embed"/>
			<subtitle id="08" lang="ita" type="embed"/>
			<subtitle id="09" lang="nor" type="embed"/>
			<subtitle id="10" lang="swe" type="embed"/>
			<subtitle id="11" lang="eng" type="text"/>
			<properties>
				<entry.marks ids="0,2,4,6,8,10"/>
				<playlist.marks timecodes="00:00:00:00,00:03:58:18"/>
			</properties>
		</playlist>

		<playlist id="00801" lang="jpn" name="feature" vers="1" durs="7628">
			<audio id="01" lang="eng" type="feature"/>
			<audio id="02" lang="jpn" type="feature"/>
			<subtitle id="01" lang="jpn" type="feature"/>
			<subtitle id="02" lang="eng" type="feature" form="sdh"/>
			<subtitle id="03" lang="jpn" type="text"/>
			<subtitle id="04" lang="eng" type="text"/>
			<properties>
				<entry.marks ids="0,2,4"/>
			</properties>
		</playlist>
	</disc>
</dcx>"#;

// Of the two features the one with more streams is read, and only that one: each slot once.
#[test]
fn a_real_manifest_gives_the_labels_of_its_feature() {
    let labels = labels_from_dcx(FOX_DCX_SAMPLE);
    assert_eq!(
        shown(&labels),
        "A1 eng, A2 eng Descriptive, A3 spa, A4 fra, A5 dan, A6 nld, A7 fin, A8 deu, A9 ita, \
         A10 nor, A11 swe, \
         S1 eng Sdh, S2 spa Forced, S3 fra Forced, S4 dan Forced, S5 nld Forced, S6 fin, \
         S7 deu Forced, S8 ita Forced, S9 nor Forced, S10 swe Forced, S11 eng"
    );
    // They bind by their slot.
    assert!(labels.iter().all(|l| l.stream_id.is_none()));
    assert_eq!(
        feature_hint(FOX_DCX_SAMPLE),
        Some(FeaturePlaylistHint::for_playlist(800))
    );
}

#[test]
fn attribute_values_are_read_in_any_case() {
    let doc = r#"<playlist id="00800" name="FEATURE" durs="7000">
            <audio id="01" lang="ENG" type="RNIB"/>
            <subtitle id="01" lang="ENG" type="Feature" form="SDH"/>
            <subtitle id="02" lang="FRA" type="EMBED"/>
        </playlist>"#;
    let labels = labels_from_dcx(doc);
    assert_eq!(
        shown(&labels),
        "A1 eng Descriptive, S1 eng Sdh, S2 fra Forced"
    );
}

#[test]
fn the_type_and_form_of_a_stream() {
    for (ty, want) in [
        ("feature", LabelPurpose::Normal),
        ("rnib", LabelPurpose::Descriptive),
        ("commentary", LabelPurpose::Commentary),
        ("director-commentary", LabelPurpose::Commentary),
        ("unknown", LabelPurpose::Normal),
    ] {
        assert_eq!(audio_purpose(ty), want, "{ty}");
    }
    for (ty, form, want) in [
        ("feature", "sdh", LabelQualifier::Sdh),
        ("embed", "sdh", LabelQualifier::Sdh),
        ("embed", "", LabelQualifier::Forced),
        ("feature", "", LabelQualifier::None),
        ("text", "", LabelQualifier::None),
    ] {
        assert_eq!(subtitle_qualifier(ty, form), want, "{ty} {form}");
    }
}

#[test]
fn labels_per_type_are_capped() {
    let streams: String = (1..=2000)
        .map(|i| format!(r#"<audio id="{i}" lang="eng"/><subtitle id="{i}" lang="eng"/>"#))
        .collect();
    let labels = labels_from_feature(&streams);
    assert_eq!(labels.len(), 2 * MAX_LABELS_PER_TYPE);
}

#[test]
fn a_stream_number_is_the_digits_of_an_id() {
    for (id, want) in [
        ("01", Some(1)),
        ("11", Some(11)),
        (" 07 ", Some(7)),
        ("00", None),
        ("", None),
    ] {
        assert_eq!(stream_number(id), want, "{id:?}");
    }
    // Without an id, and without a language.
    for stream in [r#"<audio lang="eng"/>"#, r#"<audio id="01"/>"#] {
        let doc = format!(r#"<playlist name="feature">{stream}</playlist>"#);
        assert!(labels_from_dcx(&doc).is_empty(), "{stream}");
    }
}

#[test]
fn a_manifest_without_a_feature_gives_nothing() {
    for doc in [
        "",
        r#"<not-dcx><playlist name="x"/></not-dcx>"#,
        r#"<dcx><disc>
            <playlist id="00001" lang="eng" name="topmenu"/>
            <playlist id="00100" lang="eng" name="foxlogo"/>
            <playlist id="00600" name="black" lang="eng"/>
        </disc></dcx>"#,
    ] {
        assert!(labels_from_dcx(doc).is_empty(), "{doc}");
        assert_eq!(feature_hint(doc), None, "{doc}");
    }
}

#[test]
fn the_feature_has_the_most_streams_then_the_longest_duration() {
    let (one, two) = (
        r#"<audio id="01" lang="eng"/>"#,
        r#"<audio id="01" lang="eng"/><subtitle id="01" lang="fra"/>"#,
    );
    // The attributes and streams of 00800, then of 00900.
    for (first, second, want) in [
        ((r#"durs="6000""#, two), (r#"durs="8000""#, two), 900),
        ((r#"durs="7000""#, one), (r#"durs="7000""#, one), 800),
        ((r#"durs="9000""#, one), (r#"durs="7000""#, two), 900),
        // Less than a minute: a decoy.
        ((r#"durs="4""#, two), (r#"durs="7628""#, one), 900),
        // One without streams still names the feature.
        ((r#"durs="7628""#, ""), (r#"durs="4""#, two), 800),
    ] {
        let element = |id: &str, (attributes, streams): (&str, &str)| {
            format!(r#"<playlist id="{id}" name="feature" {attributes}>{streams}</playlist>"#)
        };
        let doc = element("00800", first) + &element("00900", second);
        let want = Some(FeaturePlaylistHint::for_playlist(want));
        assert_eq!(feature_hint(&doc), want, "{doc}");
    }
}

#[test]
fn a_feature_without_streams_gives_only_its_id() {
    let doc = r#"<dcx><disc><playlist id="00800" name="feature" durs="7628"/></disc></dcx>"#;
    assert!(labels_from_dcx(doc).is_empty());
    let want = Some(FeaturePlaylistHint::for_playlist(800));
    assert_eq!(feature_hint(doc), want);
}

#[test]
fn an_id_that_names_no_playlist_gives_no_hint() {
    for id in [r#"id="70000""#, ""] {
        let doc = format!(
            r#"<playlist name="feature" {id} durs="7000"><audio id="1" lang="eng"/></playlist>"#
        );
        assert_eq!(feature_hint(&doc), None, "{id}");
    }
}

#[test]
fn parse_gives_the_labels_and_the_feature() {
    for (encoding, dcx) in [
        ("UTF-8", FOX_DCX_SAMPLE.as_bytes().to_vec()),
        ("UTF-16", utf16(FOX_DCX_SAMPLE)),
    ] {
        let playlists = vec![("00800.mpls", vec![0])];
        let (mut disc, udf) = build_disc_with(playlists, vec![], vec![], vec![("dcx.xml", dcx)]);
        let got = parse(&mut disc, &udf).expect(encoding);
        assert_eq!(got.labels.len(), 22);
        assert_eq!(got.confidence, crate::labels::Confidence::High);
        let hint = got.feature_playlist.expect("hint");
        assert_eq!(hint.playlist_id, Some(800));
        assert_eq!(hint.filename.as_deref(), Some("00800.mpls"));
    }
}
