use super::apply_tests::{audio_label, named, sub_label};
use super::*;

// A framework's label: a slot in one stream table, naming no stream.
fn sub(slot: u16, codec: &str) -> StreamLabel {
    StreamLabel {
        codec_hint: codec.into(),
        ..sub_label(slot, "eng", LabelQualifier::None)
    }
}

fn audio(slot: u16, codec: &str) -> StreamLabel {
    audio_label(slot, "eng", codec, "")
}

// A floor label of clip 00001: it names the stream it describes.
fn floor_audio(slot: u16, codec: &str) -> StreamLabel {
    named(audio(slot, codec), "00001", 0x1100 + slot - 1)
}

fn floor_sub(slot: u16) -> StreamLabel {
    named(sub(slot, "PG"), "00001", 0x1200 + slot - 1)
}

// A floor label is dropped only when the list already names its stream: a shared slot number is
// not the same fact. Nothing of the framework's own labels changes.
#[test]
fn the_floor_adds_every_stream_the_framework_does_not_name() {
    let two = || vec![floor_audio(1, "TrueHD"), floor_audio(2, "AC-3")];
    let eight = (1..=6).map(|n| floor_audio(n, "AC-3"));
    let eight: Vec<_> = eight.chain([floor_sub(1), floor_sub(2)]).collect();
    for (mut labels, floor, want) in [
        (
            vec![],
            [two(), vec![floor_sub(1)]].concat(),
            "TrueHD, AC-3, PG",
        ),
        (
            vec![audio(1, "Atmos"), audio(2, "Atmos 2")],
            two(),
            "Atmos, Atmos 2, TrueHD, AC-3",
        ),
        (vec![floor_audio(1, "Atmos")], two(), "Atmos, AC-3"),
        // A framework that labelled 2 of 6 audios and 1 of 2 subtitles.
        (
            vec![audio(1, "Atmos"), audio(4, "Commentary"), sub(1, "SDH")],
            eight,
            "Atmos, Commentary, AC-3, AC-3, AC-3, AC-3, AC-3, AC-3, SDH, PG, PG",
        ),
        // Nothing to add: the list keeps its order, sorted or not.
        (
            vec![audio(2, "AC-3"), audio(1, "TrueHD")],
            vec![audio(1, "TrueHD"), audio(2, "AC-3")],
            "AC-3, TrueHD",
        ),
    ] {
        merge_mpls_floor(&mut labels, &floor);
        let hints: Vec<&str> = labels.iter().map(|l| l.codec_hint.as_str()).collect();
        assert_eq!(hints.join(", "), want);
    }
}

#[test]
fn merged_labels_order_by_type_slot_and_stream() {
    let on = |clip, pid, slot| named(audio(slot, ""), clip, pid);
    let mut labels = vec![
        floor_sub(1),
        sub(1, ""),
        on("00002", 0x1100, 1),
        on("00001", 0x1101, 1),
        on("00001", 0x1100, 1),
        on("00001", 0x1102, 0),
        audio(3, ""),
        audio(1, ""),
    ];
    sort_labels(&mut labels);
    let order: Vec<_> = labels
        .iter()
        .map(|l| {
            let id = l.stream_id.as_ref().map(|i| (i.clip_id.as_str(), i.pid));
            (l.stream_type, id, l.stream_number)
        })
        .collect();
    let (audio, sub) = (StreamLabelType::Audio, StreamLabelType::Subtitle);
    assert_eq!(
        order,
        [
            (audio, None, 1),
            (audio, None, 3),
            (audio, Some(("00001", 0x1102)), 0),
            (audio, Some(("00001", 0x1100)), 1),
            (audio, Some(("00001", 0x1101)), 1),
            (audio, Some(("00002", 0x1100)), 1),
            (sub, None, 1),
            (sub, Some(("00001", 0x1200)), 1),
        ]
    );
}
