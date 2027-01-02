// Labels bound to the titles of a scan, which knows the clip of each stream.

use super::*;
use crate::test_util::bluray::{StnItem, build_clpi, build_mpls_items};
use udf::fixture::*;

// The titles of a disc with these playlists (file name, play items) over three clips, in this order,
// with `labels` bound to them.
fn titles_labelled(playlists: &[(&str, &[StnItem<'_>])], labels: &[StreamLabel]) -> Vec<DiscTitle> {
    let clips = [("00010", 5000), ("00020", 9000), ("00030", 13_000)];
    let streams = clips
        .iter()
        .zip(100..)
        .map(|((name, lba), icb)| file(&format!("{name}.m2ts"), icb, *lba, 100 * 2048, true));
    let clipinf = clips.iter().zip(110..).map(|((name, lba), icb)| {
        file_with(
            &format!("{name}.clpi"),
            icb,
            lba + 1000,
            build_clpi(400),
            false,
        )
    });
    let lists = playlists.iter().zip(120..).map(|((name, items), icb)| {
        file_with(name, icb, 20_000 + 10 * icb, build_mpls_items(items), false)
    });
    let bdmv = dir(
        "BDMV",
        20,
        vec![],
        vec![
            dir("STREAM", 22, streams.collect(), vec![]),
            dir("CLIPINF", 24, clipinf.collect(), vec![]),
            dir("PLAYLIST", 26, lists.collect(), vec![]),
        ],
    );
    let (mut disc, udf) = mount(&dir("", 10, vec![], vec![bdmv]));
    let mut scan = crate::scan(&mut disc, &udf).expect("scan");
    let names: Vec<_> = scan.titles.iter().map(|t| t.playlist.as_str()).collect();
    assert!(
        names.iter().eq(playlists.iter().map(|(name, _)| name)),
        "{names:?}"
    );
    apply_labels(labels, &mut scan.titles, &scan.playlists);
    scan.titles
}

fn audio_name(stream_id: Option<StreamId>, slot: u16, lang: &str, variant: &str) -> StreamLabel {
    StreamLabel {
        stream_id,
        stream_number: slot,
        stream_type: StreamLabelType::Audio,
        language: lang.into(),
        name: String::new(),
        purpose: LabelPurpose::Normal,
        qualifier: LabelQualifier::None,
        codec_hint: String::new(),
        variant: variant.into(),
    }
}

// `(PID, label)` of each audio track.
fn audio_labels(t: &DiscTitle) -> Vec<(u16, String)> {
    t.audio_streams()
        .map(|a| (a.pid, a.label.to_string()))
        .collect()
}

/// Two playlists share the long clip and each adds a short one of its own that reuses a PID
/// for another stream. The anchor's label for that PID stays with the anchor's short clip.
#[test]
fn an_anchor_label_does_not_reach_another_clips_stream_on_the_same_pid() {
    let vendor = [
        audio_name(None, 1, "eng", "Main"),
        audio_name(None, 2, "fra", "Dub"),
        audio_name(None, 3, "eng", "Commentary"),
    ];
    let feature: StnItem = (
        b"00010",
        7000,
        &[(0x1100, 0x83, "eng"), (0x1101, 0x81, "fra")],
    );
    let titles = titles_labelled(
        &[
            (
                "00800.mpls",
                &[feature, (b"00020", 60, &[(0x1103, 0x81, "eng")])],
            ),
            (
                "00801.mpls",
                &[feature, (b"00030", 60, &[(0x1103, 0x81, "spa")])],
            ),
        ],
        &vendor,
    );
    let anchor = audio_labels(&titles[0]);
    assert_eq!(
        anchor,
        [
            (0x1100, "(Main) Dolby TrueHD".to_string()),
            (0x1101, "(Dub) Dolby Digital 5.1".to_string()),
            (0x1103, "(Commentary) Dolby Digital 5.1".to_string()),
        ]
    );
    let other = audio_labels(&titles[1]);
    assert_eq!(
        other[..2],
        anchor[..2],
        "the shared clip's streams keep theirs"
    );
    assert_eq!(other[2], (0x1103, String::new()), "another clip's stream");
}

/// The longest PlayItem may list no usable stream: its title's streams come from the item
/// that does, and a label naming that clip binds to them.
#[test]
fn a_label_binds_by_the_clip_that_supplied_the_streams_not_the_longest_clip() {
    let id = |clip: &str| {
        Some(StreamId {
            clip_id: clip.into(),
            pid: 0x1100,
        })
    };
    let labels = [
        audio_name(id("00010"), 1, "eng", "Longest"),
        audio_name(id("00020"), 1, "eng", "Supplier"),
    ];
    let items: [StnItem; 2] = [
        (b"00010", 7000, &[]),
        (b"00020", 600, &[(0x1100, 0x81, "eng")]),
    ];
    let titles = titles_labelled(&[("00800.mpls", &items)], &labels);
    assert_eq!(
        audio_labels(&titles[0]),
        [(0x1100, "(Supplier) Dolby Digital 5.1".to_string())]
    );
}

/// A short intro in front of the feature does not name the feature's streams.
#[test]
fn a_label_binds_by_the_feature_clip_behind_a_short_intro() {
    let id = |clip: &str| {
        Some(StreamId {
            clip_id: clip.into(),
            pid: 0x1100,
        })
    };
    let labels = [
        audio_name(id("00010"), 1, "eng", "Intro"),
        audio_name(id("00020"), 1, "eng", "Feature"),
    ];
    let items: [StnItem; 2] = [
        (b"00010", 20, &[(0x1100, 0x81, "eng")]),
        (b"00020", 7000, &[(0x1100, 0x83, "eng")]),
    ];
    let titles = titles_labelled(&[("00800.mpls", &items)], &labels);
    assert_eq!(
        audio_labels(&titles[0]),
        [(0x1100, "(Feature) Dolby TrueHD".to_string())]
    );
}
