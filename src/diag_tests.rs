use super::*;
use crate::test_util::parts::clip;
// Needed only by the tests: the production code in this file no longer names
// these types directly, since the local channel/sample-rate duplicates were
// deleted in favour of the canonical accessors.
use crate::disc::{AudioChannels, SampleRate};

// The main-feature decision row must NAME the comparator's real sort keys, not a restated
// (driftable) copy.
#[test]
fn main_feature_reason_names_the_comparators_real_keys() {
    use crate::disc::{Disc, DiscTitle};

    let sized = |size_bytes: u64, n_clips: usize| DiscTitle {
        size_bytes,
        clips: (0..n_clips)
            .map(|i| clip(&format!("{i:05}"), 0, 0))
            .collect(),
        ..DiscTitle::empty()
    };
    // A 40-clip 8 GB title beats a 1-clip 1 GB title: the comparator's primary
    // key among disc-fitting titles is LARGEST SIZE, not "fewest clips" (the
    // drifted string described a rule the comparator does not implement).
    let many_clips_big = sized(8_000_000_000, 40);
    let one_clip_small = sized(1_000_000_000, 1);
    assert_eq!(
        Disc::canonical_title_order(&many_clips_big, &one_clip_small, 25_000_000_000),
        std::cmp::Ordering::Less,
        "largest size wins regardless of clip count"
    );

    let reason = main_feature_reason();
    assert!(
        !reason.contains("clips"),
        "the reason must not advertise a clip-count key the comparator dropped: {reason}"
    );
    // Equal-size seamless siblings (issue #45) are split ONLY by the final
    // lowest-playlist-id key, so the reason must name it.
    let sibling = |playlist_id: u16| DiscTitle {
        playlist_id,
        ..sized(8_000_000_000, 1)
    };
    assert_eq!(
        Disc::canonical_title_order(&sibling(800), &sibling(808), 25_000_000_000),
        std::cmp::Ordering::Less,
        "the comparator's final key is lowest playlist id"
    );
    assert!(
        reason.ends_with(", lowest-playlist-id)"),
        "the final tiebreak must be named: {reason}"
    );
    assert_eq!(
        reason,
        "main_feature_order(nav-feature, authoring-feature, standalone, has-video, fits-disc, largest-size, longest, richest-audio, more-video, more-subs, lowest-playlist-id)",
        "the reason must name the selection keys (authoring, standalone-over-composite, and has-video gates, then the physical keys) in priority order"
    );
}

#[test]
fn tv_system() {
    assert_eq!(tv_system_str(FrameRate::F25), "PAL");
    assert_eq!(tv_system_str(FrameRate::F29_97), "NTSC");
    assert_eq!(tv_system_str(FrameRate::F50), "PAL");
    assert_eq!(tv_system_str(FrameRate::F23_976), "NTSC");
    assert_eq!(tv_system_str(FrameRate::F59_94), "NTSC");
}

#[test]
fn color_and_hdr() {
    assert_eq!(color_str(ColorSpace::Bt470bg), "BT.470BG");
    assert_eq!(color_str(ColorSpace::Bt2020), "BT.2020");
    assert_eq!(hdr_str(HdrFormat::Hdr10), "HDR10");
    assert_eq!(hdr_str(HdrFormat::DolbyVision), "DoVi");
    assert_eq!(hdr_str(HdrFormat::Sdr), "SDR");
}

/// Moved from the deleted local duplicates onto the canonical accessors,
/// with the Unknown case added — which is the whole point of the change.
#[test]
fn channel_count_matches_layout_and_is_zero_when_unknown() {
    assert_eq!(AudioChannels::Mono.count(), 1);
    assert_eq!(AudioChannels::Stereo.count(), 2);
    assert_eq!(AudioChannels::Surround51.count(), 6);
    assert_eq!(AudioChannels::Surround71.count(), 8);
    // The one that matters. This used to return 6, which is indistinguishable
    // from a real 5.1 track and left every caller responsible for checking
    // the variant first.
    assert_eq!(
        AudioChannels::Unknown.count(),
        0,
        "an unknown layout must not report a plausible channel count"
    );
}

#[test]
fn sample_rate_hz_values_and_zero_when_unknown() {
    assert_eq!(SampleRate::S48.hz(), 48000.0);
    assert_eq!(SampleRate::S96.hz(), 96000.0);
    assert_eq!(
        SampleRate::Unknown.hz(),
        0.0,
        "an unknown sample rate must not report a plausible 48 kHz"
    );
}
