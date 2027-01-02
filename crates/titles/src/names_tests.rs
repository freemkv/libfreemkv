use super::*;
use crate::test_util::{audio_stream, video_stream};
use crate::{AudioStream, ColorSpace, FrameRate, Resolution, VideoStream};

fn audio(pid: u16, codec: Codec, channels: AudioChannels, language: &str) -> Stream {
    Stream::Audio(AudioStream {
        channels,
        language: language.into(),
        ..audio_stream(pid, codec)
    })
}

fn video() -> Stream {
    Stream::Video(VideoStream {
        resolution: Resolution::R2160p,
        hdr: HdrFormat::Hdr10,
        color_space: ColorSpace::Bt2020,
        ..video_stream(0x1011, Codec::Hevc)
    })
}

fn title_with(streams: Vec<Stream>) -> DiscTitle {
    DiscTitle {
        streams,
        ..DiscTitle::empty()
    }
}

#[test]
fn audio_channel_layouts_have_their_own_text() {
    for (ch, want) in [
        (AudioChannels::Mono, "1.0"),
        (AudioChannels::Stereo, "2.0"),
        (AudioChannels::Stereo21, "2.1"),
        (AudioChannels::Surround30, "3.0"),
        (AudioChannels::Surround31, "3.1"),
        (AudioChannels::Quad, "4.0"),
        (AudioChannels::Surround41, "4.1"),
        (AudioChannels::Surround50, "5.0"),
        (AudioChannels::Surround51, "5.1"),
        (AudioChannels::Surround60, "6.0"),
        (AudioChannels::Surround61, "6.1"),
        (AudioChannels::Surround70, "7.0"),
        (AudioChannels::Surround71, "7.1"),
    ] {
        assert_eq!(
            generate_audio_label(&Codec::Ac3, &ch, false),
            format!("Dolby Digital {want}")
        );
    }
}

#[test]
fn video_resolution_token_boundaries() {
    let tok = |w, h, i| generate_video_label(&Codec::Hevc, (w, h), i, &HdrFormat::Sdr, false);
    let name = Codec::Hevc.name();
    for (w, h, interlaced, want) in [
        (7680, 4320, false, "8K"),
        (7679, 4320, false, "4K"),
        (3840, 2160, false, "4K"),
        (1920, 1080, false, "1080p"),
        (1920, 1080, true, "1080i"),
        (1280, 720, false, "720p"),
        (720, 576, false, "576p"),
        (720, 576, true, "576i"),
        (720, 480, false, "480p"),
        (720, 480, true, "480i"),
        (640, 479, false, ""),
    ] {
        let want = if want.is_empty() {
            name.to_string()
        } else {
            format!("{name} {want}")
        };
        assert_eq!(tok(w, h, interlaced), want, "{w}x{h} i={interlaced}");
    }
}

#[test]
fn atmos_marker_only_rides_a_dolby_carrier() {
    let l = |c| generate_audio_label_atmos(&c, &AudioChannels::Surround71, false);
    assert_eq!(l(Codec::DtsHdMa), "DTS-HD Master Audio 7.1");
    assert_eq!(l(Codec::Dts), "DTS 7.1");
    assert_eq!(l(Codec::Ac3), "Dolby Digital 7.1");
}

#[test]
fn the_public_audio_codec_label_names_codec_and_channels() {
    assert_eq!(
        audio_codec_label(&Codec::Ac3, &AudioChannels::Surround51),
        "Dolby Digital 5.1"
    );
    assert_eq!(
        audio_codec_label(&Codec::DtsHdMa, &AudioChannels::Surround71),
        "DTS-HD Master Audio 7.1"
    );
}

// Generated labels come from the static table: the same text is one shared &'static str,
// never an allocation per stream, and the text is what the generators always produced.
#[test]
fn generated_labels_are_shared_static_text() {
    let a = generate_audio_label(&Codec::TrueHd, &AudioChannels::Surround71, false);
    let b = generate_audio_label(&Codec::TrueHd, &AudioChannels::Surround71, false);
    assert_eq!(a, "Dolby TrueHD 7.1");
    assert!(matches!(a, std::borrow::Cow::Borrowed(_)));
    assert!(
        std::ptr::eq(a.as_ref(), b.as_ref()),
        "label allocated per call"
    );
    let v1 = generate_video_label(&Codec::Hevc, (3840, 2160), false, &HdrFormat::Hdr10, false);
    let v2 = generate_video_label(&Codec::Hevc, (3840, 2160), false, &HdrFormat::Hdr10, false);
    assert!(std::ptr::eq(v1.as_ref(), v2.as_ref()));
    assert_eq!(
        v1,
        video_label_text(&Codec::Hevc, (3840, 2160), false, &HdrFormat::Hdr10, false)
    );
    assert_eq!(
        generate_audio_label(&Codec::Pgs, &AudioChannels::Stereo, false),
        ""
    );
}

#[test]
fn fill_defaults_generates_audio_label_when_empty() {
    let mut titles = vec![title_with(vec![audio(
        0x1100,
        Codec::TrueHd,
        AudioChannels::Surround71,
        "eng",
    )])];
    fill_defaults(&mut titles);
    if let Stream::Audio(a) = &titles[0].streams[0] {
        assert_eq!(a.label, "Dolby TrueHD 7.1");
    }
}

#[test]
fn fill_defaults_preserves_existing_audio_label() {
    let mut titles = vec![title_with(vec![Stream::Audio(AudioStream {
        channels: AudioChannels::Surround71,
        label: "Pre-set Atmos".into(),
        ..audio_stream(0x1100, Codec::TrueHd)
    })])];
    fill_defaults(&mut titles);
    if let Stream::Audio(a) = &titles[0].streams[0] {
        assert_eq!(a.label, "Pre-set Atmos");
    }
}

// Spec: fill_defaults must not clobber a pre-set video label
// (mirrors the audio contract above; mutate the is_empty() guard to
// `true` to see this go red).
#[test]
fn fill_defaults_preserves_existing_video_label() {
    let mut titles = vec![title_with(vec![Stream::Video(VideoStream {
        resolution: Resolution::R2160p,
        hdr: HdrFormat::Hdr10,
        color_space: ColorSpace::Bt2020,
        label: "Pre-set 4K HDR".into(),
        ..video_stream(0x1011, Codec::Hevc)
    })])];
    fill_defaults(&mut titles);
    if let Stream::Video(v) = &titles[0].streams[0] {
        assert_eq!(v.label, "Pre-set 4K HDR");
    } else {
        panic!("expected video stream");
    }
}

#[test]
fn fill_defaults_generates_video_label_with_hdr() {
    let mut titles = vec![title_with(vec![video()])];
    fill_defaults(&mut titles);
    if let Stream::Video(v) = &titles[0].streams[0] {
        assert!(v.label.contains("4K"), "expected 4K, got {}", v.label);
        assert!(v.label.contains("HDR10"), "expected HDR10, got {}", v.label);
    }
}

/// Spec: an interlaced resolution (`R*i`) must surface the "i" scan type
/// in the generated label, not a hardcoded "p". PAL DVD is 576i.
/// Mutation: hardcode "p" → 576i video mislabeled as 576p.
#[test]
fn fill_defaults_video_label_honors_interlaced_scan_type() {
    let interlaced = Stream::Video(VideoStream {
        resolution: Resolution::R576i,
        frame_rate: FrameRate::F25,
        color_space: ColorSpace::Bt470bg,
        ..video_stream(0x1011, Codec::Mpeg2)
    });
    let mut titles = vec![title_with(vec![interlaced])];
    fill_defaults(&mut titles);
    if let Stream::Video(v) = &titles[0].streams[0] {
        assert!(v.label.contains("576i"), "expected 576i, got {}", v.label);
        assert!(
            !v.label.contains("576p"),
            "must not say 576p, got {}",
            v.label
        );
    }

    let progressive = Stream::Video(VideoStream {
        resolution: Resolution::R576p,
        frame_rate: FrameRate::F25,
        color_space: ColorSpace::Bt470bg,
        ..video_stream(0x1011, Codec::Mpeg2)
    });
    let mut titles = vec![title_with(vec![progressive])];
    fill_defaults(&mut titles);
    if let Stream::Video(v) = &titles[0].streams[0] {
        assert!(v.label.contains("576p"), "expected 576p, got {}", v.label);
    }
}

/// Spec: `generate_audio_label` uses full marketing names, not abbreviations.
/// Mutation: use "DD" instead of "Dolby Digital" → abbreviated name returned.
#[test]
fn generate_audio_label_all_codecs() {
    assert_eq!(
        generate_audio_label(&Codec::TrueHd, &AudioChannels::Surround51, false),
        "Dolby TrueHD 5.1"
    );
    assert_eq!(
        generate_audio_label(&Codec::Ac3, &AudioChannels::Surround51, false),
        "Dolby Digital 5.1"
    );
    assert_eq!(
        generate_audio_label(&Codec::Ac3Plus, &AudioChannels::Surround51, false),
        "Dolby Digital Plus 5.1"
    );
    assert_eq!(
        generate_audio_label(&Codec::DtsHdMa, &AudioChannels::Surround51, false),
        "DTS-HD Master Audio 5.1"
    );
    assert_eq!(
        generate_audio_label(&Codec::DtsHdHr, &AudioChannels::Surround51, false),
        "DTS-HD High Resolution 5.1"
    );
    assert_eq!(
        generate_audio_label(&Codec::Dts, &AudioChannels::Surround51, false),
        "DTS 5.1"
    );
    assert_eq!(
        generate_audio_label(&Codec::Lpcm, &AudioChannels::Surround51, false),
        "LPCM 5.1"
    );
}

/// Spec: Unknown codec → empty string (never "?", never panic).
/// Mutation: return "Unknown" for unrecognized codecs → non-empty string.
#[test]
fn generate_audio_label_unknown_codec_empty() {
    assert_eq!(
        generate_audio_label(&Codec::Pgs, &AudioChannels::Surround51, false),
        ""
    );
}

/// Spec: Unknown channel layout → codec name only (no channel suffix).
/// Mutation: append " Unknown" for unrecognized channels → spurious suffix.
#[test]
fn generate_audio_label_unknown_channels_no_suffix() {
    assert_eq!(
        generate_audio_label(&Codec::Ac3, &AudioChannels::Unknown, false),
        "Dolby Digital"
    );
}

/// Spec: all channel layouts produce the documented string suffixes.
/// Mutation: swap any two (e.g. Mono/Stereo) → wrong descriptor rendered.
#[test]
fn generate_audio_label_all_channel_layouts() {
    let f = |ch| generate_audio_label(&Codec::Ac3, ch, false);
    assert_eq!(f(&AudioChannels::Mono), "Dolby Digital 1.0");
    assert_eq!(f(&AudioChannels::Stereo), "Dolby Digital 2.0");
    assert_eq!(f(&AudioChannels::Surround51), "Dolby Digital 5.1");
    assert_eq!(f(&AudioChannels::Surround71), "Dolby Digital 7.1");
}

// ── generate_video_label hardening: secondary Dolby Vision stream gets "Dolby Vision EL",
// every other HDR format on a secondary stream gets no label.
#[test]
fn generate_video_label_secondary_dolby_vision_el() {
    assert_eq!(
        generate_video_label(
            &Codec::Hevc,
            (3840, 2160),
            false,
            &HdrFormat::DolbyVision,
            true
        ),
        "Dolby Vision EL"
    );
    // Every other HDR format on a secondary stream: empty, not text.
    assert_eq!(
        generate_video_label(&Codec::Hevc, (3840, 2160), false, &HdrFormat::Hdr10, true),
        ""
    );
}

// Spec: 480 lines is the SD floor — height exactly 480 must get the "480p"/"480i" token,
// not the empty-resolution case.
#[test]
fn generate_video_label_480_boundary() {
    let label = generate_video_label(&Codec::Mpeg2, (0, 480), false, &HdrFormat::Sdr, false);
    assert!(
        label.contains("480p"),
        "h == 480 must resolve to 480p, got {label:?}"
    );
}

// Spec: SDR is the unmarked default — must never appear as a token (only non-SDR formats
// get an explicit tag).
#[test]
fn generate_video_label_sdr_produces_no_hdr_token() {
    assert_eq!(
        generate_video_label(&Codec::Hevc, (1920, 1080), false, &HdrFormat::Sdr, false),
        "HEVC 1080p"
    );
}

// Spec: the Atmos-aware variant folds "Atmos" into the codec brand for TrueHD/DD+ carriers.
#[test]
fn generate_audio_label_atmos_folds_brand() {
    assert_eq!(
        generate_audio_label_atmos(&Codec::TrueHd, &AudioChannels::Surround71, false),
        "Dolby TrueHD Atmos 7.1"
    );
    assert_eq!(
        generate_audio_label_atmos(&Codec::Ac3Plus, &AudioChannels::Surround51, false),
        "Dolby Digital Plus Atmos 5.1"
    );
}

// Spec: every disc-audio codec has a full marketing name, including lossy PC-container
// codecs.
#[test]
fn generate_audio_label_covers_pc_container_codecs() {
    assert_eq!(
        generate_audio_label(&Codec::Aac, &AudioChannels::Stereo, false),
        "AAC 2.0"
    );
    assert_eq!(
        generate_audio_label(&Codec::Mp2, &AudioChannels::Stereo, false),
        "MPEG Audio 2.0"
    );
    assert_eq!(
        generate_audio_label(&Codec::Mp3, &AudioChannels::Stereo, false),
        "MP3 2.0"
    );
    assert_eq!(
        generate_audio_label(&Codec::Flac, &AudioChannels::Stereo, false),
        "FLAC 2.0"
    );
    assert_eq!(
        generate_audio_label(&Codec::Opus, &AudioChannels::Stereo, false),
        "Opus 2.0"
    );
}
