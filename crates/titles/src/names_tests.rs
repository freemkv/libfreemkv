use super::*;
use crate::cicp::{cicp_for_color_space, color_space_from_primaries};
use crate::test_util::{audio_stream, video_stream};
use crate::{AudioStream, ColorSpace, FrameRate, SampleRate};

#[test]
fn audio_labels_name_the_codec_in_full() {
    for (codec, secondary, want) in [
        (Codec::TrueHd, false, "Dolby TrueHD 5.1"),
        (Codec::Ac3, false, "Dolby Digital 5.1"),
        (Codec::Ac3Plus, false, "Dolby Digital Plus 5.1"),
        (Codec::DtsHdMa, false, "DTS-HD Master Audio 5.1"),
        (Codec::DtsHdHr, false, "DTS-HD High Resolution 5.1"),
        (Codec::DtsHdHr, true, "DTS Express 5.1"),
        (Codec::Dts, false, "DTS 5.1"),
        (Codec::Lpcm, false, "LPCM 5.1"),
        (Codec::Aac, false, "AAC 5.1"),
        (Codec::Mp2, false, "MPEG Audio 5.1"),
        (Codec::Mp3, false, "MP3 5.1"),
        (Codec::Flac, false, "FLAC 5.1"),
        (Codec::Opus, false, "Opus 5.1"),
        // No audio codec: no label.
        (Codec::Pgs, false, ""),
    ] {
        let channels = AudioChannels::Surround51;
        assert_eq!(generate_audio_label(&codec, &channels, secondary), want);
        if !secondary {
            assert_eq!(audio_codec_label(&codec, &channels), want);
        }
    }
}

#[test]
fn audio_channel_layouts_have_their_own_text() {
    for (ch, want) in [
        (AudioChannels::Mono, "Dolby Digital 1.0"),
        (AudioChannels::Stereo, "Dolby Digital 2.0"),
        (AudioChannels::Stereo21, "Dolby Digital 2.1"),
        (AudioChannels::Surround30, "Dolby Digital 3.0"),
        (AudioChannels::Surround31, "Dolby Digital 3.1"),
        (AudioChannels::Quad, "Dolby Digital 4.0"),
        (AudioChannels::Surround41, "Dolby Digital 4.1"),
        (AudioChannels::Surround50, "Dolby Digital 5.0"),
        (AudioChannels::Surround51, "Dolby Digital 5.1"),
        (AudioChannels::Surround60, "Dolby Digital 6.0"),
        (AudioChannels::Surround61, "Dolby Digital 6.1"),
        (AudioChannels::Surround70, "Dolby Digital 7.0"),
        (AudioChannels::Surround71, "Dolby Digital 7.1"),
        (AudioChannels::Unknown, "Dolby Digital"),
    ] {
        assert_eq!(generate_audio_label(&Codec::Ac3, &ch, false), want);
    }
}

#[test]
fn atmos_marker_only_rides_a_dolby_carrier() {
    for (codec, want) in [
        (Codec::TrueHd, "Dolby TrueHD Atmos 7.1"),
        (Codec::Ac3Plus, "Dolby Digital Plus Atmos 7.1"),
        (Codec::DtsHdMa, "DTS-HD Master Audio 7.1"),
        (Codec::Dts, "DTS 7.1"),
        (Codec::Ac3, "Dolby Digital 7.1"),
    ] {
        let label = generate_audio_label_atmos(&codec, &AudioChannels::Surround71, false);
        assert_eq!(label, want);
    }
}

// SDR is the unmarked default, and only Dolby Vision names a secondary stream.
#[test]
fn video_labels_name_codec_resolution_and_hdr() {
    use HdrFormat::{DolbyVision, Hdr10, Hdr10Plus, Hlg, Sdr};
    for (resolution, hdr, secondary, want) in [
        (Resolution::R4320p, Sdr, false, "HEVC 8K"),
        (Resolution::R2160p, Sdr, false, "HEVC 4K"),
        (Resolution::R1080p, Sdr, false, "HEVC 1080p"),
        (Resolution::R1080i, Sdr, false, "HEVC 1080i"),
        (Resolution::R720p, Sdr, false, "HEVC 720p"),
        (Resolution::R576p, Sdr, false, "HEVC 576p"),
        (Resolution::R576i, Sdr, false, "HEVC 576i"),
        (Resolution::R480p, Sdr, false, "HEVC 480p"),
        (Resolution::R480i, Sdr, false, "HEVC 480i"),
        (Resolution::Unknown, Sdr, false, "HEVC"),
        (Resolution::Unknown, Hlg, false, "HEVC HLG"),
        (Resolution::R2160p, Hdr10, false, "HEVC 4K HDR10"),
        (Resolution::R2160p, Hdr10Plus, false, "HEVC 4K HDR10+"),
        (
            Resolution::R2160p,
            DolbyVision,
            false,
            "HEVC 4K Dolby Vision",
        ),
        (Resolution::R2160p, DolbyVision, true, "Dolby Vision EL"),
        (Resolution::R2160p, Hdr10, true, ""),
    ] {
        let video = VideoStream {
            resolution,
            hdr,
            secondary,
            ..video_stream(0x1011, Codec::Hevc)
        };
        assert_eq!(video_label(&video), want, "{resolution} {hdr}");
    }
}

// The same text is one shared `&'static str`, never an allocation per stream.
#[test]
fn generated_labels_are_shared_static_text() {
    let audio = || generate_audio_label(&Codec::TrueHd, &AudioChannels::Surround71, false);
    let video = || video_label(&video_stream(0x1011, Codec::Hevc));
    for (a, b) in [(audio(), audio()), (video(), video())] {
        assert!(matches!(a, Cow::Borrowed(_)));
        assert!(std::ptr::eq(a.as_ref(), b.as_ref()), "{a}");
    }
}

#[test]
fn fill_defaults_names_only_streams_without_a_label() {
    let audio = |label: &'static str| {
        Stream::Audio(AudioStream {
            channels: AudioChannels::Surround71,
            label: label.into(),
            ..audio_stream(0x1100, Codec::TrueHd)
        })
    };
    let video = |label: &'static str| {
        Stream::Video(VideoStream {
            label: label.into(),
            ..video_stream(0x1011, Codec::Hevc)
        })
    };
    let mut titles = [DiscTitle {
        streams: vec![audio(""), audio("Pre-set"), video(""), video("Pre-set 4K")],
        ..DiscTitle::empty()
    }];
    fill_defaults(&mut titles);
    let label = |s: &Stream| match s {
        Stream::Audio(a) => a.label.to_string(),
        Stream::Video(v) => v.label.to_string(),
        Stream::Subtitle(_) => unreachable!(),
    };
    let named: Vec<_> = titles[0].streams.iter().map(label).collect();
    let want = ["Dolby TrueHD 7.1", "Pre-set", "HEVC 1080p", "Pre-set 4K"];
    assert_eq!(named, want);
}

/// Each value is stored as its text and read back from it; any other text is the last value.
fn assert_texts<T>(rows: &[(T, &str)])
where
    T: Copy + PartialEq + std::fmt::Debug + std::fmt::Display + std::str::FromStr<Err = ()>,
{
    for &(value, text) in rows {
        assert_eq!(value.to_string(), text);
        assert_eq!(text.parse::<T>(), Ok(value));
    }
    let unknown = rows.last().map(|row| row.0);
    assert_eq!("nonsense".parse::<T>().ok(), unknown);
}

// These texts are in the files of earlier versions.
#[test]
fn the_stored_text_of_every_stream_property() {
    assert_texts(&[
        (Resolution::R480i, "480i"),
        (Resolution::R480p, "480p"),
        (Resolution::R576i, "576i"),
        (Resolution::R576p, "576p"),
        (Resolution::R720p, "720p"),
        (Resolution::R1080i, "1080i"),
        (Resolution::R1080p, "1080p"),
        (Resolution::R2160p, "2160p"),
        (Resolution::R4320p, "4320p"),
        (Resolution::Unknown, "unknown"),
    ]);
    assert_texts(&[
        (FrameRate::F23_976, "23.976"),
        (FrameRate::F24, "24"),
        (FrameRate::F25, "25"),
        (FrameRate::F29_97, "29.97"),
        (FrameRate::F30, "30"),
        (FrameRate::F50, "50"),
        (FrameRate::F59_94, "59.94"),
        (FrameRate::F60, "60"),
        (FrameRate::Unknown, "unknown"),
    ]);
    assert_texts(&[
        (AudioChannels::Mono, "mono"),
        (AudioChannels::Stereo, "stereo"),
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
        (AudioChannels::Unknown, "unknown"),
    ]);
    assert_texts(&[
        (SampleRate::S44_1, "44.1kHz"),
        (SampleRate::S48, "48kHz"),
        (SampleRate::S88_2, "88.2kHz"),
        (SampleRate::S96, "96kHz"),
        (SampleRate::S176_4, "176.4kHz"),
        (SampleRate::S192, "192kHz"),
        (SampleRate::S48_96, "48/96kHz"),
        (SampleRate::S48_192, "48/192kHz"),
        (SampleRate::Unknown, "unknown"),
    ]);
}

// Display name and stored id, each of which reads back.
#[test]
fn the_name_and_the_id_of_every_codec() {
    for (codec, name, id) in [
        (Codec::Hevc, "HEVC", "hevc"),
        (Codec::H264, "H.264", "h264"),
        (Codec::Vc1, "VC-1", "vc1"),
        (Codec::Mpeg2, "MPEG-2", "mpeg2"),
        (Codec::Mpeg1, "MPEG-1", "mpeg1"),
        (Codec::Av1, "AV1", "av1"),
        (Codec::TrueHd, "TrueHD", "truehd"),
        (Codec::DtsHdMa, "DTS-HD MA", "dtshd_ma"),
        (Codec::DtsHdHr, "DTS-HD HR", "dtshd_hr"),
        (Codec::Dts, "DTS", "dts"),
        (Codec::Ac3, "AC-3", "ac3"),
        (Codec::Ac3Plus, "EAC-3", "eac3"),
        (Codec::Lpcm, "LPCM", "lpcm"),
        (Codec::Aac, "AAC", "aac"),
        (Codec::Mp2, "MP2", "mp2"),
        (Codec::Mp3, "MP3", "mp3"),
        (Codec::Flac, "FLAC", "flac"),
        (Codec::Opus, "Opus", "opus"),
        (Codec::Pgs, "PGS", "pgs"),
        (Codec::DvdSub, "DVD Subtitle", "dvdsub"),
        (Codec::Srt, "SRT", "srt"),
        (Codec::Ssa, "SSA", "ssa"),
        (Codec::Unknown(0), "Unknown", "unknown"),
    ] {
        assert_eq!((codec.name(), codec.id()), (name, id));
        assert_eq!(codec.to_string(), name);
        for text in [name, id] {
            assert_eq!(text.parse::<Codec>(), Ok(codec), "{text}");
        }
    }
}

// As for a codec; a colour space also has its numbers (matrix, transfer, primaries, range).
#[test]
fn the_name_and_the_id_of_every_hdr_format_and_colour_space() {
    for (hdr, name, id) in [
        (HdrFormat::Sdr, "SDR", "sdr"),
        (HdrFormat::Hdr10, "HDR10", "hdr10"),
        (HdrFormat::Hdr10Plus, "HDR10+", "hdr10+"),
        (HdrFormat::DolbyVision, "Dolby Vision", "dv"),
        (HdrFormat::Hlg, "HLG", "hlg"),
    ] {
        assert_eq!((hdr.name(), hdr.id()), (name, id));
        assert_eq!(hdr.to_string(), name);
        for text in [name, id] {
            assert_eq!(text.parse::<HdrFormat>(), Ok(hdr), "{text}");
        }
    }
    assert_eq!("unknown".parse::<HdrFormat>(), Err(()));
    for (space, name, id, numbers) in [
        (ColorSpace::Bt709, "BT.709", "bt709", (1, 1, 1, 1)),
        (ColorSpace::Bt2020, "BT.2020", "bt2020", (9, 14, 9, 1)),
        (ColorSpace::Bt470bg, "BT.470BG", "bt470bg", (5, 5, 5, 1)),
        (
            ColorSpace::Smpte170m,
            "SMPTE 170M",
            "smpte170m",
            (6, 6, 6, 1),
        ),
        (ColorSpace::Unknown, "", "unknown", (2, 2, 2, 1)),
    ] {
        assert_eq!((space.name(), space.id()), (name, id));
        assert_eq!(space.to_string(), name);
        for text in [name, id] {
            assert_eq!(text.parse::<ColorSpace>(), Ok(space), "{text}");
        }
        assert_eq!(cicp_for_color_space(space), numbers, "{id}");
        assert_eq!(color_space_from_primaries(numbers.2), space, "{id}");
    }
}

#[test]
fn a_chapter_is_named_by_its_number() {
    let chapters = crate::numbered_chapters((0..42).map(f64::from));
    assert_eq!(chapters[0].name, "1");
    assert_eq!(chapters[41].name, "42");
}
