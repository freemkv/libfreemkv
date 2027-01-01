use super::*;
use std::io::Cursor;

// Keyframe flags must survive a write→read round-trip for frames that carry a per-frame
// DURATION (the BlockGroup path). Regression test.
#[test]
fn keyframe_survives_roundtrip_for_duration_bearing_frames() {
    let v = VideoStream {
        pid: 0xE0,
        codec: Codec::Mpeg2,
        resolution: Resolution::R480i,
        frame_rate: crate::disc::FrameRate::F29_97,
        hdr: HdrFormat::Sdr,
        color_space: ColorSpace::Bt470bg,
        display_aspect: None,
        secondary: false,
        label: Default::default(),
        measured_cicp: None,
    };
    // ── BlockGroup path: every frame carries a duration (the MPEG-2 shape).
    let t = MkvTrack::video(&v);
    // Write through SharedWriter and call finish() so cluster sizes are back-patched
    // (the previous form skipped finish(), leaving sizes unwritten, so this test could
    // only byte-scan for a ReferenceBlock instead of parsing the real structure).
    use std::sync::{Arc, Mutex};
    let shared = Arc::new(Mutex::new(Cursor::new(Vec::new())));
    let mut muxer = MkvMuxer::new(SharedWriter(shared.clone()), &[t], None, 0.0, &[]).unwrap();
    let dur = Some(33_366_667u64);
    // I, then P, then B — decode order, all duration-bearing.
    muxer
        .write_frame(0, 0, true, &vec![0xAA; 188_459], dur, None)
        .unwrap();
    muxer
        .write_frame(0, 33_366_667, false, &vec![0xBB; 27_053], dur, None)
        .unwrap();
    muxer
        .write_frame(0, 66_733_334, false, &vec![0xCC; 4_096], dur, None)
        .unwrap();
    muxer.finish().unwrap();
    let data = shared.lock().unwrap().clone().into_inner();

    // Assert PER BLOCK: keyframe-ness in a BlockGroup is signalled by ABSENCE of
    // ReferenceBlock, so the I-frame must carry none and each non-keyframe exactly
    // one. A blanket presence check would pass a mutant that emits one on every block.
    let groups = all_block_groups(&data);
    assert_eq!(
        groups.len(),
        3,
        "three duration-bearing frames → three BlockGroups"
    );
    assert_eq!(
        groups[0].reference, None,
        "the I-frame BlockGroup must carry NO ReferenceBlock — that absence IS the keyframe signal"
    );
    // Offsets are relative to the referenced keyframe, in ticks. The keyframe
    // sits at tick 0 here, so each non-keyframe's offset is -(its own timestamp).
    for (i, g) in groups.iter().enumerate().skip(1) {
        let off = g
            .reference
            .unwrap_or_else(|| panic!("non-keyframe BlockGroup {i} must carry a ReferenceBlock"));
        assert_eq!(
            off,
            -(g.rel_ts as i64),
            "BlockGroup {i}: ReferenceBlock must point back to the keyframe at tick 0"
        );
    }
    // Inside a BlockGroup the 0x80 keyframe flag is reserved and MUST be 0 for
    // every block, keyframe or not — the signal lives in ReferenceBlock alone.
    for (i, g) in groups.iter().enumerate() {
        assert_eq!(
            g.flags & 0x80,
            0,
            "BlockGroup {i}: the SimpleBlock-only keyframe flag must be clear"
        );
    }

    let mut s = crate::mux::mkvstream::MkvStream::open(Cursor::new(data)).unwrap();
    let f0 = crate::pes::PesSource::read(&mut s).unwrap().unwrap();
    assert!(
        f0.keyframe,
        "BlockGroup I-frame must read back keyframe=true"
    );
    let f1 = crate::pes::PesSource::read(&mut s).unwrap().unwrap();
    assert!(
        !f1.keyframe,
        "BlockGroup P-frame must read back keyframe=false"
    );
    let f2 = crate::pes::PesSource::read(&mut s).unwrap().unwrap();
    assert!(
        !f2.keyframe,
        "BlockGroup B-frame must read back keyframe=false"
    );
}

/// SimpleBlock path (no per-frame duration) — the keyframe bit is
/// authoritative there and must keep round-tripping.
#[test]
fn keyframe_survives_roundtrip_for_simple_blocks() {
    let v = VideoStream {
        pid: 0xE0,
        codec: Codec::Mpeg2,
        resolution: Resolution::R480i,
        frame_rate: crate::disc::FrameRate::F29_97,
        hdr: HdrFormat::Sdr,
        color_space: ColorSpace::Bt470bg,
        display_aspect: None,
        secondary: false,
        label: Default::default(),
        measured_cicp: None,
    };
    let t = MkvTrack::video(&v);
    let mut muxer = MkvMuxer::new(Cursor::new(Vec::new()), &[t], None, 0.0, &[]).unwrap();
    muxer
        .write_frame(0, 0, true, &vec![0xAA; 188_459], None, None)
        .unwrap();
    muxer
        .write_frame(0, 33_366_667, false, &vec![0xBB; 27_053], None, None)
        .unwrap();
    let data = muxer.writer.into_inner();

    let mut s = crate::mux::mkvstream::MkvStream::open(Cursor::new(data)).unwrap();
    let f0 = crate::pes::PesSource::read(&mut s).unwrap().unwrap();
    assert!(
        f0.keyframe,
        "SimpleBlock keyframe must read back keyframe=true"
    );
    let f1 = crate::pes::PesSource::read(&mut s).unwrap().unwrap();
    assert!(
        !f1.keyframe,
        "SimpleBlock non-keyframe must read back keyframe=false"
    );
}

// End-to-end through the REAL MkvStream create/write/finish path: audio frames precede the
// first video frame, as the DVD pipeline produces.
#[test]
fn mkvstream_preserves_video_keyframe_after_audio_preroll() {
    let v = VideoStream {
        pid: 0xE0,
        codec: Codec::Mpeg2,
        resolution: Resolution::R480i,
        frame_rate: crate::disc::FrameRate::F29_97,
        hdr: HdrFormat::Sdr,
        color_space: ColorSpace::Bt470bg,
        display_aspect: None,
        secondary: false,
        label: Default::default(),
        measured_cicp: None,
    };
    let a = crate::disc::AudioStream {
        pid: 0xBD,
        codec: Codec::Ac3,
        channels: crate::disc::AudioChannels::Stereo,
        language: Default::default(),
        sample_rate: crate::disc::SampleRate::S48,
        secondary: false,
        purpose: crate::disc::LabelPurpose::Normal,
        label: Default::default(),
    };
    let mut title = crate::disc::DiscTitle::empty();
    title.streams.push(crate::disc::Stream::Video(v));
    title.streams.push(crate::disc::Stream::Audio(a));

    let dir = std::env::temp_dir()
        .join("fmkv-test-preroll")
        .join(format!("{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("preroll.mkv");
    let writer: Box<dyn crate::mux::WriteSeek + Send> =
        Box::new(std::fs::File::create(&path).unwrap());
    let mut s = crate::mux::mkvstream::MkvStream::create(writer, &title, None).unwrap();

    // 5 audio frames arrive first (realistic pre-video buffering).
    for i in 0..5u32 {
        let f = crate::pes::PesFrame {
            discard_padding_ns: 0,
            coding: None,
            source: None,
            track: 1,
            pts: i as i64 * 32_000_000,
            keyframe: false,
            data: vec![0xCC; 768],
            duration_ns: None,
        };
        crate::pes::PesSink::write(&mut s, &f).unwrap();
    }
    // Then the true video keyframe — duration-bearing, as MPEG-2 always is,
    // so it is written as a BlockGroup (where the keyframe bit is reserved).
    let vf = crate::pes::PesFrame {
        discard_padding_ns: 0,
        coding: None,
        source: None,
        track: 0,
        pts: 0,
        keyframe: true,
        data: vec![0xAA; 188_459],
        duration_ns: Some(33_366_667),
    };
    crate::pes::PesSink::write(&mut s, &vf).unwrap();
    crate::pes::PesSink::finish(&mut s).unwrap();
    drop(s);

    let f = std::fs::File::open(&path).unwrap();
    let mut r = crate::mux::mkvstream::MkvStream::open(f).unwrap();
    let f0 = crate::pes::PesSource::read(&mut r).unwrap().unwrap();
    assert_eq!(f0.track, 0, "first readback frame must be track 0 (video)");
    assert!(
        f0.keyframe,
        "video keyframe written with 5 audio frames ahead of it must read back keyframe=true"
    );
    for i in 0..5 {
        let audio = crate::pes::PesSource::read(&mut r)
            .unwrap()
            .expect("buffered audio must survive");
        assert_eq!(audio.track, 1);
        assert_eq!(audio.pts, i * 32_000_000);
        assert_eq!(audio.data, vec![0xCC; 768]);
    }
    assert!(
        crate::pes::PesSource::read(&mut r).unwrap().is_none(),
        "trigger frame must not be duplicated"
    );
    std::fs::remove_dir_all(&dir).ok();
}

// Anamorphic DVD: 720x576 PAL flagged 16:9 must write DisplayWidth/Height
// carrying the 16:9 DAR (1024x576), not square-pixel 720x576. Square-pixel
// (`display_aspect == None`) keeps display == pixel.
#[test]
fn video_track_anamorphic_display_aspect() {
    let base = VideoStream {
        pid: 0xE0,
        codec: Codec::Mpeg2,
        resolution: Resolution::R576i,
        frame_rate: crate::disc::FrameRate::F25,
        hdr: HdrFormat::Sdr,
        color_space: ColorSpace::Bt709,
        display_aspect: Some((16, 9)),
        secondary: false,
        label: Default::default(),
        measured_cicp: None,
    };
    let t = MkvTrack::video(&base);
    assert_eq!((t.pixel_width, t.pixel_height), (720, 576));
    assert_eq!(
        (t.display_width, t.display_height),
        (1024, 576),
        "16:9 anamorphic must emit a 16:9 DAR, not square-pixel 720x576"
    );

    let square = VideoStream {
        display_aspect: None,
        ..base
    };
    let t2 = MkvTrack::video(&square);
    assert_eq!(
        (t2.display_width, t2.display_height),
        (720, 576),
        "square pixels: display == pixel"
    );
}

/// Measured CICP from the bitstream must take precedence over the coarse
/// `color_space` enum. A BT.2020/PQ enum that would otherwise produce
/// (9,16,9) is overridden by a measured BT.709 triplet when present.
#[test]
fn measured_cicp_overrides_color_space_enum() {
    let base = VideoStream {
        pid: 0xE0,
        codec: Codec::Hevc,
        resolution: Resolution::R2160p,
        frame_rate: crate::disc::FrameRate::F24,
        hdr: HdrFormat::Hdr10, // enum/HDR path would force PQ transfer
        color_space: ColorSpace::Bt2020,
        display_aspect: None,
        secondary: false,
        label: Default::default(),
        measured_cicp: None,
    };

    // Without a measured triplet: enum + HDR → BT.2020nc / PQ / BT.2020.
    let t_enum = MkvTrack::video(&base);
    assert_eq!(
        (
            t_enum.colour_matrix,
            t_enum.colour_transfer,
            t_enum.colour_primaries
        ),
        (
            CICP_MATRIX_BT2020NC,
            CICP_TRANSFER_PQ,
            CICP_PRIMARIES_BT2020
        ),
        "enum fallback derives BT.2020/PQ"
    );

    // With a measured BT.709 triplet: the bitstream's value wins outright,
    // INCLUDING the transfer (the HDR override does not apply to measured).
    let measured = VideoStream {
        measured_cicp: Some(crate::disc::MeasuredCicp {
            matrix: CICP_MATRIX_BT709,
            transfer: CICP_TRANSFER_BT709,
            primaries: CICP_PRIMARIES_BT709,
            range: COLOUR_RANGE_LIMITED,
        }),
        ..base
    };
    let t = MkvTrack::video(&measured);
    assert_eq!(
        (t.colour_matrix, t.colour_transfer, t.colour_primaries),
        (CICP_MATRIX_BT709, CICP_TRANSFER_BT709, CICP_PRIMARIES_BT709),
        "measured CICP must override the enum, transfer included"
    );
}

/// Unknown colorimetry with no measured CICP and no HDR must emit CICP
/// "unspecified" (code point 2) for matrix/transfer/primaries — never 0 — so
/// the MKV sink agrees with the FVI sidecar (`Colour::from_color_space`).
#[test]
fn unknown_color_space_emits_unspecified_cicp() {
    let v = VideoStream {
        pid: 0xE0,
        codec: Codec::Hevc,
        resolution: Resolution::R1080p,
        frame_rate: crate::disc::FrameRate::F24,
        hdr: HdrFormat::Sdr,
        color_space: ColorSpace::Unknown,
        display_aspect: None,
        secondary: false,
        label: Default::default(),
        measured_cicp: None,
    };
    let t = MkvTrack::video(&v);
    assert_eq!(
        (
            t.colour_matrix,
            t.colour_transfer,
            t.colour_primaries,
            t.colour_range
        ),
        (
            CICP_MATRIX_UNSPECIFIED,
            CICP_TRANSFER_UNSPECIFIED,
            CICP_PRIMARIES_UNSPECIFIED,
            COLOUR_RANGE_LIMITED
        ),
        "Unknown colorimetry must emit CICP 'unspecified' (2), not 0"
    );
}

/// Helper: search for a 4-byte big-endian EBML ID in a byte slice.
fn find_id(data: &[u8], id: u32) -> Option<usize> {
    let bytes = id.to_be_bytes();
    // Determine how many leading zero bytes to skip
    let start = if bytes[0] != 0 {
        0
    } else if bytes[1] != 0 {
        1
    } else if bytes[2] != 0 {
        2
    } else {
        3
    };
    let needle = &bytes[start..];
    data.windows(needle.len()).position(|w| w == needle)
}

// Not written by the muxer: the tests assert its absence.
const DEFAULT_DECODED_FIELD_DURATION: u32 = 0x23_4E7A;

fn make_video_track() -> MkvTrack {
    MkvTrack {
        track_type: ebml::TRACK_TYPE_VIDEO,
        codec_id: ebml::CODEC_H264,
        language: "und".into(),
        name: String::new(),
        codec_private: Some(vec![0x00, 0x01, 0x02, 0x03]),
        is_default: true,
        is_forced: false,
        pixel_width: 1920,
        pixel_height: 1080,
        default_duration_ns: 41708333,
        display_width: 1920,
        display_height: 1080,
        colour_matrix: 0,
        colour_transfer: 0,
        colour_primaries: 0,
        colour_range: 0,
        interlaced: false,
        field_order: ebml::FIELD_ORDER_UNDETERMINED,
        sample_rate: 0.0,
        channels: 0,
        bit_depth: 0,
        dv_config: None,
        hdr10: None,
        mvc_params: None,
    }
}

fn make_audio_track() -> MkvTrack {
    MkvTrack {
        track_type: ebml::TRACK_TYPE_AUDIO,
        codec_id: ebml::CODEC_AC3,
        language: "eng".into(),
        name: "English".into(),
        codec_private: None,
        is_default: true,
        is_forced: false,
        pixel_width: 0,
        pixel_height: 0,
        default_duration_ns: 0,
        display_width: 0,
        display_height: 0,
        colour_matrix: 0,
        colour_transfer: 0,
        colour_primaries: 0,
        colour_range: 0,
        interlaced: false,
        field_order: ebml::FIELD_ORDER_UNDETERMINED,
        sample_rate: 48000.0,
        channels: 6,
        bit_depth: 0,
        dv_config: None,
        hdr10: None,
        mvc_params: None,
    }
}

fn audio_stream(codec: Codec) -> AudioStream {
    use crate::disc::{AudioChannels, LabelPurpose, SampleRate};
    AudioStream {
        pid: 0x1100,
        codec,
        channels: AudioChannels::Surround51,
        language: "eng".into(),
        sample_rate: SampleRate::S48,
        secondary: false,
        purpose: LabelPurpose::Normal,
        label: Default::default(),
    }
}

#[test]
fn lpcm_track_writes_bitdepth_24() {
    // 24-bit BE PCM is the default depth; without BitDepth players assume
    // 16-bit and decode noise. Check the element is actually written.
    let track = MkvTrack::audio(&audio_stream(Codec::Lpcm));
    assert_eq!(track.bit_depth, 24);
    let mut buf = Cursor::new(Vec::new());
    MkvMuxer::new(&mut buf, &[track], None, 0.0, &[]).unwrap();
    let bytes = buf.into_inner();
    // BitDepth (0x6264), size 1, value 24.
    assert!(
        bytes.windows(4).any(|w| w == [0x62, 0x64, 0x81, 24]),
        "BitDepth=24 element present"
    );
}

#[test]
fn lpcm_track_omits_codec_private() {
    // The LPCM parser's codec_private is BD re-mux metadata (channel_assignment);
    // A_PCM defines no CodecPrivate, so it must not reach the track header.
    let mut track = MkvTrack::audio(&audio_stream(Codec::Lpcm));
    track.codec_private = Some(vec![0x91]);
    let mut buf = Cursor::new(Vec::new());
    MkvMuxer::new(&mut buf, &[track], None, 0.0, &[]).unwrap();
    let bytes = buf.into_inner();
    assert!(
        !bytes.windows(2).any(|w| w == [0x63, 0xA2]),
        "no CodecPrivate"
    );
}

#[test]
fn dts_variants_map_to_registered_a_dts_codec_id() {
    // `A_DTS` is the sole registered ID for the whole DTS family; the `/MA` and
    // `/HR` suffixes aren't registered and break strict parsers, so every DTS
    // variant must emit plain `A_DTS`.
    for codec in [Codec::Dts, Codec::DtsHdMa, Codec::DtsHdHr] {
        let track = MkvTrack::audio(&audio_stream(codec));
        assert_eq!(
            track.codec_id, "A_DTS",
            "{codec:?} must map to registered codec ID A_DTS, got {}",
            track.codec_id
        );
    }
    // Sanity: the non-DTS variants keep their distinct IDs.
    assert_eq!(MkvTrack::audio(&audio_stream(Codec::Ac3)).codec_id, "A_AC3");
    assert_eq!(
        MkvTrack::audio(&audio_stream(Codec::TrueHd)).codec_id,
        "A_TRUEHD"
    );
}

#[test]
fn every_audio_codec_gets_its_own_registered_codec_id() {
    // A CodecID names the payload: falling through to A_AC3 for an unmatched codec
    // writes a track declaring AC-3 but carrying something else, which players refuse
    // or decode as noise. Every producible codec must map to its own registered ID.
    let table = [
        (Codec::Ac3, "A_AC3"),
        (Codec::Ac3Plus, "A_EAC3"),
        (Codec::TrueHd, "A_TRUEHD"),
        (Codec::Dts, "A_DTS"),
        (Codec::DtsHdHr, "A_DTS"),
        (Codec::DtsHdMa, "A_DTS"),
        (Codec::Lpcm, "A_PCM/INT/BIG"),
        (Codec::Aac, "A_AAC"),
        (Codec::Mp2, "A_MPEG/L2"),
        (Codec::Mp3, "A_MPEG/L3"),
        (Codec::Flac, "A_FLAC"),
        (Codec::Opus, "A_OPUS"),
    ];
    for (codec, want) in table {
        let got = MkvTrack::audio(&audio_stream(codec)).codec_id;
        assert_eq!(
            got, want,
            "{codec:?} must declare {want}, got {got} — a wrong CodecID \
                 mislabels the payload"
        );
    }
}

#[test]
fn every_video_codec_gets_its_own_registered_codec_id() {
    // Same defect class as the audio counterpart: the catch-all declared
    // V_MPEG2 for Codec::Mpeg1 and Codec::Av1, so an AV1 track was announced
    // to the decoder as MPEG-2 video.
    for (codec, want) in [
        (Codec::H264, "V_MPEG4/ISO/AVC"),
        (Codec::Hevc, "V_MPEGH/ISO/HEVC"),
        (Codec::Vc1, "V_MS/VFW/FOURCC"),
        (Codec::Mpeg2, "V_MPEG2"),
        (Codec::Mpeg1, "V_MPEG1"),
        (Codec::Av1, "V_AV1"),
    ] {
        let v = VideoStream {
            pid: 0xE0,
            codec,
            resolution: Resolution::R1080p,
            frame_rate: crate::disc::FrameRate::F24,
            hdr: HdrFormat::Sdr,
            color_space: ColorSpace::Bt709,
            display_aspect: None,
            secondary: false,
            label: Default::default(),
            measured_cicp: None,
        };
        let got = MkvTrack::video(&v).codec_id;
        assert_eq!(got, want, "{codec:?} must declare {want}, got {got}");
        assert_eq!(
            codec.kind(),
            crate::disc::CodecKind::Video,
            "{codec:?} is listed as video here but kind() disagrees"
        );
    }
}

#[test]
fn dolby_vision_config_profile7() {
    // dvcC for disc Profile 7 dual-layer: version 1.0, profile 7, all of
    // bl/el/rpu present. 24 bytes.
    let c = dolby_vision_config(7, 6, true, 0);
    assert_eq!(c.len(), 24);
    assert_eq!(c[0], 1); // dv_version_major
    assert_eq!(c[1], 0); // dv_version_minor
    // profile in the top 7 bits of byte 2
    assert_eq!(c[2] >> 1, 7, "dv_profile must be 7");
    // rpu/el/bl present flags in byte 3 (low 3 bits after level)
    assert_eq!(c[3] & 0b0000_0111, 0b0000_0111, "rpu+el+bl all present");
}

#[test]
fn mkv_writes_ebml_header() {
    let buf = Cursor::new(Vec::new());
    let tracks = [make_video_track()];
    let muxer = MkvMuxer::new(buf, &tracks, Some("Test"), 120.0, &[]).unwrap();
    let data = muxer.writer.into_inner();
    // EBML header element ID: 0x1A45DFA3
    assert!(data.len() >= 4);
    assert_eq!(&data[0..4], &[0x1A, 0x45, 0xDF, 0xA3]);
}

#[test]
fn mkv_writes_segment() {
    let buf = Cursor::new(Vec::new());
    let tracks = [make_video_track()];
    let muxer = MkvMuxer::new(buf, &tracks, None, 0.0, &[]).unwrap();
    let data = muxer.writer.into_inner();
    // Segment element ID: 0x18538067
    assert!(
        find_id(&data, ebml::SEGMENT).is_some(),
        "Segment element not found in output"
    );
}

/// FlagInterlaced is written up-front from the FIRST picture, then corrected
/// at finish() to the WHOLE-STREAM scan majority. A progressive leader on an
/// interlaced feature must not misrepresent the title: the header byte is
/// rewritten from progressive (2) to interlaced (1).
#[test]
fn flag_interlaced_is_patched_to_the_whole_stream_scan_majority() {
    use std::sync::{Arc, Mutex};
    let shared = Arc::new(Mutex::new(Cursor::new(Vec::new())));
    // make_video_track() writes the header PROGRESSIVE (interlaced=false).
    let mut muxer = MkvMuxer::new(
        SharedWriter(shared.clone()),
        &[make_video_track()],
        None,
        0.0,
        &[],
    )
    .unwrap();
    // One progressive leader picture, then three interlaced → majority
    // interlaced (2:1 the other way would stay progressive on a tie).
    muxer
        .write_frame_at(
            0,
            0,
            true,
            &[0x01, 0x02, 0x03],
            None,
            None,
            None,
            Some(crate::mux::codec::FieldOrder::Progressive),
        )
        .unwrap();
    for (i, pts) in [40_000_000i64, 80_000_000, 120_000_000].iter().enumerate() {
        muxer
            .write_frame_at(
                0,
                *pts,
                false,
                &[0x04, 0x05, i as u8],
                None,
                None,
                None,
                Some(crate::mux::codec::FieldOrder::Tff),
            )
            .unwrap();
    }
    muxer.finish().unwrap();
    let data = shared.lock().unwrap().clone().into_inner();

    // FlagInterlaced is written by hand as id(0x9A) size(0x81) value.
    let fi = data
        .windows(2)
        .position(|w| w == [ebml::FLAG_INTERLACED as u8, 0x81])
        .expect("FlagInterlaced element present");
    assert_eq!(
        data[fi + 2],
        ebml::INTERLACED_INTERLACED as u8,
        "the up-front progressive flag must be patched to interlaced by the majority"
    );
}

// An NTSC MPEG-2 track declares 29.97 up-front; soft-telecined film (3:2 pulldown: frames
// 3 and 2 fields long) measures 23.976 coded frames a second, and DefaultDuration is
// rewritten to agree with the frame count. Real 29.97 video keeps its value.
#[test]
fn mpeg2_default_duration_follows_the_measured_frame_period() {
    use std::sync::{Arc, Mutex};
    let field = 1_001_000_000_000i64 / 60_000;
    for (pulldown, want) in [(true, 41_708_333u64), (false, 33_366_666)] {
        let shared = Arc::new(Mutex::new(Cursor::new(Vec::new())));
        let mut track = make_video_track();
        track.codec_id = ebml::CODEC_MPEG2;
        track.codec_private = None;
        track.default_duration_ns = 33_366_666;
        let mut muxer =
            MkvMuxer::new(SharedWriter(shared.clone()), &[track], None, 0.0, &[]).unwrap();
        let mut pts = 0i64;
        for i in 0..240u32 {
            muxer
                .write_frame_at(
                    0,
                    pts,
                    i % 12 == 0,
                    &[0x01, i as u8],
                    None,
                    None,
                    None,
                    None,
                )
                .unwrap();
            let fields = if pulldown && i % 2 == 0 { 3 } else { 2 };
            pts += field * fields;
        }
        muxer.finish().unwrap();
        let data = shared.lock().unwrap().clone().into_inner();
        let body = track_entry_child_body(&data, ebml::DEFAULT_DURATION).unwrap();
        let got = body.iter().fold(0u64, |a, &b| (a << 8) | b as u64);
        assert_eq!(got, want, "pulldown {pulldown}");
    }
}

// A progressive leader on an interlaced MPEG-2 title leaves the reserved FieldOrder to be
// filled from the majority field order: TFF and BFF titles must not swap.
#[test]
fn reserved_field_order_follows_the_measured_majority() {
    use crate::mux::codec::FieldOrder;
    use std::sync::{Arc, Mutex};
    for (scan, want) in [
        (FieldOrder::Tff, ebml::FIELD_ORDER_TFF),
        (FieldOrder::Bff, ebml::FIELD_ORDER_BFF),
    ] {
        let shared = Arc::new(Mutex::new(Cursor::new(Vec::new())));
        let mut track = make_video_track();
        track.codec_id = ebml::CODEC_MPEG2;
        let mut muxer =
            MkvMuxer::new(SharedWriter(shared.clone()), &[track], None, 0.0, &[]).unwrap();
        let scans = [FieldOrder::Progressive, scan, scan, scan];
        for (i, scan) in scans.into_iter().enumerate() {
            let pts = i as i64 * 40_000_000;
            muxer
                .write_frame_at(
                    0,
                    pts,
                    i == 0,
                    &[1, 2, i as u8],
                    None,
                    None,
                    None,
                    Some(scan),
                )
                .unwrap();
        }
        muxer.finish().unwrap();
        let data = shared.lock().unwrap().clone().into_inner();
        let at = data
            .windows(2)
            .position(|w| w == [ebml::FIELD_ORDER as u8, 0x81])
            .expect("FieldOrder element present");
        assert_eq!(data[at + 2], want);
    }
}

#[test]
fn mkv_write_frame_creates_cluster() {
    let buf = Cursor::new(Vec::new());
    let tracks = [make_video_track()];
    let mut muxer = MkvMuxer::new(buf, &tracks, None, 60.0, &[]).unwrap();
    muxer
        .write_frame(0, 0, true, &[0xDE, 0xAD, 0xBE, 0xEF], None, None)
        .unwrap();
    let data = muxer.writer.into_inner();
    assert!(
        find_id(&data, ebml::CLUSTER).is_some(),
        "Cluster element not found after write_frame"
    );
}

// Frames dropped before the first cluster opens must be COUNTED, and the count must survive
// to `finish()`. Regression test.
#[test]
fn frames_dropped_before_first_cluster_are_counted() {
    let buf = Cursor::new(Vec::new());
    let tracks = [make_video_track()];
    let mut muxer = MkvMuxer::new(buf, &tracks, None, 60.0, &[]).unwrap();
    // Two non-keyframes arrive before any track-0 keyframe: no cluster can be
    // open, so both are dropped.
    muxer
        .write_frame(0, 0, false, &[0x01; 8], None, None)
        .unwrap();
    muxer
        .write_frame(0, 1_000_000, false, &[0x02; 8], None, None)
        .unwrap();
    assert_eq!(
        muxer.dropped_pre_cluster, 2,
        "both pre-cluster frames must be counted, not silently lost"
    );
    assert_eq!(muxer.frame_count, 0, "neither frame was written");
    // A keyframe then opens the cluster and is written; the drop count stands
    // so `finish()` can still report it.
    muxer
        .write_frame(0, 2_000_000, true, &[0x03; 8], None, None)
        .unwrap();
    assert_eq!(muxer.frame_count, 1);
    assert_eq!(
        muxer.dropped_pre_cluster, 2,
        "the drop count must survive to finish(), which reports it"
    );
    muxer
        .finish()
        .expect("a mux with one written frame succeeds");
}

#[test]
fn mkv_finish_writes_cues_element() {
    // finish() consumes self and flushes the writer, so use the
    // module-level SharedWriter to inspect the buffer afterwards.
    use std::sync::{Arc, Mutex};

    let shared = Arc::new(Mutex::new(Cursor::new(Vec::new())));
    let writer = SharedWriter(shared.clone());
    let tracks = [make_video_track()];
    let mut muxer = MkvMuxer::new(writer, &tracks, Some("Cue Test"), 60.0, &[]).unwrap();
    muxer
        .write_frame(0, 0, true, &[0x01, 0x02, 0x03], None, None)
        .unwrap();
    muxer.finish().unwrap();

    let data = shared.lock().unwrap().clone().into_inner();
    assert!(
        segment_children(&data)
            .iter()
            .any(|(id, _, _)| *id == ebml::CUES),
        "Cues element not found after finish()"
    );
    assert_eq!(parse_cues(&data).len(), 1);
}

// When no Cues element is written, the SeekHead must NOT retain a CUES entry that
// back-patches to a dangling offset; finish() Voids it.
#[test]
fn zero_cues_voids_seekhead_entry_no_dangling_pointer() {
    use std::sync::{Arc, Mutex};

    let shared = Arc::new(Mutex::new(Cursor::new(Vec::new())));
    let writer = SharedWriter(shared.clone());
    let tracks = [make_video_track()];
    let mut muxer = MkvMuxer::new(writer, &tracks, Some("NoCue"), 60.0, &[]).unwrap();
    muxer
        .write_frame(0, 0, true, &[0x01, 0x02, 0x03], None, None)
        .unwrap();
    // Force the zero-cue branch: drop every cue before finalizing.
    let recorded = muxer.seek_fixups.iter().find(|(id, _)| *id == ebml::CUES);
    // The entry is 21 bytes, and its value the last 8.
    let cues_entry_pos = recorded.expect("CUES seek entry recorded").1 + 8 - 21;
    muxer.cues.clear();
    muxer.finish().unwrap();

    let data = shared.lock().unwrap().clone().into_inner();

    // No Cues element is written.
    assert!(
        find_id(&data, ebml::CUES).is_none(),
        "no Cues element expected when there are zero cue points"
    );
    // The recorded CUES Seek entry was overwritten with a Void (0xEC) of the
    // remaining 19 bytes — it no longer begins a SEEK (0x4DBB) element.
    let entry = &data[cues_entry_pos as usize..cues_entry_pos as usize + 2];
    assert_eq!(
        entry,
        &[ebml::VOID as u8, 0x80 | 19],
        "CUES Seek entry must be Void(19), not a live Seek pointer"
    );

    // Defensively confirm no Seek entry's SeekPosition resolves to the (now
    // Tags/EOF) cues offset, and that the file still parses its real elements.
    assert!(
        find_id(&data, ebml::INFO).is_some() && find_id(&data, ebml::TRACKS).is_some(),
        "Info and Tracks must still be present and seekable"
    );

    // Suppressing the CUES fixup must suppress ONLY that one: the other Seek entries
    // still need back-patching to real offsets, or the SeekHead ships SeekPosition=0
    // for Info/Tracks — an index pointing at the Segment header, not the elements.
    let (_, seg_start) = locate_segment(&data);
    let entries = parse_seekhead(&data);
    for target in [ebml::INFO, ebml::TRACKS] {
        let pos = entries
            .iter()
            .find(|(id, _)| *id == target)
            .map(|(_, pos)| *pos)
            .unwrap_or_else(|| panic!("SeekHead must still name 0x{target:X}"));
        assert_ne!(pos, 0, "0x{target:X} SeekPosition must be back-patched");
        let mut cursor = Cursor::new(&data[seg_start + pos as usize..]);
        let (id, _, _) = ebml::read_element_header(&mut cursor).unwrap();
        assert_eq!(
            id, target,
            "0x{target:X} SeekPosition must resolve to that element"
        );
    }
}

#[test]
fn monotonic_ts_forces_strictly_increasing() {
    // First frame passes through unchanged.
    assert_eq!(monotonic_ts(None, 1000), 1000);
    // A repeated millisecond is nudged to prev+1.
    assert_eq!(monotonic_ts(Some(1000), 1000), 1001);
    // A backwards tick is nudged forward, never earlier.
    assert_eq!(monotonic_ts(Some(1001), 1000), 1002);
    // A genuine advance is left alone.
    assert_eq!(monotonic_ts(Some(1000), 1040), 1040);
    // Simulate a stream of audio PTS that round to dup/back-tick ms and
    // confirm the emitted sequence is strictly increasing.
    let raw = [1000i64, 1000, 1000, 999, 1032, 1032, 1064];
    let mut prev: Option<i64> = None;
    let mut out = Vec::new();
    for &p in &raw {
        let t = monotonic_ts(prev, p);
        out.push(t);
        prev = Some(t);
    }
    assert!(
        out.windows(2).all(|w| w[1] > w[0]),
        "not strictly monotonic: {out:?}"
    );
    assert_eq!(out, [1000, 1001, 1002, 1003, 1032, 1033, 1064]);
}

#[test]
fn block_ts_exempts_video_from_monotonic_nudge() {
    // VIDEO keeps its true PTS even when non-monotonic in storage order: a B-frame
    // whose PTS sits below the prior stored frame must NOT be nudged to prev+1ms
    // (that clobbering produced the "non monotonically increasing dts" decode flood).
    assert_eq!(
        block_ts(true, Some(1040), 1000),
        1000,
        "video B-frame PTS preserved"
    );
    assert_eq!(
        block_ts(true, Some(1000), 1000),
        1000,
        "video dup-ms PTS preserved"
    );
    // A realistic decode-order GOP (I, then B-frames dipping below it):
    // every value passes through untouched for video.
    let gop = [1000i64, 960, 920, 1080, 1040];
    let mut prev = None;
    let out: Vec<i64> = gop
        .iter()
        .map(|&p| {
            let t = block_ts(true, prev, p);
            prev = Some(t);
            t
        })
        .collect();
    assert_eq!(out, gop, "video timestamps must be left exactly as-is");

    // AUDIO/SUBTITLE still get the strictly-monotonic nudge — a same-ms
    // collision there is a real defect.
    assert_eq!(
        block_ts(false, Some(1000), 1000),
        1001,
        "audio dup-ms nudged"
    );
    assert_eq!(
        block_ts(false, Some(1001), 1000),
        1002,
        "subtitle back-tick nudged"
    );
}

// Regression for the second-video-track bug: a Dolby Vision EL is video but NOT track 0;
// the exemption must follow track TYPE.
#[test]
fn second_video_track_pts_not_clobbered() {
    // Main video at index 0, a Dolby-Vision-EL-style second video at index 1.
    let tracks = [make_video_track(), make_video_track()];
    let frames: Vec<(usize, i64, bool, Vec<u8>)> = [
        (0usize, 0i64, true),
        (1, 0, true),
        (1, 80_000_000, false),
        (1, 40_000_000, false),
    ]
    .into_iter()
    .map(|(t, pts, kf)| (t, pts, kf, vec![0x65, 1]))
    .collect();
    let (data, _) = mux_to_bytes(&tracks, &[], &frames);
    let abs: Vec<i64> = all_block_timestamps(&data)
        .iter()
        .map(|&(_, _, abs)| abs)
        .collect();
    assert_eq!(abs, [0, 0, 800, 400]);
}

#[test]
fn duplicate_audio_timestamps_are_written_rising() {
    let frames: Vec<(usize, i64, bool, Vec<u8>)> = [0usize, 1, 1, 1]
        .into_iter()
        .map(|t| (t, 0, t == 0, vec![0x0B, 0x77]))
        .collect();
    let (data, _) = mux_to_bytes(&[make_video_track(), make_audio_track()], &[], &frames);
    let abs: Vec<i64> = all_block_timestamps(&data)
        .iter()
        .map(|&(_, _, abs)| abs)
        .collect();
    assert_eq!(abs, [0, 0, 1, 2]);
}

// End-to-end regression: a large clip-boundary reset with an interleaved straggler audio
// frame, driven through the full muxer.
#[test]
fn clip_boundary_with_straggler_yields_monotonic_clusters() {
    let tracks = [make_video_track(), make_audio_track()];
    // ms→ns helper for readability.
    let ms = |m: i64| m * 1_000_000;
    let frames: Vec<(usize, i64, bool, Vec<u8>)> = vec![
        // Clip 1: video keyframes at 0s and 600s, audio alongside.
        (0, ms(0), true, vec![0x01; 16]),
        (1, ms(0), true, vec![0xA0; 8]),
        (0, ms(600_000), true, vec![0x02; 16]), // 600s kf
        (1, ms(600_000), true, vec![0xA1; 8]),
        // Clip 2: video keyframe RESETS to 0 (the -600s boundary).
        (0, ms(0), true, vec![0x03; 16]),
        // Straggler: clip 1's tail audio (≈599.5s) arrives interleaved AFTER
        // the reset — the exact frame class that caused the ratchet.
        (1, ms(599_500), true, vec![0xA2; 8]),
        // Clip 2 continues: audio at 0, video keyframe at 5s.
        (1, ms(0), true, vec![0xA3; 8]),
        (0, ms(5_000), true, vec![0x04; 16]), // clip2 + 5s
    ];
    let (data, frame_count) = mux_to_bytes(&tracks, &[], &frames);
    assert_eq!(frame_count, 8, "all frames written (none dropped)");

    // Clusters are VIDEO-keyframe-driven, so they track the (rebased) video
    // timeline only — the lagging audio straggler never opens a cluster.
    // CLUSTER timestamps are in TimestampScale TICKS (0.1 ms).
    let tick = |ms: i64| ms * 1_000_000 / TIMESTAMP_SCALE_NS; // ms → ticks
    let clusters = find_clusters(&data);
    let ts: Vec<u64> = clusters.iter().map(|&(_, _, t)| t).collect();
    assert!(!ts.is_empty(), "expected clusters");
    // Cluster timestamps must be monotonic non-decreasing (the boundary is
    // rebased by VIDEO; no back-dated cluster, no non-monotonic band).
    assert!(
        ts.windows(2).all(|w| w[1] >= w[0]),
        "cluster timestamps must be monotonic, got {ts:?}"
    );
    let max = *ts.iter().max().unwrap() as i64;
    // Timeline reaches past the boundary (clip 2 present): ≥ ~600s.
    assert!(
        max >= tick(600_000),
        "timeline must span past the boundary, got {max} ticks"
    );
    // And does NOT ratchet beyond clip1+clip2 (~605s), within a 1 s tolerance.
    assert!(
        max < tick(606_000),
        "no ratchet: max cluster ts {max} ticks must stay within 1 s of 605 s"
    );
}

// Regression for the hardcoded-track-0 epoch driver: M2TS/PMT may list audio before video,
// so the driver must follow PRIMARY VIDEO, not index 0.
#[test]
fn epoch_driver_follows_primary_video_not_index_zero() {
    // Audio FIRST (index 0), video SECOND (index 1) — the M2TS/PMT ordering.
    let tracks = [make_audio_track(), make_video_track()];
    // The muxer must pick track 1 (first video) as the epoch driver.
    {
        let buf = Cursor::new(Vec::new());
        let mux = MkvMuxer::new(buf, &tracks, None, 0.0, &[]).unwrap();
        assert_eq!(
            mux.primary_video_track,
            Some(1),
            "primary video must be the first VIDEO track (index 1), not 0"
        );
    }
    let ms = |m: i64| m * 1_000_000;
    // Track 0 = AUDIO, track 1 = VIDEO. Same clip-boundary + straggler shape
    // as clip_boundary_with_straggler_yields_monotonic_clusters, but with the
    // video at index 1.
    let frames: Vec<(usize, i64, bool, Vec<u8>)> = vec![
        (1, ms(0), true, vec![0x01; 16]),       // video kf 0s
        (0, ms(0), true, vec![0xA0; 8]),        // audio 0s
        (1, ms(600_000), true, vec![0x02; 16]), // video kf 600s
        (0, ms(600_000), true, vec![0xA1; 8]),  // audio 600s
        // Clip 2: video keyframe RESETS to 0 (the -600s boundary).
        (1, ms(0), true, vec![0x03; 16]),
        // Straggler: clip 1's tail audio arrives interleaved after the reset.
        (0, ms(599_500), true, vec![0xA2; 8]),
        (0, ms(0), true, vec![0xA3; 8]),      // clip2 audio at 0
        (1, ms(5_000), true, vec![0x04; 16]), // clip2 + 5s video kf
    ];
    let (data, frame_count) = mux_to_bytes(&tracks, &[], &frames);
    assert_eq!(frame_count, 8, "all frames written (none dropped)");

    let tick = |ms: i64| ms * 1_000_000 / TIMESTAMP_SCALE_NS;
    let clusters = find_clusters(&data);
    let ts: Vec<u64> = clusters.iter().map(|&(_, _, t)| t).collect();
    assert!(!ts.is_empty(), "expected clusters");
    assert!(
        ts.windows(2).all(|w| w[1] >= w[0]),
        "cluster timestamps must be monotonic, got {ts:?}"
    );
    let max = *ts.iter().max().unwrap() as i64;
    // Timeline reaches past the boundary (clip 2 present): ≥ ~600s.
    assert!(
        max >= tick(600_000),
        "timeline must span past the boundary, got {max} ticks"
    );
    // Must NOT ratchet far beyond clip1+clip2 (~605s). With the bug (audio
    // index 0 driving epochs) the lagging-audio straggler ratchets the
    // frontier and inflates the timeline well past this bound.
    assert!(
        max < tick(606_000),
        "no ratchet: max cluster ts {max} ticks must stay within 1 s of 605 s"
    );
}

// A Dolby Vision EL (second video track) must not drive epochs: its old-clip
// straggler after a seam would advance the frontier and open a spurious epoch.
#[test]
fn dv_enhancement_layer_straggler_does_not_open_a_spurious_epoch() {
    let tracks = [make_video_track(), make_video_track()];
    let ms = |m: i64| m * 1_000_000;
    let frames: Vec<(usize, i64, bool, Vec<u8>)> = vec![
        (0, ms(0), true, vec![0x01; 16]),
        (1, ms(0), true, vec![0xB0; 8]),
        (0, ms(600_000), true, vec![0x02; 16]),
        (1, ms(600_000), true, vec![0xB1; 8]),
        // Clip 2: BL resets to 0, then clip 1's EL tail straggles in.
        (0, ms(0), true, vec![0x03; 16]),
        (1, ms(599_500), true, vec![0xB2; 8]),
        (1, ms(0), true, vec![0xB3; 8]),
        (0, ms(5_000), true, vec![0x04; 16]),
    ];
    let (data, frame_count) = mux_to_bytes(&tracks, &[], &frames);
    assert_eq!(frame_count, 8, "all frames written (none dropped)");
    let tick = |ms: i64| ms * 1_000_000 / TIMESTAMP_SCALE_NS;
    let ts: Vec<u64> = find_clusters(&data).iter().map(|&(_, _, t)| t).collect();
    assert!(ts.windows(2).all(|w| w[1] >= w[0]), "monotonic, got {ts:?}");
    let max = *ts.iter().max().unwrap() as i64;
    assert!(max >= tick(600_000), "timeline spans the seam, got {max}");
    assert!(
        max < tick(606_000),
        "EL straggler must not ratchet the timeline, got {max} ticks"
    );
}

#[test]
fn mkv_multiple_tracks() {
    let tracks = [make_video_track(), make_audio_track()];
    let frames = [
        (0usize, 0i64, true, vec![0x00, 0x00, 0x01]),
        (1, 0, false, vec![0x0B, 0x77, 0x00]),
        (0, 40_000_000, false, vec![0x00, 0x00, 0x01]),
        (1, 32_000_000, false, vec![0x0B, 0x77, 0x01]),
    ];
    let (data, _) = mux_to_bytes(&tracks, &[], &frames);
    assert_eq!(all_simple_block_tracks(&data), [1, 2, 1, 2]);
}

#[test]
fn mkv_keyframe_flag() {
    let buf = Cursor::new(Vec::new());
    let tracks = [make_video_track()];
    let mut muxer = MkvMuxer::new(buf, &tracks, None, 10.0, &[]).unwrap();

    // Record position before first frame
    let pos_before_kf = muxer.writer.position();
    muxer.write_frame(0, 0, true, &[0xAA], None, None).unwrap();
    let pos_after_kf = muxer.writer.position();

    muxer
        .write_frame(0, 1_000_000, false, &[0xBB], None, None)
        .unwrap();
    let pos_after_nkf = muxer.writer.position();

    let data = muxer.writer.into_inner();

    // Extract the SimpleBlock regions
    let kf_region = &data[pos_before_kf as usize..pos_after_kf as usize];
    let nkf_region = &data[pos_after_kf as usize..pos_after_nkf as usize];

    // In a SimpleBlock (ID 0xA3), the flags byte follows ID + size + track_vint +
    // 2-byte timestamp. Keyframe flag = 0x80, non-keyframe = 0x00.
    fn extract_flags(region: &[u8]) -> u8 {
        // Find 0xA3 (SimpleBlock ID)
        let sb_pos = region.iter().position(|&b| b == 0xA3).unwrap();
        // After ID: size (variable), track vint (1 byte for track<128), ts (2 bytes), flags (1 byte)
        // Size is 1 byte for small blocks (< 127 bytes)
        let after_id = sb_pos + 1;
        // Read VINT size: first byte has high bit set for 1-byte sizes
        let size_byte = region[after_id];
        let size_len = if size_byte & 0x80 != 0 { 1 } else { 2 };
        // Track VINT: 1 byte (track 1 = 0x81)
        let track_vint_pos = after_id + size_len;
        let track_vint_len = 1; // track 1 encoded as 0x81
        // 2-byte relative timestamp
        let ts_pos = track_vint_pos + track_vint_len;
        // flags byte
        let flags_pos = ts_pos + 2;
        region[flags_pos]
    }

    let kf_flags = extract_flags(kf_region);
    let nkf_flags = extract_flags(nkf_region);

    assert_eq!(
        kf_flags & 0x80,
        0x80,
        "keyframe flag should be set (0x80), got 0x{:02X}",
        kf_flags
    );
    assert_eq!(
        nkf_flags & 0x80,
        0x00,
        "non-keyframe flag should be clear, got 0x{:02X}",
        nkf_flags
    );
}

#[test]
fn mkv_writes_chapters_element() {
    let shared = Arc::new(Mutex::new(Cursor::new(Vec::new())));
    let tracks = [make_video_track()];
    let chapters = vec![
        Chapter {
            time_secs: 0.0,
            name: "Chapter 1".into(),
        },
        Chapter {
            time_secs: 300.0,
            name: "Chapter 2".into(),
        },
        Chapter {
            time_secs: 600.0,
            name: "Chapter 3".into(),
        },
    ];
    let writer = SharedWriter(shared.clone());
    let mut muxer = MkvMuxer::new(writer, &tracks, Some("Chapter Test"), 900.0, &chapters).unwrap();
    muxer.write_frame(0, 0, true, &[1], None, None).unwrap();
    muxer.finish().unwrap();
    let data = shared.lock().unwrap().clone().into_inner();

    let (_, off, size) = segment_children(&data)
        .into_iter()
        .find(|(id, _, _)| *id == ebml::CHAPTERS)
        .expect("Chapters element");
    let editions = master_children(&data, off, size as usize);
    assert_eq!(editions.len(), 1);
    let (id, off, size) = editions[0];
    assert_eq!(id, ebml::EDITION_ENTRY);
    let atoms = master_children(&data, off, size as usize);
    let atoms = atoms.iter().filter(|(id, _, _)| *id == ebml::CHAPTER_ATOM);
    assert_eq!(atoms.count(), 3);
}

#[test]
fn mkv_no_chapters_when_empty() {
    let buf = Cursor::new(Vec::new());
    let tracks = [make_video_track()];
    let muxer = MkvMuxer::new(buf, &tracks, Some("No Chapters"), 60.0, &[]).unwrap();
    let data = muxer.writer.into_inner();
    assert!(
        find_id(&data, ebml::CHAPTERS).is_none(),
        "Chapters element should not be present when no chapters given"
    );
}

#[test]
fn mkv_default_flag_on_first_video_and_audio() {
    // First video: is_default=true, first audio: is_default=true, second audio: is_default=false
    let video = make_video_track(); // is_default: true
    let audio1 = make_audio_track(); // is_default: true
    let mut audio2 = make_audio_track();
    audio2.is_default = false;
    audio2.language = "fra".into();

    let buf = Cursor::new(Vec::new());
    let tracks = [video, audio1, audio2];
    let muxer = MkvMuxer::new(buf, &tracks, None, 60.0, &[]).unwrap();
    let data = muxer.writer.into_inner();

    // FlagDefault defaults to 1, so only the non-default third track carries FlagDefault=0.
    let flags: Vec<Option<u64>> = track_entries(&data)
        .iter()
        .map(|&te| child_uint(&data, te, ebml::FLAG_DEFAULT))
        .collect();
    assert_eq!(flags, vec![None, None, Some(0)]);
}

/// Read back the value of the FIRST `Language` element in `data` as a
/// UTF-8 string. `LANGUAGE` (0x22B59C) is a 3-byte EBML ID; its size is
/// always a 1-byte VINT for the short strings this writer emits.
fn first_language_value(data: &[u8]) -> &str {
    let pos = find_id(data, ebml::LANGUAGE).expect("Language element must be present");
    let len = (data[pos + 3] & 0x7F) as usize;
    std::str::from_utf8(&data[pos + 4..pos + 4 + len]).unwrap()
}

// RFC 9559 §12 restricts `Language` to ISO 639-2, never ISO 639-1; the DVD IFO block
// carries raw ISO 639-1 on disc.
#[test]
fn dvd_two_letter_language_becomes_iso_639_2_in_language_element() {
    // AC-3 (coding_mode=0), 48 kHz, 6 channels, on-disc language "en" —
    // the exact byte layout `ifo::audio_attr_parsing` pins.
    let mut attr_bytes = vec![0u8; 8];
    attr_bytes[0] = 0x00;
    attr_bytes[1] = 0x05;
    attr_bytes[2] = b'e';
    attr_bytes[3] = b'n';
    let attr = crate::ifo::parse_audio_attr(&attr_bytes, 0).unwrap();
    assert_eq!(
        attr.language, "eng",
        "parse_audio_attr must already return the ISO 639-2 form"
    );

    let audio_stream = crate::disc::AudioStream {
        pid: 0xBD80,
        codec: attr.codec,
        channels: crate::disc::AudioChannels::from_count(attr.channels),
        language: attr.language.into(),
        sample_rate: crate::disc::SampleRate::from_hz(attr.sample_rate),
        secondary: false,
        purpose: crate::disc::LabelPurpose::Normal,
        label: Default::default(),
    };
    let track = MkvTrack::audio(&audio_stream);

    let buf = Cursor::new(Vec::new());
    let tracks = [track];
    let muxer = MkvMuxer::new(buf, &tracks, None, 60.0, &[]).unwrap();
    let data = muxer.writer.into_inner();

    assert_eq!(
        first_language_value(&data),
        "eng",
        "a DVD-sourced ISO 639-1 code must be written as its ISO 639-2 \
             equivalent in the Matroska Language element, per RFC 9559 §12"
    );
}

// A source with no language leaves `language` EMPTY, but the muxer must never write a
// zero-length `Language`.
#[test]
fn a_source_with_no_language_emits_und_not_an_empty_language_element() {
    // Exactly what `disc::hddvd::probe_evo_streams` builds.
    let audio_stream = crate::disc::AudioStream {
        pid: 0xBD80,
        codec: Codec::Ac3Plus,
        channels: crate::disc::AudioChannels::Surround51,
        language: Default::default(),
        sample_rate: crate::disc::SampleRate::S48,
        secondary: false,
        purpose: crate::disc::LabelPurpose::Normal,
        label: Default::default(),
    };
    let subtitle_stream = crate::disc::SubtitleStream {
        pid: 0x1200,
        codec: Codec::Pgs,
        language: Default::default(),
        forced: false,
        qualifier: crate::disc::LabelQualifier::None,
        codec_data: None,
    };

    for track in [
        MkvTrack::audio(&audio_stream),
        MkvTrack::subtitle(&subtitle_stream),
    ] {
        let track_type = track.track_type;
        let buf = Cursor::new(Vec::new());
        let tracks = [track];
        let muxer = MkvMuxer::new(buf, &tracks, None, 60.0, &[]).unwrap();
        let data = muxer.writer.into_inner();
        assert_eq!(
            first_language_value(&data),
            "und",
            "track type {track_type}: a stream with no known language must \
                 emit the ISO 639-2 'undetermined' code, never a zero-length \
                 Language element"
        );
    }
}

// An unmapped/absent DVD language code must degrade to `und`, never an empty string or raw
// 2-letter code.
#[test]
fn dvd_unmapped_or_empty_language_becomes_und_in_language_element() {
    // Empty IFO language bytes (0x00 0x00).
    let mut empty_bytes = vec![0u8; 8];
    empty_bytes[0] = 0x00; // AC-3, 48k
    empty_bytes[1] = 0x05; // 6ch
    let empty_attr = crate::ifo::parse_audio_attr(&empty_bytes, 0).unwrap();
    assert_eq!(
        empty_attr.language, "und",
        "IFO zero bytes (unspecified) must resolve to 'und', not empty"
    );

    // An IFO code with no known ISO 639-1 -> 639-2 mapping (e.g. a
    // fictitious "zz").
    let mut unmapped_bytes = vec![0u8; 8];
    unmapped_bytes[0] = 0x00;
    unmapped_bytes[1] = 0x05;
    unmapped_bytes[2] = b'z';
    unmapped_bytes[3] = b'z';
    let unmapped_attr = crate::ifo::parse_audio_attr(&unmapped_bytes, 0).unwrap();
    assert_eq!(
        unmapped_attr.language, "und",
        "an on-disc code with no known ISO 639-1 -> 639-2 mapping must \
             degrade to 'und', never pass through raw"
    );

    for attr in [empty_attr, unmapped_attr] {
        let audio_stream = crate::disc::AudioStream {
            pid: 0xBD80,
            codec: attr.codec,
            channels: crate::disc::AudioChannels::from_count(attr.channels),
            language: attr.language.into(),
            sample_rate: crate::disc::SampleRate::from_hz(attr.sample_rate),
            secondary: false,
            purpose: crate::disc::LabelPurpose::Normal,
            label: Default::default(),
        };
        let track = MkvTrack::audio(&audio_stream);
        let buf = Cursor::new(Vec::new());
        let tracks = [track];
        let muxer = MkvMuxer::new(buf, &tracks, None, 60.0, &[]).unwrap();
        let data = muxer.writer.into_inner();
        assert_eq!(
            first_language_value(&data),
            "und",
            "an empty or unmapped DVD language code must degrade to 'und', \
                 never an empty string or an invalid ISO 639-1 code"
        );
    }
}

// Build an 8-byte DVD IFO audio-attribute block carrying `code`, run it through the real
// DVD pipeline, and return the emitted Matroska `Language` value.
fn emitted_language_for_dvd_code(code: &[u8; 2]) -> String {
    let mut attr_bytes = vec![0u8; 8];
    attr_bytes[0] = 0x00; // AC-3, 48 kHz
    attr_bytes[1] = 0x05; // 6 channels
    attr_bytes[2] = code[0];
    attr_bytes[3] = code[1];
    let attr = crate::ifo::parse_audio_attr(&attr_bytes, 0).unwrap();

    let audio_stream = crate::disc::AudioStream {
        pid: 0xBD80,
        codec: attr.codec,
        channels: crate::disc::AudioChannels::from_count(attr.channels),
        language: attr.language.into(),
        sample_rate: crate::disc::SampleRate::from_hz(attr.sample_rate),
        secondary: false,
        purpose: crate::disc::LabelPurpose::Normal,
        label: Default::default(),
    };
    let track = MkvTrack::audio(&audio_stream);
    let buf = Cursor::new(Vec::new());
    let tracks = [track];
    let muxer = MkvMuxer::new(buf, &tracks, None, 60.0, &[]).unwrap();
    let data = muxer.writer.into_inner();
    first_language_value(&data).to_string()
}

// ISO 639-1 -> 639-2 conversion must cover the WHOLE of ISO 639-1, not just the
// menu-graphic vocabulary.
#[test]
fn dvd_language_outside_the_menu_vocabulary_is_still_mapped() {
    assert_eq!(
        emitted_language_for_dvd_code(b"ro"),
        "ron",
        "Romanian ('ro'), common on Region-2 discs, must reach the \
             Matroska Language element as 'ron' — not 'und'"
    );
    // The rest of the set the menu-label table never knew, one per
    // language so a single missing table row fails loudly.
    for (code, expected) in [
        (b"bg", "bul"),
        (b"hr", "hrv"),
        (b"sr", "srp"),
        (b"sk", "slk"),
        (b"sl", "slv"),
        (b"he", "heb"),
        (b"et", "est"),
        (b"lv", "lav"),
        (b"lt", "lit"),
        (b"is", "isl"),
        (b"id", "ind"),
        (b"vi", "vie"),
        (b"fa", "fas"),
    ] {
        assert_eq!(
            emitted_language_for_dvd_code(code),
            expected,
            "DVD language {:?} must map to {expected:?} in the emitted \
                 Language element",
            std::str::from_utf8(code).unwrap()
        );
    }
}

// DVD-Video froze its language list at 1988 ISO 639-1 (Hebrew `iw`, Indonesian `in`,
// Yiddish `ji`).
#[test]
fn dvd_era_language_aliases_map_to_the_modern_code() {
    assert_eq!(
        emitted_language_for_dvd_code(b"iw"),
        "heb",
        "the DVD-era spelling of Hebrew ('iw') must emit 'heb'"
    );
    assert_eq!(emitted_language_for_dvd_code(b"in"), "ind");
    assert_eq!(emitted_language_for_dvd_code(b"ji"), "yid");
    // ...and agree with the modern spellings.
    assert_eq!(emitted_language_for_dvd_code(b"he"), "heb");
    assert_eq!(emitted_language_for_dvd_code(b"id"), "ind");
    assert_eq!(emitted_language_for_dvd_code(b"yi"), "yid");
}

// Widening the table must not weaken the degradation guarantee: a code not in ISO 639-1
// still yields exactly `und`.
#[test]
fn unknown_dvd_language_still_yields_exactly_und() {
    for code in [b"zz", b"qq", b"xx"] {
        assert_eq!(
            emitted_language_for_dvd_code(code),
            "und",
            "a code outside ISO 639-1 must degrade to exactly 'und'"
        );
    }
    // Empty language bytes (0x00 0x00) likewise.
    assert_eq!(emitted_language_for_dvd_code(&[0x00, 0x00]), "und");
}

#[test]
fn mkv_forced_flag_on_forced_subtitle() {
    use crate::disc::SubtitleStream;
    // PGS always reserves FlagForced, so the VALUE must carry is_forced; a forced VobSub
    // writes FlagForced=1 and an unforced one omits it.
    let sub = |codec, forced| {
        MkvTrack::subtitle(&SubtitleStream {
            pid: 0x20,
            codec,
            language: "eng".into(),
            forced,
            qualifier: crate::disc::LabelQualifier::None,
            codec_data: None,
        })
    };
    let tracks = [
        sub(Codec::Pgs, true),
        sub(Codec::Pgs, false),
        sub(Codec::DvdSub, true),
        sub(Codec::DvdSub, false),
    ];
    assert!(tracks[0].is_forced);
    let data = MkvMuxer::new(Cursor::new(Vec::new()), &tracks, None, 60.0, &[])
        .unwrap()
        .writer
        .into_inner();
    let flags: Vec<Option<u64>> = track_entries(&data)
        .iter()
        .map(|&te| child_uint(&data, te, ebml::FLAG_FORCED))
        .collect();
    assert_eq!(flags, vec![Some(1), Some(0), Some(1), None]);
}

#[test]
fn mkv_no_forced_flag_on_non_forced_subtitle() {
    use crate::disc::SubtitleStream;
    let video = make_video_track();
    let sub = MkvTrack::subtitle(&SubtitleStream {
        pid: 0x1200,
        codec: Codec::Pgs,
        language: "eng".into(),
        forced: false,
        qualifier: crate::disc::LabelQualifier::None,
        codec_data: None,
    });
    assert!(!sub.is_forced);

    let buf = Cursor::new(Vec::new());
    let tracks = [video, sub];
    let muxer = MkvMuxer::new(buf, &tracks, None, 60.0, &[]).unwrap();
    let data = muxer.writer.into_inner();

    // A PGS subtitle track now RESERVES a FlagForced element (so PGS content
    // can promote it later), but for a non-forced track its value is 0. The
    // value byte sits after the 2-byte ID (0x55AA) + 1-byte size.
    let pos =
        find_id(&data, ebml::FLAG_FORCED).expect("PGS subtitle reserves a FlagForced element");
    assert_eq!(
        data[pos + 3],
        0,
        "reserved FlagForced value must be 0 for a non-forced subtitle"
    );
}

/// A PGS display-set PES block (PCS) with one composition object, whose
/// forced_on_flag is set per `forced`.
#[cfg(test)]
fn pgs_display_set(forced: bool) -> Vec<u8> {
    let mut pcs = vec![0u8; 18];
    pcs[0] = 0x16; // segment type PCS
    pcs[13] = 1; // number_of_composition_objects
    pcs[17] = if forced { 0x40 } else { 0x00 }; // first object flags
    pcs
}

/// Every `FlagForced` value byte in the file, in track order — the two-PGS-track
/// tests need per-track values, not just the first.
fn all_flag_forced_values(data: &[u8]) -> Vec<u8> {
    let needle = ebml::FLAG_FORCED.to_be_bytes();
    let needle = &needle[2..]; // FlagForced is a 2-byte EBML ID
    data.windows(needle.len())
        .enumerate()
        .filter(|(_, w)| *w == needle)
        .filter_map(|(i, _)| data.get(i + 3).copied())
        .collect()
}

/// A PGS subtitle track carrying the vendor/scan forced flag `forced`.
fn pgs_subtitle_track(pid: u16, forced: bool) -> MkvTrack {
    MkvTrack::subtitle(&crate::disc::SubtitleStream {
        pid,
        codec: Codec::Pgs,
        language: "eng".into(),
        forced,
        qualifier: crate::disc::LabelQualifier::None,
        codec_data: None,
    })
}

// A wrong vendor forced label is CLEARED by the content, when a sibling track proves the
// authoring house sets `forced_on_flag`.
#[test]
fn mkv_pgs_wrong_forced_label_is_cleared_when_a_sibling_uses_the_flag() {
    use std::sync::{Arc, Mutex};

    let shared = Arc::new(Mutex::new(Cursor::new(Vec::new())));
    let tracks = [
        make_video_track(),
        pgs_subtitle_track(0x1200, true),  // mislabelled full track
        pgs_subtitle_track(0x1201, false), // genuine forced track
    ];
    let mut muxer = MkvMuxer::new(SharedWriter(shared.clone()), &tracks, None, 60.0, &[]).unwrap();
    muxer
        .write_frame(0, 0, true, &[0u8; 16], Some(40_000_000), None)
        .unwrap();
    for i in 0..12 {
        muxer
            .write_frame(
                1,
                1_000_000 * (i + 1),
                true,
                &pgs_display_set(false),
                Some(2_000_000),
                None,
            )
            .unwrap();
    }
    for i in 0..3 {
        muxer
            .write_frame(
                2,
                1_000_000 * (i + 1),
                true,
                &pgs_display_set(true),
                Some(2_000_000),
                None,
            )
            .unwrap();
    }
    muxer.finish().unwrap();

    let data = shared.lock().unwrap().clone().into_inner();
    assert_eq!(
        all_flag_forced_values(&data),
        vec![0, 1],
        "the mislabelled track loses FlagForced; the genuinely forced one keeps it"
    );
}

// The guard that stops that from being reckless: when no disc track ever sets
// `forced_on_flag`, the vendor label must survive.
#[test]
fn mkv_pgs_forced_label_survives_a_disc_that_never_sets_the_flag() {
    use std::sync::{Arc, Mutex};

    let shared = Arc::new(Mutex::new(Cursor::new(Vec::new())));
    let tracks = [
        make_video_track(),
        pgs_subtitle_track(0x1200, true),
        pgs_subtitle_track(0x1201, false),
    ];
    let mut muxer = MkvMuxer::new(SharedWriter(shared.clone()), &tracks, None, 60.0, &[]).unwrap();
    muxer
        .write_frame(0, 0, true, &[0u8; 16], Some(40_000_000), None)
        .unwrap();
    for track in 1..=2 {
        for i in 0..12 {
            muxer
                .write_frame(
                    track,
                    1_000_000 * (i + 1),
                    true,
                    &pgs_display_set(false),
                    Some(2_000_000),
                    None,
                )
                .unwrap();
        }
    }
    muxer.finish().unwrap();

    let data = shared.lock().unwrap().clone().into_inner();
    assert_eq!(
        all_flag_forced_values(&data),
        vec![1, 0],
        "with the flag unused disc-wide, both labels stand as authored"
    );
}

#[test]
fn mkv_pgs_forced_promoted_when_all_display_sets_forced() {
    // End-to-end: a PGS subtitle track whose every display set is forced is
    // promoted to FlagForced=1 at finish(), even though the scan flag was
    // false (no vendor metadata).
    use crate::disc::SubtitleStream;
    use std::sync::{Arc, Mutex};

    let shared = Arc::new(Mutex::new(Cursor::new(Vec::new())));
    let sub = MkvTrack::subtitle(&SubtitleStream {
        pid: 0x1200,
        codec: Codec::Pgs,
        language: "eng".into(),
        forced: false,
        qualifier: crate::disc::LabelQualifier::None,
        codec_data: None,
    });
    let tracks = [make_video_track(), sub];
    let mut muxer = MkvMuxer::new(SharedWriter(shared.clone()), &tracks, None, 60.0, &[]).unwrap();
    muxer
        .write_frame(0, 0, true, &[0u8; 16], Some(40_000_000), None)
        .unwrap(); // video keyframe opens a cluster
    muxer
        .write_frame(
            1,
            1_000_000,
            true,
            &pgs_display_set(true),
            Some(2_000_000),
            None,
        )
        .unwrap();
    muxer.finish().unwrap();

    let data = shared.lock().unwrap().clone().into_inner();
    let pos = find_id(&data, ebml::FLAG_FORCED).expect("reserved FlagForced");
    assert_eq!(
        data[pos + 3],
        1,
        "all-forced PGS track promoted to FlagForced=1"
    );
}

#[test]
fn mkv_pgs_not_promoted_when_a_display_set_is_not_forced() {
    // A track with ANY non-forced display set is a full track, not forced
    // narrative — FlagForced stays 0.
    use crate::disc::SubtitleStream;
    use std::sync::{Arc, Mutex};

    let shared = Arc::new(Mutex::new(Cursor::new(Vec::new())));
    let sub = MkvTrack::subtitle(&SubtitleStream {
        pid: 0x1200,
        codec: Codec::Pgs,
        language: "eng".into(),
        forced: false,
        qualifier: crate::disc::LabelQualifier::None,
        codec_data: None,
    });
    let tracks = [make_video_track(), sub];
    let mut muxer = MkvMuxer::new(SharedWriter(shared.clone()), &tracks, None, 60.0, &[]).unwrap();
    muxer
        .write_frame(0, 0, true, &[0u8; 16], Some(40_000_000), None)
        .unwrap();
    muxer
        .write_frame(
            1,
            1_000_000,
            true,
            &pgs_display_set(true),
            Some(2_000_000),
            None,
        )
        .unwrap();
    muxer
        .write_frame(
            1,
            3_000_000,
            true,
            &pgs_display_set(false),
            Some(4_000_000),
            None,
        )
        .unwrap(); // a normal (non-forced) subtitle → not a forced track
    muxer.finish().unwrap();

    let data = shared.lock().unwrap().clone().into_inner();
    let pos = find_id(&data, ebml::FLAG_FORCED).expect("reserved FlagForced");
    assert_eq!(data[pos + 3], 0, "mixed PGS track stays FlagForced=0");
}

// ============================================================
// Seekability tests: SeekHead, keyframe-aligned clusters, Cues
// ============================================================

use std::sync::{Arc, Mutex};

/// Writer that lets the test inspect the buffer after `finish()` consumes the muxer.
struct SharedWriter(Arc<Mutex<Cursor<Vec<u8>>>>);
impl Write for SharedWriter {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.0.lock().unwrap().write(buf)
    }
    fn flush(&mut self) -> io::Result<()> {
        self.0.lock().unwrap().flush()
    }
}
impl Seek for SharedWriter {
    fn seek(&mut self, pos: io::SeekFrom) -> io::Result<u64> {
        self.0.lock().unwrap().seek(pos)
    }
}

/// Build interleaved frames at 24 fps video (IDR every gop_secs) + 48 kHz audio (1024 samples per frame).
fn frames_for(duration_secs: f64, gop_secs: f64) -> Vec<(usize, i64, bool, Vec<u8>)> {
    let video_interval_ns: i64 = 1_000_000_000 / 24;
    let audio_interval_ns: i64 = (1024i64 * 1_000_000_000) / 48_000;
    let gop_frames = (gop_secs * 24.0).round() as i64;

    let mut out: Vec<(usize, i64, bool, Vec<u8>)> = Vec::new();
    let total_ns = (duration_secs * 1_000_000_000.0) as i64;

    let mut vi: i64 = 0;
    loop {
        let pts = vi * video_interval_ns;
        if pts >= total_ns {
            break;
        }
        let keyframe = vi % gop_frames == 0;
        out.push((0, pts, keyframe, vec![0xAB; 64]));
        vi += 1;
    }

    let mut ai: i64 = 0;
    loop {
        let pts = ai * audio_interval_ns;
        if pts >= total_ns {
            break;
        }
        out.push((1, pts, true, vec![0xCD; 32]));
        ai += 1;
    }

    out.sort_by_key(|f| f.1);
    out
}

/// Mux frames through a SharedWriter and return the final buffer.
fn mux_to_bytes(
    tracks: &[MkvTrack],
    chapters: &[Chapter],
    frames: &[(usize, i64, bool, Vec<u8>)],
) -> (Vec<u8>, u64) {
    let shared = Arc::new(Mutex::new(Cursor::new(Vec::new())));
    let writer = SharedWriter(shared.clone());
    let mut muxer = MkvMuxer::new(writer, tracks, None, 0.0, chapters).unwrap();
    for (t, pts, kf, data) in frames {
        muxer.write_frame(*t, *pts, *kf, data, None, None).unwrap();
    }
    let frame_count = muxer.frame_count;
    muxer.finish().unwrap();
    let data = shared.lock().unwrap().clone().into_inner();
    (data, frame_count)
}

/// Find the Segment header in the buffer and return (segment_id_pos, segment_start_pos).
/// segment_start = position immediately after Segment's id + size bytes.
fn locate_segment(data: &[u8]) -> (usize, usize) {
    let segment_id_pos = find_id(data, ebml::SEGMENT).expect("segment id not found");
    // The Segment header is a 4 byte id + a fixed 8 byte size
    (segment_id_pos, segment_id_pos + 4 + 8)
}

/// Walk Segment's top-level children. Returns Vec<(id, data_start_offset, data_size)>
/// where data_start_offset is absolute file offset and data_size is the element body size.
fn segment_children(data: &[u8]) -> Vec<(u32, usize, u64)> {
    let (_, seg_start) = locate_segment(data);
    let mut out = Vec::new();
    let mut cursor = Cursor::new(&data[seg_start..]);
    while (cursor.position() as usize) < data.len() - seg_start {
        let pos_before = cursor.position();
        let (id, size, hdr_len) = match ebml::read_element_header(&mut cursor) {
            Ok(v) => v,
            Err(_) => break,
        };
        let data_abs = seg_start + pos_before as usize + hdr_len;
        out.push((id, data_abs, size));
        // Skip the body to advance to the next element.
        cursor
            .seek(io::SeekFrom::Current(size as i64))
            .expect("seek past element body");
    }
    out
}

// Walk the direct children of a master element body: (id, body_start_abs,
// body_size). Unlike find_id's flat byte-scan, this respects EBML
// nesting: a child id buried inside a deeper master is NOT reported here.
fn master_children(data: &[u8], body_start: usize, body_size: usize) -> Vec<(u32, usize, u64)> {
    let mut out = Vec::new();
    let body = &data[body_start..body_start + body_size];
    let mut cursor = Cursor::new(body);
    while (cursor.position() as usize) < body.len() {
        let pos_before = cursor.position();
        let (id, size, hdr_len) = match ebml::read_element_header(&mut cursor) {
            Ok(v) => v,
            Err(_) => break,
        };
        let child_abs = body_start + pos_before as usize + hdr_len;
        out.push((id, child_abs, size));
        cursor
            .seek(io::SeekFrom::Current(size as i64))
            .expect("seek past child body");
    }
    out
}

/// Locate the first `TrackEntry` master and return the offset/size of its
/// body. Walks Segment → Tracks → TrackEntry, never a flat byte-scan, so the
/// returned range is the genuine TrackEntry body.
fn first_track_entry(data: &[u8]) -> (usize, usize) {
    let (tracks_start, tracks_size) = segment_children(data)
        .into_iter()
        .find_map(|(id, off, sz)| (id == ebml::TRACKS).then_some((off, sz as usize)))
        .expect("Tracks element present");
    let (_, te_start, te_size) = master_children(data, tracks_start, tracks_size)
        .into_iter()
        .find(|(id, _, _)| *id == ebml::TRACK_ENTRY)
        .expect("TrackEntry present");
    (te_start, te_size as usize)
}

// Every TrackEntry body (start, size), walked through Segment -> Tracks.
fn track_entries(data: &[u8]) -> Vec<(usize, usize)> {
    let (tracks_start, tracks_size) = segment_children(data)
        .into_iter()
        .find_map(|(id, off, sz)| (id == ebml::TRACKS).then_some((off, sz as usize)))
        .expect("Tracks element present");
    master_children(data, tracks_start, tracks_size)
        .into_iter()
        .filter(|(id, _, _)| *id == ebml::TRACK_ENTRY)
        .map(|(_, off, sz)| (off, sz as usize))
        .collect()
}

// The uint value of the direct child `id` of a master body, if present.
fn child_uint(data: &[u8], (start, size): (usize, usize), id: u32) -> Option<u64> {
    let (_, off, sz) = master_children(data, start, size)
        .into_iter()
        .find(|(cid, _, _)| *cid == id)?;
    ebml::read_uint_val(&mut Cursor::new(&data[off..]), sz as usize).ok()
}

/// Find every Cluster: returns Vec<(cluster_data_start_abs, cluster_data_size, cluster_timestamp_ms)>.
fn find_clusters(data: &[u8]) -> Vec<(usize, u64, u64)> {
    let mut out = Vec::new();
    for (id, body_start, body_size) in segment_children(data) {
        if id == ebml::CLUSTER {
            let mut cursor = Cursor::new(&data[body_start..body_start + body_size as usize]);
            let (tid, tsize, _) = ebml::read_element_header(&mut cursor).unwrap();
            assert_eq!(
                tid,
                ebml::CLUSTER_TIMESTAMP,
                "cluster must start with timestamp"
            );
            let ts = ebml::read_uint_val(&mut cursor, tsize as usize).unwrap();
            out.push((body_start, body_size, ts));
        }
    }
    out
}

/// Parse the first SimpleBlock that appears in a cluster body slice.
/// Returns (track_num, flags_byte). track_num decoded from VINT.
fn first_simple_block(cluster_body: &[u8]) -> (u64, u8) {
    let mut cursor = Cursor::new(cluster_body);
    loop {
        let (id, size, _) = ebml::read_element_header(&mut cursor).unwrap();
        if id == ebml::SIMPLE_BLOCK {
            let body_start = cursor.position() as usize;
            // Decode track VINT.
            let b0 = cluster_body[body_start];
            let (track_num, vint_len) = if b0 & 0x80 != 0 {
                ((b0 & 0x7F) as u64, 1usize)
            } else if b0 & 0x40 != 0 {
                let b1 = cluster_body[body_start + 1];
                ((((b0 & 0x3F) as u64) << 8) | b1 as u64, 2)
            } else {
                panic!("unsupported track vint width");
            };
            let flags = cluster_body[body_start + vint_len + 2];
            return (track_num, flags);
        }
        // Skip non-SimpleBlock child.
        cursor.seek(io::SeekFrom::Current(size as i64)).unwrap();
    }
}

/// Parse the Cues element body into Vec<(cue_time, cue_track, cue_cluster_position)>.
fn parse_cues(data: &[u8]) -> Vec<(u64, u64, u64)> {
    let mut out = Vec::new();
    let (cues_id, cues_body_start, cues_body_size) = segment_children(data)
        .into_iter()
        .find(|(id, _, _)| *id == ebml::CUES)
        .expect("cues element not found");
    assert_eq!(cues_id, ebml::CUES);
    let cues_body = &data[cues_body_start..cues_body_start + cues_body_size as usize];
    let mut cursor = Cursor::new(cues_body);
    while (cursor.position() as usize) < cues_body.len() {
        let (id, size, _) = ebml::read_element_header(&mut cursor).unwrap();
        assert_eq!(id, ebml::CUE_POINT);
        let cp_end = cursor.position() + size;
        let mut cue_time = 0u64;
        let mut cue_track = 0u64;
        let mut cue_pos = 0u64;
        while cursor.position() < cp_end {
            let (sid, ssize, _) = ebml::read_element_header(&mut cursor).unwrap();
            match sid {
                ebml::CUE_TIME => {
                    cue_time = ebml::read_uint_val(&mut cursor, ssize as usize).unwrap();
                }
                ebml::CUE_TRACK_POSITIONS => {
                    let ctp_end = cursor.position() + ssize;
                    while cursor.position() < ctp_end {
                        let (iid, isize_, _) = ebml::read_element_header(&mut cursor).unwrap();
                        match iid {
                            ebml::CUE_TRACK => {
                                cue_track =
                                    ebml::read_uint_val(&mut cursor, isize_ as usize).unwrap();
                            }
                            ebml::CUE_CLUSTER_POSITION => {
                                cue_pos =
                                    ebml::read_uint_val(&mut cursor, isize_ as usize).unwrap();
                            }
                            _ => {
                                cursor.seek(io::SeekFrom::Current(isize_ as i64)).unwrap();
                            }
                        }
                    }
                }
                _ => {
                    cursor.seek(io::SeekFrom::Current(ssize as i64)).unwrap();
                }
            }
        }
        out.push((cue_time, cue_track, cue_pos));
    }
    out
}

/// Parse the SeekHead body into Vec<(seek_id, seek_position)>.
fn parse_seekhead(data: &[u8]) -> Vec<(u32, u64)> {
    let mut out = Vec::new();
    let (sh_id, sh_body_start, sh_body_size) = segment_children(data)
        .into_iter()
        .find(|(id, _, _)| *id == ebml::SEEK_HEAD)
        .expect("seekhead not found");
    assert_eq!(sh_id, ebml::SEEK_HEAD);
    let sh_body = &data[sh_body_start..sh_body_start + sh_body_size as usize];
    let mut cursor = Cursor::new(sh_body);
    while (cursor.position() as usize) < sh_body.len() {
        let (id, size, _) = ebml::read_element_header(&mut cursor).unwrap();
        // A Seek entry finish() neutralised (the unused CUES pointer) is
        // overwritten in place with a Void of the same total width — skip it
        // rather than treating it as a malformed SeekHead.
        if id == ebml::VOID {
            cursor.seek(io::SeekFrom::Current(size as i64)).unwrap();
            continue;
        }
        assert_eq!(id, ebml::SEEK);
        let seek_end = cursor.position() + size;
        let mut seek_id_val: u32 = 0;
        let mut seek_pos_val: u64 = 0;
        while cursor.position() < seek_end {
            let (sid, ssize, _) = ebml::read_element_header(&mut cursor).unwrap();
            match sid {
                ebml::SEEK_ID => {
                    let raw = ebml::read_uint_val(&mut cursor, ssize as usize).unwrap();
                    seek_id_val = raw as u32;
                }
                ebml::SEEK_POSITION => {
                    seek_pos_val = ebml::read_uint_val(&mut cursor, ssize as usize).unwrap();
                }
                _ => {
                    cursor.seek(io::SeekFrom::Current(ssize as i64)).unwrap();
                }
            }
        }
        out.push((seek_id_val, seek_pos_val));
    }
    out
}

#[test]
fn keyframe_driven_clusters_start_on_video_keyframe() {
    // COMMON case: a keyframe-driven cluster (opened when a video keyframe crosses
    // the cluster-duration boundary) must begin with that keyframe. With a 1s GOP and
    // 3s clusters, no forced i16-split clusters appear, so EVERY cluster is aligned.
    let tracks = [make_video_track(), make_audio_track()];
    let frames = frames_for(30.0, 1.0);
    let (data, _) = mux_to_bytes(&tracks, &[], &frames);
    let clusters = find_clusters(&data);
    assert!(!clusters.is_empty(), "expected at least one cluster");
    for (body_start, body_size, _ts) in clusters {
        let body = &data[body_start..body_start + body_size as usize];
        // Skip past the CLUSTER_TIMESTAMP element first.
        let mut cursor = Cursor::new(body);
        let (tid, tsize, _) = ebml::read_element_header(&mut cursor).unwrap();
        assert_eq!(tid, ebml::CLUSTER_TIMESTAMP);
        cursor.seek(io::SeekFrom::Current(tsize as i64)).unwrap();
        let after_ts = cursor.position() as usize;
        let (track_num, flags) = first_simple_block(&body[after_ts..]);
        assert_eq!(
            track_num, 1,
            "first block in cluster must be track 1 (video)"
        );
        assert_eq!(
            flags & 0x80,
            0x80,
            "first block in cluster must have keyframe flag set, got 0x{:02X}",
            flags
        );
    }
}

#[test]
fn cue_count_equals_cluster_count() {
    // Regression for the cluster-split Cue gap: EVERY cluster (keyframe-opened OR
    // forced by the i16 block-relative split) must carry a Cue, so cluster count
    // equals cue count and the seek index has no multi-second holes.
    let tracks = [make_video_track(), make_audio_track()];
    let frames = frames_for(30.0, 1.0);
    let (data, _) = mux_to_bytes(&tracks, &[], &frames);
    let clusters = find_clusters(&data);
    let cues = parse_cues(&data);
    assert_eq!(
        clusters.len(),
        cues.len(),
        "every cluster must have a cue: cluster count {} != cue count {}",
        clusters.len(),
        cues.len()
    );
    // For 30s @ 2s nominal cluster duration with 1s GOP, expect 15 clusters.
    assert_eq!(
        clusters.len(),
        15,
        "expected 15 clusters for 30s @ 2s cluster duration"
    );
}

#[test]
fn cue_count_equals_cluster_count_blockgroup_vfr() {
    // DVD (MPEG-2) seek-index regression: VFR frames are BlockGroups (not the
    // SimpleBlocks prior cue tests cover), which must still emit one cue per cluster
    // or a DVD MKV scrubs nowhere. Driven by the REAL `Mpeg2Parser` end-to-end.
    use crate::mux::codec::CodecParser;
    use crate::mux::codec::mpeg2::Mpeg2Parser;
    use crate::mux::ts::PesPacket;

    // Minimal MPEG-2 ES builders (mirroring the mpeg2 parser's own test
    // fixtures): a 720x480 / 29.97 sequence header, a GOP delimiter, and a
    // frame-picture access unit (picture header + coding extension + slice).
    fn seq_header() -> Vec<u8> {
        let (w, h, aspect, fr): (u16, u16, u8, u8) = (720, 480, 2, 4);
        let mut hdr = vec![0x00, 0x00, 0x01, 0xB3u8];
        hdr.push((w >> 4) as u8);
        hdr.push((((w & 0x0F) as u8) << 4) | (((h >> 8) & 0x0F) as u8));
        hdr.push((h & 0xFF) as u8);
        hdr.push((aspect << 4) | (fr & 0x0F));
        hdr.extend_from_slice(&[0xFF, 0xFF, 0xFF, 0x00]);
        hdr
    }
    fn gop() -> Vec<u8> {
        vec![0x00, 0x00, 0x01, 0xB8u8, 0x00, 0x00, 0x00, 0x00]
    }
    fn pic(coding_type: u8, tr: u16) -> Vec<u8> {
        let b4 = ((tr >> 2) & 0xFF) as u8;
        let b5 = (((tr & 0x03) as u8) << 6) | ((coding_type & 0x07) << 3);
        let mut au = vec![0x00, 0x00, 0x01, 0x00u8, b4, b5, 0x00, 0x00];
        // Picture coding extension: frame picture, no pulldown → 2 fields.
        au.extend_from_slice(&[0x00, 0x00, 0x01, 0xB5u8, 0x80, 0x00, 0x03, 0x00, 0x80]);
        au.extend_from_slice(&[0xAA; 32]);
        au
    }

    let mut parser = Mpeg2Parser::new();
    let field_ns = 1_000_000_000i64 * 1001 / 30000 / 2;
    let frame_ns = 2 * field_ns;
    let mut frames: Vec<crate::mux::codec::Frame> = Vec::new();
    // 80 GOPs × 12 frames ≈ 32 s of video — well past the 2 s cluster span,
    // so many clusters open and every one must carry a cue.
    let gop_len = 12u16;
    for g in 0..80i64 {
        let mut es = seq_header();
        es.extend_from_slice(&gop());
        es.extend_from_slice(&pic(1, 0)); // I-frame (tr0, keyframe)
        for tr in 1..gop_len {
            // Mix of P (tr%3==0) and B frames at climbing display order.
            let ct = if tr % 3 == 0 { 2 } else { 3 };
            es.extend_from_slice(&pic(ct, tr));
        }
        // One PES PTS anchor per GOP (90 kHz), as a real VOBU stamps.
        let gop_pts = g * gop_len as i64 * frame_ns * 90_000 / 1_000_000_000;
        frames.extend(parser.parse(&PesPacket {
            source: None,
            pid: 0x1011,
            pts: Some(gop_pts),
            dts: None,
            data: es,
            discontinuity: false,
        }));
    }
    frames.extend(parser.flush());

    // Confirm the DVD frame shape: every frame carries a duration (→
    // BlockGroup, NOT SimpleBlock), and the I-frames are flagged keyframes.
    assert!(
        frames.iter().all(|f| f.duration_ns.is_some()),
        "DVD VFR frames must carry per-frame durations (BlockGroup path)"
    );
    assert_eq!(
        frames.iter().filter(|f| f.keyframe).count(),
        80,
        "one I-frame keyframe per GOP"
    );

    let tracks = [make_video_track()];
    let shared = Arc::new(Mutex::new(Cursor::new(Vec::new())));
    let writer = SharedWriter(shared.clone());
    let mut muxer = MkvMuxer::new(writer, &tracks, None, 0.0, &[]).unwrap();
    for f in &frames {
        muxer
            .write_frame(0, f.pts_ns, f.keyframe, &f.data, f.duration_ns, None)
            .unwrap();
    }
    muxer.finish().unwrap();
    let data = shared.lock().unwrap().clone().into_inner();

    // The muxer branches on `duration_ns` (Some -> BlockGroup, None -> SimpleBlock).
    // Every frame above carries Some, so confirm the BlockGroup path structurally by
    // walking the first cluster's children (a BlockGroup present, no SimpleBlock).
    let clusters = find_clusters(&data);
    {
        let (c0_start, c0_size, _) = clusters[0];
        let mut kinds = Vec::new();
        let mut cur = Cursor::new(&data[c0_start..c0_start + c0_size as usize]);
        while (cur.position() as usize) < c0_size as usize {
            let (id, size, _) = ebml::read_element_header(&mut cur).unwrap();
            kinds.push(id);
            cur.seek(io::SeekFrom::Current(size as i64)).unwrap();
        }
        assert!(
            kinds.contains(&ebml::BLOCK_GROUP),
            "DVD VFR cluster must contain a BlockGroup"
        );
        assert!(
            !kinds.contains(&ebml::SIMPLE_BLOCK),
            "DVD VFR cluster must NOT contain a SimpleBlock"
        );
    }

    let cues = parse_cues(&data);
    assert!(
        clusters.len() > 1,
        "expected many clusters for 32 s of video"
    );
    assert_eq!(
        clusters.len(),
        cues.len(),
        "BlockGroup/VFR (DVD) seek index: every cluster must have a cue — \
             cluster count {} != cue count {}",
        clusters.len(),
        cues.len()
    );

    // And each cue must resolve to a real cluster (no dangling positions).
    let (_, seg_start) = locate_segment(&data);
    for (_time, _track, pos) in &cues {
        let abs = seg_start + *pos as usize;
        let mut cursor = Cursor::new(&data[abs..]);
        let (id, _size, _hdr_len) = ebml::read_element_header(&mut cursor).unwrap();
        assert_eq!(
            id,
            ebml::CLUSTER,
            "cue position 0x{:X} did not resolve to a cluster",
            pos
        );
    }
}

#[test]
fn cue_positions_resolve_to_clusters() {
    let tracks = [make_video_track(), make_audio_track()];
    let frames = frames_for(30.0, 1.0);
    let (data, _) = mux_to_bytes(&tracks, &[], &frames);
    let (_, seg_start) = locate_segment(&data);
    let cues = parse_cues(&data);
    assert!(!cues.is_empty());
    for (_time, track, pos) in cues {
        let abs = seg_start + pos as usize;
        let mut cursor = Cursor::new(&data[abs..]);
        let (id, _size, _hdr_len) = ebml::read_element_header(&mut cursor).unwrap();
        assert_eq!(
            id,
            ebml::CLUSTER,
            "cue position 0x{:X} did not resolve to a cluster",
            pos
        );
        // CueTrack is a 1-based Matroska TrackNumber, not the muxer's 0-based index.
        // Clusters here are opened by video (index 0), so cues must name track 1;
        // CueTrack=0 names no track and players ignore the whole seek index.
        assert_eq!(
            track, 1,
            "CueTrack must be the 1-based TrackNumber of the cluster-opening \
                 video track, not its 0-based index"
        );
    }
}

#[test]
fn cue_times_match_cluster_timestamps() {
    let tracks = [make_video_track(), make_audio_track()];
    let frames = frames_for(30.0, 1.0);
    let (data, _) = mux_to_bytes(&tracks, &[], &frames);
    let (_, seg_start) = locate_segment(&data);
    let cues = parse_cues(&data);
    for (time, _track, pos) in cues {
        let abs = seg_start + pos as usize;
        let mut cursor = Cursor::new(&data[abs..]);
        let (id, size, _hdr_len) = ebml::read_element_header(&mut cursor).unwrap();
        assert_eq!(id, ebml::CLUSTER);
        let body_start = abs + (cursor.position() as usize);
        let body = &data[body_start..body_start + size as usize];
        let mut bc = Cursor::new(body);
        let (tid, tsize, _) = ebml::read_element_header(&mut bc).unwrap();
        assert_eq!(tid, ebml::CLUSTER_TIMESTAMP);
        let cluster_ts = ebml::read_uint_val(&mut bc, tsize as usize).unwrap();
        assert_eq!(
            cluster_ts, time,
            "cluster timestamp {} != cue time {}",
            cluster_ts, time
        );
    }
}

#[test]
fn opening_keyframe_with_nonzero_disc_pts_anchors_base_not_corrupted() {
    // Opening-GOP PTS regression: a DVD title opens on an I-frame at its REAL PTS
    // (~10s, non-zero). The muxer must anchor `base` there so cluster 0 is timestamp 0
    // (the `.max(0)` floor must not wrap it) and the next frame lands one interval later.
    let tracks = [make_video_track()];
    const OPEN_PTS: i64 = 10_000_000_000; // 10 s opening anchor
    let frames = vec![
        (0usize, OPEN_PTS, true, vec![0xAAu8; 8]), // opening I-frame
        (0usize, OPEN_PTS + 40_000_000, false, vec![0xBBu8; 8]), // +40 ms
    ];
    let (data, count) = mux_to_bytes(&tracks, &[], &frames);
    assert_eq!(
        count, 2,
        "both opening frames written (none dropped/floored away)"
    );

    // Read the FIRST cluster's timestamp — must be 0 (base == opening PTS).
    let (_, seg_start) = locate_segment(&data);
    let cluster_abs = seg_start
        + segment_children(&data)
            .iter()
            .find(|(id, _, _)| *id == ebml::CLUSTER)
            .map(|(_, off, _)| *off - seg_start)
            .expect("a cluster was written");
    let mut bc = Cursor::new(&data[cluster_abs..]);
    let (tid, tsize, _) = ebml::read_element_header(&mut bc).unwrap();
    assert_eq!(tid, ebml::CLUSTER_TIMESTAMP);
    let cluster_ts = ebml::read_uint_val(&mut bc, tsize as usize).unwrap();
    assert_eq!(
        cluster_ts, 0,
        "opening cluster timestamp must be 0 (base anchored on the opening keyframe's real PTS)"
    );

    // The first cue (opening keyframe) is at tick 0 — not the absolute disc PTS.
    let cues = parse_cues(&data);
    assert_eq!(cues[0].0, 0, "opening cue at t=0, disc PTS rebased to base");
}

#[test]
fn seekhead_is_first_child_of_segment() {
    let tracks = [make_video_track(), make_audio_track()];
    let (data, _) = mux_to_bytes(&tracks, &[], &frames_for(10.0, 1.0));
    let children = segment_children(&data);
    assert!(!children.is_empty());
    assert_eq!(
        children[0].0,
        ebml::SEEK_HEAD,
        "first child of segment must be SeekHead, got id 0x{:X}",
        children[0].0
    );
}

/// Scan for the first DURATION element (`0x4489`, 8-byte float payload) and
/// return its value in TimestampScale ticks.
fn find_duration_ticks(data: &[u8]) -> Option<f64> {
    data.windows(3)
        .position(|w| w == [0x44, 0x89, 0x88])
        .and_then(|i| data.get(i + 3..i + 11))
        .map(|b| f64::from_be_bytes(b.try_into().unwrap()))
}

#[test]
fn duration_placeholder_voided_when_timeline_never_advances() {
    // Degenerate recovery: one keyframe at tick 0 with no duration leaves
    // max_block_ticks at 0, so the reserved DURATION placeholder must be VOIDED
    // (omitted) rather than left as a bogus 0.0 that players read as zero-length.
    let tracks = [make_video_track()];
    let one_frame = vec![(0usize, 0i64, true, vec![0xAAu8; 16])];
    let (data, _) = mux_to_bytes(&tracks, &[], &one_frame);
    assert_eq!(
        find_duration_ticks(&data),
        None,
        "no DURATION element (placeholder voided), not a 0.0 duration"
    );
}

#[test]
fn duration_backpatched_from_timeline_when_source_gives_none() {
    // `mux_to_bytes` muxes with `duration_secs = 0.0` (as an HD-DVD title
    // does), so DURATION is reserved as a placeholder and must be
    // back-patched from the muxed timeline at finish() — not left 0/absent.
    let tracks = [make_video_track(), make_audio_track()];
    let frames = frames_for(5.0, 1.0); // ~5 s of 24 fps video
    let (data, _) = mux_to_bytes(&tracks, &[], &frames);
    let dur = find_duration_ticks(&data).expect("DURATION element present");
    let expect = 5.0 * 1_000_000_000.0 / TIMESTAMP_SCALE_NS as f64; // ~50000 ticks
    assert!(dur > 0.0, "duration back-patched from timeline, not 0");
    assert!(
        (dur - expect).abs() < 60.0,
        "duration ~ real runtime: got {dur} ticks, expected ~{expect}"
    );
}

#[test]
fn application_stamp_width_preserves_frames_and_seek_offsets() {
    let tracks = [make_video_track()];
    // Cross the one-byte EBML string-size boundary, and cover a build without git.
    for app in [
        "freemkv 1.8.9".to_owned(),
        format!("freemkv 123.456.789 (g{})", "a".repeat(128)),
    ] {
        let shared = Arc::new(Mutex::new(Cursor::new(Vec::new())));
        let mut muxer = MkvMuxer::new_with_app(
            SharedWriter(shared.clone()),
            &tracks,
            &[],
            None,
            0.0,
            &[],
            &app,
        )
        .unwrap();
        let frames = [
            (0, true, vec![0xAB; 64]),
            (1_000_000_000, false, vec![0xCD; 32]),
        ];
        for (pts, keyframe, data) in &frames {
            muxer
                .write_frame(0, *pts, *keyframe, data, None, None)
                .unwrap();
        }
        muxer.finish().unwrap();
        let data = shared.lock().unwrap().clone().into_inner();
        let probe = crate::mux::probe_mkv_with_cues(Cursor::new(&data)).unwrap();
        assert_eq!(probe.muxing_app.as_deref(), Some(app.as_str()));
        assert_eq!(probe.writing_app.as_deref(), Some(app.as_str()));
        assert_eq!(probe.last_cue_secs, Some(0.0));
        let (_, segment_start) = locate_segment(&data);
        let entries = parse_seekhead(&data);
        assert_eq!(entries.len(), 4);
        for (id, offset) in entries {
            let mut cursor = Cursor::new(&data[segment_start + offset as usize..]);
            assert_eq!(ebml::read_element_header(&mut cursor).unwrap().0, id);
        }
        let mut source = crate::mux::mkvstream::MkvStream::open(Cursor::new(data)).unwrap();
        for (_, keyframe, expected) in frames {
            let frame = crate::pes::PesSource::read(&mut source).unwrap().unwrap();
            assert_eq!(frame.keyframe, keyframe);
            assert_eq!(frame.data, expected);
        }
        assert!(crate::pes::PesSource::read(&mut source).unwrap().is_none());
    }
}

#[test]
fn probe_round_trips_the_writer_header() {
    let tracks = [make_video_track(), make_audio_track()];
    let (data, _) = mux_to_bytes(&tracks, &[], &frames_for(10.0, 1.0));
    let p = crate::mux::probe_mkv(Cursor::new(&data)).unwrap();
    assert_eq!(p.muxing_app.as_deref(), Some(crate::MUX_APP));
    assert_eq!(p.writing_app.as_deref(), Some(crate::MUX_APP));
    let want: Vec<u32> = env!("FREEMKV_VERSION")
        .split(['.', '-'])
        .take(3)
        .map(|n| n.parse().unwrap())
        .collect();
    let (a, b, c) = crate::mux::parse_freemkv_version(crate::MUX_APP).unwrap();
    assert_eq!(vec![a, b, c], want);
    assert_eq!(p.timestamp_scale, TIMESTAMP_SCALE_NS as u64);
    assert!((p.duration_secs.unwrap() - 10.0).abs() < 0.1, "{p:?}");
    let ids: Vec<&str> = p.tracks.iter().map(|t| t.codec_id.as_str()).collect();
    assert_eq!(ids, [ebml::CODEC_H264, ebml::CODEC_AC3]);
    assert_eq!(p.tracks[1].language, "eng");
    assert_eq!(p.last_cue_secs, None);

    let p = crate::mux::probe_mkv_with_cues(Cursor::new(&data)).unwrap();
    let cue = p.last_cue_secs.expect("writer emits Cues");
    assert!((8.0..=10.0).contains(&cue), "last cue {cue}");
}

#[test]
fn declared_duration_is_kept_not_measured() {
    // A title that declares its runtime keeps that value in the header even
    // when fewer seconds were muxed; only the Cues reflect the real timeline.
    let shared = Arc::new(Mutex::new(Cursor::new(Vec::new())));
    let tracks = [make_video_track(), make_audio_track()];
    let mut muxer = MkvMuxer::new(SharedWriter(shared.clone()), &tracks, None, 100.0, &[]).unwrap();
    for (t, pts, kf, d) in frames_for(5.0, 1.0) {
        muxer.write_frame(t, pts, kf, &d, None, None).unwrap();
    }
    muxer.finish().unwrap();
    let data = shared.lock().unwrap().clone().into_inner();
    let p = crate::mux::probe_mkv_with_cues(Cursor::new(&data)).unwrap();
    assert!((p.duration_secs.unwrap() - 100.0).abs() < 1e-6, "{p:?}");
    assert!(p.last_cue_secs.unwrap() < 5.0, "{p:?}");
}

#[test]
fn seekhead_points_to_real_elements() {
    let tracks = [make_video_track(), make_audio_track()];
    let (data, _) = mux_to_bytes(&tracks, &[], &frames_for(10.0, 1.0));
    let (_, seg_start) = locate_segment(&data);
    let entries = parse_seekhead(&data);
    let required = [ebml::INFO, ebml::TRACKS, ebml::CUES, ebml::TAGS];
    for &want_id in &required {
        let entry = entries
            .iter()
            .find(|(id, _)| *id == want_id)
            .unwrap_or_else(|| panic!("seekhead missing entry for id 0x{:X}", want_id));
        let abs = seg_start + entry.1 as usize;
        let mut cursor = Cursor::new(&data[abs..]);
        let (got_id, _, _) = ebml::read_element_header(&mut cursor).unwrap();
        assert_eq!(
            got_id, want_id,
            "seekhead entry for 0x{:X} resolves to wrong id 0x{:X}",
            want_id, got_id
        );
    }
}

#[test]
fn seekhead_omits_chapters_when_empty() {
    let tracks = [make_video_track(), make_audio_track()];
    let (data, _) = mux_to_bytes(&tracks, &[], &frames_for(5.0, 1.0));
    let entries = parse_seekhead(&data);
    assert_eq!(
        entries.len(),
        4,
        "expected 4 seek entries (Info, Tracks, Cues, Tags), got {}",
        entries.len()
    );
    assert!(
        entries.iter().all(|(id, _)| *id != ebml::CHAPTERS),
        "seekhead should not contain Chapters entry when chapters are empty"
    );
}

// A file with no duration has no Tags, so its SeekHead names none.
#[test]
fn no_tags_voids_their_seekhead_entry() {
    let one_frame = vec![(0usize, 0i64, true, vec![0xAAu8; 16])];
    let (data, _) = mux_to_bytes(&[make_video_track()], &[], &one_frame);
    assert!(
        parse_seekhead(&data)
            .iter()
            .all(|(id, _)| *id != ebml::TAGS)
    );
    let mut source = crate::mux::mkvstream::MkvStream::open(Cursor::new(data)).unwrap();
    let frame = crate::pes::PesSource::read(&mut source).unwrap().unwrap();
    assert_eq!(frame.data, vec![0xAAu8; 16]);
}

// Collect every (cluster_ts, block_relative_ts_i16, absolute_ts) for all
// SimpleBlocks, so a test can assert the reconstructed absolute
// timestamp is correct and no relative_ts ever wrapped the i16 range.
fn all_block_timestamps(data: &[u8]) -> Vec<(i64, i16, i64)> {
    let mut out = Vec::new();
    for (body_start, body_size, cluster_ts) in find_clusters(data) {
        let body = &data[body_start..body_start + body_size as usize];
        let mut cursor = Cursor::new(body);
        // Skip CLUSTER_TIMESTAMP.
        let (tid, tsize, _) = ebml::read_element_header(&mut cursor).unwrap();
        assert_eq!(tid, ebml::CLUSTER_TIMESTAMP);
        cursor.seek(io::SeekFrom::Current(tsize as i64)).unwrap();
        while (cursor.position() as usize) < body.len() {
            let (id, sz, _) = ebml::read_element_header(&mut cursor).unwrap();
            if id == ebml::SIMPLE_BLOCK {
                let bstart = cursor.position() as usize;
                let b0 = body[bstart];
                let vint_len = if b0 & 0x80 != 0 { 1 } else { 2 };
                let ts_pos = bstart + vint_len;
                let rel = i16::from_be_bytes([body[ts_pos], body[ts_pos + 1]]);
                out.push((cluster_ts as i64, rel, cluster_ts as i64 + rel as i64));
            }
            cursor.seek(io::SeekFrom::Current(sz as i64)).unwrap();
        }
    }
    out
}

#[test]
fn long_audio_gap_forces_cluster_no_i16_overflow() {
    // Regression for `(pts_ms - cluster_ts_ms) as i16` truncation: one keyframe at
    // t=0 opens a cluster, then an audio-only stretch drifts past i16::MAX ms
    // (~32.767s); without the overflow guard blocks would write a wrapped relative ts.
    let tracks = [make_video_track(), make_audio_track()];
    let mut frames: Vec<(usize, i64, bool, Vec<u8>)> = Vec::new();
    // One video keyframe at t=0 (opens the first cluster).
    frames.push((0, 0, true, vec![0xAB; 16]));
    // Audio frames every 100 ms out to 60 s — past the 32.767 s i16 limit
    // and past two i16 spans, with NO further video keyframe.
    let mut t_ms = 0i64;
    while t_ms <= 60_000 {
        frames.push((1, t_ms * 1_000_000, true, vec![0xCD; 16]));
        t_ms += 100;
    }

    let (data, _) = mux_to_bytes(&tracks, &[], &frames);

    let blocks = all_block_timestamps(&data);
    assert!(!blocks.is_empty());
    // Every block's relative timestamp must be within i16 range (it is by
    // type), AND must reconstruct to a non-negative, monotonic-ish
    // absolute timestamp matching the source — i.e. no silent wrap.
    for (cluster_ts, rel, abs) in &blocks {
        assert!(
            *rel as i64 >= 0 && (*rel as i64) <= MAX_BLOCK_REL,
            "block relative_ts {rel} out of [0, i16::MAX] range \
                 (cluster_ts={cluster_ts}, abs={abs}) — i16 overflow"
        );
    }
    // The latest audio frame is at 60_000 ms = 600_000 ticks (0.1 ms scale);
    // its reconstructed absolute timestamp must equal that, proving no
    // truncation occurred.
    let max_abs = blocks.iter().map(|(_, _, abs)| *abs).max().unwrap();
    let tick = |ms: i64| ms * 1_000_000 / TIMESTAMP_SCALE_NS;
    assert_eq!(
        max_abs,
        tick(60_000),
        "last block must reconstruct to 600_000 ticks (60_000 ms)"
    );
    // The overflow guard must have opened more than one cluster (the
    // single keyframe alone would otherwise yield exactly one).
    let clusters = find_clusters(&data);
    assert!(
        clusters.len() >= 2,
        "expected the i16 guard to force extra clusters, got {}",
        clusters.len()
    );
    // CLUSTER-SPLIT CUE REGRESSION: an i16-forced split cluster is NOT
    // keyframe-aligned, yet MUST still carry a Cue or a player seeking into
    // the long audio stretch lands in a multi-second seek-index hole.
    let cues = parse_cues(&data);
    assert_eq!(
        cues.len(),
        clusters.len(),
        "every i16-split cluster must emit a cue (cues {} != clusters {})",
        cues.len(),
        clusters.len()
    );
    // And the cue times must cover the full span, including past the first
    // i16 boundary (~3.27 s), so the back half of the stream is seekable.
    let max_cue = cues.iter().map(|(t, _, _)| *t).max().unwrap() as i64;
    assert!(
        max_cue > MAX_BLOCK_REL,
        "cue coverage must extend past the first i16 boundary, max cue {max_cue}"
    );
    // A forced-split cue must be as usable as a keyframe cue: CueClusterPosition is
    // SEGMENT-RELATIVE and must land on its cluster, and CueTrack must be the
    // 1-based TrackNumber that forced the split — else the seek index points at nothing.
    let (_, seg_start) = locate_segment(&data);
    let cluster_starts: Vec<usize> = clusters
        .iter()
        .map(|(body_start, _, _)| {
            // Walk back from the body to the element start by re-reading the
            // header at the recorded cluster position instead of guessing.
            *body_start
        })
        .collect();
    for (_time, track, pos) in &cues {
        let abs = seg_start + *pos as usize;
        let mut cursor = Cursor::new(&data[abs..]);
        let (id, _size, hdr_len) = ebml::read_element_header(&mut cursor).unwrap();
        assert_eq!(
            id,
            ebml::CLUSTER,
            "i16-split cue position 0x{pos:X} must resolve to a Cluster"
        );
        assert!(
            cluster_starts.contains(&(abs + hdr_len)),
            "cue position 0x{pos:X} must name one of the real clusters"
        );
        assert!(
            *track == 1 || *track == 2,
            "CueTrack must be a 1-based TrackNumber (1 = video, 2 = audio), got {track}"
        );
    }
    // At least one cue must belong to the AUDIO track: every cluster after the first
    // is opened by an audio frame. A `track_idx * 1` slip would report 0 (no track)
    // and a `track_idx - 1` slip would underflow or report the video track.
    assert!(
        cues.iter().any(|(_, track, _)| *track == 2),
        "the audio-forced splits must emit cues naming the audio TrackNumber (2)"
    );
}

#[test]
fn pre_first_keyframe_frames_dropped() {
    let tracks = [make_video_track()];
    let frames = vec![
        (0usize, 0i64, false, vec![0x11; 16]),
        (0usize, 41_000_000i64, true, vec![0x22; 16]),
    ];
    let (data, frame_count) = mux_to_bytes(&tracks, &[], &frames);
    assert_eq!(frame_count, 1, "muxer.frame_count must equal 1");
    let clusters = find_clusters(&data);
    assert_eq!(clusters.len(), 1, "expected exactly one cluster");
    let (body_start, body_size, _ts) = clusters[0];
    let body = &data[body_start..body_start + body_size as usize];
    let mut cursor = Cursor::new(body);
    // Skip CLUSTER_TIMESTAMP.
    let (tid, tsize, _) = ebml::read_element_header(&mut cursor).unwrap();
    assert_eq!(tid, ebml::CLUSTER_TIMESTAMP);
    cursor.seek(io::SeekFrom::Current(tsize as i64)).unwrap();
    let mut sb_count = 0;
    while (cursor.position() as usize) < body.len() {
        let (id, sz, _) = ebml::read_element_header(&mut cursor).unwrap();
        if id == ebml::SIMPLE_BLOCK {
            sb_count += 1;
        }
        cursor.seek(io::SeekFrom::Current(sz as i64)).unwrap();
    }
    assert_eq!(sb_count, 1, "expected exactly one SimpleBlock in output");
}

#[test]
fn no_track0_keyframe_yields_error_not_empty_file() {
    // If track 0 never delivers a keyframe, every frame is dropped. finish()
    // must surface this rather than emitting a structurally valid empty MKV.
    let tracks = [make_video_track(), make_audio_track()];
    let shared = Arc::new(Mutex::new(Cursor::new(Vec::new())));
    let writer = SharedWriter(shared.clone());
    let mut muxer = MkvMuxer::new(writer, &tracks, None, 0.0, &[]).unwrap();
    // Audio frames (track 1) and non-keyframe video — no track-0 keyframe.
    muxer
        .write_frame(1, 0, true, &[0xAA; 8], None, None)
        .unwrap();
    muxer
        .write_frame(0, 10_000_000, false, &[0xBB; 8], None, None)
        .unwrap();
    muxer
        .write_frame(1, 20_000_000, true, &[0xCC; 8], None, None)
        .unwrap();
    let (result, events) = crate::testlog::capture(|| muxer.finish());
    let err = result.unwrap_err();
    let warned = events.iter().filter(|e| {
        e.level == tracing::Level::WARN
            && e.message().contains("every frame of the title was dropped")
    });
    assert_eq!(warned.count(), 1, "the dropped frames are reported");
    // Exactly MkvInvalid: the code that marks an empty title as a skippable stub.
    assert_eq!(
        crate::error::error_code(&err),
        Some(crate::error::E_MKV_INVALID)
    );
    assert!(crate::error::is_skippable_title_stub(&err));
}

// A seam plan that drops MORE frames than were written fails SeamPlanDroppedMost; dropping
// exactly as many as were written still succeeds.
#[test]
fn seam_plan_dropping_most_frames_fails_the_mux() {
    let clip = |id: &str, secs: u32| crate::disc::Clip {
        marks_on_pes_clock: true,
        feed_span: None,
        clip_id: id.into(),
        in_time: secs * 45_000,
        out_time: (secs + 100) * 45_000,
        duration_secs: 100.0,
        source_packets: 0,
    };
    let clips = [clip("00000", 100), clip("00001", 200)];
    let run = |kept: &[i64]| {
        let mut m = MkvMuxer::new(
            Cursor::new(Vec::new()),
            &[make_video_track()],
            None,
            100.0,
            &[],
        )
        .unwrap();
        m.set_clips(&clips);
        // 0 s and 1 s sit before the first IN mark: both dropped.
        for pts in [0, 1_000_000_000].iter().chain(kept) {
            let _ = m.write_frame(0, *pts, true, &[0x01; 16], None, None);
        }
        m.finish().map(|_| ())
    };
    let e = run(&[150_000_000_000]).unwrap_err();
    assert_eq!(
        crate::error::error_code(&e),
        Some(crate::error::E_SEAM_PLAN_DROPPED_MOST)
    );
    run(&[150_000_000_000, 151_000_000_000]).expect("2 dropped, 2 written");
}

#[test]
fn finish_with_no_frames_errors() {
    // A muxer that received no frames at all must surface MkvInvalid on
    // finish() rather than writing a structurally-empty MKV.
    let buf = Cursor::new(Vec::new());
    let tracks = [make_video_track()];
    let muxer = MkvMuxer::new(buf, &tracks, None, 60.0, &[]).unwrap();
    let err = muxer.finish().unwrap_err();
    assert_eq!(
        crate::error::error_code(&err),
        Some(crate::error::E_MKV_INVALID)
    );
    assert!(crate::error::is_skippable_title_stub(&err));
}

// A seam-plan clip list whose marks exclude every frame must fail with `SinkWroteNothing`,
// NOT `MkvInvalid`.
#[test]
fn a_title_the_seam_plan_emptied_is_not_reported_as_a_skippable_stub() {
    let tracks = [make_video_track()];
    // TWO clips (SeamPlan::from_clips requires >=2, strictly increasing IN marks);
    // every frame below sits far before the first IN, so the plan drops them all.
    let clips = [
        crate::disc::Clip {
            marks_on_pes_clock: true,
            feed_span: None,
            clip_id: "00000".into(),
            in_time: 100 * 45_000,
            out_time: 200 * 45_000,
            duration_secs: 100.0,
            source_packets: 0,
        },
        crate::disc::Clip {
            marks_on_pes_clock: true,
            feed_span: None,
            clip_id: "00001".into(),
            in_time: 200 * 45_000,
            out_time: 300 * 45_000,
            duration_secs: 100.0,
            source_packets: 0,
        },
    ];
    let mut muxer = MkvMuxer::new(Cursor::new(Vec::new()), &tracks, None, 100.0, &[]).unwrap();
    muxer.set_clips(&clips);
    // 0s and 1s — both before the clip's IN mark.
    let _ = muxer.write_frame(0, 0, true, &[0x01; 16], None, None);
    let _ = muxer.write_frame(0, 1_000_000_000, true, &[0x02; 16], None, None);

    let err = muxer.finish().unwrap_err();
    assert_eq!(
        crate::error::error_code(&err),
        Some(crate::error::E_SINK_WROTE_NOTHING),
        "an emptied seam title must report SinkWroteNothing"
    );
    assert!(
        !crate::error::is_skippable_title_stub(&err),
        "it must NOT be classified as a skippable stub — that is what makes an \
             all-titles rip drop a real feature and still exit 0"
    );
}

#[test]
fn backjumped_audio_handled_by_i16_split_no_wrap() {
    // A NON-VIDEO frame back-jumping below the open cluster does NOT drive an
    // epoch (only video does, per the rc3 fix); instead the i16 block-relative
    // guard forces a fresh Cue-carrying cluster floored at t=0, avoiding wrap.
    let tracks = [make_video_track(), make_audio_track()];
    let frames = vec![
        (0usize, 0i64, true, vec![0x01; 16]),
        (0usize, 40_000_000_000i64, true, vec![0x02; 16]), // 40s
        (1usize, 0i64, true, vec![0x03; 16]),              // back-jumped audio
    ];
    let (data, frame_count) = mux_to_bytes(&tracks, &[], &frames);
    assert_eq!(frame_count, 3);
    let clusters = find_clusters(&data);
    // Cluster timestamps stay non-negative (the `as u64` write is safe) — the
    // back-jumped audio's cluster is floored at 0, never wraps.
    let ts: Vec<u64> = clusters.iter().map(|(_, _, t)| *t).collect();
    for t in &ts {
        assert!(*t <= i64::MAX as u64, "cluster ts must not have wrapped");
    }
    // Every block's cluster ts + i16 rel reconstructs its own pts (0.1 ms ticks): a
    // wrapped rel from the 40s back-jump would land the audio elsewhere.
    let abs: Vec<i64> = all_block_timestamps(&data)
        .iter()
        .map(|&(_, _, abs)| abs)
        .collect();
    assert_eq!(abs, vec![0, 400_000, 0], "video 0 s, video 40 s, audio 0 s");
    // Every cluster carries a Cue (including the back-dated split cluster),
    // so the seek index has no hole.
    assert_eq!(
        parse_cues(&data).len(),
        clusters.len(),
        "every cluster (incl. the i16-split) must have a cue"
    );
}

#[test]
fn negative_pts_audio_after_keyframe_does_not_wrap() {
    // Video keyframe at 10s anchors the base; audio at 5s is before it and must floor to
    // 0 rather than wrap the `as u64` write or the i16 relative cast.
    let tracks = [make_video_track(), make_audio_track()];
    let frames_in_order = [
        (0usize, 10_000_000_000i64, true, vec![0xBB; 16]), // video kf at 10s
        (1usize, 5_000_000_000i64, true, vec![0xAA; 8]),   // audio at 5s (< base)
    ];
    // Do NOT sort — preserve the out-of-order arrival.
    let shared = Arc::new(Mutex::new(Cursor::new(Vec::new())));
    let writer = SharedWriter(shared.clone());
    let mut muxer = MkvMuxer::new(writer, &tracks, None, 0.0, &[]).unwrap();
    for (t, pts, kf, data) in &frames_in_order {
        muxer.write_frame(*t, *pts, *kf, data, None, None).unwrap();
    }
    muxer.finish().unwrap();
    let data = shared.lock().unwrap().clone().into_inner();
    let abs: Vec<i64> = all_block_timestamps(&data)
        .iter()
        .map(|&(_, _, abs)| abs)
        .collect();
    assert_eq!(abs, [0, 0]);
}

#[test]
fn track_vint_encodes_one_two_and_three_byte_forms() {
    // 1-byte form for track numbers < 0x80, high bit set.
    let (b, n) = track_vint(1);
    assert_eq!(&b[..n], &[0x81]);
    let (b, n) = track_vint(0x7F);
    assert_eq!(&b[..n], &[0xFF]);
    // 2-byte form at/above 0x80, 0x40 length marker in the top byte.
    let (b, n) = track_vint(0x80);
    assert_eq!(&b[..n], &[0x40, 0x80]);
    let (b, n) = track_vint(0x3FFF);
    assert_eq!(&b[..n], &[0x7F, 0xFF]);
    // 3-byte form at/above 0x4000, 0x20 length marker in the top byte —
    // handled in RELEASE (no silent marker-bit clobber), not just debug.
    let (b, n) = track_vint(0x4000);
    assert_eq!(&b[..n], &[0x20, 0x40, 0x00]);
    let (b, n) = track_vint(0x1F_FFFF);
    assert_eq!(&b[..n], &[0x3F, 0xFF, 0xFF]);
}

// SimpleBlock byte layout (Matroska §6.2.3): declared size must equal
// track_vint_len + 2 (rel ts) + 1 (flags) + data, with rel-ts a signed 16-bit
// big-endian field. A wrong size desyncs elements; wrong byte order corrupts A/V sync.

/// Locate the first SimpleBlock and return (declared_size, track_vint_len,
/// rel_ts, flags, data_slice) by decoding its header inline.
fn first_simple_block_full(data: &[u8]) -> (u64, usize, i16, u8, Vec<u8>) {
    let clusters = find_clusters(data);
    let (body_start, body_size, _ts) = clusters[0];
    let body = &data[body_start..body_start + body_size as usize];
    let mut cursor = Cursor::new(body);
    // Skip CLUSTER_TIMESTAMP.
    let (tid, tsize, _) = ebml::read_element_header(&mut cursor).unwrap();
    assert_eq!(tid, ebml::CLUSTER_TIMESTAMP);
    cursor.seek(io::SeekFrom::Current(tsize as i64)).unwrap();
    loop {
        let (id, size, _) = ebml::read_element_header(&mut cursor).unwrap();
        if id == ebml::SIMPLE_BLOCK {
            let p = cursor.position() as usize;
            let b0 = body[p];
            let vl = if b0 & 0x80 != 0 { 1 } else { 2 };
            let rel = i16::from_be_bytes([body[p + vl], body[p + vl + 1]]);
            let flags = body[p + vl + 2];
            let dat = body[p + vl + 3..p + size as usize].to_vec();
            return (size, vl, rel, flags, dat);
        }
        cursor.seek(io::SeekFrom::Current(size as i64)).unwrap();
    }
}

/// A frame for `mux_with_durations`: (track, pts_ns, keyframe, data,
/// duration_ns). Aliased to keep clippy's type-complexity lint happy.
type DurFrame = (usize, i64, bool, Vec<u8>, Option<u64>);

/// Mux frames through a SharedWriter and return the finalized buffer, so
/// the final cluster is closed (size back-patched) before inspection.
fn mux_with_durations(tracks: &[MkvTrack], frames: &[DurFrame]) -> Vec<u8> {
    let shared = Arc::new(Mutex::new(Cursor::new(Vec::new())));
    let writer = SharedWriter(shared.clone());
    let mut muxer = MkvMuxer::new(writer, tracks, None, 0.0, &[]).unwrap();
    for (t, pts, kf, data, dur) in frames {
        muxer.write_frame(*t, *pts, *kf, data, *dur, None).unwrap();
    }
    muxer.finish().unwrap();
    shared.lock().unwrap().clone().into_inner()
}

#[test]
fn simple_block_declared_size_covers_exactly_the_payload() {
    let tracks = [make_video_track()];
    let payload = vec![0x11u8, 0x22, 0x33, 0x44, 0x55];
    let data = mux_with_durations(&tracks, &[(0, 0, true, payload.clone(), None)]);
    let (size, vl, rel, flags, dat) = first_simple_block_full(&data);
    // size = vint(vl) + ts(2) + flags(1) + data(5).
    assert_eq!(size as usize, vl + 2 + 1 + payload.len());
    assert_eq!(rel, 0, "first frame at cluster base → rel ts 0");
    assert_eq!(flags & 0x80, 0x80, "keyframe flag set");
    assert_eq!(dat, payload, "data must be the exact frame bytes");
}

#[test]
fn simple_block_rel_ts_is_signed_big_endian() {
    // A frame 1000 ms after the keyframe-anchored cluster (within the 3 s
    // cluster window) must encode rel ts = 1000 ms in TICKS = 10_000.
    let tracks = [make_video_track()];
    let data = mux_with_durations(
        &tracks,
        &[
            (0, 0, true, vec![0xAA], None),
            (0, 1_000_000_000, false, vec![0xBB], None),
        ],
    );
    // The second block is in the same cluster (1000ms < 3000ms boundary, and
    // 10_000 ticks < the i16 span).
    let clusters = find_clusters(&data);
    assert_eq!(clusters.len(), 1, "1s < 3s cluster window → one cluster");
    let blocks = all_block_timestamps(&data);
    // Two blocks: rel 0 and rel 10_000 (1000 ms at the 0.1 ms scale).
    let rels: Vec<i16> = blocks.iter().map(|(_, r, _)| *r).collect();
    assert!(
        rels.contains(&10_000),
        "second block rel ts must be 10_000 ticks"
    );
}

// Open-GOP B-frames shown before the cluster's keyframe carry a NEGATIVE rel ts, and the
// positive i16 edge 32767 stays in the cluster. (A step back past the 3 s discontinuity
// threshold is re-based, so -32768 is not reachable for video.)
#[test]
fn simple_block_rel_ts_negative_and_i16_edge() {
    let data = mux_with_durations(
        &[make_video_track()],
        &[
            (0, 0, true, vec![0xAA], None),
            (0, 4_000_000_000, true, vec![0xAB], None), // cluster 2 at 40_000 ticks
            (0, 3_600_000_000, false, vec![0xAC], None), // -4_000
            (0, 1_100_000_000, false, vec![0xAD], None), // -29_000
            (0, 7_276_700_000, false, vec![0xAE], None), // 40_000 + 32_767
        ],
    );
    let second: Vec<(i16, i64)> = all_block_timestamps(&data)
        .iter()
        .filter(|&&(c, _, _)| c == 40_000)
        .map(|&(_, r, a)| (r, a))
        .collect();
    assert_eq!(
        second,
        vec![
            (0, 40_000),
            (-4_000, 36_000),
            (-29_000, 11_000),
            (32_767, 72_767)
        ]
    );
}

// BlockGroup (Matroska §6.2.4): a Block inside a BlockGroup carries BlockDuration,
// and its keyframe flag bit (0x80) MUST be 0 (keyframe-ness is signalled by
// absence of ReferenceBlock). PGS subtitle frames take this path.

/// One parsed BlockGroup.
struct BlockGroupInfo {
    /// Inner BLOCK payload after the track vint, timestamp and flags.
    data: Vec<u8>,
    /// BlockDuration in ticks, or 0 when the element is absent.
    duration: u64,
    /// The Block's flags byte (0xFF when no Block was seen).
    flags: u8,
    /// Block-relative timestamp (signed, from the Block header).
    rel_ts: i16,
    /// The ReferenceBlock value in ticks, or `None` when the element is
    /// absent — which is precisely how Matroska signals a keyframe inside a
    /// BlockGroup (RFC 9559 §5.1.3.5).
    reference: Option<i64>,
    /// The Block's Matroska TrackNumber (1-based), decoded from its leading
    /// VINT. A block filed under the wrong (or a nonexistent) TrackNumber is
    /// a dropped track, not a malformed file — players simply ignore it.
    track: u64,
}

// Parse EVERY BlockGroup in the output, in emission order — a presence check alone can't
// say WHICH blocks carry ReferenceBlock.
fn all_block_groups(data: &[u8]) -> Vec<BlockGroupInfo> {
    let mut out = Vec::new();
    for (body_start, body_size, _ts) in find_clusters(data) {
        let body = &data[body_start..body_start + body_size as usize];
        let mut cursor = Cursor::new(body);
        let (tid, tsize, _) = ebml::read_element_header(&mut cursor).unwrap();
        assert_eq!(tid, ebml::CLUSTER_TIMESTAMP);
        cursor.seek(io::SeekFrom::Current(tsize as i64)).unwrap();
        while (cursor.position() as usize) < body.len() {
            // Stop at a non-whole-element tail (padding/buffer end) rather than
            // unwrapping; callers assert the BlockGroup COUNT, so a desync here
            // fails there instead of passing quietly.
            let Ok((id, size, _)) = ebml::read_element_header(&mut cursor) else {
                break;
            };
            let start = cursor.position() as usize;
            if start + size as usize > body.len() {
                break;
            }
            if id == ebml::BLOCK_GROUP {
                let bg = &body[start..start + size as usize];
                let mut bc = Cursor::new(bg);
                let mut info = BlockGroupInfo {
                    data: Vec::new(),
                    duration: 0,
                    flags: 0xFF,
                    rel_ts: 0,
                    reference: None,
                    track: 0,
                };
                while (bc.position() as usize) < bg.len() {
                    let (cid, cs, _) = ebml::read_element_header(&mut bc).unwrap();
                    let cstart = bc.position() as usize;
                    if cid == ebml::BLOCK {
                        let blk = &bg[cstart..cstart + cs as usize];
                        let vl = if blk[0] & 0x80 != 0 { 1 } else { 2 };
                        info.track = if vl == 1 {
                            (blk[0] & 0x7F) as u64
                        } else {
                            (((blk[0] & 0x3F) as u64) << 8) | blk[1] as u64
                        };
                        info.rel_ts = i16::from_be_bytes([blk[vl], blk[vl + 1]]);
                        info.flags = blk[vl + 2];
                        info.data = blk[vl + 3..].to_vec();
                    } else if cid == ebml::BLOCK_DURATION {
                        info.duration = ebml::read_uint_val(&mut bc, cs as usize).unwrap();
                        continue;
                    } else if cid == ebml::REFERENCE_BLOCK {
                        // Two's-complement big-endian, minimal width: sign-extend
                        // from the top bit of the first byte.
                        let raw = &bg[cstart..cstart + cs as usize];
                        let mut v: i64 = if raw[0] & 0x80 != 0 { -1 } else { 0 };
                        for &b in raw {
                            v = (v << 8) | b as i64;
                        }
                        info.reference = Some(v);
                    }
                    bc.seek(io::SeekFrom::Current(cs as i64)).unwrap();
                }
                out.push(info);
            }
            cursor.seek(io::SeekFrom::Current(size as i64)).unwrap();
        }
    }
    out
}

fn first_block_group(data: &[u8]) -> (Vec<u8>, u64, u8) {
    // Returns (inner BLOCK payload bytes after vint+ts+flags, block_duration_ms, flags).
    let g = all_block_groups(data);
    let first = g.first().expect("no BlockGroup found");
    (first.data.clone(), first.duration, first.flags)
}

#[test]
fn block_group_emits_block_duration_and_clears_keyframe_flag() {
    // A frame written with a duration becomes a BlockGroup. The inner Block
    // MUST have flags 0x00 (the 0x80 keyframe bit is reserved/zero inside a
    // BlockGroup per the spec), and BlockDuration must equal the ms value.
    let tracks = [make_video_track()];
    // Open a cluster with a keyframe (track 0), then a frame carrying a
    // duration. Pass keyframe=true to prove the flag is still forced to 0.
    let data = mux_with_durations(
        &tracks,
        &[
            (0, 0, true, vec![0xAA], None),
            (0, 40_000_000, true, vec![0xCC, 0xDD], Some(40_000_000)),
        ],
    );
    let (block_data, dur_ticks, flags) = first_block_group(&data);
    assert_eq!(block_data, vec![0xCC, 0xDD]);
    // BlockDuration is in ticks: 40_000_000 ns / 100_000 = 400 ticks (40 ms).
    assert_eq!(dur_ticks, 400, "BlockDuration must be 400 ticks (40 ms)");
    assert_eq!(
        flags & 0x80,
        0x00,
        "Block inside BlockGroup must clear the keyframe flag (got 0x{flags:02X})"
    );
}

#[test]
fn block_duration_floored_to_at_least_one_tick() {
    // A sub-tick duration (e.g. 50_000 ns = 0.05 ms, under the 0.1 ms tick)
    // must floor to 1 tick, never 0 — a 0-duration BlockGroup would tell
    // players to remove the artifact instantly.
    let tracks = [make_video_track()];
    let data = mux_with_durations(
        &tracks,
        &[
            (0, 0, true, vec![0xAA], None),
            (0, 10_000_000, true, vec![0xBB], Some(50_000)),
        ],
    );
    let (_, dur_ticks, _) = first_block_group(&data);
    assert_eq!(
        dur_ticks, 1,
        "sub-tick duration must floor to 1 tick, not 0"
    );
}

// ── issue #52: every subtitle block carries a BlockDuration ──────────────

fn make_subtitle_track() -> MkvTrack {
    MkvTrack {
        track_type: ebml::TRACK_TYPE_SUBTITLE,
        codec_id: ebml::CODEC_PGS,
        language: "eng".into(),
        name: String::new(),
        codec_private: None,
        is_default: false,
        is_forced: false,
        pixel_width: 0,
        pixel_height: 0,
        default_duration_ns: 0,
        display_width: 0,
        display_height: 0,
        colour_matrix: 0,
        colour_transfer: 0,
        colour_primaries: 0,
        colour_range: 0,
        interlaced: false,
        field_order: ebml::FIELD_ORDER_UNDETERMINED,
        sample_rate: 0.0,
        channels: 0,
        bit_depth: 0,
        dv_config: None,
        hdr10: None,
        mvc_params: None,
    }
}

/// Matroska TrackNumbers (1-based) of every SimpleBlock in the output, in
/// emission order. The subtitle invariant is that NONE of these is a
/// subtitle track.
fn all_simple_block_tracks(data: &[u8]) -> Vec<u64> {
    let mut out = Vec::new();
    for (body_start, body_size, _ts) in find_clusters(data) {
        let body = &data[body_start..body_start + body_size as usize];
        let mut cursor = Cursor::new(body);
        let (tid, tsize, _) = ebml::read_element_header(&mut cursor).unwrap();
        assert_eq!(tid, ebml::CLUSTER_TIMESTAMP);
        cursor.seek(io::SeekFrom::Current(tsize as i64)).unwrap();
        while (cursor.position() as usize) < body.len() {
            let Ok((id, size, _)) = ebml::read_element_header(&mut cursor) else {
                break;
            };
            let start = cursor.position() as usize;
            if start + size as usize > body.len() {
                break;
            }
            if id == ebml::SIMPLE_BLOCK {
                let blk = &body[start..start + size as usize];
                let track = if blk[0] & 0x80 != 0 {
                    (blk[0] & 0x7F) as u64
                } else {
                    (((blk[0] & 0x3F) as u64) << 8) | blk[1] as u64
                };
                out.push(track);
            }
            cursor.seek(io::SeekFrom::Current(size as i64)).unwrap();
        }
    }
    out
}

#[test]
fn subtitle_frame_with_no_duration_becomes_block_group_with_block_duration() {
    // issue #52: a SUBTITLE frame with duration=None must never be a bare
    // SimpleBlock (no DefaultDuration => unbounded cue). The muxer substitutes a
    // minimum fallback and emits a BlockGroup WITH a BlockDuration.
    let tracks = [make_subtitle_track()];
    let data = mux_with_durations(&tracks, &[(0, 0, true, vec![0x16, 0xAA], None)]);

    let groups = all_block_groups(&data);
    assert_eq!(
        groups.len(),
        1,
        "the subtitle frame must be a BlockGroup, not a SimpleBlock"
    );
    assert!(
        groups[0].duration > 0,
        "the BlockGroup must carry a BlockDuration (got {})",
        groups[0].duration
    );
    assert!(
        all_simple_block_tracks(&data).is_empty(),
        "no subtitle frame may be emitted as a bare SimpleBlock"
    );
}

#[test]
fn every_block_on_both_subtitle_tracks_has_a_block_duration() {
    // Models a Blu-ray's two PGS tracks: a DENSE dialogue track and a SPARSE
    // forced-narrative one. EVERY block on BOTH must be a BlockGroup carrying a
    // BlockDuration, even those handed in with duration=None.
    let tracks = [make_subtitle_track(), make_subtitle_track()];
    let frames: Vec<DurFrame> = vec![
        // Track 0 (dense): opens the cluster, then two more, mixing a real
        // duration with two None durations.
        (0, 0, true, vec![0x16, 0x01], Some(2_000_000_000)),
        (0, 1_000_000_000, true, vec![0x16, 0x02], None),
        (0, 2_000_000_000, true, vec![0x16, 0x03], None),
        // Track 1 (sparse): a single forced cue, handed in with no duration.
        (1, 500_000_000, true, vec![0x16, 0xFF], None),
    ];
    let data = mux_with_durations(&tracks, &frames);

    assert!(
        all_simple_block_tracks(&data).is_empty(),
        "no subtitle frame on EITHER track may be a bare SimpleBlock"
    );
    let groups = all_block_groups(&data);
    assert_eq!(groups.len(), 4, "all four subtitle frames are BlockGroups");
    for g in &groups {
        assert!(
            g.duration > 0,
            "every subtitle block must carry a BlockDuration (track {}, dur {})",
            g.track,
            g.duration
        );
    }
    // Both subtitle tracks (Matroska TrackNumbers 1 and 2) are represented.
    assert!(groups.iter().any(|g| g.track == 1), "dense track present");
    assert!(groups.iter().any(|g| g.track == 2), "sparse track present");
}

// A VobSub SPU: 4-byte header, 2 pixel bytes, then a STA_DSP DCSQ (delay 0)
// chained to a STP_DSP DCSQ at `stop_delay` (units of 1024/90000 s).
fn vobsub_spu(stop_delay: u16) -> Vec<u8> {
    let mut spu = vec![0, 18, 0, 6, 0xAB, 0xCD];
    spu.extend_from_slice(&[0, 0, 0, 12, 0x01, 0xFF]);
    spu.extend_from_slice(&stop_delay.to_be_bytes());
    spu.extend_from_slice(&[0, 12, 0x02, 0xFF]);
    spu
}

#[test]
fn vobsub_block_duration_comes_from_the_spu_stop_command() {
    let mut track = make_subtitle_track();
    track.codec_id = ebml::CODEC_VOBSUB;
    // 0x0100 * 1024 / 90 kHz = 2.9127 s -> 29_127 ticks at 0.1 ms.
    let data = mux_with_durations(&[track], &[(0, 0, true, vobsub_spu(0x0100), None)]);
    let groups = all_block_groups(&data);
    assert_eq!(groups.len(), 1);
    assert_eq!(groups[0].duration, 29_127, "SPU stop time, not a 1 s guess");
}

// The stop time is found past every command that precedes it in the first DCSQ.
#[test]
fn vobsub_stop_is_found_after_commands_with_arguments() {
    let mut track = make_subtitle_track();
    track.codec_id = ebml::CODEC_VOBSUB;
    let mut spu = vec![0, 0, 0, 6, 0xAB, 0xCD];
    // delay 0x0100, next = itself; STA_DSP, SET_COLOR, SET_CONTR, SET_DAREA, SET_DSPXA, STP_DSP.
    spu.extend_from_slice(&[0x01, 0x00, 0, 6, 0x01]);
    spu.extend_from_slice(&[0x03, 0x11, 0x22, 0x04, 0x33, 0x44]);
    spu.extend_from_slice(&[0x05, 1, 2, 3, 4, 5, 6, 0x06, 1, 2, 3, 4, 0x02, 0xFF]);
    let len = spu.len() as u16;
    spu[..2].copy_from_slice(&len.to_be_bytes());
    let data = mux_with_durations(&[track], &[(0, 0, true, spu, None)]);
    let groups = all_block_groups(&data);
    assert_eq!(groups.len(), 1);
    assert_eq!(
        groups[0].duration, 29_127,
        "the real stop, not the 10 s cap"
    );
}

// A VobSub SPU with no stop command ends at the next SPU on its track, else
// after a 10 s cap.
#[test]
fn vobsub_without_a_stop_ends_at_the_next_spu_or_the_cap() {
    let mut track = make_subtitle_track();
    track.codec_id = ebml::CODEC_VOBSUB;
    // One DCSQ at offset 6: delay 0, next = itself, STA_DSP, CMD_END.
    let spu = vec![0, 12, 0, 6, 0xAB, 0xCD, 0, 0, 0, 6, 0x01, 0xFF];
    let data = mux_with_durations(
        &[track],
        &[
            (0, 0, true, spu.clone(), None),
            (0, 2_000_000_000, true, spu, None),
        ],
    );
    let groups = all_block_groups(&data);
    assert_eq!(groups.len(), 2);
    assert_eq!(groups[0].duration, 20_000, "ends at the next SPU");
    assert_eq!(groups[1].duration, 100_000, "last one capped at 10 s");
}

// A PGS display set is written before its end is known: its duration is filled in from the
// next set on ITS track, capped at 30 s, and it stands where it arrived in the file.
#[test]
fn an_open_pgs_block_ends_at_the_next_set_on_its_track() {
    let tracks = [
        make_video_track(),
        make_subtitle_track(),
        make_subtitle_track(),
    ];
    let set = |n| vec![0x16, n];
    let data = mux_with_durations(
        &tracks,
        &[
            (0, 0, true, vec![0xAA], None),
            (1, 100_000_000, true, set(1), None),
            (2, 200_000_000, true, set(2), None),
            (0, 1_000_000_000, false, vec![0xBB], None),
            (1, 2_100_000_000, true, set(3), Some(0)),
            (1, 2_500_000_000, true, set(4), None),
            (0, 40_000_000_000, true, vec![0xCC], None),
            (1, 40_100_000_000, true, set(5), Some(0)),
        ],
    );
    let groups: Vec<_> = all_block_groups(&data)
        .iter()
        .map(|g| (g.track, g.duration))
        .collect();
    assert_eq!(
        groups,
        [(2, 20_000), (3, 300_000), (2, 1), (2, 300_000), (2, 1)],
        "ends at the next set; no next set, or one 37 s on: 30 s"
    );
}

#[test]
fn a_durationless_pgs_block_is_not_cut_to_one_second() {
    let data = mux_with_durations(
        &[make_subtitle_track()],
        &[(0, 0, true, vec![0x16, 0xAA], None)],
    );
    let groups = all_block_groups(&data);
    assert_eq!(groups.len(), 1);
    assert_eq!(
        groups[0].duration, 300_000,
        "a self-terminating cue lasts the 30 s fallback, not 1 s"
    );
}

// Cluster boundary (CLUSTER_DURATION_TICKS): a new cluster opens on a video
// keyframe once >= the cluster duration has elapsed since the open cluster's
// timestamp; one just under the boundary stays in the current cluster.

#[test]
fn keyframe_at_cluster_boundary_opens_new_cluster() {
    let tracks = [make_video_track()];
    // Keyframe at exactly 2000 ms (== the 2 s cluster window) → new cluster.
    let data = mux_with_durations(
        &tracks,
        &[
            (0, 0, true, vec![0xAA], None),
            (0, 2_000_000_000, true, vec![0xBB], None),
        ],
    );
    assert_eq!(
        find_clusters(&data).len(),
        2,
        "keyframe at the 2s boundary must open a second cluster"
    );
}

#[test]
fn keyframe_just_under_cluster_window_stays_in_cluster() {
    let tracks = [make_video_track()];
    // Keyframe at 1999 ms (< 2000 nominal, and 19990 ticks < i16 span) → same
    // cluster.
    let data = mux_with_durations(
        &tracks,
        &[
            (0, 0, true, vec![0xAA], None),
            (0, 1_999_000_000, true, vec![0xBB], None),
        ],
    );
    assert_eq!(
        find_clusters(&data).len(),
        1,
        "keyframe under the cluster window must stay in the open cluster"
    );
}

// monotonic_ts saturating add — at i64::MAX the +1 must saturate, not
// overflow-panic; the strictly-monotonic invariant relies on saturating_add.

#[test]
fn monotonic_ts_saturates_at_i64_max() {
    // prev = i64::MAX, pts equal → saturating_add(1) caps at i64::MAX rather
    // than wrapping to i64::MIN.
    assert_eq!(monotonic_ts(Some(i64::MAX), i64::MAX), i64::MAX);
    // A pts already above prev+1 is left alone.
    assert_eq!(monotonic_ts(Some(10), 100), 100);
}

// SeekHead entries use fixed-width SeekID (4-byte binary, 0x84) and SeekPosition (8-byte
// uint, 0x88) so they can be back-patched in place. dolby_vision_config (dvcC) bit packing:
#[test]
fn dolby_vision_config_packs_level_and_compat_id() {
    // profile 7, level 6 (0b00110), bl_compat_id 1.
    let c = dolby_vision_config(7, 6, true, 1);
    assert_eq!(c.len(), 24);
    // level high bit = (6 >> 5) & 1 = 0 → byte2 low bit 0; profile 7 in top.
    // byte2 = profile(7) << 1 | level_high_bit(0).
    assert_eq!(c[2], 7 << 1);
    assert_eq!(c[2] & 0x01, 0, "level bit 5 is 0 for level 6");
    // byte3: (6 & 0x1F) << 3 | rpu|el|bl = (6<<3) | 0b111 = 0x30 | 0x07.
    assert_eq!(c[3], (6 << 3) | 0b111);
    // byte4: bl_compat_id 1 in the top nibble.
    assert_eq!(c[4], 1 << 4);
    // Reserved tail is zero.
    assert!(c[5..].iter().all(|&b| b == 0), "v[5..24] reserved = 0");
}

#[test]
fn dolby_vision_config_high_level_sets_byte2_low_bit() {
    // A level with bit 5 set (>= 32) must place that bit in byte2's LSB.
    // level 0x20 → (0x20 >> 5) & 1 = 1.
    let c = dolby_vision_config(7, 0x20, true, 0);
    assert_eq!(c[2] & 0x01, 1, "level bit 5 belongs in byte2 LSB");
    // and byte3 carries the low 5 bits (0x20 & 0x1F = 0) << 3.
    assert_eq!(c[3] >> 3, 0);
}

// Full round-trip: mux frames -> MKV bytes -> MkvStream reader -> frames. The
// strongest "never silently truncate" property: every written frame must be
// readable back with the same track, keyframe flag and data.

#[test]
fn muxed_frames_round_trip_through_reader() {
    use crate::pes::PesSource as _;
    let tracks = [make_video_track(), make_audio_track()];
    // Two video keyframes + interleaved audio, all within one cluster.
    let frames = vec![
        (0usize, 0i64, true, vec![0x01, 0x02, 0x03]),
        (1usize, 0i64, false, vec![0x0B, 0x77, 0x00]),
        (0usize, 1_000_000_000i64, false, vec![0x04, 0x05]),
    ];
    let (data, count) = mux_to_bytes(&tracks, &[], &frames);
    assert_eq!(count, 3, "all three frames must be written");

    let mut stream = super::super::mkvstream::MkvStream::open(Cursor::new(data)).unwrap();
    let mut read_back = Vec::new();
    while let Some(f) = stream.read().unwrap() {
        read_back.push((f.track, f.keyframe, f.data));
    }
    // All three frames survive the round trip (no silent drop/truncation).
    assert_eq!(read_back.len(), 3, "every muxed frame must read back");
    // Track 0 video keyframe with its exact bytes is present.
    assert!(
        read_back
            .iter()
            .any(|(t, kf, d)| *t == 0 && *kf && d == &[0x01, 0x02, 0x03])
    );
    // Track 1 audio frame bytes survive.
    assert!(
        read_back
            .iter()
            .any(|(t, _, d)| *t == 1 && d == &[0x0B, 0x77, 0x00])
    );
}

#[test]
fn audio_track_emits_sampling_frequency_and_channels() {
    // An audio TrackEntry must contain an Audio element (0xE1) with
    // SamplingFrequency (0xB5, an 8-byte float) and Channels (0x9F).
    // Without these, players can't configure the audio decoder.
    let tracks = [make_video_track(), make_audio_track()];
    let muxer = MkvMuxer::new(Cursor::new(Vec::new()), &tracks, None, 0.0, &[]).unwrap();
    let data = muxer.writer.into_inner();
    assert!(
        find_id(&data, ebml::AUDIO).is_some(),
        "Audio element present"
    );
    assert!(
        find_id(&data, ebml::SAMPLING_FREQUENCY).is_some(),
        "SamplingFrequency present"
    );
    assert!(find_id(&data, ebml::CHANNELS).is_some(), "Channels present");
}

// A late AAC CodecPrivate fills the reserve exactly, whatever its length: the
// TrackEntry still parses and the bytes after it are untouched.
#[test]
fn late_aac_codec_private_fills_the_reserve_exactly() {
    for len in [2usize, 13, 14, 40, 123, 124, 125] {
        let mut aac = make_audio_track();
        aac.codec_id = ebml::CODEC_AAC;
        let mut muxer = MkvMuxer::new(Cursor::new(Vec::new()), &[aac], None, 0.0, &[]).unwrap();
        let cp: Vec<u8> = (1..=len as u8).collect();
        assert!(muxer.set_codec_private(0, &cp).unwrap(), "len {len}");
        let data = muxer.writer.into_inner();
        let (te_start, te_size) = first_track_entry(&data);
        let children = master_children(&data, te_start, te_size);
        let (_, off, size) = *children
            .iter()
            .find(|(id, _, _)| *id == ebml::CODEC_PRIVATE)
            .expect("CodecPrivate present");
        assert_eq!(&data[off..off + size as usize], &cp[..], "len {len}");
        let end = children.iter().map(|&(_, o, s)| o + s as usize).max();
        assert_eq!(
            end,
            Some(te_start + te_size),
            "len {len}: children fill the entry"
        );
        assert!(children.iter().any(|(id, _, _)| *id == ebml::AUDIO));
    }
    let mut aac = make_audio_track();
    aac.codec_id = ebml::CODEC_AAC;
    let mut muxer = MkvMuxer::new(Cursor::new(Vec::new()), &[aac], None, 0.0, &[]).unwrap();
    assert!(
        !muxer.set_codec_private(0, &[0u8; 126]).unwrap(),
        "does not fit"
    );
}

#[test]
fn video_colour_element_emitted_only_when_hdr_metadata_present() {
    // A video track with colour metadata (matrix/transfer) must emit the
    // Colour element (0x55B0); a plain SDR track with all-zero colour must
    // not. The conditional is `colour_matrix > 0 || colour_transfer > 0`.
    let mut hdr_video = make_video_track();
    hdr_video.colour_matrix = 9; // bt2020nc
    hdr_video.colour_transfer = 16; // PQ
    let muxer = MkvMuxer::new(Cursor::new(Vec::new()), &[hdr_video], None, 0.0, &[]).unwrap();
    let data = muxer.writer.into_inner();
    assert!(
        find_id(&data, ebml::COLOUR).is_some(),
        "Colour element must be emitted for HDR track"
    );

    // make_video_track has zero colour fields → no Colour element.
    let muxer = MkvMuxer::new(
        Cursor::new(Vec::new()),
        &[make_video_track()],
        None,
        0.0,
        &[],
    )
    .unwrap();
    let data = muxer.writer.into_inner();
    assert!(
        find_id(&data, ebml::COLOUR).is_none(),
        "no Colour element when colour metadata is all zero"
    );
}

// HDR10 static metadata, when measured, is emitted inside Colour as
// MasteringMetadata + MaxCLL/MaxFALL — OMITTED for SDR. Asserts the
// exact H.265 → Matroska unit conversions.
#[test]
fn video_emits_hdr10_mastering_and_cll_with_correct_scaling() {
    use crate::mux::codec::Hdr10Metadata;

    // Raw SEI integers (SEI primary order G, B, R):
    //   primaries chromaticity ×0.00002, luminance ×0.0001, CLL/FALL verbatim.
    let h = Hdr10Metadata {
        display_primaries_x: [8500, 6550, 35400], // G, B, R
        display_primaries_y: [39850, 2300, 14600],
        white_point_x: 15635,
        white_point_y: 16450,
        max_display_mastering_luminance: 10_000_000, // 1000 cd/m²
        min_display_mastering_luminance: 1,          // 0.0001 cd/m²
        max_content_light_level: Some(1000),
        max_pic_average_light_level: Some(400),
    };
    let mut v = make_video_track();
    v.colour_matrix = 9;
    v.colour_transfer = 16;
    v.colour_primaries = 9;
    v.colour_range = 1;
    v.hdr10 = Some(h);
    let muxer = MkvMuxer::new(Cursor::new(Vec::new()), &[v], None, 0.0, &[]).unwrap();
    let data = muxer.writer.into_inner();

    // Read the 8-byte BE f64 that follows a float element ID (+ 1-byte size).
    let read_float = |id: u32| -> f64 {
        let off = find_id(&data, id).unwrap_or_else(|| panic!("element {id:#x} present"));
        assert_eq!(
            data[off + 2],
            0x88,
            "float element {id:#x} declares 8 bytes"
        );
        let mut b = [0u8; 8];
        b.copy_from_slice(&data[off + 3..off + 11]);
        f64::from_be_bytes(b)
    };
    let read_uint = |id: u32| -> u64 {
        let off = find_id(&data, id).unwrap_or_else(|| panic!("element {id:#x} present"));
        let len = (data[off + 2] & 0x7F) as usize;
        let mut val = 0u64;
        for &byte in &data[off + 3..off + 3 + len] {
            val = (val << 8) | byte as u64;
        }
        val
    };

    assert!(
        find_id(&data, ebml::MASTERING_METADATA).is_some(),
        "MasteringMetadata present"
    );
    // R is SEI index 2, G index 0, B index 1.
    assert_eq!(
        read_float(ebml::PRIMARY_R_CHROMATICITY_X),
        35400.0 * 0.00002
    );
    assert_eq!(
        read_float(ebml::PRIMARY_R_CHROMATICITY_Y),
        14600.0 * 0.00002
    );
    assert_eq!(read_float(ebml::PRIMARY_G_CHROMATICITY_X), 8500.0 * 0.00002);
    assert_eq!(
        read_float(ebml::PRIMARY_G_CHROMATICITY_Y),
        39850.0 * 0.00002
    );
    assert_eq!(read_float(ebml::PRIMARY_B_CHROMATICITY_X), 6550.0 * 0.00002);
    assert_eq!(read_float(ebml::PRIMARY_B_CHROMATICITY_Y), 2300.0 * 0.00002);
    assert_eq!(
        read_float(ebml::WHITE_POINT_CHROMATICITY_X),
        15635.0 * 0.00002
    );
    assert_eq!(
        read_float(ebml::WHITE_POINT_CHROMATICITY_Y),
        16450.0 * 0.00002
    );
    // Luminance: 10_000_000 × 0.0001 = 1000.0 cd/m²; 1 × 0.0001 = 0.0001.
    assert_eq!(read_float(ebml::LUMINANCE_MAX), 1000.0);
    assert_eq!(read_float(ebml::LUMINANCE_MIN), 0.0001);
    // MaxCLL / MaxFALL are cd/m² uints, verbatim.
    assert_eq!(read_uint(ebml::MAX_CLL), 1000);
    assert_eq!(read_uint(ebml::MAX_FALL), 400);
}

/// Mastering-display SEI without content light: MasteringMetadata is written,
/// MaxCLL/MaxFALL are omitted rather than written as zero.
#[test]
fn mastering_only_hdr10_omits_max_cll_and_max_fall() {
    let mut v = make_video_track();
    v.colour_matrix = 9;
    v.colour_transfer = 16;
    v.colour_primaries = 9;
    v.hdr10 = Some(crate::mux::codec::Hdr10Metadata {
        display_primaries_x: [8500, 6550, 35400],
        display_primaries_y: [39850, 2300, 14600],
        white_point_x: 15635,
        white_point_y: 16450,
        max_display_mastering_luminance: 10_000_000,
        min_display_mastering_luminance: 50,
        max_content_light_level: None,
        max_pic_average_light_level: None,
    });
    let muxer = MkvMuxer::new(Cursor::new(Vec::new()), &[v], None, 0.0, &[]).unwrap();
    let data = muxer.writer.into_inner();
    assert!(find_id(&data, ebml::MASTERING_METADATA).is_some());
    assert!(find_id(&data, ebml::LUMINANCE_MAX).is_some());
    assert!(find_id(&data, ebml::MAX_CLL).is_none());
    assert!(find_id(&data, ebml::MAX_FALL).is_none());
}

/// An SDR track (no measured HDR10) must NOT emit MasteringMetadata, MaxCLL,
/// or MaxFALL — the metadata is never fabricated.
#[test]
fn sdr_video_omits_hdr10_metadata() {
    // A track with CICP signalling but hdr10 = None: Colour is emitted, but
    // none of the HDR10 children are.
    let mut v = make_video_track();
    v.colour_matrix = 1; // bt709
    v.colour_transfer = 1;
    assert!(v.hdr10.is_none());
    let muxer = MkvMuxer::new(Cursor::new(Vec::new()), &[v], None, 0.0, &[]).unwrap();
    let data = muxer.writer.into_inner();
    assert!(
        find_id(&data, ebml::COLOUR).is_some(),
        "Colour still emitted"
    );
    assert!(
        find_id(&data, ebml::MASTERING_METADATA).is_none(),
        "no MasteringMetadata for SDR"
    );
    assert!(find_id(&data, ebml::MAX_CLL).is_none(), "no MaxCLL for SDR");
    assert!(
        find_id(&data, ebml::MAX_FALL).is_none(),
        "no MaxFALL for SDR"
    );
}

#[test]
fn video_emits_flag_interlaced_and_field_order() {
    // An interlaced track must emit FlagInterlaced=1 and its FieldOrder
    // value. A progressive track must emit FlagInterlaced=2 and NO
    // FieldOrder.
    let mut interlaced = make_video_track();
    interlaced.interlaced = true;
    interlaced.field_order = ebml::FIELD_ORDER_TFF;
    let muxer = MkvMuxer::new(Cursor::new(Vec::new()), &[interlaced], None, 0.0, &[]).unwrap();
    let data = muxer.writer.into_inner();
    let fi = find_id(&data, ebml::FLAG_INTERLACED).expect("FlagInterlaced present");
    // [id=0x9A][size=0x81][value]
    assert_eq!(
        data[fi + 2],
        ebml::INTERLACED_INTERLACED as u8,
        "FlagInterlaced must be 1 (interlaced)"
    );
    let fo = find_id(&data, ebml::FIELD_ORDER).expect("FieldOrder present");
    assert_eq!(
        data[fo + 2],
        ebml::FIELD_ORDER_TFF,
        "FieldOrder value must round-trip through the writer"
    );

    // Progressive track: FlagInterlaced=2, no FieldOrder.
    let muxer = MkvMuxer::new(
        Cursor::new(Vec::new()),
        &[make_video_track()],
        None,
        0.0,
        &[],
    )
    .unwrap();
    let data = muxer.writer.into_inner();
    let fi = find_id(&data, ebml::FLAG_INTERLACED).expect("FlagInterlaced present");
    assert_eq!(
        data[fi + 2],
        ebml::INTERLACED_PROGRESSIVE as u8,
        "FlagInterlaced must be 2 (progressive)"
    );
    assert!(
        find_id(&data, ebml::FIELD_ORDER).is_none(),
        "no FieldOrder for progressive content"
    );
}

#[test]
fn video_576i_field_order_undetermined_at_track_build() {
    // Field order is a bitstream property the IFO/MPLS scan cannot know, so the
    // track is built UNDETERMINED — never a scan-time guess; the mux stream sets
    // the MEASURED value from the first coded picture (apply_coding_to_track).
    let v = VideoStream {
        pid: 0xE0,
        codec: Codec::Mpeg2,
        resolution: Resolution::R576i,
        frame_rate: crate::disc::FrameRate::F25,
        hdr: HdrFormat::Sdr,
        color_space: ColorSpace::Bt470bg,
        display_aspect: Some((16, 9)),
        secondary: false,
        label: Default::default(),
        measured_cicp: None,
    };
    let t = MkvTrack::video(&v);
    assert!(t.interlaced, "576i is interlaced (FlagInterlaced=1)");
    assert_eq!(
        t.field_order,
        ebml::FIELD_ORDER_UNDETERMINED,
        "field order is not known at scan — set later from the measured picture"
    );
}

#[test]
fn interlaced_576i_omits_default_decoded_field_duration_keeps_full_frame_duration() {
    // Windows-fps regression: a 576i25 track must carry FULL-FRAME DefaultDuration
    // (40ms -> 25fps) and NOT emit DefaultDecodedFieldDuration. rc.5.1's 20ms field
    // duration made Explorer report 12.5fps/VFR; a known-good rip omits it (25fps/CFR).
    let v = VideoStream {
        pid: 0xE0,
        codec: Codec::Mpeg2,
        resolution: Resolution::R576i,
        frame_rate: crate::disc::FrameRate::F25,
        hdr: HdrFormat::Sdr,
        color_space: ColorSpace::Bt470bg,
        display_aspect: None,
        secondary: false,
        label: Default::default(),
        measured_cicp: None,
    };
    let t = MkvTrack::video(&v);
    assert_eq!(t.default_duration_ns, 40_000_000, "frame duration is 40 ms");
    let muxer = MkvMuxer::new(Cursor::new(Vec::new()), &[t], None, 0.0, &[]).unwrap();
    let data = muxer.writer.into_inner();
    // DefaultDuration (frame) present and = 40 ms → drives the 25 fps report.
    let dd = find_id(&data, ebml::DEFAULT_DURATION).expect("DefaultDuration present");
    let frame_ns = u32::from_be_bytes([data[dd + 4], data[dd + 5], data[dd + 6], data[dd + 7]]);
    assert_eq!(frame_ns, 40_000_000, "DefaultDuration is the full frame");
    // DefaultDecodedFieldDuration must be ABSENT — this is the fix.
    assert!(
        find_id(&data, DEFAULT_DECODED_FIELD_DURATION).is_none(),
        "DefaultDecodedFieldDuration must NOT be written (Windows halves the rate when it is)"
    );
    // Interlace signalling is RETAINED so deinterlacers still engage and
    // a media analyzer (which also reads scan type from the MPEG-2 ES) agrees.
    let fi = find_id(&data, ebml::FLAG_INTERLACED).expect("FlagInterlaced present");
    assert_eq!(
        data[fi + 2],
        ebml::INTERLACED_INTERLACED as u8,
        "FlagInterlaced=1 retained"
    );
    // FieldOrder is set at mux time from the first coded picture's measured
    // field order. A track built directly (no measured picture) carries
    // UNDETERMINED, so the element is omitted — never a scan-time guess.
    assert!(
        find_id(&data, ebml::FIELD_ORDER).is_none(),
        "FieldOrder omitted until measured — no guess at track build"
    );
}

#[test]
fn progressive_video_omits_field_duration() {
    // A progressive track must NOT carry DefaultDecodedFieldDuration.
    let t = make_video_track(); // progressive
    let muxer = MkvMuxer::new(Cursor::new(Vec::new()), &[t], None, 0.0, &[]).unwrap();
    let data = muxer.writer.into_inner();
    assert!(
        find_id(&data, DEFAULT_DECODED_FIELD_DURATION).is_none(),
        "no field duration for progressive content"
    );
}

#[test]
fn default_duration_is_a_track_child_and_flag_interlaced_a_video_child() {
    // The Matroska schema puts DefaultDuration in TrackEntry and FlagInterlaced in Video.
    let mut t = make_video_track();
    t.interlaced = true;
    t.field_order = ebml::FIELD_ORDER_TFF;
    let muxer = MkvMuxer::new(Cursor::new(Vec::new()), &[t], None, 0.0, &[]).unwrap();
    let data = muxer.writer.into_inner();

    let (te_start, te_size) = first_track_entry(&data);
    let te_children = master_children(&data, te_start, te_size);

    // Locate the Video master (a direct child of TrackEntry).
    let (_, vid_start, vid_size) = te_children
        .iter()
        .copied()
        .find(|(id, _, _)| *id == ebml::VIDEO)
        .expect("Video master present");
    let vid_children = master_children(&data, vid_start, vid_size as usize);
    // DefaultDuration is a TrackEntry child, not in Video.
    assert!(
        te_children
            .iter()
            .any(|(id, _, _)| *id == ebml::DEFAULT_DURATION),
        "DefaultDuration must be a direct child of TrackEntry"
    );
    assert!(
        !vid_children
            .iter()
            .any(|(id, _, _)| *id == ebml::DEFAULT_DURATION),
        "DefaultDuration must NOT be nested inside the Video master"
    );
    // FlagInterlaced / FieldOrder ARE Video children (the spec's split).
    assert!(
        vid_children
            .iter()
            .any(|(id, _, _)| *id == ebml::FLAG_INTERLACED),
        "FlagInterlaced is a Video child"
    );
}

/// Helper: read the 1-byte value of a `[id][size=0x81][value]` uint element
/// among the direct children of the Video master of the first TrackEntry.
fn video_child_u8(data: &[u8], id: u32) -> Option<u8> {
    let (te_start, te_size) = first_track_entry(data);
    let (_, vid_start, vid_size) = master_children(data, te_start, te_size)
        .into_iter()
        .find(|(c, _, _)| *c == ebml::VIDEO)?;
    let (_, child_start, child_size) = master_children(data, vid_start, vid_size as usize)
        .into_iter()
        .find(|(c, _, _)| *c == id)?;
    // 1-byte uint value sits at the child body start.
    (child_size == 1).then(|| data[child_start])
}

#[test]
fn pal_576i_emits_bt470bg_colour_codes() {
    // GUARDS audit §2 colour-code gap: dvd.rs only asserts at the stream layer
    // (ColorSpace::Bt470bg), not the actual CICP tuple emitted in the MKV, so
    // a swap with NTSC's (6,6,6) would go uncaught without this test.
    let v = VideoStream {
        pid: 0xE0,
        codec: Codec::Mpeg2,
        resolution: Resolution::R576i,
        frame_rate: crate::disc::FrameRate::F25,
        hdr: HdrFormat::Sdr,
        color_space: ColorSpace::Bt470bg,
        display_aspect: Some((16, 9)),
        secondary: false,
        label: Default::default(),
        measured_cicp: None,
    };
    let t = MkvTrack::video(&v);
    assert_eq!(
        (
            t.colour_matrix,
            t.colour_transfer,
            t.colour_primaries,
            t.colour_range
        ),
        (5, 5, 5, 1),
        "PAL SD must map to BT.470BG (5,5,5,1)"
    );
    let muxer = MkvMuxer::new(Cursor::new(Vec::new()), &[t], None, 0.0, &[]).unwrap();
    let data = muxer.writer.into_inner();
    // Depth-scoped: Colour master inside Video, with the exact CICP codes.
    let (te_start, te_size) = first_track_entry(&data);
    let (_, vid_start, vid_size) = master_children(&data, te_start, te_size)
        .into_iter()
        .find(|(id, _, _)| *id == ebml::VIDEO)
        .expect("Video master");
    let (_, col_start, col_size) = master_children(&data, vid_start, vid_size as usize)
        .into_iter()
        .find(|(id, _, _)| *id == ebml::COLOUR)
        .expect("Colour master present for PAL SD");
    let col = master_children(&data, col_start, col_size as usize);
    let val = |id: u32| -> u8 {
        let (_, off, sz) = col.iter().copied().find(|(c, _, _)| *c == id).unwrap();
        assert_eq!(sz, 1, "single-byte CICP value");
        data[off]
    };
    assert_eq!(
        val(ebml::MATRIX_COEFFICIENTS),
        5,
        "PAL matrix = BT.470BG (5)"
    );
    assert_eq!(
        val(ebml::TRANSFER_CHARACTERISTICS),
        5,
        "PAL transfer = BT.470BG (5)"
    );
    assert_eq!(val(ebml::PRIMARIES), 5, "PAL primaries = BT.470BG (5)");
    assert_eq!(val(ebml::RANGE), 1, "PAL range = limited (1)");
}

#[test]
fn ntsc_480i_emits_smpte170m_colour_codes() {
    // Mirror of the PAL test: NTSC SD must emit (6,6,6,1) — SMPTE-170M /
    // BT.601-525 — not BT.470BG's (5,5,5). Together the two tests pin the
    // PAL/NTSC colour split at the emitted-byte layer.
    let v = VideoStream {
        pid: 0xE0,
        codec: Codec::Mpeg2,
        resolution: Resolution::R480i,
        frame_rate: crate::disc::FrameRate::F29_97,
        hdr: HdrFormat::Sdr,
        color_space: ColorSpace::Smpte170m,
        display_aspect: Some((4, 3)),
        secondary: false,
        label: Default::default(),
        measured_cicp: None,
    };
    let t = MkvTrack::video(&v);
    assert_eq!(
        (
            t.colour_matrix,
            t.colour_transfer,
            t.colour_primaries,
            t.colour_range
        ),
        (6, 6, 6, 1),
        "NTSC SD must map to SMPTE-170M (6,6,6,1)"
    );
    let muxer = MkvMuxer::new(Cursor::new(Vec::new()), &[t], None, 0.0, &[]).unwrap();
    let data = muxer.writer.into_inner();
    let (te_start, te_size) = first_track_entry(&data);
    let (_, vid_start, vid_size) = master_children(&data, te_start, te_size)
        .into_iter()
        .find(|(id, _, _)| *id == ebml::VIDEO)
        .expect("Video master");
    let (_, col_start, col_size) = master_children(&data, vid_start, vid_size as usize)
        .into_iter()
        .find(|(id, _, _)| *id == ebml::COLOUR)
        .expect("Colour master present for NTSC SD");
    let col = master_children(&data, col_start, col_size as usize);
    let val = |id: u32| -> u8 {
        let (_, off, sz) = col.iter().copied().find(|(c, _, _)| *c == id).unwrap();
        assert_eq!(sz, 1, "single-byte CICP value");
        data[off]
    };
    assert_eq!(
        val(ebml::MATRIX_COEFFICIENTS),
        6,
        "NTSC matrix = SMPTE-170M (6)"
    );
    assert_eq!(
        val(ebml::TRANSFER_CHARACTERISTICS),
        6,
        "NTSC transfer = SMPTE-170M (6)"
    );
    assert_eq!(val(ebml::PRIMARIES), 6, "NTSC primaries = SMPTE-170M (6)");
    assert_eq!(val(ebml::RANGE), 1, "NTSC range = limited (1)");
}

#[test]
fn ntsc_480i_duration_metadata_and_field_order_undetermined_at_build() {
    // NTSC 480i duration metadata (Windows-fps fix) PLUS field-order honesty: a
    // track built without a measured picture carries FieldOrder=UNDETERMINED
    // (omitted), never a hardcoded TFF guess — see apply_coding_to_track.
    let v = VideoStream {
        pid: 0xE0,
        codec: Codec::Mpeg2,
        resolution: Resolution::R480i,
        frame_rate: crate::disc::FrameRate::F29_97,
        hdr: HdrFormat::Sdr,
        color_space: ColorSpace::Smpte170m,
        display_aspect: Some((4, 3)),
        secondary: false,
        label: Default::default(),
        measured_cicp: None,
    };
    let t = MkvTrack::video(&v);
    assert!(t.interlaced, "480i is interlaced");
    assert_eq!(
        t.field_order,
        ebml::FIELD_ORDER_UNDETERMINED,
        "field order is not known at scan time — never guessed at track build"
    );
    // 480i @ 29.97: frame = 1001/30000 s = 33_366_666 ns; field = half.
    assert_eq!(
        t.default_duration_ns, 33_366_666,
        "480i frame duration is ~33.37 ms (29.97 fps, not halved)"
    );
    let muxer = MkvMuxer::new(Cursor::new(Vec::new()), &[t], None, 0.0, &[]).unwrap();
    let data = muxer.writer.into_inner();
    // FlagInterlaced is still encoded (480i IS interlaced); FieldOrder is
    // omitted until measured — never a hardcoded guess.
    assert_eq!(
        video_child_u8(&data, ebml::FLAG_INTERLACED),
        Some(ebml::INTERLACED_INTERLACED as u8),
        "480i must encode FlagInterlaced = 1"
    );
    assert_eq!(
        video_child_u8(&data, ebml::FIELD_ORDER),
        None,
        "FieldOrder omitted until measured — not a hardcoded guess"
    );
}

// Parse the Tags master into (TagTrackUID, BPS) pairs, decoding the BPS TagString to a
// number rather than substring-matching the whole file.
fn parse_bps_tags(data: &[u8]) -> Vec<(u64, u64)> {
    let mut out = Vec::new();
    let Some((_, tags_start, tags_size)) = segment_children(data)
        .into_iter()
        .find(|(id, _, _)| *id == ebml::TAGS)
    else {
        return out;
    };
    let read_uint = |start: usize, size: u64| -> u64 {
        ebml::read_uint_val(&mut Cursor::new(&data[start..]), size as usize).unwrap()
    };
    let read_str =
        |start: usize, size: u64| String::from_utf8(data[start..start + size as usize].to_vec());
    for (tag_id, tag_start, tag_size) in master_children(data, tags_start, tags_size as usize) {
        if tag_id != ebml::TAG {
            continue;
        }
        let mut uid = None;
        let mut name = None;
        let mut value = None;
        for (cid, cstart, csize) in master_children(data, tag_start, tag_size as usize) {
            match cid {
                ebml::TARGETS => {
                    for (tid, tstart, tsize) in master_children(data, cstart, csize as usize) {
                        if tid == ebml::TAG_TRACK_UID {
                            uid = Some(read_uint(tstart, tsize));
                        }
                    }
                }
                ebml::SIMPLE_TAG => {
                    for (sid, sstart, ssize) in master_children(data, cstart, csize as usize) {
                        match sid {
                            ebml::TAG_NAME => name = read_str(sstart, ssize).ok(),
                            ebml::TAG_STRING => value = read_str(sstart, ssize).ok(),
                            _ => {}
                        }
                    }
                }
                _ => {}
            }
        }
        if name.as_deref() == Some("BPS")
            && let (Some(uid), Some(value)) = (uid, value)
        {
            out.push((uid, value.parse().expect("BPS TagString must be a number")));
        }
    }
    out
}

#[test]
fn finalize_emits_per_track_bps_tags() {
    // At finalize a Tags master carries per-track BPS = bytes*8/duration_secs,
    // using the SOURCE-declared duration (muxed timeline only used if none given).
    // Here the source declares 10s while frames span 2s, so the tag must use 10s.
    let tracks = [make_video_track(), make_audio_track()];
    let shared = Arc::new(Mutex::new(Cursor::new(Vec::new())));
    let writer = SharedWriter(shared.clone());
    let mut muxer = MkvMuxer::new(writer, &tracks, None, 10.0, &[]).unwrap();
    // Two video keyframes (1000 bytes each) 2 s apart; one audio frame of
    // 500 bytes.
    muxer
        .write_frame(0, 0, true, &vec![0xABu8; 1000], None, None)
        .unwrap();
    muxer
        .write_frame(1, 0, false, &vec![0xCDu8; 500], None, None)
        .unwrap();
    muxer
        .write_frame(0, 2_000_000_000, true, &vec![0xABu8; 1000], None, None)
        .unwrap();
    muxer.finish().unwrap();
    let data = shared.lock().unwrap().clone().into_inner();

    // The Tags master must be present as a top-level Segment child.
    let children = segment_children(&data);
    assert!(
        children.iter().any(|(id, _, _)| *id == ebml::TAGS),
        "Tags element must be written at finalize"
    );
    // TrackUID is `(index + 1) | 0x100_0000` (see MkvMuxer::new).
    let video_uid = 1u64 | 0x100_0000;
    let audio_uid = 2u64 | 0x100_0000;
    let bps = parse_bps_tags(&data);
    assert_eq!(
        bps,
        vec![(video_uid, 1600), (audio_uid, 400)],
        "BPS = bytes*8/declared_duration: video 2000*8/10 = 1600, \
             audio 500*8/10 = 400"
    );
}

#[test]
fn bps_tags_use_the_backpatched_duration_when_the_source_declares_none() {
    // No declared duration -> DURATION is back-patched from the muxed timeline at
    // finish(), and BPS derives from that runtime (the max_block_ticks -> seconds ->
    // bytes*8/seconds chain was previously unasserted). Ten 40ms frames -> 0.4s runtime.
    let tracks = [make_video_track()];
    let shared = Arc::new(Mutex::new(Cursor::new(Vec::new())));
    let writer = SharedWriter(shared.clone());
    let mut muxer = MkvMuxer::new(writer, &tracks, None, 0.0, &[]).unwrap();
    for i in 0..10i64 {
        muxer
            .write_frame(
                0,
                i * 40_000_000,
                true,
                &vec![0xABu8; 500],
                Some(40_000_000),
                None,
            )
            .unwrap();
    }
    muxer.finish().unwrap();
    let data = shared.lock().unwrap().clone().into_inner();

    // The Segment DURATION is the block END of the last frame, in ticks —
    // not its start (which would understate the runtime by one frame).
    assert_eq!(
        find_duration_ticks(&data),
        Some(4000.0),
        "DURATION must cover the final frame's full presentation: 3600 + 400 ticks"
    );
    // And the BPS tag must use that same 0.4 s: 10 frames * 500 bytes * 8
    // bits / 0.4 s = 100_000 bps.
    let video_uid = 1u64 | 0x100_0000;
    assert_eq!(
        parse_bps_tags(&data),
        vec![(video_uid, 100_000)],
        "BPS = 5000 bytes * 8 / 0.4 s"
    );
}

#[test]
fn no_bps_tags_when_duration_unknown() {
    // With duration 0 (unknown) the BPS rate can't be computed; no Tags.
    let tracks = [make_video_track()];
    let frames = vec![(0usize, 0i64, true, vec![0xABu8; 1000])];
    let (data, _) = mux_to_bytes(&tracks, &[], &frames);
    let children = segment_children(&data);
    assert!(
        !children.iter().any(|(id, _, _)| *id == ebml::TAGS),
        "no Tags element when duration is unknown"
    );
}

// MP2 Channels as muxed: `frames` are Layer II frames written in order after a video
// keyframe; returns the Tracks/Audio/Channels byte and the diag lines emitted.
fn mp2_channels_written(claimed: u8, frames: &[Vec<u8>]) -> (u8, Vec<String>) {
    let mut audio = make_audio_track();
    audio.codec_id = ebml::CODEC_MP2;
    audio.channels = claimed;
    let shared = Arc::new(Mutex::new(Cursor::new(Vec::new())));
    let writer = SharedWriter(shared.clone());
    let ((), ev) = crate::testlog::capture(|| {
        let mut muxer =
            MkvMuxer::new(writer, &[make_video_track(), audio], None, 0.0, &[]).unwrap();
        muxer.write_frame(0, 0, true, &[1, 2], None, None).unwrap();
        for f in frames {
            muxer.write_frame(1, 0, false, f, None, None).unwrap();
        }
        muxer.finish().unwrap();
    });
    let data = shared.lock().unwrap().clone().into_inner();
    let (start, size) = segment_children(&data)
        .into_iter()
        .find_map(|(id, off, sz)| (id == ebml::TRACKS).then_some((off, sz as usize)))
        .expect("Tracks element present");
    let tracks = &data[start..start + size];
    let ch = find_id(tracks, ebml::CHANNELS).expect("Channels element present");
    let diag = ev
        .iter()
        .filter(|e| e.target == "freemkv::diag")
        .map(|e| e.message().to_string())
        .collect();
    (tracks[ch + 2], diag)
}

fn mp2(s: super::super::codec::mp2_channels::tests::Spec) -> Vec<u8> {
    super::super::codec::mp2_channels::tests::write(s).0
}

use super::super::codec::mp2_channels::tests::{MC_3_2_LFE, Mc, STEREO_256, Spec};

// 13818-3 §2.5.3.1 CRC-gated, committed after RUN_FRAMES matching frames in a row.
fn run(f: Vec<u8>) -> Vec<Vec<u8>> {
    vec![f; super::super::codec::mp2_channels::RUN_FRAMES as usize]
}

fn mc_frame(mc: Mc) -> Vec<u8> {
    mp2(Spec {
        mc: Some(mc),
        ..STEREO_256
    })
}

// 192 kbit/s: 11172-3 §2.4.2.3 Table 3-B.2 allows single_channel only up to 192.
const MONO_192: Spec = Spec {
    mode: 0b11,
    bitrate_index: 0b1010,
    ..STEREO_256
};

#[test]
fn mp2_ifo_6_with_extension_stream_writes_the_stereo_base() {
    let f = mc_frame(Mc {
        ext: true,
        ..MC_3_2_LFE
    });
    // 13818-3 §2.5.2.13: "'1' extension bit stream present" - not in the muxed 0xC0 track.
    assert_eq!(mp2_channels_written(6, &[f]).0, 2);
}

#[test]
fn mp2_ifo_6_mono_base_writes_1() {
    let s = Spec {
        mc: Some(Mc {
            ext: true,
            ..MC_3_2_LFE
        }),
        ..MONO_192
    };
    // 11172-3 §2.4.2.3 mode "'11' single_channel"; 13818-3 "nch ... equal to 1".
    assert_eq!(mp2_channels_written(6, &[mp2(s)]).0, 1);
}

#[test]
fn mp2_ifo_6_dual_channel_base_writes_2() {
    let s = Spec {
        mode: 0b10,
        mc: Some(Mc {
            ext: true,
            ..MC_3_2_LFE
        }),
        ..STEREO_256
    };
    // 11172-3 §2.4.2.3 mode "'10' dual_channel"; 13818-3 "nch ... 2 in other modes".
    assert_eq!(mp2_channels_written(6, &[mp2(s)]).0, 2);
}

/// This is per spec; do not change without a spec citation proving otherwise.
#[test]
fn mp2_ext_0_3_2_lfe_keeps_all_six() {
    // 13818-3 §2.5.2.13: "'0' no extension stream present"; "'10' stereo surround", lfe '1'.
    assert_eq!(mp2_channels_written(6, &run(mc_frame(MC_3_2_LFE))).0, 6);
}

#[test]
fn mp2_ext_0_3_0_writes_3() {
    let m = Mc {
        centre: 0b01,
        surround: 0b00,
        lfe: false,
        ..MC_3_2_LFE
    };
    // 13818-3 §2.5.2.13: "'01' centre channel present", "'00' no surround".
    assert_eq!(mp2_channels_written(6, &run(mc_frame(m))).0, 3);
}

/// This is per spec; do not change without a spec citation proving otherwise.
#[test]
fn mp2_matching_ifo_is_unchanged() {
    // 11172-3 §2.4.2.3 mode "'00' stereo" = the declared 2; nothing to correct.
    assert_eq!(mp2_channels_written(2, &[mp2(STEREO_256)]).0, 2);
    // "'11' single_channel" = the declared 1.
    assert_eq!(mp2_channels_written(1, &[mp2(MONO_192)]).0, 1);
}

/// Review scenario 1: coding mode 2 ("MPEG-1 or MPEG-2 without extension bit stream",
/// EP0867877A2) with a bogus 6 nibble. Ancillary bits never become channels without a
/// valid mc_crc_check (13818-3 §2.5.3.1). This is per spec; do not change without a spec
/// citation proving otherwise.
#[test]
fn mp2_bogus_ifo_6_on_mpeg1_writes_the_header_count() {
    let lookalike = mp2(Spec {
        bad_mc_crc: true,
        mc: Some(MC_3_2_LFE),
        ..STEREO_256
    });
    assert_eq!(mp2_channels_written(6, &[lookalike]).0, 2);
}

/// Review scenario 2: a nibble of 2 over a verified 5.1 base (ext '0') is 6: §2.5.3.1
/// "If the mandatory CRC-check yields a valid result, then multichannel decoding will be
/// started." This is per spec; do not change without a spec citation proving otherwise.
#[test]
fn mp2_ifo_2_over_verified_5_1_writes_6() {
    assert_eq!(mp2_channels_written(2, &run(mc_frame(MC_3_2_LFE))).0, 6);
}

#[test]
fn mp2_plain_mpeg1_declared_2_but_mono_writes_1() {
    // 13818-3 symbols: "nch ... equal to 1 for single_channel mode".
    assert_eq!(mp2_channels_written(2, &[mp2(MONO_192)]).0, 1);
}

/// Opus defect 1: a zero-filled first frame, then good 5.1 ext '0' frames, gives 6.
#[test]
fn mp2_zero_filled_first_frame_does_not_lock_in_a_count() {
    let good = mc_frame(MC_3_2_LFE);
    let zeros = vec![0u8; good.len()];
    // 11172-3 §2.4.2.3: no "syncword - the bit string '1111 1111 1111'." in the first.
    assert_eq!(
        mp2_channels_written(6, &[zeros, good.clone(), good.clone(), good]).0,
        6
    );
}

#[test]
fn mp2_damaged_frames_keep_the_ifo_value_until_one_proves_otherwise() {
    let mut cut = mc_frame(MC_3_2_LFE);
    cut.truncate(20); // ends inside the Layer II allocation (11172-3 §2.4.1.6)
    // Nothing verifiable: the declared value stands.
    assert_eq!(mp2_channels_written(6, std::slice::from_ref(&cut)).0, 6);
    let (ch, diag) = mp2_channels_written(6, &[cut, mp2(STEREO_256)]);
    // A clean MPEG-1 frame: "nch ... 2 in other modes", once the track ends.
    assert_eq!(ch, 2);
    assert!(
        diag.iter()
            .any(|m| m.contains("tag=mp2.channels") && m.contains("stored=2")),
        "{diag:?}"
    );
}

#[test]
fn mp2_no_header_keeps_the_declared_count_until_a_frame_parses() {
    // 11172-3 §2.4.2.3: "syncword - the bit string '1111 1111 1111'." - absent here.
    assert_eq!(mp2_channels_written(6, &[vec![0u8; 8]]).0, 6);
    let later = mc_frame(Mc {
        ext: true,
        ..MC_3_2_LFE
    });
    assert_eq!(mp2_channels_written(6, &[vec![0u8; 8], later]).0, 2);
}

#[test]
fn ac3_channels_corrected_from_bitstream_acmod() {
    // The audio track header claims 6 channels (IFO 5.1), but the AC-3
    // bitstream's first frame has acmod=2 (2.0 stereo). The Channels element
    // must be rewritten to 2 from the bitstream, not left at the IFO's 6.
    let mut audio = make_audio_track(); // codec A_AC3, channels = 6
    audio.channels = 6;
    let video = make_video_track();
    let shared = Arc::new(Mutex::new(Cursor::new(Vec::new())));
    let writer = SharedWriter(shared.clone());
    let mut muxer = MkvMuxer::new(writer, &[video, audio], None, 0.0, &[]).unwrap();
    // A minimal AC-3 BSI with acmod=2 (2/0 stereo), no LFE → 2 channels.
    // byte5 = bsid 8 (legacy AC-3). byte6: acmod(010) | dsurmod(00) |
    // lfeon(0) = 0b0100_0000 = 0x40. acmod_channels only needs >= 8 bytes.
    let ac3 = vec![0x0B, 0x77, 0x00, 0x00, 0x00, 8 << 3, 0x40, 0x00];
    // Open a cluster with a video keyframe first (cluster invariant).
    muxer
        .write_frame(0, 0, true, &[0x01, 0x02], None, None)
        .unwrap();
    muxer.write_frame(1, 0, false, &ac3, None, None).unwrap();
    muxer.finish().unwrap();
    let data = shared.lock().unwrap().clone().into_inner();

    // Locate the Channels element (0x9F) WITHIN the Tracks body (so a stray
    // 0x9F in cluster/AC-3 payload can't be mistaken for the element) and
    // assert the value byte is 2.
    let (tracks_start, tracks_size) = segment_children(&data)
        .into_iter()
        .find_map(|(id, off, sz)| (id == ebml::TRACKS).then_some((off, sz as usize)))
        .expect("Tracks element present");
    let tracks_body = &data[tracks_start..tracks_start + tracks_size];
    let ch = find_id(tracks_body, ebml::CHANNELS).expect("Channels element present");
    assert_eq!(
        tracks_body[ch + 2],
        2,
        "Channels must be corrected to 2 (bitstream acmod), not 6 (IFO)"
    );
}

// Tracks/Audio/Channels after one frame, for an audio track of `codec` declared with
// `declared` channels; `None` when the element is omitted.
fn channels_written(codec: &'static str, declared: u8, frame: &[u8]) -> Option<u8> {
    channels_after(codec, declared, &[frame])
}

// As `channels_written`, after each of `frames` in turn.
fn channels_after(codec: &'static str, declared: u8, frames: &[&[u8]]) -> Option<u8> {
    let mut audio = make_audio_track();
    audio.codec_id = codec;
    audio.channels = declared;
    let shared = Arc::new(Mutex::new(Cursor::new(Vec::new())));
    let writer = SharedWriter(shared.clone());
    let mut muxer = MkvMuxer::new(writer, &[make_video_track(), audio], None, 0.0, &[]).unwrap();
    muxer.write_frame(0, 0, true, &[1, 2], None, None).unwrap();
    for (i, frame) in frames.iter().enumerate() {
        let pts = i as i64 * 32_000_000;
        muxer.write_frame(1, pts, false, frame, None, None).unwrap();
    }
    muxer.finish().unwrap();
    let data = shared.lock().unwrap().clone().into_inner();
    let (start, size) = segment_children(&data)
        .into_iter()
        .find_map(|(id, off, sz)| (id == ebml::TRACKS).then_some((off, sz as usize)))
        .expect("Tracks element present");
    let tracks = &data[start..start + size];
    find_id(tracks, ebml::CHANNELS).map(|ch| tracks[ch + 2])
}

#[test]
fn dts_channels_come_from_the_bitstream() {
    use super::super::codec::dts::tests::dts_au;
    // Blu-ray playlists describe DTS-HD as "stereo + multichannel": the count arrives
    // unknown (0) and was omitted, which Matroska reads as 1.
    let hd_7_1 = dts_au(9, 1, false, Some(8)); // 5.1 core + EXSS total of 8
    assert_eq!(channels_written(ebml::CODEC_DTS, 0, &hd_7_1), Some(8));
    // M2TS declares the 5.1 core's 6 for a 7.1 stream; DTS-ES 6.1 gains its XCh channel.
    assert_eq!(channels_written(ebml::CODEC_DTS, 6, &hd_7_1), Some(8));
    let es_6_1 = dts_au(9, 2, true, None);
    assert_eq!(channels_written(ebml::CODEC_DTS, 6, &es_6_1), Some(7));
    // A matching count is left alone.
    let core_5_1 = dts_au(9, 1, false, None);
    assert_eq!(channels_written(ebml::CODEC_DTS, 6, &core_5_1), Some(6));
}

// An unreadable first frame leaves the count open: the first readable one sets it, and
// a later frame cannot change it.
#[test]
fn dts_channels_come_from_the_first_readable_frame() {
    use super::super::codec::dts::tests::dts_au;
    let hd_7_1 = dts_au(9, 1, false, Some(8));
    let stereo = dts_au(2, 0, false, None);
    let junk = [0u8; 16];
    assert_eq!(
        channels_after(ebml::CODEC_DTS, 0, &[&junk, &hd_7_1]),
        Some(8)
    );
    assert_eq!(
        channels_after(ebml::CODEC_DTS, 6, &[&junk, &junk, &stereo]),
        Some(2)
    );
    assert_eq!(
        channels_after(ebml::CODEC_DTS, 0, &[&hd_7_1, &stereo]),
        Some(8)
    );
}

// Filling in an unknown count is no contradiction: only a declared count that the
// bitstream disagrees with is warned about.
#[test]
fn dts_channels_warn_only_when_a_declared_count_is_wrong() {
    use super::super::codec::dts::tests::dts_au;
    let hd_7_1 = dts_au(9, 1, false, Some(8));
    let warns = |declared| {
        let (got, ev) =
            crate::testlog::capture(|| channels_written(ebml::CODEC_DTS, declared, &hd_7_1));
        assert_eq!(got, Some(8));
        ev.iter()
            .filter(|e| e.level == tracing::Level::WARN && e.message().contains("declared with"))
            .count()
    };
    assert_eq!(warns(0), 0);
    assert_eq!(warns(6), 1);
}

#[test]
fn dts_channels_unreadable_frame_keeps_the_declared_or_default_count() {
    // Unknown count: the placeholder is the Matroska default, as omitting it was.
    assert_eq!(channels_written(ebml::CODEC_DTS, 0, &[0u8; 16]), Some(1));
    assert_eq!(channels_written(ebml::CODEC_DTS, 6, &[0u8; 16]), Some(6));
    // AC-3 states its count too: acmod 2 is stereo.
    let ac3 = [0x0B, 0x77, 0x00, 0x00, 0x00, 8 << 3, 0x40, 0x00];
    assert_eq!(channels_written(ebml::CODEC_AC3, 0, &ac3), Some(2));
    assert_eq!(channels_written(ebml::CODEC_AC3, 0, &[0u8; 4]), Some(1));
}

#[test]
fn dolby_vision_track_emits_block_addition_mapping() {
    // A DV track (dv_config set) must emit BlockAdditionMapping (0x41E4)
    // carrying the dvcC so players recognise Dolby Vision.
    let mut dv = make_video_track();
    dv.dv_config = Some(dolby_vision_config(7, 6, true, 0));
    let muxer = MkvMuxer::new(Cursor::new(Vec::new()), &[dv], None, 0.0, &[]).unwrap();
    let data = muxer.writer.into_inner();
    assert!(
        find_id(&data, ebml::BLOCK_ADDITION_MAPPING).is_some(),
        "DV track must emit BlockAdditionMapping"
    );
    // Without dv_config, no mapping.
    let muxer = MkvMuxer::new(
        Cursor::new(Vec::new()),
        &[make_video_track()],
        None,
        0.0,
        &[],
    )
    .unwrap();
    let data = muxer.writer.into_inner();
    assert!(find_id(&data, ebml::BLOCK_ADDITION_MAPPING).is_none());
}

#[test]
fn mvc_decoder_config_record_matches_iso_14496_15_layout() {
    // subset SPS (NAL type 15): [nal_hdr, profile, compat, level, ...].
    let subset_sps = vec![0x6F, 0x80, 0x00, 0x33, 0x11, 0x22];
    let pps = vec![0x68, 0xEE, 0x3C];
    let rec = mvc_decoder_config_record(&subset_sps, &pps).expect("record builds");

    // ISO/IEC 14496-15:2013 §7.6.2 byte layout, verbatim:
    let expected: Vec<u8> = [
        vec![
            1,    // configurationVersion
            0x80, // AVCProfileIndication  = subset_sps[1]
            0x00, // profile_compatibility = subset_sps[2]
            0x33, // AVCLevelIndication    = subset_sps[3]
            0xBF, // complete_rep(1) explicit_au(0) reserved'1111' lengthSizeMinusOne=3
            0x01, // reserved'0'(1) numOfSequenceParameterSets(7)=1
            0x00, 0x06, // sequenceParameterSetLength = 6
        ],
        subset_sps.clone(),
        vec![
            1, // numOfPictureParameterSets
            0x00, 0x03, // pictureParameterSetLength = 3
        ],
        pps.clone(),
    ]
    .concat();
    assert_eq!(rec, expected, "MVCDecoderConfigurationRecord byte layout");

    // Guards: too-short SPS and empty PPS both refuse (no corrupt record).
    assert!(mvc_decoder_config_record(&[0x6F, 0x80, 0x00], &pps).is_none());
    assert!(mvc_decoder_config_record(&subset_sps, &[]).is_none());
    // Over-length param sets (> 65535) would mis-frame the 16-bit length
    // field; both must refuse rather than emit a truncated record.
    let huge = vec![0u8; 0x1_0000];
    assert!(mvc_decoder_config_record(&huge, &pps).is_none());
    assert!(mvc_decoder_config_record(&subset_sps, &huge).is_none());
}

#[test]
fn mvc_frame_emits_blockgroup_additional_and_reference() {
    // A track declaring an mvcC mapping: a keyframe with a dependent AU emits
    // BlockGroup > BlockAdditions > BlockMore {BlockAddID=2, BlockAdditional=dep};
    // a following non-keyframe adds a ReferenceBlock so it's not mistaken for a seek point.
    let mut v = make_video_track();
    v.mvc_params = Some((
        vec![0x6F, 0x80, 0x00, 0x33, 0x11, 0x22],
        vec![0x68, 0xEE, 0x3C],
    ));
    // finish() so cluster sizes are back-patched and the output can be PARSED
    // per-block rather than only byte-scanned.
    use std::sync::{Arc, Mutex};
    let shared = Arc::new(Mutex::new(Cursor::new(Vec::new())));
    let mut muxer = MkvMuxer::new(SharedWriter(shared.clone()), &[v], None, 0.0, &[]).unwrap();
    let dep_kf = [0xDEu8, 0xAD, 0xBE, 0xEF];
    let dep_p = [0xCAu8, 0xFE];
    muxer
        .write_frame(0, 0, true, &[0x65, 0x01, 0x02], None, Some(&dep_kf))
        .unwrap();
    muxer
        .write_frame(0, 40_000_000, false, &[0x41, 0x03], None, Some(&dep_p))
        .unwrap();
    muxer.finish().unwrap();
    let data = shared.lock().unwrap().clone().into_inner();

    assert!(
        find_id(&data, ebml::BLOCK_ADDITIONS).is_some(),
        "BlockAdditions (0x75A1) present"
    );
    // BlockAddID = 2 (uint): element 0xEE, size 0x81, value 0x02.
    assert!(
        data.windows(3).any(|w| w == [0xEE, 0x81, 0x02]),
        "BlockAddID must be 2"
    );
    assert!(
        data.windows(4).any(|w| w == dep_kf),
        "keyframe dependent AU present as BlockAdditional"
    );
    assert!(
        data.windows(2).any(|w| w == dep_p),
        "non-keyframe dependent AU present"
    );
    // Per-block, not a byte scan: "one exists somewhere in the file" says nothing
    // about WHICH block carries ReferenceBlock — a mutant emitting it on every
    // BlockGroup (keyframe included) passed the old presence-only check.
    let groups = all_block_groups(&data);
    assert_eq!(
        groups.len(),
        2,
        "one keyframe + one non-keyframe MVC BlockGroup"
    );
    // RFC 9559 5.1.3.5.3: a track with a DefaultDuration has one on every BlockGroup.
    assert!(groups.iter().all(|g| g.duration == 417));
    assert_eq!(
        groups[0].reference, None,
        "the MVC keyframe must carry NO ReferenceBlock — that absence IS the keyframe signal"
    );
    // The MVC BlockGroup writer takes the track number on its own call path; it
    // must be the same 1-based TrackNumber the TrackEntry declared, or a base-view
    // block filed under the wrong track is a 3D title whose left eye silently vanishes.
    assert!(
        groups.iter().all(|g| g.track == 1),
        "every MVC base-view Block belongs to TrackNumber 1, got {:?}",
        groups.iter().map(|g| g.track).collect::<Vec<_>>()
    );
    // Assert the OFFSET, not just presence — a mutant emitting a constant or
    // wrong-signed offset would pass a presence-only check; the keyframe sits at
    // tick 0, so the offset is the negated block-relative timestamp.
    let off = groups[1]
        .reference
        .expect("the non-keyframe MVC base frame must carry a ReferenceBlock");
    assert_eq!(
        off,
        -(groups[1].rel_ts as i64),
        "the MVC ReferenceBlock must point back to the keyframe at tick 0"
    );
}

#[test]
fn additional_dropped_when_track_has_no_mvc_mapping() {
    // If a track did NOT declare an mvcC mapping (mvc_params None), a stray
    // block_additional must be dropped (no orphaned BlockAddID=2 / no
    // BlockAdditions) so the file stays conforming.
    let mut muxer = MkvMuxer::new(
        Cursor::new(Vec::new()),
        &[make_video_track()],
        None,
        0.0,
        &[],
    )
    .unwrap();
    muxer
        .write_frame(0, 0, true, &[0x65, 0x01], None, Some(&[0xDE, 0xAD]))
        .unwrap();
    assert_eq!(muxer.frame_count, 1);
    let data = muxer.writer.into_inner();
    assert!(data.windows(2).any(|w| w == [0x65, 0x01]), "frame written");
    assert!(
        find_id(&data, ebml::BLOCK_ADDITIONS).is_none(),
        "no BlockAdditions without a declared mvcC mapping"
    );
}

#[test]
fn mvc_track_emits_mvcc_block_addition_mapping() {
    // A track with mvc_params must emit BlockAdditionMapping (0x41E4) with the
    // mvcC BlockAddIDType (0x6D766343) and a BlockAddIDValue (0x41F0), so
    // players / analyzers recognise the Blu-ray 3D dependent view.
    let mut v = make_video_track();
    v.mvc_params = Some((
        vec![0x6F, 0x80, 0x00, 0x33, 0x11, 0x22],
        vec![0x68, 0xEE, 0x3C],
    ));
    let muxer = MkvMuxer::new(Cursor::new(Vec::new()), &[v], None, 0.0, &[]).unwrap();
    let data = muxer.writer.into_inner();
    assert!(
        find_id(&data, ebml::BLOCK_ADDITION_MAPPING).is_some(),
        "MVC track must emit BlockAdditionMapping"
    );
    assert!(
        find_id(&data, ebml::BLOCK_ADD_ID_VALUE).is_some(),
        "MVC mapping must carry BlockAddIDValue"
    );
    assert!(
        data.windows(4).any(|w| w == [0x6D, 0x76, 0x63, 0x43]),
        "mvcC fourcc must be present as the BlockAddIDType value"
    );
    // Without mvc_params, no mapping.
    let muxer = MkvMuxer::new(
        Cursor::new(Vec::new()),
        &[make_video_track()],
        None,
        0.0,
        &[],
    )
    .unwrap();
    let data = muxer.writer.into_inner();
    assert!(find_id(&data, ebml::BLOCK_ADDITION_MAPPING).is_none());
}

#[test]
fn mvc_codec_private_appends_mvcc_extension_block() {
    // avcC ‖ u32be(4 + record.len()) ‖ "mvcC" ‖ record (Matroska Codec Spec §4.3.9).
    let avcc = vec![0x01, 0x64, 0x00, 0x33, 0xFF, 0xE1, 0xAA];
    let record = vec![0x01, 0x80, 0x00, 0x33, 0xBF, 0x01, 0xCC]; // 7 bytes
    let out = mvc_codec_private(&avcc, &record);
    assert_eq!(&out[..avcc.len()], &avcc[..], "avcC preserved verbatim");
    // size field = 4 ("mvcC") + 7 (record) = 11 = extension block size minus 4.
    assert_eq!(&out[avcc.len()..avcc.len() + 4], &11u32.to_be_bytes());
    assert_eq!(&out[avcc.len() + 4..avcc.len() + 8], b"mvcC");
    assert_eq!(
        &out[avcc.len() + 8..],
        &record[..],
        "record after the mvcC fourcc"
    );
}

#[test]
fn mvc_track_codec_private_carries_avcc_plus_mvcc() {
    // An MVC base track's CodecPrivate must be the base avcC followed by the
    // mvcC extension — the track-level signal analyzers/decoders read.
    let avcc = vec![
        0x01, 0x64, 0x00, 0x33, 0xFF, 0xE1, 0x00, 0x05, 0x67, 0x64, 0x00, 0x33, 0x99,
    ];
    let subset_sps = vec![0x6F, 0x80, 0x00, 0x33, 0x11, 0x22];
    let pps = vec![0x68, 0xEE, 0x3C];
    let mut v = make_video_track();
    v.codec_private = Some(avcc.clone());
    v.mvc_params = Some((subset_sps.clone(), pps.clone()));
    let data = MkvMuxer::new(Cursor::new(Vec::new()), &[v], None, 0.0, &[])
        .unwrap()
        .writer
        .into_inner();
    let record = mvc_decoder_config_record(&subset_sps, &pps).unwrap();
    let expected = mvc_codec_private(&avcc, &record);
    assert!(
        data.windows(expected.len())
            .any(|w| w == expected.as_slice()),
        "emitted CodecPrivate must be avcC + mvcC extension"
    );

    // A non-MVC (2D) track writes its avcC VERBATIM — no mvcC appended.
    let mut v2 = make_video_track();
    v2.codec_private = Some(avcc.clone());
    let d2 = MkvMuxer::new(Cursor::new(Vec::new()), &[v2], None, 0.0, &[])
        .unwrap()
        .writer
        .into_inner();
    assert!(
        !d2.windows(4).any(|w| w == b"mvcC"),
        "2D track CodecPrivate must not carry an mvcC extension"
    );
}

// CodecPrivate emission (avcC/hvcC/VC-1/MPEG-2): `MkvTrack::video` builds with
// `codec_private: None`, filled in later by the PES pipeline. Verify the muxer
// emits it as a DIRECT TrackEntry child (never nested in Video), byte-for-byte.

/// Build a representative video track for `codec` whose codecPrivate is set
/// to `cp` (mirroring what the mux pipeline supplies up-front).
fn video_track_with_codec_private(codec: Codec, cp: Vec<u8>) -> MkvTrack {
    let v = VideoStream {
        pid: 0xE0,
        codec,
        resolution: Resolution::R1080p,
        frame_rate: crate::disc::FrameRate::F23_976,
        hdr: HdrFormat::Sdr,
        color_space: ColorSpace::Bt709,
        display_aspect: None,
        secondary: false,
        label: Default::default(),
        measured_cicp: None,
    };
    let mut t = MkvTrack::video(&v);
    t.codec_private = Some(cp);
    t
}

/// Read the body bytes of a direct TrackEntry child element by ID.
fn track_entry_child_body(data: &[u8], id: u32) -> Option<&[u8]> {
    let (te_start, te_size) = first_track_entry(data);
    let (_, body_start, body_size) = master_children(data, te_start, te_size)
        .into_iter()
        .find(|(c, _, _)| *c == id)?;
    Some(&data[body_start..body_start + body_size as usize])
}

#[test]
fn codec_private_emitted_verbatim_for_each_video_codec() {
    // A distinctive payload per codec so a mix-up (wrong track/truncation) is
    // caught. The muxer treats codecPrivate as opaque binary, so the contract
    // under test is "emit exactly what you were given, intact."
    let cases: [(Codec, &str, Vec<u8>); 4] = [
        // avcC (H.264): configurationVersion=1, AVCProfileIndication=0x64
        // (High), profile_compat=0x00, AVCLevelIndication=0x28 (4.0), then
        // the reserved/length-size byte. A real-shaped, minimal avcC head.
        (
            Codec::H264,
            ebml::CODEC_H264,
            vec![
                0x01, 0x64, 0x00, 0x28, 0xFF, 0xE1, 0x00, 0x04, 0x67, 0x64, 0x00, 0x28,
            ],
        ),
        // hvcC (HEVC): configurationVersion=1, then a real-shaped head.
        (
            Codec::Hevc,
            ebml::CODEC_HEVC,
            vec![
                0x01, 0x01, 0x60, 0x00, 0x00, 0x00, 0x90, 0x00, 0x00, 0x00, 0x00, 0x00, 0x5A,
            ],
        ),
        // VC-1: VFW BITMAPINFOHEADER blob (opaque to the muxer).
        (
            Codec::Vc1,
            ebml::CODEC_VC1,
            vec![
                0x28, 0x00, 0x00, 0x00, 0x80, 0x07, 0x00, 0x00, 0x38, 0x04, 0x00, 0x00,
            ],
        ),
        // MPEG-2: sequence header start code + payload.
        (
            Codec::Mpeg2,
            ebml::CODEC_MPEG2,
            vec![0x00, 0x00, 0x01, 0xB3, 0x14, 0x00, 0xF0, 0xC4, 0x02],
        ),
    ];

    for (codec, expected_codec_id, cp) in cases {
        let t = video_track_with_codec_private(codec, cp.clone());
        let muxer = MkvMuxer::new(Cursor::new(Vec::new()), &[t], None, 0.0, &[]).unwrap();
        let data = muxer.writer.into_inner();

        // CodecPrivate must be a DIRECT child of TrackEntry (not in Video) and
        // reproduce the supplied payload byte-for-byte.
        let body = track_entry_child_body(&data, ebml::CODEC_PRIVATE)
            .unwrap_or_else(|| panic!("{codec:?}: CodecPrivate must be a direct TrackEntry child"));
        assert_eq!(
            body,
            &cp[..],
            "{codec:?}: emitted CodecPrivate must equal the supplied bytes verbatim"
        );

        // The CodecPrivate must NOT also appear inside the Video master.
        let (te_start, te_size) = first_track_entry(&data);
        let (_, vid_start, vid_size) = master_children(&data, te_start, te_size)
            .into_iter()
            .find(|(c, _, _)| *c == ebml::VIDEO)
            .expect("Video master present");
        assert!(
            !master_children(&data, vid_start, vid_size as usize)
                .iter()
                .any(|(c, _, _)| *c == ebml::CODEC_PRIVATE),
            "{codec:?}: CodecPrivate must not be nested in the Video master"
        );

        // And the registered CodecID for this codec must be emitted.
        let cid = track_entry_child_body(&data, ebml::CODEC_ID)
            .expect("CodecID present")
            .to_vec();
        assert_eq!(
            String::from_utf8_lossy(&cid),
            *expected_codec_id,
            "{codec:?}: wrong CodecID emitted"
        );
    }
}

#[test]
fn codec_private_omitted_when_none() {
    // The guard at the writer is `if let Some(cp) = ...`: a track with no
    // codecPrivate (audio commonly, or video before fill) must emit NO
    // CodecPrivate element at all — not an empty one.
    let muxer = MkvMuxer::new(
        Cursor::new(Vec::new()),
        &[make_audio_track()],
        None,
        0.0,
        &[],
    )
    .unwrap();
    let data = muxer.writer.into_inner();
    assert!(
        track_entry_child_body(&data, ebml::CODEC_PRIVATE).is_none(),
        "no CodecPrivate element when codec_private is None"
    );
}

// DefaultDuration ns by frame rate (emitted bytes): existing tests only pin
// 25/29.97 fps. This fills the remaining rates, asserting the value read back
// from the muxer (not just the track field) to catch serializer regressions too.

/// Read the DefaultDuration value (ns) emitted for a single-video-track mux.
fn emitted_default_duration_ns(frame_rate: crate::disc::FrameRate) -> u64 {
    let v = VideoStream {
        pid: 0xE0,
        codec: Codec::Hevc,
        resolution: Resolution::R1080p,
        frame_rate,
        hdr: HdrFormat::Sdr,
        color_space: ColorSpace::Bt709,
        display_aspect: None,
        secondary: false,
        label: Default::default(),
        measured_cicp: None,
    };
    let t = MkvTrack::video(&v);
    let muxer = MkvMuxer::new(Cursor::new(Vec::new()), &[t], None, 0.0, &[]).unwrap();
    let data = muxer.writer.into_inner();
    let body = track_entry_child_body(&data, ebml::DEFAULT_DURATION)
        .expect("DefaultDuration present for a known frame rate");
    // EBML uint: big-endian, variable width.
    body.iter().fold(0u64, |acc, &b| (acc << 8) | b as u64)
}

// The Chapters Seek entry, the only fixup whose offset comes from an Option, must be
// back-patched too.
#[test]
fn seekhead_chapters_entry_resolves_to_the_chapters_element() {
    let tracks = [make_video_track(), make_audio_track()];
    let chapters = vec![
        Chapter {
            time_secs: 0.0,
            name: "Chapter 1".into(),
        },
        Chapter {
            time_secs: 300.0,
            name: "Chapter 2".into(),
        },
    ];
    let (data, _) = mux_to_bytes(&tracks, &chapters, &frames_for(10.0, 1.0));
    let (_, seg_start) = locate_segment(&data);
    let pos = parse_seekhead(&data)
        .into_iter()
        .find(|(id, _)| *id == ebml::CHAPTERS)
        .map(|(_, pos)| pos)
        .expect("a title with chapters must carry a CHAPTERS Seek entry");
    assert_ne!(pos, 0, "the CHAPTERS SeekPosition must be back-patched");
    let mut cursor = Cursor::new(&data[seg_start + pos as usize..]);
    let (id, _, _) = ebml::read_element_header(&mut cursor).unwrap();
    assert_eq!(
        id,
        ebml::CHAPTERS,
        "the CHAPTERS SeekPosition must resolve to the Chapters element"
    );
}

// MkvTrack::video divides by disc-supplied numbers (frame-rate numerator, aspect
// denominator); zero must not panic.
#[test]
fn video_track_survives_a_zero_frame_rate_and_zero_aspect_denominator() {
    let base = VideoStream {
        pid: 0xE0,
        codec: Codec::Mpeg2,
        resolution: Resolution::R576i,
        frame_rate: crate::disc::FrameRate::Unknown, // numerator 0
        hdr: HdrFormat::Sdr,
        color_space: ColorSpace::Bt709,
        display_aspect: None,
        secondary: false,
        label: Default::default(),
        measured_cicp: None,
    };
    // An unknown frame rate has no numerator: DefaultDuration is 0 (element
    // omitted), NOT a divide by zero.
    assert_eq!(
        MkvTrack::video(&base).default_duration_ns,
        0,
        "an unknown frame rate must omit DefaultDuration, not divide by zero"
    );

    // A zero aspect denominator must fall back to the square-pixel display
    // size rather than dividing by it.
    let zero_den = VideoStream {
        frame_rate: crate::disc::FrameRate::F25,
        display_aspect: Some((16, 0)),
        ..base.clone()
    };
    let t = MkvTrack::video(&zero_den);
    assert_eq!(
        (t.display_width, t.display_height),
        (720, 576),
        "a zero aspect denominator falls back to display == pixel"
    );
    // A zero numerator is equally nonsense and takes the same fallback.
    let zero_num = VideoStream {
        frame_rate: crate::disc::FrameRate::F25,
        display_aspect: Some((0, 9)),
        ..base.clone()
    };
    let t = MkvTrack::video(&zero_num);
    assert_eq!(
        (t.display_width, t.display_height),
        (720, 576),
        "a zero aspect numerator falls back to display == pixel"
    );
    // And an unknown resolution (height 0) cannot derive a display width
    // from a height it does not have.
    let no_height = VideoStream {
        frame_rate: crate::disc::FrameRate::F25,
        resolution: Resolution::Unknown,
        display_aspect: Some((16, 9)),
        ..base.clone()
    };
    let t = MkvTrack::video(&no_height);
    assert_eq!(
        (t.display_width, t.display_height),
        (0, 0),
        "no pixel height → no derived display size"
    );
}

// FlagDefault must never select a SECONDARY stream (DV EL, commentary).
#[test]
fn secondary_streams_are_never_the_default_track() {
    let v = VideoStream {
        pid: 0xE0,
        codec: Codec::Hevc,
        resolution: Resolution::R2160p,
        frame_rate: crate::disc::FrameRate::F24,
        hdr: HdrFormat::Sdr,
        color_space: ColorSpace::Bt709,
        display_aspect: None,
        secondary: false,
        label: Default::default(),
        measured_cicp: None,
    };
    assert!(
        MkvTrack::video(&v).is_default,
        "the primary video track is the default"
    );
    assert!(
        !MkvTrack::video(&VideoStream {
            secondary: true,
            ..v.clone()
        })
        .is_default,
        "a secondary video track (e.g. a Dolby Vision EL) is NEVER the default"
    );

    let a = audio_stream(Codec::Ac3);
    assert!(
        MkvTrack::audio(&a).is_default,
        "the primary audio track is the default"
    );
    assert!(
        !MkvTrack::audio(&AudioStream {
            secondary: true,
            ..a.clone()
        })
        .is_default,
        "a secondary audio track (e.g. a commentary) is NEVER the default"
    );
}

// DVD subtitles are VobSub, Blu-ray are PGS; a lost DvdSub arm would silently mislabel
// every DVD track as PGS.
#[test]
fn subtitle_codec_id_distinguishes_vobsub_from_pgs() {
    let s = SubtitleStream {
        pid: 0x20,
        codec: Codec::DvdSub,
        language: "eng".into(),
        forced: false,
        qualifier: crate::disc::LabelQualifier::None,
        codec_data: None,
    };
    assert_eq!(
        MkvTrack::subtitle(&s).codec_id,
        ebml::CODEC_VOBSUB,
        "a DVD subtitle track is S_VOBSUB"
    );
    assert_eq!(
        MkvTrack::subtitle(&SubtitleStream {
            codec: Codec::Pgs,
            ..s.clone()
        })
        .codec_id,
        ebml::CODEC_PGS,
        "a Blu-ray subtitle track is S_HDMV/PGS"
    );
}

// The HDR transfer override must fire even when the disc's color_space nibble disagrees
// (BT.709 + detected HDR10).
#[test]
fn hdr_format_overrides_the_transfer_even_on_a_non_bt2020_color_space() {
    let v = VideoStream {
        pid: 0xE0,
        codec: Codec::Hevc,
        resolution: Resolution::R2160p,
        frame_rate: crate::disc::FrameRate::F24,
        hdr: HdrFormat::Hdr10,
        color_space: ColorSpace::Bt709,
        display_aspect: None,
        secondary: false,
        label: Default::default(),
        measured_cicp: None,
    };
    let (m, t, p, _) = cicp_for_video(&v);
    assert_eq!(
        (m, t, p),
        (CICP_MATRIX_BT709, CICP_TRANSFER_PQ, CICP_PRIMARIES_BT709),
        "HDR10 forces the PQ transfer; matrix/primaries stay with the enum"
    );
    // And the track built from it carries the overridden transfer.
    assert_eq!(MkvTrack::video(&v).colour_transfer, CICP_TRANSFER_PQ);
    // HLG takes the HLG transfer, and SDR is left alone.
    assert_eq!(
        cicp_for_video(&VideoStream {
            hdr: HdrFormat::Hlg,
            ..v.clone()
        })
        .1,
        CICP_TRANSFER_HLG
    );
    assert_eq!(
        cicp_for_video(&VideoStream {
            hdr: HdrFormat::Sdr,
            ..v.clone()
        })
        .1,
        CICP_TRANSFER_BT709
    );
}

// mvc_decoder_config_record's length bounds (4 bytes min, 0xFFFF max) are exact; off by one
// loses the mvcC mapping.
#[test]
fn mvc_decoder_config_record_boundaries_are_inclusive_and_exact() {
    let sps4 = [0x6F, 0x64, 0x00, 0x1F];
    let pps = [0x68, 0xEE];
    let record = mvc_decoder_config_record(&sps4, &pps)
        .expect("a 4-byte subset SPS is the shortest readable one, not a reject");
    assert_eq!(
        &record[1..4],
        &sps4[1..4],
        "profile/compat/level come from subset SPS bytes 1..=3"
    );
    // Three bytes is genuinely too short — bytes 1..=3 do not exist.
    assert_eq!(mvc_decoder_config_record(&sps4[..3], &pps), None);
    // An empty PPS has nothing to frame.
    assert_eq!(mvc_decoder_config_record(&sps4, &[]), None);

    // 0xFFFF is representable in the 16-bit length field; 0x1_0000 is not.
    let max_pps = vec![0x68u8; 0xFFFF];
    assert!(
        mvc_decoder_config_record(&sps4, &max_pps).is_some(),
        "a 65535-byte PPS still fits the 16-bit length field"
    );
    assert_eq!(
        mvc_decoder_config_record(&sps4, &vec![0x68u8; 0x1_0000]),
        None
    );
    let max_sps = vec![0x6Fu8; 0xFFFF];
    assert!(mvc_decoder_config_record(&max_sps, &pps).is_some());
    assert_eq!(
        mvc_decoder_config_record(&vec![0x6Fu8; 0x1_0000], &pps),
        None
    );

    // The PPS length is written big-endian across two bytes. Every earlier
    // case used a PPS under 256 bytes, where the high byte is 0 whatever the
    // shift does — so use one that is not.
    let pps300 = vec![0xAAu8; 300];
    let record = mvc_decoder_config_record(&sps4, &pps300).unwrap();
    let len_hi = record.len() - 300 - 2;
    assert_eq!(
        (record[len_hi], record[len_hi + 1]),
        (1, 44),
        "300 = 0x012C must be framed as high byte 0x01, low byte 0x2C"
    );
}

#[test]
fn default_duration_ns_matches_frame_rate_for_all_rates() {
    use crate::disc::FrameRate;
    // Expected ns/frame = 1e9 * den / num for each (num, den) fraction, e.g.
    // 23.976 = 24000/1001 -> 41_708_333, 29.97 = 30000/1001 -> 33_366_666.
    let cases = [
        (FrameRate::F23_976, 41_708_333u64),
        (FrameRate::F24, 41_666_666),
        (FrameRate::F25, 40_000_000),
        (FrameRate::F29_97, 33_366_666),
        (FrameRate::F30, 33_333_333),
        (FrameRate::F50, 20_000_000),
        (FrameRate::F59_94, 16_683_333),
        (FrameRate::F60, 16_666_666),
    ];
    for (fr, expected) in cases {
        assert_eq!(
            emitted_default_duration_ns(fr),
            expected,
            "{fr:?}: emitted DefaultDuration ns mismatch"
        );
    }
}

#[test]
fn mvc_track_declares_max_block_addition_id() {
    let mut v = make_video_track();
    v.mvc_params = Some((
        vec![0x6F, 0x80, 0x00, 0x33, 0x11, 0x22],
        vec![0x68, 0xEE, 0x3C],
    ));
    let muxer = MkvMuxer::new(Cursor::new(Vec::new()), &[v], None, 0.0, &[]).unwrap();
    let data = muxer.writer.into_inner();
    assert!(
        find_id(&data, ebml::MAX_BLOCK_ADDITION_ID).is_some(),
        "MVC mapping needs MaxBlockAdditionID"
    );
    let muxer = MkvMuxer::new(
        Cursor::new(Vec::new()),
        &[make_video_track()],
        None,
        0.0,
        &[],
    )
    .unwrap();
    let data = muxer.writer.into_inner();
    assert!(find_id(&data, ebml::MAX_BLOCK_ADDITION_ID).is_none());
}

#[test]
fn write_frame_rejects_undeclared_track() {
    let mut muxer = MkvMuxer::new(
        Cursor::new(Vec::new()),
        &[make_video_track()],
        None,
        0.0,
        &[],
    )
    .unwrap();
    let err = muxer
        .write_frame(3, 0, true, &[0x65, 0x01], None, None)
        .unwrap_err();
    let inner = err
        .get_ref()
        .and_then(|e| e.downcast_ref::<crate::error::Error>());
    assert!(matches!(
        inner,
        Some(crate::error::Error::MuxTrackRange {
            track: 3,
            tracks: 1
        })
    ));
}

#[test]
fn forced_split_on_non_key_video_frame_adds_no_cue() {
    // One keyframe, then P frames 1 s apart: the i16 guard splits the cluster on
    // a non-key frame, which must not become a seek point.
    let frames: Vec<(usize, i64, bool, Vec<u8>)> = (0..10)
        .map(|i| (0, i * 1_000_000_000, i == 0, vec![0xAB; 16]))
        .collect();
    let (data, _) = mux_to_bytes(&[make_video_track()], &[], &frames);
    assert!(find_clusters(&data).len() >= 2, "split expected");
    assert_eq!(parse_cues(&data).len(), 1, "only the keyframe is a cue");
}

fn uhd_video(hdr: HdrFormat, color_space: ColorSpace) -> VideoStream {
    VideoStream {
        pid: 0x1011,
        codec: Codec::Hevc,
        resolution: Resolution::R2160p,
        frame_rate: crate::disc::FrameRate::F23_976,
        hdr,
        color_space,
        display_aspect: None,
        secondary: false,
        label: Default::default(),
        measured_cicp: None,
    }
}

// An SDR BT.2020 UHD title (MPLS dynamic_range 0) is BT.2020-10 transfer, not PQ; only an
// HDR format may select PQ/HLG.
#[test]
fn sdr_bt2020_is_bt2020_transfer_not_pq() {
    let (m, t, p, _) = cicp_for_video(&uhd_video(HdrFormat::Sdr, ColorSpace::Bt2020));
    assert_eq!(
        (m, t, p),
        (
            CICP_MATRIX_BT2020NC,
            CICP_TRANSFER_BT2020_10,
            CICP_PRIMARIES_BT2020
        ),
        "SDR BT.2020 must not be tagged PQ"
    );
    assert_eq!(
        cicp_for_video(&uhd_video(HdrFormat::Hdr10, ColorSpace::Bt2020)).1,
        CICP_TRANSFER_PQ
    );
    assert_eq!(
        cicp_for_video(&uhd_video(HdrFormat::Hlg, ColorSpace::Bt2020)).1,
        CICP_TRANSFER_HLG
    );
    // Agrees with the enum-only mapping the FVI header documents.
    let c = crate::mux::videomap::Colour::from_color_space(ColorSpace::Bt2020);
    assert_eq!(c.transfer, t);
}

#[derive(Clone)]
struct SharedBuf(std::sync::Arc<std::sync::Mutex<Cursor<Vec<u8>>>>);
impl Write for SharedBuf {
    fn write(&mut self, b: &[u8]) -> io::Result<usize> {
        self.0.lock().unwrap().write(b)
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
impl Seek for SharedBuf {
    fn seek(&mut self, pos: io::SeekFrom) -> io::Result<u64> {
        self.0.lock().unwrap().seek(pos)
    }
}

// A stream whose codec has no Matroska CodecID is left out of the file instead of being
// declared A_AC3 / S_HDMV/PGS / V_MPEG2; the mappable tracks keep their frames.
#[test]
fn mkv_stream_leaves_out_unmappable_codecs() {
    use crate::pes::{PesSink as _, PesSource as _};
    let audio = |codec| {
        crate::disc::Stream::Audio(AudioStream {
            pid: 0x1100,
            codec,
            channels: crate::disc::AudioChannels::Stereo,
            language: "eng".into(),
            sample_rate: crate::disc::SampleRate::S48,
            secondary: false,
            purpose: crate::disc::LabelPurpose::Normal,
            label: Default::default(),
        })
    };
    let sub = |codec| {
        crate::disc::Stream::Subtitle(SubtitleStream {
            pid: 0x1200,
            codec,
            language: "eng".into(),
            forced: false,
            qualifier: crate::disc::LabelQualifier::None,
            codec_data: None,
        })
    };
    let mut v = uhd_video(HdrFormat::Sdr, ColorSpace::Bt709);
    v.codec = Codec::H264;
    let title = crate::disc::DiscTitle {
        streams: vec![
            crate::disc::Stream::Video(v),
            audio(Codec::Unknown(0)),
            sub(Codec::Srt),
            audio(Codec::Ac3),
        ],
        codec_privates: vec![None; 4],
        ..crate::disc::DiscTitle::empty()
    };
    let out = SharedBuf(std::sync::Arc::new(std::sync::Mutex::new(Cursor::new(
        Vec::new(),
    ))));
    let mut s = super::super::MkvStream::create(Box::new(out.clone()), &title, None).unwrap();
    s.set_track_timing(1, Default::default()).unwrap();
    for (track, keyframe) in [(0, true), (1, true), (2, true), (3, true)] {
        s.write(&crate::pes::PesFrame {
            discard_padding_ns: 0,
            coding: None,
            source: None,
            track,
            pts: 0,
            keyframe,
            data: vec![0x10 + track as u8; 8],
            duration_ns: None,
        })
        .unwrap();
    }
    s.finish().unwrap();
    let bytes = out.0.lock().unwrap().get_ref().clone();
    let mut back = super::super::MkvStream::open(Cursor::new(bytes)).unwrap();
    let codecs: Vec<Codec> = (back.info().streams.iter())
        .map(|s| match s {
            crate::disc::Stream::Video(v) => v.codec,
            crate::disc::Stream::Audio(a) => a.codec,
            crate::disc::Stream::Subtitle(s) => s.codec,
        })
        .collect();
    assert_eq!(
        codecs,
        vec![Codec::H264, Codec::Ac3],
        "only mappable tracks"
    );
    let mut got = Vec::new();
    while let Some(f) = back.read().unwrap() {
        got.push((f.track, f.data));
    }
    assert_eq!(got, vec![(0, vec![0x10; 8]), (1, vec![0x13; 8])]);
}

// The disc's DV stream is the EL + RPU only, muxed beside the HDR10 base track: its
// dvcC says rpu=1 el=1 bl=0 with the base's compatibility id 6 (Dolby TS §7.2.2).
#[test]
fn dolby_vision_enhancement_layer_track_dvcc_bytes() {
    let mut v = uhd_video(HdrFormat::DolbyVision, ColorSpace::Bt2020);
    v.frame_rate = crate::disc::FrameRate::F23_976;
    v.secondary = true;
    let mut want = vec![0u8; 24];
    want[..5].copy_from_slice(&[0x01, 0x00, 0x0E, 0x36, 0x60]);
    assert_eq!(MkvTrack::video(&v).dv_config, Some(want));
}

// The profile of a primary DV track is not carried on the stream, so none is claimed.
#[test]
fn a_primary_dolby_vision_track_claims_no_profile() {
    let mut v = uhd_video(HdrFormat::DolbyVision, ColorSpace::Bt2020);
    v.frame_rate = crate::disc::FrameRate::F23_976;
    assert_eq!(MkvTrack::video(&v).dv_config, None);
}

// dvcC level follows the 2160p frame rate; unknown rate keeps the 2160p24 level.
#[test]
fn dv_level_follows_the_frame_rate() {
    use crate::disc::FrameRate as F;
    for (fr, want) in [
        (F::F23_976, 6),
        (F::F24, 6),
        (F::F25, 7),
        (F::F29_97, 7),
        (F::F50, 9),
        (F::F59_94, 9),
        (F::Unknown, 6),
    ] {
        let mut v = uhd_video(HdrFormat::DolbyVision, ColorSpace::Bt2020);
        v.frame_rate = fr;
        v.secondary = true;
        let c = MkvTrack::video(&v).dv_config.unwrap();
        assert_eq!(((c[2] & 1) << 5) | (c[3] >> 3), want, "{fr:?}");
    }
}

// A huge caller-supplied display aspect must not overflow DisplayWidth; an
// unrepresentable width falls back to the pixel grid. DVD 16:9 still widens.
#[test]
fn display_aspect_overflow_keeps_pixel_grid() {
    let mut v = uhd_video(HdrFormat::Sdr, ColorSpace::Bt709);
    v.display_aspect = Some((u32::MAX, 1));
    let t = MkvTrack::video(&v);
    assert_eq!((t.display_width, t.display_height), (3840, 2160));
    v.display_aspect = Some((u32::MAX / 2, u32::MAX / 4));
    assert_eq!(MkvTrack::video(&v).display_width, 4320, "2:1 of 2160");
}

// The CHAPTERS SeekHead back-patch with no recorded offset is a typed error, not a
// panic after the whole mux.
#[test]
fn chapters_fixup_without_offset_is_an_error() {
    let ch = [Chapter {
        time_secs: 0.0,
        name: "1".into(),
    }];
    let mut m = MkvMuxer::new(
        Cursor::new(Vec::new()),
        &[make_video_track()],
        None,
        0.0,
        &ch,
    )
    .unwrap();
    m.write_frame(0, 0, true, &[0x65, 1], None, None).unwrap();
    m.element_offsets.retain(|&(id, _)| id != ebml::CHAPTERS);
    let e = m.finish().unwrap_err();
    assert_eq!(
        crate::error::error_code(&e),
        Some(crate::error::E_MKV_UNENCODABLE)
    );
}

// Untrusted SPU chains: a 2-node cycle, a next offset past the end, a 0x07 length overrun
// and a sub-header SPU all end as None. The cycle runs on a thread with a deadline so an
// unbounded walk fails instead of hanging the suite.
#[test]
fn vobsub_display_ns_rejects_malformed_chains() {
    // DCSQ A at 4 -> B at 10 -> A, each STA_DSP + CMD_END, no stop.
    let cycle = vec![0, 16, 0, 4, 0, 0, 0, 10, 0x01, 0xFF, 0, 0, 0, 4, 0x01, 0xFF];
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || tx.send(vobsub_display_ns(&cycle)));
    let got = rx.recv_timeout(std::time::Duration::from_secs(5));
    assert_eq!(got, Ok(None), "2-node cycle must terminate with None");
    let past_end = [0, 9, 0, 4, 0, 0, 0, 200, 0xFF];
    assert_eq!(vobsub_display_ns(&past_end), None);
    let overrun = [0, 12, 0, 4, 0, 0, 0, 4, 0x07, 0xFF, 0xFF, 0x02];
    assert_eq!(vobsub_display_ns(&overrun), None);
    assert_eq!(vobsub_display_ns(&[0, 3, 0]), None);
    // Control: the stop in the SECOND DCSQ is found.
    let ok = [
        0, 16, 0, 4, 0, 0, 0, 10, 0x01, 0xFF, 0, 10, 0, 10, 0x02, 0xFF,
    ];
    assert_eq!(vobsub_display_ns(&ok), Some(10 * SPU_DELAY_NS));
}

// SPU: size, first DCSQ at 4, then each `(delay, commands)` DCSQ chained to the next (the last
// to itself); `pad` trailing bytes.
fn spu_chain(dcsqs: &[(u16, &[u8])], pad: usize) -> Vec<u8> {
    let mut out = vec![0, 0, 0, 4];
    let mut at = 4usize;
    for (i, (delay, cmds)) in dcsqs.iter().enumerate() {
        let len = 4 + cmds.len();
        let next = if i + 1 == dcsqs.len() { at } else { at + len };
        out.extend(delay.to_be_bytes());
        out.extend((next as u16).to_be_bytes());
        out.extend(*cmds);
        at += len;
    }
    out.extend(std::iter::repeat_n(0xEE, pad));
    out
}

#[test]
fn vobsub_display_walks_a_long_dcsq_chain_to_its_stop() {
    let spu = spu_chain(&[(1, &[0xFF]), (2, &[0xFF]), (3, &[0xFF]), (9, &[0x02])], 0);
    assert_eq!(vobsub_display_ns(&spu), Some(9 * SPU_DELAY_NS));
    // A size that is a multiple of five still allows every DCSQ to be visited.
    let spu = spu_chain(&[(1, &[0xFF]), (4, &[0x02])], 1);
    assert_eq!(spu.len() % 5, 0);
    assert_eq!(vobsub_display_ns(&spu), Some(4 * SPU_DELAY_NS));
}

#[test]
fn vobsub_display_skips_the_sized_colour_change_command() {
    // CHG_COLCON (0x07): its 2-byte size counts itself and its parameters.
    let spu = spu_chain(&[(5, &[0x07, 0x00, 0x04, 0xAA, 0xBB, 0x02, 0xFF])], 0);
    assert_eq!(vobsub_display_ns(&spu), Some(5 * SPU_DELAY_NS));
    // Fixed-size commands before the stop.
    let spu = spu_chain(
        &[(
            6,
            &[
                0x03, 1, 2, 0x04, 3, 4, 0x05, 1, 2, 3, 4, 5, 6, 0x06, 1, 2, 3, 4, 0x02,
            ],
        )],
        0,
    );
    assert_eq!(vobsub_display_ns(&spu), Some(6 * SPU_DELAY_NS));
}

// The pre-scatter BlockGroup: the whole element, payloads included, in one buffer.
#[allow(clippy::too_many_arguments)]
fn contiguous_block_group(
    track_num: usize,
    relative_ts: i16,
    data: &[u8],
    reference: Option<i64>,
    duration_ticks: Option<u64>,
    additional: Option<&[u8]>,
    discard_padding_ns: i64,
) -> Vec<u8> {
    let mut buf = Vec::new();
    let (tv, tv_len) = track_vint(track_num);
    let bg_pos = ebml::start_master_buf(&mut buf, ebml::BLOCK_GROUP).unwrap();
    ebml::write_id(&mut buf, ebml::BLOCK).unwrap();
    ebml::write_size(&mut buf, (tv_len + 3 + data.len()) as u64).unwrap();
    buf.extend_from_slice(&tv[..tv_len]);
    buf.extend_from_slice(&relative_ts.to_be_bytes());
    buf.push(0);
    buf.extend_from_slice(data);
    if discard_padding_ns != 0 {
        ebml::write_int(&mut buf, ebml::DISCARD_PADDING, discard_padding_ns).unwrap();
    }
    if let Some(dt) = duration_ticks {
        ebml::write_uint(&mut buf, ebml::BLOCK_DURATION, dt).unwrap();
    }
    if let Some(r) = reference {
        ebml::write_int(&mut buf, ebml::REFERENCE_BLOCK, r).unwrap();
    }
    if let Some(a) = additional {
        let adds = ebml::start_master_buf(&mut buf, ebml::BLOCK_ADDITIONS).unwrap();
        let more = ebml::start_master_buf(&mut buf, ebml::BLOCK_MORE).unwrap();
        ebml::write_uint(&mut buf, ebml::BLOCK_ADD_ID, BLOCK_ADD_ID_VALUE_MVC).unwrap();
        ebml::write_binary(&mut buf, ebml::BLOCK_ADDITIONAL, a).unwrap();
        ebml::end_master_buf(&mut buf, more).unwrap();
        ebml::end_master_buf(&mut buf, adds).unwrap();
    }
    ebml::end_master_buf(&mut buf, bg_pos).unwrap();
    buf
}

// The scatter-written BlockGroup (head, frame, trailer, dependent AU) is byte-identical
// to the contiguous one, across size-VINT widths, track numbers and every optional child.
#[test]
fn scatter_block_group_matches_the_contiguous_build() {
    let payload: Vec<u8> = (0..70_000u32).map(|i| (i * 7) as u8).collect();
    let mut n = 0;
    for len in [0usize, 1, 120, 125, 16_380, 16_400, 70_000] {
        for add_len in [None, Some(0usize), Some(3), Some(200), Some(20_000)] {
            for (reference, duration, pad) in [
                (None, None, 0i64),
                (Some(-1234i64), Some(1001u64), 0),
                (None, Some(48_000), -5_000_000),
                (Some(0), None, 3_000),
            ] {
                for track in [1usize, 127, 300] {
                    let data = &payload[..len];
                    let add = add_len.map(|l| &payload[1000..1000 + l]);
                    let want =
                        contiguous_block_group(track, -7, data, reference, duration, add, pad);
                    let mut buf = Vec::new();
                    let extras = BlockExtras {
                        reference,
                        duration_ticks: duration,
                        discard_padding_ns: pad,
                    };
                    let head = MkvMuxer::<Cursor<Vec<u8>>>::build_block_group(
                        &mut buf, track, -7, len, extras, add_len,
                    )
                    .unwrap();
                    let mut got = buf[..head].to_vec();
                    got.extend_from_slice(data);
                    got.extend_from_slice(&buf[head..]);
                    got.extend_from_slice(add.unwrap_or(&[]));
                    assert!(got == want, "len {len} add {add_len:?} track {track}");
                    n += 1;
                }
            }
        }
    }
    assert_eq!(n, 7 * 5 * 4 * 3);
}

// A Cursor that counts every seek (position queries included) the muxer makes.
struct SeekCounting {
    cur: Cursor<Vec<u8>>,
    seeks: usize,
}

impl Write for SeekCounting {
    fn write(&mut self, b: &[u8]) -> io::Result<usize> {
        self.cur.write(b)
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl Seek for SeekCounting {
    fn seek(&mut self, pos: io::SeekFrom) -> io::Result<u64> {
        self.seeks += 1;
        self.cur.seek(pos)
    }
}

const UNKNOWN_SIZE: [u8; 8] = [0x01, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF];

// Body offset and raw 8-byte size field of every top-level Cluster, found by walking the
// Segment's children in order (an unknown size is read as running to the next Cluster).
fn cluster_fields(data: &[u8]) -> Vec<(usize, [u8; 8])> {
    let mut out = Vec::new();
    let mut at = find_id(data, ebml::CLUSTER).expect("a cluster");
    while at + 12 <= data.len() && data[at..at + 4] == [0x1F, 0x43, 0xB6, 0x75] {
        let field: [u8; 8] = data[at + 4..at + 12].try_into().unwrap();
        out.push((at + 12, field));
        at = match field {
            UNKNOWN_SIZE => match data[at + 12..]
                .windows(4)
                .position(|w| w == [0x1F, 0x43, 0xB6, 0x75])
            {
                Some(n) => at + 12 + n,
                None => break,
            },
            _ => {
                at + 12
                    + u64::from_be_bytes([
                        0, field[1], field[2], field[3], field[4], field[5], field[6], field[7],
                    ]) as usize
            }
        };
    }
    out
}

// The frame path asks the writer nothing: no seek and no position query from the first
// frame to the last across many clusters, and its own position matches the writer's.
#[test]
fn frames_are_written_without_a_seek_and_the_position_is_tracked() {
    let tracks = [make_video_track(), make_audio_track()];
    let sink = SeekCounting {
        cur: Cursor::new(Vec::new()),
        seeks: 0,
    };
    let mut muxer = MkvMuxer::new(sink, &tracks, None, 0.0, &[]).unwrap();
    muxer.writer.seeks = 0;
    let frames = frames_for(30.0, 1.0);
    for (i, (t, pts, kf, data)) in frames.iter().enumerate() {
        let duration = (i % 3 == 0).then_some(20_000_000);
        muxer
            .write_frame(*t, *pts, *kf, data, duration, None)
            .unwrap();
    }
    assert_eq!(muxer.writer.seeks, 0, "no seek or position query per frame");
    assert!(
        muxer.cluster_sizes.len() >= 10,
        "{}",
        muxer.cluster_sizes.len()
    );
    assert_eq!(muxer.pos, muxer.writer.cur.position());
    muxer.finish().unwrap();
}

// A subtitle block whose end is not known yet costs the frame path no seek back: it holds the
// cap until `finish` writes the real duration.
#[test]
fn open_ended_subtitles_are_written_without_a_seek() {
    let mut vobsub = make_subtitle_track();
    vobsub.codec_id = ebml::CODEC_VOBSUB;
    let tracks = [make_video_track(), make_subtitle_track(), vobsub];
    let sink = SeekCounting {
        cur: Cursor::new(Vec::new()),
        seeks: 0,
    };
    let mut muxer = MkvMuxer::new(sink, &tracks, None, 0.0, &[]).unwrap();
    muxer.writer.seeks = 0;
    let set = [0x16u8, 0xAA];
    // One DCSQ at offset 6: delay 0, next = itself, STA_DSP, CMD_END. No stop command.
    let spu = [0u8, 12, 0, 6, 0xAB, 0xCD, 0, 0, 0, 6, 0x01, 0xFF];
    let mut open = Vec::new();
    for i in 0..20i64 {
        let at = i * 1_000_000_000;
        muxer.write_frame(0, at, true, &[0xAA], None, None).unwrap();
        for (track, data, cap) in [
            (1, &set[..], PGS_OPEN_END_TICKS),
            (2, &spu[..], VOBSUB_OPEN_END_TICKS),
        ] {
            muxer
                .write_frame(track, at + 500_000_000, true, data, None, None)
                .unwrap();
            open.push((muxer.pos as usize - 3, cap));
        }
    }
    assert_eq!(muxer.writer.seeks, 0, "no seek back for a subtitle");
    let written = muxer.writer.cur.get_ref();
    for &(at, cap) in &open {
        assert!(written[at..at + 3] == cap.to_be_bytes()[5..], "at {at}");
    }
    muxer.finish().unwrap();
}

// A cut-short file (no `finish`) has every Cluster at the EBML unknown size: the crate's
// own reader still reads every frame written. After `finish` every size is the exact body
// length as a fixed 8-byte VINT, the Clusters tile the file and every Cue lands on one.
#[test]
fn cluster_sizes_are_unknown_until_finish_then_exact_and_seekable() {
    let tracks = [make_video_track(), make_audio_track()];
    let frames = frames_for(20.0, 1.0);
    let mut muxer = MkvMuxer::new(Cursor::new(Vec::new()), &tracks, None, 0.0, &[]).unwrap();
    for (t, pts, kf, data) in &frames {
        muxer.write_frame(*t, *pts, *kf, data, None, None).unwrap();
    }
    let written = muxer.frame_count;
    let cut = muxer.writer.get_ref().clone();
    let fields = cluster_fields(&cut);
    assert!(fields.len() >= 9, "{} clusters", fields.len());
    assert!(fields.iter().all(|(_, f)| *f == UNKNOWN_SIZE));
    let mut s = crate::mux::mkvstream::MkvStream::open(Cursor::new(cut.clone())).unwrap();
    let mut read = 0u64;
    while crate::pes::PesSource::read(&mut s).unwrap().is_some() {
        read += 1;
    }
    assert_eq!(read, written, "a cut-short file reads back whole");

    let (data, count) = mux_to_bytes(&tracks, &[], &frames);
    assert_eq!(count, written);
    let fields = cluster_fields(&data);
    let kids = segment_children(&data);
    let cues = kids.iter().find(|k| k.0 == ebml::CUES).expect("cues");
    let cues_at = cues.1 - 12;
    assert_eq!(
        kids.iter().filter(|k| k.0 == ebml::CLUSTER).count(),
        fields.len()
    );
    let mut next = fields[0].0 - 12;
    for (body, f) in &fields {
        assert_eq!(f[0], 0x01, "fixed 8-byte size VINT");
        assert_ne!(*f, UNKNOWN_SIZE);
        assert_eq!(body - 12, next, "clusters are contiguous");
        let size = u64::from_be_bytes([0, f[1], f[2], f[3], f[4], f[5], f[6], f[7]]) as usize;
        next = body + size;
    }
    assert_eq!(next, cues_at, "the last cluster ends where the Cues begin");
    // From the first Cluster on, the finished file is the cut-short one, sizes filled in.
    let mut patched = cut.clone();
    for ((body, f), (cut_body, _)) in fields.iter().zip(cluster_fields(&cut)) {
        assert_eq!(*body, cut_body);
        patched[body - 8..*body].copy_from_slice(f);
    }
    let c0 = fields[0].0 - 12;
    assert!(
        data[c0..cut.len()] == patched[c0..],
        "only the size fields differ"
    );
    let (_, seg_start) = locate_segment(&data);
    let starts: Vec<usize> = fields.iter().map(|(b, _)| b - 12).collect();
    let cues = parse_cues(&data);
    assert!(!cues.is_empty());
    for (_, _, pos) in cues {
        assert!(
            starts.contains(&(seg_start + pos as usize)),
            "cue at {pos} is a cluster"
        );
    }
}

// Issue #123. A VC-1 track is `V_MS/VFW/FOURCC`, whose block timestamps every player and
// muxer reads as DTS (FFmpeg `ms_compat`, VLC `b_dts_only`, mkvmerge, GStreamer): the
// blocks must rise in decode order, and the reader must rebuild the PTS from them.
#[test]
fn vc1_vfw_blocks_carry_decode_order_timestamps_and_read_back_their_pts() {
    let seq = [0x00, 0x00, 0x01, 0x0F, 0xC0, 0, 0, 0, 0, 0];
    let ep = [0x00, 0x00, 0x01, 0x0E, 0x40, 0x00];
    let pic = |ptype: u8| vec![0x00, 0x00, 0x01, 0x0D, ptype];
    let mut cp = vec![0u8; 40];
    cp[16..20].copy_from_slice(b"WVC1");
    cp.extend_from_slice(&seq);
    cp.extend_from_slice(&ep);
    let t = video_track_with_codec_private(Codec::Vc1, cp);
    assert_eq!(t.codec_id, ebml::CODEC_VC1);

    // Decode order I P B B P B B; display slots one frame (3 750 ticks) apart from 1 s.
    let slots = [1i64, 4, 2, 3, 7, 5, 6];
    let types = [0xC0u8, 0x00, 0x80, 0x80, 0x00, 0x80, 0x80];
    let pts = |slot: i64| crate::mux::codec::pts_to_ns(90_000 + slot * 3_750);
    let shared = Arc::new(Mutex::new(Cursor::new(Vec::new())));
    // The fixture app stamp: not a freemkv release that wrote VC-1 PTS.
    let mut muxer =
        MkvMuxer::new_with_timing(SharedWriter(shared.clone()), &[t], &[], None, 0.0, &[]).unwrap();
    for (i, (&slot, &ptype)) in slots.iter().zip(&types).enumerate() {
        let data = if i == 0 {
            [&seq[..], &ep[..], &pic(ptype)].concat()
        } else {
            pic(ptype)
        };
        muxer
            .write_frame(0, pts(slot), i == 0, &data, None, None)
            .unwrap();
    }
    muxer.finish().unwrap();
    let data = shared.lock().unwrap().clone().into_inner();

    let blocks: Vec<i64> = all_block_timestamps(&data).iter().map(|b| b.2).collect();
    assert_eq!(blocks.len(), slots.len());
    assert!(
        blocks.windows(2).all(|w| w[0] < w[1]),
        "VfW blocks rise in decode order: {blocks:?}"
    );
    // DTS: each B at its own PTS, each P one anchor back (h222 reorder depth 1).
    let tick = |ns: i64| ns / 100_000;
    for (i, want) in [(2usize, 2i64), (3, 3), (5, 5), (6, 6)] {
        assert_eq!(
            blocks[i] - blocks[1],
            tick(pts(want)) - tick(pts(1)),
            "block {i}"
        );
    }
    assert_eq!(blocks[4] - blocks[1], tick(pts(4)) - tick(pts(1)));

    let mut s = crate::mux::mkvstream::MkvStream::open(Cursor::new(data)).unwrap();
    let mut back = Vec::new();
    while let Some(f) = crate::pes::PesSource::read(&mut s).unwrap() {
        back.push(f.pts);
    }
    assert_eq!(back.len(), slots.len());
    for (i, &slot) in slots.iter().enumerate() {
        let got = back[i] - back[0];
        let want = pts(slot) - pts(slots[0]);
        assert!(
            (got - want).abs() <= 100_000,
            "frame {i}: PTS {got} read back, {want} written"
        );
    }
}

// A progressive advanced-profile VC-1 track, its sequence header and entry point in the
// WVC1 BITMAPINFOHEADER.
fn vc1_track() -> MkvTrack {
    let mut cp = vec![0u8; 40];
    cp[16..20].copy_from_slice(b"WVC1");
    cp.extend_from_slice(&[0x00, 0x00, 0x01, 0x0F, 0xC0, 0, 0, 0, 0, 0]);
    cp.extend_from_slice(&[0x00, 0x00, 0x01, 0x0E, 0x40, 0x00]);
    video_track_with_codec_private(Codec::Vc1, cp)
}

fn vc1_pic(ptype: u8) -> Vec<u8> {
    vec![0x00, 0x00, 0x01, 0x0D, ptype]
}
const VC1_I: u8 = 0xC0;
const VC1_P: u8 = 0x00;
const VC1_B: u8 = 0x80;

// `frames` (track, PTS in ns, keyframe, data) muxed as a file stamped `app`, with the events
// the mux logged.
fn mux_stamped(
    app: &str,
    tracks: &[MkvTrack],
    frames: &[(usize, i64, bool, Vec<u8>)],
) -> (Vec<u8>, Vec<crate::testlog::CapturedEvent>) {
    let shared = Arc::new(Mutex::new(Cursor::new(Vec::new())));
    let writer = SharedWriter(shared.clone());
    let ((), events) = crate::testlog::capture(|| {
        let mut muxer = MkvMuxer::new_with_app(writer, tracks, &[], None, 0.0, &[], app).unwrap();
        for (t, pts, kf, data) in frames {
            muxer.write_frame(*t, *pts, *kf, data, None, None).unwrap();
        }
        muxer.finish().unwrap();
    });
    let data = shared.lock().unwrap().clone().into_inner();
    (data, events)
}

// The PTS of every frame of `track` as this crate reads them back.
fn read_back_pts(data: &[u8], track: usize) -> Vec<i64> {
    let mut s = crate::mux::mkvstream::MkvStream::open(Cursor::new(data.to_vec())).unwrap();
    let mut out = Vec::new();
    while let Some(f) = crate::pes::PesSource::read(&mut s).unwrap() {
        if f.track == track {
            out.push(f.pts);
        }
    }
    out
}

// The last stamp whose VC-1 blocks hold PTS: a reader takes them as they are.
const PTS_STAMPED: &str = "freemkv 1.8.11 (g0000000)";

// VC-1 blocks hold PTS up to 1.8.11 and in the older builds that wrote a bare "freemkv", and
// read back as stamped. From 1.8.12 on they hold DTS: the I takes the P's block timestamp.
#[test]
fn vc1_block_timestamps_are_read_by_the_release_that_wrote_them() {
    let frames = [
        (0, 0, true, vc1_pic(VC1_I)),
        (0, 41_666_667, false, vc1_pic(VC1_P)),
    ];
    for (app, holds_pts) in [
        (PTS_STAMPED, true),
        ("freemkv", true),
        ("freemkv 1.8.12 (g0000000)", false),
        ("freemkv 1.9.0 (g0000000)", false),
        (crate::MUX_APP, false),
    ] {
        let (data, _) = mux_stamped(app, &[vc1_track()], &frames);
        let back = read_back_pts(&data, 0);
        let blocks: Vec<i64> = all_block_timestamps(&data)
            .iter()
            .map(|b| b.2 * 100_000)
            .collect();
        assert_eq!(blocks.len(), 2, "{app}");
        if holds_pts {
            assert_eq!(back, blocks, "{app}: block timestamps are the PTS");
        } else {
            assert_eq!(back[0], blocks[1], "{app}: the I is shown at the P's DTS");
            assert!(back[1] > back[0], "{app}: {back:?}");
        }
    }
}

// Block timestamps of a VfW track are DTS: they rise from block to block, also where two
// decode timestamps fall in one Matroska tick. The hold cap (over 1 s of audio behind the
// first picture) and pictures sharing one PTS both bring them that close.
#[test]
fn vc1_block_timestamps_rise_strictly_after_rounding_to_the_tick() {
    const S: i64 = 1_000_000_000;
    const T: i64 = 41_666_667;
    let mut capped = vec![(0, S, true, vc1_pic(VC1_I))];
    capped.extend((0..40).map(|i| (1, S + i * 32_000_000, true, vec![0u8; 8])));
    capped.extend([
        (0, S + 3 * T, false, vc1_pic(VC1_P)),
        (0, S + T, false, vc1_pic(VC1_B)),
        (0, S + 2 * T, false, vc1_pic(VC1_B)),
        (0, S + 6 * T, false, vc1_pic(VC1_P)),
    ]);
    let same_pts = vec![
        (0, S, true, vc1_pic(VC1_I)),
        (0, S, false, vc1_pic(VC1_P)),
        (0, S, false, vc1_pic(VC1_P)),
        (0, S + T, false, vc1_pic(VC1_P)),
    ];
    for (what, frames, pictures) in [("hold cap", capped, 5), ("one PTS", same_pts, 4)] {
        let (data, _) = mux_stamped(PTS_STAMPED, &[vc1_track(), make_audio_track()], &frames);
        // This stamp hands the block timestamps back as they are.
        let blocks = read_back_pts(&data, 0);
        assert_eq!(blocks.len(), pictures, "{what}");
        assert!(
            blocks.windows(2).all(|w| w[0] < w[1]),
            "{what}: blocks must rise in decode order: {blocks:?}"
        );
    }
}

// Decode timestamps the VfW deriver had to correct are reported when the file is finished,
// as the M2TS and mpg sinks report theirs; a clean track says nothing.
#[test]
fn corrected_vc1_decode_timestamps_are_reported_at_finish() {
    const T: i64 = 41_666_667;
    let reported = |pts: [i64; 3]| -> Vec<(String, String)> {
        let frames = [
            (0, pts[0], true, vc1_pic(VC1_I)),
            (0, pts[1], false, vc1_pic(VC1_P)),
            (0, pts[2], false, vc1_pic(VC1_P)),
        ];
        let (_, events) = mux_stamped(PTS_STAMPED, &[vc1_track()], &frames);
        events
            .iter()
            .filter(|e| e.level == tracing::Level::WARN)
            .filter_map(|e| {
                let order = e.field("dts_order_violations")?;
                let hold = e.field("dts_hold_overflow")?;
                Some((order.to_string(), hold.to_string()))
            })
            .collect()
    };
    assert_eq!(reported([T, T, T]), [("1".to_string(), "0".to_string())]);
    assert!(reported([T, 2 * T, 3 * T]).is_empty(), "a clean track");
}

// Every settled MP2 track leaves its evidence line in the diagnostics, also when the
// declared count was right and no byte is rewritten.
#[test]
fn mp2_channel_evidence_is_logged_when_the_declared_count_is_right() {
    let lines = |claimed, frames: &[Vec<u8>]| {
        let (ch, diag) = mp2_channels_written(claimed, frames);
        assert_eq!(ch, claimed);
        diag.into_iter()
            .filter(|m| m.contains("tag=mp2.channels"))
            .collect::<Vec<_>>()
    };
    // Settled at the end of the track, then while it is being written.
    let at_end = lines(2, &[mp2(STEREO_256)]);
    assert_eq!(at_end.len(), 1, "{at_end:?}");
    assert!(at_end[0].contains("declared=2 stored=2"), "{at_end:?}");
    let in_stream = lines(6, &run(mc_frame(MC_3_2_LFE)));
    assert_eq!(in_stream.len(), 1, "{in_stream:?}");
    assert!(
        in_stream[0].contains("declared=6 stored=6"),
        "{in_stream:?}"
    );
}

// AC-3 BSI prefixes (bsid 8): 2/0, and 3/2 with the LFE.
const AC3_2_0: [u8; 8] = [0x0B, 0x77, 0, 0, 0, 8 << 3, 0x40, 0];
const AC3_5_1: [u8; 8] = [0x0B, 0x77, 0, 0, 0, 8 << 3, 0xE1, 0];

// A TrueHD access unit opening with a major sync whose `format_info` is given.
fn truehd_au(format_info: u32) -> Vec<u8> {
    let mut au = vec![0u8; 32];
    au[4..8].copy_from_slice(&0xF872_6FBAu32.to_be_bytes());
    au[8..12].copy_from_slice(&format_info.to_be_bytes());
    au
}

// (codec, stereo frame, multichannel frame, its channel count)
fn channel_fixture() -> [(&'static str, Vec<u8>, Vec<u8>, u8); 3] {
    use super::super::codec::dts::tests::dts_au;
    [
        (ebml::CODEC_AC3, AC3_2_0.to_vec(), AC3_5_1.to_vec(), 6),
        (
            ebml::CODEC_DTS,
            dts_au(2, 0, false, None),
            dts_au(9, 1, false, Some(8)),
            8,
        ),
        // 6-channel presentation L/R only; 8-channel presentation 7.1.
        (ebml::CODEC_TRUEHD, truehd_au(1 << 15), truehd_au(0x1F), 8),
    ]
}

// `n` frames of `a`, then `m` of `b`.
fn stretches<'a>(a: &'a [u8], n: usize, b: &'a [u8], m: usize) -> Vec<&'a [u8]> {
    let mut v = vec![a; n];
    v.resize(n + m, b);
    v
}

// Channels states the count of the main content: neither a short stereo bumper before a
// multichannel feature nor a short multichannel trailer before a stereo one decides it.
#[test]
fn channels_state_the_main_content_not_the_opening_clip() {
    for (codec, stereo, multi, n) in channel_fixture() {
        for declared in [n, 1] {
            let bumper = stretches(&stereo, 20, &multi, 60);
            assert_eq!(
                channels_after(codec, declared, &bumper),
                Some(n),
                "{codec}, declared {declared}: stereo bumper"
            );
            let trailer = stretches(&multi, 20, &stereo, 60);
            assert_eq!(
                channels_after(codec, declared, &trailer),
                Some(2),
                "{codec}, declared {declared}: multichannel trailer"
            );
        }
    }
}

// A few frames that state another count (damage, a stray sync word) are no content of their
// own, whether they open the track or fall inside it.
#[test]
fn a_stray_channel_count_does_not_displace_the_track_s_own() {
    for (codec, stereo, multi, n) in channel_fixture() {
        let mut inside = stretches(&stereo, 40, &multi, 3);
        inside.extend(std::iter::repeat_n(&stereo[..], 20));
        let opening = stretches(&multi, 3, &stereo, 60);
        for frames in [inside, opening] {
            assert_eq!(channels_after(codec, n, &frames), Some(2), "{codec}");
        }
    }
}

// A declared count that the main content bears out is not reported as wrong because a
// bumper disagreed with it.
#[test]
fn a_bumper_does_not_warn_about_a_correct_declared_count() {
    for (codec, stereo, multi, n) in channel_fixture() {
        let (_, ev) = crate::testlog::capture(|| {
            channels_after(codec, n, &stretches(&stereo, 20, &multi, 60))
        });
        assert!(
            !ev.iter().any(|e| e.message().contains("declared with")),
            "{codec}"
        );
    }
}

// `MuxOptions::default_audio_language` reaches the MKV writer through the whole mux: the
// requested track alone is the default one in the output; without it, the first is.
#[test]
fn the_default_audio_language_option_reaches_the_output_file() {
    use crate::disc::{AudioChannels, LabelPurpose, SampleRate, Stream};
    let dir = tempfile::tempdir().unwrap();
    let audio = |pid: u16, lang: &str| {
        Stream::Audio(AudioStream {
            pid,
            codec: Codec::Ac3,
            channels: AudioChannels::Stereo,
            language: lang.into(),
            sample_rate: SampleRate::S48,
            secondary: false,
            purpose: LabelPurpose::Normal,
            label: Default::default(),
        })
    };
    let title = crate::disc::DiscTitle {
        streams: vec![audio(0x1100, "eng"), audio(0x1101, "deu")],
        codec_privates: vec![None, None],
        ..crate::disc::DiscTitle::empty()
    };
    let src = dir.path().join("in.mkv");
    let file = std::fs::File::create(&src).unwrap();
    let mut s = crate::mux::mkvstream::MkvStream::create(Box::new(file), &title, None).unwrap();
    for i in 0..10i64 {
        for track in 0..2 {
            let frame = crate::pes::PesFrame {
                track,
                pts: i * 32_000_000,
                keyframe: true,
                data: AC3_2_0.to_vec(),
                duration_ns: None,
                discard_padding_ns: 0,
                source: None,
                coding: None,
            };
            crate::pes::PesSink::write(&mut s, &frame).unwrap();
        }
    }
    crate::pes::PesSink::finish(&mut s).unwrap();
    drop(s);

    let defaults = |lang: Option<&str>| -> Vec<bool> {
        let dst = dir
            .path()
            .join(format!("out-{}.mkv", lang.unwrap_or("none")));
        crate::mux::mux_url(
            &format!("mkv://{}", src.display()),
            None,
            &format!("mkv://{}", dst.display()),
            &crate::mux::driver::MuxOptions {
                default_audio_language: lang.map(str::to_string),
                ..Default::default()
            },
            &crate::ctx::Ctx::default(),
        )
        .unwrap();
        let data = std::fs::read(&dst).unwrap();
        // The element is written only to say "not the default".
        track_entries(&data)
            .iter()
            .map(|&te| child_uint(&data, te, ebml::FLAG_DEFAULT) != Some(0))
            .collect()
    };
    assert_eq!(defaults(None), [true, false]);
    assert_eq!(defaults(Some("de")), [false, true]);
}

// A title whose opening window hit the hold cap has its first two blocks one tick apart.
// That step is no frame period: the last anchor, which no later one places, still comes one
// frame after the last picture when the file is read back.
#[test]
fn vc1_blocks_a_tick_apart_do_not_become_the_frame_period_on_read_back() {
    const S: i64 = 1_000_000_000;
    const T: i64 = 41_666_667;
    let mut frames = vec![(0, S, true, vc1_pic(VC1_I))];
    frames.extend((0..40).map(|i| (1, S + i * 32_000_000, true, vec![0u8; 8])));
    for (slot, ptype) in [
        (3, VC1_P),
        (1, VC1_B),
        (2, VC1_B),
        (6, VC1_P),
        (4, VC1_B),
        (5, VC1_B),
    ] {
        frames.push((0, S + slot * T, false, vc1_pic(ptype)));
    }
    let tracks = [vc1_track(), make_audio_track()];
    let (data, _) = mux_stamped("freemkv 1.8.12 (g0000000)", &tracks, &frames);
    let back = read_back_pts(&data, 0);
    assert_eq!(back.len(), 7);
    let after_the_last_b = back[4] - back[6];
    assert!(
        (after_the_last_b - T).abs() <= 200_000,
        "the last anchor is {after_the_last_b} ns after the last B: {back:?}"
    );
}

// Block timestamps (ns, first block 0) of a VC-1 track whose pictures, in decode order, sit
// at these display slots of one frame each, within the marks of one long clip that their
// byte offsets name (so a timestamp far off its neighbours is kept, not trimmed).
fn vc1_blocks_at_slots(slots: &[i64]) -> Vec<i64> {
    vc1_blocks(slots, true, &[])
}

// `vc1_blocks_at_slots`, with or without the clip's marks. `heard[i]` is the slot of an
// audio frame written after picture `i`; empty for a title without audio.
fn vc1_blocks(slots: &[i64], clips: bool, heard: &[i64]) -> Vec<i64> {
    const T: i64 = 41_666_667;
    let clip = crate::disc::Clip {
        marks_on_pes_clock: true,
        feed_span: Some((0, 1 << 30)),
        clip_id: "00000".into(),
        in_time: 100 * 45_000,
        out_time: 4000 * 45_000,
        duration_secs: 3900.0,
        source_packets: 0,
    };
    let shared = Arc::new(Mutex::new(Cursor::new(Vec::new())));
    let writer = SharedWriter(shared.clone());
    let mut tracks = vec![vc1_track()];
    if !heard.is_empty() {
        tracks.push(make_audio_track());
    }
    let mut muxer =
        MkvMuxer::new_with_app(writer, &tracks, &[], None, 0.0, &[], PTS_STAMPED).unwrap();
    if clips {
        muxer.set_clips(&[clip]);
    }
    for (i, &slot) in slots.iter().enumerate() {
        // I P B B P B B ...
        let ptype = match i {
            0 => VC1_I,
            _ if i % 3 == 1 => VC1_P,
            _ => VC1_B,
        };
        let pts = 100_000_000_000 + slot * T;
        let byte = Some(i as u64 * 10_000);
        muxer
            .write_frame_at(0, pts, i == 0, &vc1_pic(ptype), None, None, byte, None)
            .unwrap();
        if let Some(&at) = heard.get(i) {
            let pts = 100_000_000_000 + at * T;
            muxer
                .write_frame(1, pts, false, &[0u8; 100], None, None)
                .unwrap();
        }
    }
    muxer.finish().unwrap();
    let data = shared.lock().unwrap().clone().into_inner();
    read_back_pts(&data, 0)
}

// One or two damaged timestamps minutes ahead of their neighbours do not hold the pictures
// after them there: the next good picture is back at its place, within the reorder depth,
// and from the next B on every block has the timestamp it has in the undamaged stream.
#[test]
fn vc1_blocks_recover_at_the_next_good_picture_after_a_timestamp_far_ahead() {
    const T: i64 = 41_666_667;
    let good = [1i64, 4, 2, 3, 7, 5, 6, 10, 8, 9, 13, 11, 12, 16, 14, 15];
    let want = vc1_blocks_at_slots(&good);
    assert!(want.windows(2).all(|w| w[0] < w[1]), "{want:?}");
    for damaged in [&[(4usize, 5_000i64)][..], &[(4, 5_000), (5, 5_010)]] {
        let mut slots = good;
        for &(i, slot) in damaged {
            slots[i] = slot;
        }
        let got = vc1_blocks_at_slots(&slots);
        assert_eq!(got.len(), good.len());
        let next = 4 + damaged.len();
        for i in next..good.len() {
            let off = (got[i] - want[i]).abs();
            let allowed = if i < 8 { 2 * T + 200_000 } else { 100_000 };
            assert!(off <= allowed, "{damaged:?}: block {i} is {off} ns off");
        }
        assert!(
            got[next..].windows(2).all(|w| w[0] < w[1]),
            "{damaged:?}: {got:?}"
        );
    }
}

// Damaged timestamps come in any order: a second one below the first, or further ahead still,
// is not yet the return.
#[test]
fn vc1_blocks_recover_from_a_falling_and_a_rising_run_of_damaged_timestamps() {
    let good = [1i64, 4, 2, 3, 7, 5, 6, 10, 8, 9, 13, 11, 12, 16, 14, 15];
    let want = vc1_blocks_at_slots(&good);
    for damaged in [[5_000, 4_000], [5_000, 5_120], [5_000, 9_000]] {
        let mut slots = good;
        slots[4..6].copy_from_slice(&damaged);
        let got = vc1_blocks_at_slots(&slots);
        for i in 8..good.len() {
            let off = (got[i] - want[i]).abs();
            assert!(off <= 100_000, "{damaged:?}: block {i} is {off} ns off");
        }
    }
}

// When more than a second is lost behind the damage the return cannot be told from other
// damage, but the pictures after it are still not held at the damaged timestamp.
#[test]
fn vc1_blocks_are_not_pinned_when_content_is_lost_behind_a_damaged_timestamp() {
    const T: i64 = 41_666_667;
    let slots = [1i64, 4, 2, 3, 5_000, 5_010, 86, 90, 88, 89, 93, 91, 92];
    let got = vc1_blocks_at_slots(&slots);
    // Block 1 is stamped at the first slot. A decode timestamp is at most one anchor back.
    for i in 7..slots.len() {
        let off = (got[i] - got[1] - (slots[i] - slots[0]) * T).abs();
        assert!(off <= 4 * T + 200_000, "block {i} is {off} ns off: {got:?}");
    }
    assert!(got[6..].windows(2).all(|w| w[0] < w[1]), "{got:?}");
}

// Variable-rate WVC1 holds pictures for seconds, so plain B-picture reorder steps back by
// seconds: I 0, P 3, B 1.5, P 6, B 4.5 s keep their decode timestamps 0, 1.5, 3, 4.5 s.
#[test]
fn sparse_vc1_pictures_are_not_taken_for_damaged_timestamps() {
    const T: i64 = 41_666_667;
    let got = vc1_blocks_at_slots(&[1, 73, 37, 145, 109]);
    let from_the_i: Vec<i64> = got[1..].iter().map(|b| b - got[1]).collect();
    for (at, want) in from_the_i.iter().zip([0, 36, 72, 108]) {
        assert!((at - want * T).abs() <= 200_000, "{from_the_i:?}");
    }
}

// Missing content is no damage: the timestamps behind a real gap stay where they are and
// keep rising, and a single picture far behind its neighbours does not step back.
#[test]
fn vc1_blocks_rise_across_a_real_gap_and_a_picture_far_behind() {
    let gap = vc1_blocks_at_slots(&[1, 4, 2, 3, 804, 802, 803, 807, 805, 806, 810, 808, 809]);
    assert!(gap.windows(2).all(|w| w[0] < w[1]), "{gap:?}");
    assert!(gap[5] - gap[4] > 30_000_000_000, "{gap:?}");
    let behind = vc1_blocks_at_slots(&[101, 104, 102, 103, 107, 5, 106, 110, 108, 109]);
    assert!(behind.windows(2).all(|w| w[0] < w[1]), "{behind:?}");
}

// A DTS access unit whose extension substream states no channel total (no static fields):
// a 5.1 core that may be the core of a 7.1 stream.
fn dts_hd_au_without_a_total() -> Vec<u8> {
    let mut au = super::super::codec::dts::tests::dts_au(9, 1, false, Some(8));
    // bStaticFieldsPresent, bit 67 of the extension behind the 96-byte core.
    au[96 + 8] &= !0x10;
    au
}

// Such access units say nothing against a larger total read twice on the track, however
// many there are and whether they come first or later. Without one they vote with the core's
// count: a feature made of them does not lose to a stereo bumper.
#[test]
fn dts_hd_frames_without_a_readable_total_yield_only_to_a_larger_one() {
    use super::super::codec::dts::tests::dts_au;
    let core_only = dts_hd_au_without_a_total();
    let full = dts_au(9, 1, false, Some(8));
    for frames in [
        stretches(&full, 20, &core_only, 60),
        stretches(&core_only, 60, &full, 20),
        stretches(&core_only, 60, &full, 3),
        stretches(&full, 3, &core_only, 60),
    ] {
        for declared in [0, 6] {
            assert_eq!(
                channels_after(ebml::CODEC_DTS, declared, &frames),
                Some(8),
                "declared {declared}"
            );
        }
    }
    let plain_stereo = dts_au(2, 0, false, None);
    let hd_stereo = dts_au(2, 0, false, Some(2));
    for frames in [
        stretches(&core_only, 40, &core_only, 0),
        stretches(&plain_stereo, 20, &core_only, 60),
        stretches(&hd_stereo, 20, &core_only, 60),
    ] {
        for declared in [0, 6] {
            assert_eq!(
                channels_after(ebml::CODEC_DTS, declared, &frames),
                Some(6),
                "declared {declared}"
            );
        }
    }
    // The main content still decides between the two.
    let trailer = stretches(&core_only, 20, &plain_stereo, 60);
    assert_eq!(channels_after(ebml::CODEC_DTS, 6, &trailer), Some(2));
}

// As `truehd_name_over`, for 20 access units with the first `format_info`, then 60 with the second.
fn truehd_name_after(name: &str, channels: u8, opening: u32, main: u32) -> String {
    truehd_name_over(name, channels, &[(opening, 20), (main, 60)])
}

// The name a TrueHD track called `name` and declared with `channels` has in the finished file
// of `(format_info, access units)` stretches.
fn truehd_name_over(name: &str, channels: u8, content: &[(u32, usize)]) -> String {
    let mut audio = make_audio_track();
    audio.codec_id = ebml::CODEC_TRUEHD;
    audio.channels = channels;
    audio.name = name.into();
    let mut frames = vec![(0usize, 0i64, true, vec![1u8, 2])];
    let units = content
        .iter()
        .flat_map(|&(info, n)| std::iter::repeat_n(truehd_au(info), n));
    for (i, au) in units.enumerate() {
        frames.push((1, i as i64 * 20_000_000, true, au));
    }
    let (data, _) = mux_to_bytes(&[make_video_track(), audio], &[], &frames);
    let (start, size) = track_entries(&data)[1];
    let (_, off, len) = master_children(&data, start, size)
        .into_iter()
        .find(|(id, _, _)| *id == ebml::TRACK_NAME)
        .expect("a track name");
    String::from_utf8(data[off..off + len as usize].to_vec()).unwrap()
}

// The layout in a generated TrueHD track name follows the settled channel count, as the
// name was made from the opening clip too. A name that is not the generated one is kept.
#[test]
fn a_generated_truehd_name_states_the_main_content_s_layout() {
    for (name, want) in [
        ("Dolby TrueHD 2.0", "Dolby TrueHD 7.1"),
        ("Dolby TrueHD Atmos 2.0", "Dolby TrueHD Atmos 7.1"),
        ("Dolby TrueHD", "Dolby TrueHD"),
        ("Isolated Score 2.0", "Isolated Score 2.0"),
    ] {
        assert_eq!(truehd_name_after(name, 2, 1 << 15, 0x1F), want);
    }
}

// Layouts of one channel count are told apart by the LFE: 8-channel presentation bits L/R,
// C and LFE.
#[test]
fn a_rewritten_truehd_name_tells_layouts_with_one_count_apart() {
    const LR: u32 = 1;
    const C: u32 = 1 << 1;
    const LFE: u32 = 1 << 2;
    for (name, channels, opening, main, want) in [
        ("Dolby TrueHD 2.0", 2, LR, LR | C, "Dolby TrueHD 3.0"),
        ("Dolby TrueHD 2.0", 2, LR, LR | LFE, "Dolby TrueHD 2.1"),
        ("Dolby TrueHD 2.0", 2, LR, LR | C | LFE, "Dolby TrueHD 3.1"),
        // One count, two layouts.
        ("Dolby TrueHD 2.1", 3, LR | LFE, LR | C, "Dolby TrueHD 3.0"),
    ] {
        assert_eq!(truehd_name_after(name, channels, opening, main), want);
    }
}

// The LFE in the name is the main content's, as its count is: a short clip with another layout
// of the same count, before or behind the feature, does not change it.
#[test]
fn a_short_clip_does_not_change_the_lfe_in_a_truehd_name() {
    const LR: u32 = 1;
    const C: u32 = 1 << 1;
    const LFE: u32 = 1 << 2;
    let (two_one, three) = (LR | LFE, LR | C);
    for (content, want) in [
        ([(two_one, 60), (three, 20)], "Dolby TrueHD 2.1"),
        ([(three, 20), (two_one, 60)], "Dolby TrueHD 2.1"),
        ([(three, 60), (two_one, 20)], "Dolby TrueHD 3.0"),
    ] {
        assert_eq!(truehd_name_over("Dolby TrueHD 2.1", 3, &content), want);
    }
}

/// Issue #145: `finish` fills in the Segment size, so it ends exactly at the end of the
/// file. RFC 9559 allows the unknown size only for live output, and mkvmerge hangs on it.
/// A cut-short file keeps the unknown size.
#[test]
fn finish_writes_the_segment_size() {
    let tracks = [make_video_track(), make_audio_track()];
    let frames = frames_for(5.0, 1.0);
    let mut cut = MkvMuxer::new(Cursor::new(Vec::new()), &tracks, None, 0.0, &[]).unwrap();
    for (t, pts, kf, data) in &frames {
        cut.write_frame(*t, *pts, *kf, data, None, None).unwrap();
    }
    let cut = cut.writer.into_inner();
    let (_, body) = locate_segment(&cut);
    assert_eq!(cut[body - 8..body], UNKNOWN_SIZE);

    let (data, _) = mux_to_bytes(&tracks, &[], &frames);
    let (_, body) = locate_segment(&data);
    let size = u64::from_be_bytes(data[body - 8..body].try_into().unwrap());
    assert_eq!(
        size,
        (1 << 56) | (data.len() - body) as u64,
        "the Segment runs to the end of the file"
    );
}

#[test]
fn an_audio_track_of_unknown_rate_keeps_its_channels_and_depth() {
    let mut audio = make_audio_track();
    audio.codec_id = ebml::CODEC_PCM_BE;
    audio.sample_rate = 0.0;
    audio.channels = 2;
    audio.bit_depth = 16;
    let muxer = MkvMuxer::new(Cursor::new(Vec::new()), &[audio], None, 0.0, &[]).unwrap();
    let data = muxer.writer.into_inner();
    let (start, size) = first_track_entry(&data);
    let (_, off, sz) = master_children(&data, start, size)
        .into_iter()
        .find(|(id, _, _)| *id == ebml::AUDIO)
        .expect("Audio element present");
    let audio = (off, sz as usize);
    assert_eq!(child_uint(&data, audio, ebml::CHANNELS), Some(2));
    assert_eq!(child_uint(&data, audio, ebml::BIT_DEPTH), Some(16));
    assert!(
        !master_children(&data, audio.0, audio.1)
            .iter()
            .any(|(id, _, _)| *id == ebml::SAMPLING_FREQUENCY)
    );
}

#[test]
fn one_audio_timestamp_far_ahead_does_not_pin_the_frames_after_it() {
    let frames: Vec<(usize, i64, bool, Vec<u8>)> = [
        (0usize, 0i64, true),
        (1, 0, false),
        (1, 32_000_000, false),
        (1, 600_000_000_000, false),
        (1, 64_000_000, false),
        (1, 96_000_000, false),
    ]
    .into_iter()
    .map(|(t, pts, kf)| (t, pts, kf, vec![0x0B, 0x77]))
    .collect();
    let (data, _) = mux_to_bytes(&[make_video_track(), make_audio_track()], &[], &frames);
    let abs: Vec<i64> = all_block_timestamps(&data)
        .iter()
        .map(|&(_, _, abs)| abs)
        .collect();
    assert_eq!(abs, [0, 0, 320, 6_000_000, 640, 960]);
}

#[test]
fn one_stray_larger_total_does_not_outvote_the_core_counts() {
    use super::super::codec::dts::tests::dts_au;
    let core_only = dts_hd_au_without_a_total();
    let full = dts_au(9, 1, false, Some(8));
    let frames: Vec<&[u8]> = std::iter::repeat_n(core_only.as_slice(), 60)
        .chain([full.as_slice()])
        .chain(std::iter::repeat_n(core_only.as_slice(), 60))
        .collect();
    assert_eq!(channels_after(ebml::CODEC_DTS, 6, &frames), Some(6));
}

#[test]
fn finish_does_not_seek_per_cue() {
    let mut sink = SeekCounting {
        cur: Cursor::new(Vec::new()),
        seeks: 0,
    };
    let mut muxer = MkvMuxer::new(&mut sink, &[make_video_track()], None, 0.0, &[]).unwrap();
    for i in 0..200i64 {
        muxer
            .write_frame(0, i * 3_000_000_000, true, &[0x65, 1], None, None)
            .unwrap();
    }
    muxer.finish().unwrap();
    assert!(sink.seeks < 600, "{} seeks", sink.seeks);
}

// A title whose first coded picture has the other field order than the rest.
#[test]
fn a_field_order_written_from_the_first_picture_follows_the_majority() {
    use crate::mux::codec::FieldOrder;
    for (header, scans, want) in [
        (
            ebml::FIELD_ORDER_BFF,
            [
                FieldOrder::Bff,
                FieldOrder::Tff,
                FieldOrder::Tff,
                FieldOrder::Tff,
            ],
            ebml::FIELD_ORDER_TFF,
        ),
        (
            ebml::FIELD_ORDER_TFF,
            [
                FieldOrder::Tff,
                FieldOrder::Bff,
                FieldOrder::Bff,
                FieldOrder::Bff,
            ],
            ebml::FIELD_ORDER_BFF,
        ),
    ] {
        let shared = Arc::new(Mutex::new(Cursor::new(Vec::new())));
        let mut track = make_video_track();
        track.codec_id = ebml::CODEC_MPEG2;
        track.interlaced = true;
        track.field_order = header;
        let mut muxer =
            MkvMuxer::new(SharedWriter(shared.clone()), &[track], None, 0.0, &[]).unwrap();
        for (i, scan) in scans.into_iter().enumerate() {
            let pts = i as i64 * 40_000_000;
            muxer
                .write_frame_at(
                    0,
                    pts,
                    i == 0,
                    &[1, 2, i as u8],
                    None,
                    None,
                    None,
                    Some(scan),
                )
                .unwrap();
        }
        muxer.finish().unwrap();
        let data = shared.lock().unwrap().clone().into_inner();
        let at = data
            .windows(2)
            .position(|w| w == [ebml::FIELD_ORDER as u8, 0x81])
            .expect("FieldOrder element present");
        assert_eq!(u64::from(data[at + 2]), u64::from(want));
    }
}

// The DefaultDuration written for an MPEG-2 track declaring `declared` ns, after `pictures`.
fn mpeg2_default_duration_after(declared: u64, pictures: &[(i64, bool)]) -> u64 {
    let timed: Vec<_> = pictures.iter().map(|&(p, key)| (p, key, None)).collect();
    mpeg2_default_duration_with(declared, &timed)
}

// The same for `(pts, keyframe, duration)` pictures.
fn mpeg2_default_duration_with(declared: u64, pictures: &[(i64, bool, Option<u64>)]) -> u64 {
    let shared = Arc::new(Mutex::new(Cursor::new(Vec::new())));
    let mut track = make_video_track();
    track.codec_id = ebml::CODEC_MPEG2;
    track.codec_private = None;
    track.default_duration_ns = declared;
    let mut muxer = MkvMuxer::new(SharedWriter(shared.clone()), &[track], None, 0.0, &[]).unwrap();
    for &(pts, keyframe, duration) in pictures {
        muxer
            .write_frame(0, pts, keyframe, &[0x01, 0x02], duration, None)
            .unwrap();
    }
    muxer.finish().unwrap();
    let data = shared.lock().unwrap().clone().into_inner();
    let body = track_entry_child_body(&data, ebml::DEFAULT_DURATION).unwrap();
    body.iter().fold(0u64, |a, &b| (a << 8) | u64::from(b))
}

#[test]
fn a_whole_frame_rate_is_not_rewritten_to_its_ntsc_partner() {
    for (declared, even, odd, want) in [
        (41_666_666u64, 41_666_667i64, 41_666_667i64, 41_666_666u64),
        (33_333_333, 33_333_333, 33_333_333, 33_333_333),
        (16_666_666, 16_666_667, 16_666_667, 16_666_666),
        (33_333_333, 50_000_000, 33_333_333, 41_666_666),
        (40_000_000, 33_366_667, 33_366_667, 33_366_666),
    ] {
        let mut pts = 0i64;
        let pictures: Vec<(i64, bool)> = (0..240u32)
            .map(|i| {
                let at = pts;
                pts += if i.is_multiple_of(2) { even } else { odd };
                (at, i.is_multiple_of(12))
            })
            .collect();
        let got = mpeg2_default_duration_after(declared, &pictures);
        assert_eq!(got, want, "declared {declared}, steps {even}/{odd}");
    }
}

#[test]
fn an_extreme_first_pts_does_not_overflow_the_measured_rate() {
    let mut pictures = vec![(i64::MIN, true)];
    pictures.extend((1..120i64).map(|i| (i * 33_366_667, false)));
    assert_eq!(
        mpeg2_default_duration_after(33_366_666, &pictures),
        33_366_666
    );
}

#[test]
fn a_flood_of_tiny_frames_does_not_grow_the_vfw_hold() {
    let tracks = [vc1_track(), make_audio_track()];
    let mut muxer = MkvMuxer::new(Cursor::new(Vec::new()), &tracks, None, 0.0, &[]).unwrap();
    muxer
        .write_frame(0, 0, true, &vc1_pic(VC1_I), None, None)
        .unwrap();
    for _ in 0..70_000 {
        muxer.write_frame(1, 0, false, &[0], None, None).unwrap();
    }
    assert!(muxer.dts_hold.len() <= 65_536, "{}", muxer.dts_hold.len());
}

// Two DCSQs, the second pointing back to the first, before 4 MiB of no-op commands.
#[test]
fn vobsub_chain_walk_is_linear_in_the_unit_size() {
    let mut spu = vec![0u8; 4 << 20];
    spu[3] = 4;
    spu[7] = 8;
    spu[11] = 4;
    *spu.last_mut().unwrap() = 0xFF;
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || tx.send(vobsub_display_ns(&spu)));
    let got = rx.recv_timeout(std::time::Duration::from_secs(5));
    assert_eq!(got, Ok(None));
}

#[test]
fn a_damaged_timestamp_does_not_set_the_duration() {
    const STEP: i64 = 40_000_000;
    for damaged in [0usize, 1] {
        let mut frames = Vec::new();
        for i in 0..51i64 {
            for track in [0usize, 1] {
                let far = i == 20 && track == damaged;
                let pts = i * STEP + if far { 18_000_000_000_000 } else { 0 };
                let (key, len) = match track {
                    0 => (i == 0, 1000),
                    _ => (false, 100),
                };
                frames.push((track, pts, key, vec![0xAB; len]));
            }
        }
        let tracks = [make_video_track(), make_audio_track()];
        let (data, _) = mux_to_bytes(&tracks, &[], &frames);
        assert_eq!(find_duration_ticks(&data), Some(20_000.0), "{damaged}");
        let video_uid = 1u64 | 0x100_0000;
        let bps = parse_bps_tags(&data);
        assert!(bps.contains(&(video_uid, 204_000)), "{damaged}: {bps:?}");
    }
}

#[test]
fn a_vc1_picture_five_seconds_ahead_moves_nothing_else() {
    const T: i64 = 41_666_667;
    let mut good = vec![1i64];
    for g in 0..10 {
        good.extend([3 * g + 4, 3 * g + 2, 3 * g + 3]);
    }
    let want = vc1_blocks(&good, false, &good);
    let mut slots = good.clone();
    slots[16] += 120;
    let got = vc1_blocks(&slots, false, &good);
    assert_eq!(got.len(), want.len());
    for (i, (a, b)) in got.iter().zip(&want).enumerate().skip(20) {
        let off = (a - b).abs();
        assert!(off <= 4 * T + 200_000, "block {i} is {off} ns off: {got:?}");
    }
}

// Lost pictures stretch the PTS span; they do not make PAL into film.
#[test]
fn lost_pictures_do_not_change_the_declared_rate() {
    let pictures: Vec<(i64, bool)> = (0..600i64)
        .filter(|i| i % 25 != 12)
        .map(|i| (i * 40_000_000, i % 12 == 0))
        .collect();
    assert_eq!(
        mpeg2_default_duration_after(40_000_000, &pictures),
        40_000_000
    );
}

// Film in a 59.94 stream: the period found is a byte longer than the one declared.
#[test]
fn a_rate_of_another_byte_length_is_corrected() {
    let mut pts = 0i64;
    let pictures: Vec<(i64, bool)> = (0..240u32)
        .map(|i| {
            let at = pts;
            pts += if i.is_multiple_of(2) {
                33_366_667
            } else {
                50_050_000
            };
            (at, i.is_multiple_of(12))
        })
        .collect();
    assert_eq!(
        mpeg2_default_duration_after(16_683_333, &pictures),
        41_708_333
    );
}

#[test]
fn film_with_lost_pictures_is_still_found() {
    let mut pts = 0i64;
    let mut pictures = Vec::new();
    for i in 0..300u32 {
        let duration: u64 = if i.is_multiple_of(2) {
            33_366_666
        } else {
            50_049_999
        };
        if i % 9 != 4 {
            pictures.push((pts, i.is_multiple_of(12), Some(duration)));
        }
        pts += duration as i64;
    }
    assert_eq!(
        mpeg2_default_duration_with(33_366_666, &pictures),
        41_708_333
    );
}

// A field picture on its own is half a frame: the rate stays the frame rate.
#[test]
fn field_pictures_do_not_double_the_declared_rate() {
    use crate::mux::codec::PictureInfo;
    use crate::mux::codec::coding::{CodingType, Mpeg2Coding};
    let field = PictureInfo::mpeg2(
        CodingType::P,
        Mpeg2Coding {
            top_field_first: true,
            repeat_first_field: false,
            progressive_frame: false,
            progressive_sequence: false,
            frame_picture: false,
        },
    );
    let shared = Arc::new(Mutex::new(Cursor::new(Vec::new())));
    let mut track = make_video_track();
    track.codec_id = ebml::CODEC_MPEG2;
    track.codec_private = None;
    track.default_duration_ns = 40_000_000;
    let mut muxer = MkvMuxer::new(SharedWriter(shared.clone()), &[track], None, 0.0, &[]).unwrap();
    for i in 0..240i64 {
        muxer
            .write_frame_at_with_padding(
                0,
                i * 20_000_000,
                i % 24 == 0,
                &[0x01, 0x02],
                Some(20_000_000),
                None,
                None,
                Some(field),
                0,
            )
            .unwrap();
    }
    muxer.finish().unwrap();
    let data = shared.lock().unwrap().clone().into_inner();
    let body = track_entry_child_body(&data, ebml::DEFAULT_DURATION).unwrap();
    let got = body.iter().fold(0u64, |a, &b| (a << 8) | u64::from(b));
    assert_eq!(got, 40_000_000);
}

// A keyframe inside a cluster that a long GOP forced open is a seek point too.
#[test]
fn every_keyframe_of_a_long_gop_gets_a_cue() {
    let frames = frames_for(32.0, 10.43);
    let tracks = [make_video_track(), make_audio_track()];
    let (data, _) = mux_to_bytes(&tracks, &[], &frames);
    let cued: Vec<u64> = parse_cues(&data)
        .into_iter()
        .filter(|c| c.1 == 1)
        .map(|c| c.0)
        .collect();
    let keys: Vec<u64> = frames
        .iter()
        .filter(|f| f.0 == 0 && f.2)
        .map(|f| (f.1 / TIMESTAMP_SCALE_NS) as u64)
        .collect();
    assert_eq!(keys.len(), 4);
    for key in keys {
        assert!(cued.contains(&key), "no cue at {key}: {cued:?}");
    }
}

#[test]
fn an_unknown_channel_count_is_said() {
    for (channels, want) in [(0u8, 1usize), (6, 0)] {
        let mut track = make_audio_track();
        track.codec_id = ebml::CODEC_AAC;
        track.channels = channels;
        let (made, events) = crate::testlog::capture(|| {
            MkvMuxer::new(Cursor::new(Vec::new()), &[track], None, 0.0, &[]).map(|_| ())
        });
        made.unwrap();
        let said = events
            .iter()
            .filter(|e| {
                e.level == tracing::Level::WARN && e.message().contains("channel count is unknown")
            })
            .count();
        assert_eq!(said, want, "{channels}: {events:?}");
    }
}

// Only the primary video's jumps are judged by the timeline; a second one's must not
// set the runtime either.
#[test]
fn a_damaged_timestamp_on_a_second_video_track_does_not_set_the_duration() {
    const STEP: i64 = 40_000_000;
    let mut frames = Vec::new();
    for i in 0..51i64 {
        for track in [0usize, 1] {
            let far = i == 20 && track == 1;
            let pts = i * STEP + if far { 18_000_000_000_000 } else { 0 };
            frames.push((track, pts, i == 0, vec![0xAB; 1000]));
        }
    }
    let tracks = [make_video_track(), make_video_track()];
    let (data, _) = mux_to_bytes(&tracks, &[], &frames);
    assert_eq!(find_duration_ticks(&data), Some(20_000.0));
}

#[test]
fn a_damaged_keyframe_leaves_no_cue_and_costs_no_later_one() {
    let mut frames = frames_for(32.0, 10.43);
    let keys: Vec<usize> = (0..frames.len())
        .filter(|&i| frames[i].0 == 0 && frames[i].2)
        .collect();
    let undamaged: Vec<u64> = keys
        .iter()
        .enumerate()
        .filter(|&(n, _)| n != 1)
        .map(|(_, &i)| (frames[i].1 / TIMESTAMP_SCALE_NS) as u64)
        .collect();
    assert_eq!(undamaged.len(), 3);
    frames[keys[1]].1 += 3_600_000_000_000;
    let tracks = [make_video_track(), make_audio_track()];
    let (data, _) = mux_to_bytes(&tracks, &[], &frames);
    let cues = parse_cues(&data);
    assert!(cues.iter().all(|c| c.0 <= 320_000), "{cues:?}");
    for want in undamaged {
        assert!(
            cues.iter().any(|c| c.0 == want && c.1 == 1),
            "no cue at {want}: {cues:?}"
        );
    }
}

#[test]
fn a_dts_track_whose_frames_state_no_channel_count_is_said() {
    use super::super::codec::dts::tests::dts_au;
    let said = |frame: &[u8]| {
        let (got, ev) = crate::testlog::capture(|| channels_written(ebml::CODEC_DTS, 0, frame));
        let n = ev
            .iter()
            .filter(|e| {
                e.level == tracing::Level::WARN && e.message().contains("channel count is unknown")
            })
            .count();
        (got, n)
    };
    assert_eq!(said(&[0u8; 16]), (Some(1), 1));
    assert_eq!(said(&dts_au(9, 1, false, Some(8))), (Some(8), 0));
}

// Untrusted timestamps set the number of clusters: what is held for `finish()` is bounded.
#[test]
fn a_flood_of_clusters_is_held_in_bounded_memory() {
    let tracks = [make_audio_track()];
    let mut muxer = MkvMuxer::new(Cursor::new(Vec::new()), &tracks, None, 0.0, &[]).unwrap();
    for i in 0..300_000i64 {
        muxer
            .write_frame(0, i * 3_000_000_000, true, &[1], None, None)
            .unwrap();
    }
    assert!(muxer.cues.len() <= 1 << 18, "{} cues", muxer.cues.len());
    let held = muxer.cluster_sizes.len();
    assert!(held <= 1 << 16, "{held} cluster sizes");
    assert_eq!(muxer.pos, muxer.writer.position());
    muxer.finish().unwrap();
}

#[test]
fn a_flood_of_open_ended_subtitles_is_held_in_bounded_memory() {
    let tracks = [make_video_track(), make_subtitle_track()];
    let mut muxer = MkvMuxer::new(Cursor::new(Vec::new()), &tracks, None, 0.0, &[]).unwrap();
    muxer.write_frame(0, 0, true, &[0xAA], None, None).unwrap();
    for i in 1..=70_000i64 {
        muxer
            .write_frame(1, i * 1_000_000, true, &[0x16, 0xAA], None, None)
            .unwrap();
    }
    let held = muxer.subtitle_ends.len();
    assert!(held <= 1 << 16, "{held} subtitle ends");
    assert_eq!(muxer.pos, muxer.writer.position());
    muxer.finish().unwrap();
}

// The IN mark trims the pictures ahead of the first usable keyframe: time 0 is still the
// clip's IN, and the sound from there on is kept.
#[test]
fn audio_between_the_in_mark_and_the_first_keyframe_keeps_its_time() {
    let clip = crate::disc::Clip {
        marks_on_pes_clock: true,
        feed_span: None,
        clip_id: "00000".into(),
        in_time: 100 * 45_000,
        out_time: 200 * 45_000,
        duration_secs: 100.0,
        source_packets: 0,
    };
    let tracks = [make_video_track(), make_audio_track()];
    let shared = Arc::new(Mutex::new(Cursor::new(Vec::new())));
    let writer = SharedWriter(shared.clone());
    let mut muxer = MkvMuxer::new(writer, &tracks, None, 0.0, &[]).unwrap();
    muxer.set_clips(&[clip]);
    for (track, ms, key) in [
        (0, 99_500, true),
        (0, 100_100, false),
        (1, 100_000, true),
        (1, 100_200, true),
        (0, 100_500, true),
        (1, 100_400, true),
        (1, 100_600, true),
    ] {
        muxer
            .write_frame(track, ms * 1_000_000, key, &[0x01; 16], None, None)
            .unwrap();
    }
    muxer.finish().unwrap();
    let data = shared.lock().unwrap().clone().into_inner();
    let times: Vec<i64> = all_block_timestamps(&data).iter().map(|b| b.2).collect();
    assert_eq!(times, [5000, 0, 2000, 4000, 6000]);
}

#[test]
fn a_title_without_a_keyframe_is_skipped_and_reported() {
    let tracks = [make_video_track()];
    let shared = Arc::new(Mutex::new(Cursor::new(Vec::new())));
    let writer = SharedWriter(shared.clone());
    let mut muxer = MkvMuxer::new(writer, &tracks, None, 0.0, &[]).unwrap();
    for i in 0..150 {
        muxer
            .write_frame(0, i * 41_666_667, false, &[0xBB; 8], None, None)
            .unwrap();
    }
    let (result, events) = crate::testlog::capture(|| muxer.finish());
    let err = result.unwrap_err();
    assert_eq!(
        crate::error::error_code(&err),
        Some(crate::error::E_MKV_INVALID)
    );
    assert!(crate::error::is_skippable_title_stub(&err));
    let warned = events.iter().filter(|e| {
        e.level == tracing::Level::WARN
            && e.message().contains("every frame of the title was dropped")
    });
    assert_eq!(warned.count(), 1);
}

fn seam_clip(id: &str, secs: (u32, u32), feed_span: Option<(u64, u64)>) -> crate::disc::Clip {
    crate::disc::Clip {
        marks_on_pes_clock: true,
        feed_span,
        clip_id: id.into(),
        in_time: secs.0 * 45_000,
        out_time: secs.1 * 45_000,
        duration_secs: f64::from(secs.1 - secs.0),
        source_packets: 0,
    }
}

// A one-track mux under `clips` of keyframes `(PTS in seconds, source byte)`.
fn seam_mux(
    track: MkvTrack,
    clips: &[crate::disc::Clip],
    frames: impl IntoIterator<Item = (i64, Option<u64>)>,
) -> io::Result<()> {
    let mut m = MkvMuxer::new(Cursor::new(Vec::new()), &[track], None, 0.0, &[]).unwrap();
    m.set_clips(clips);
    for (secs, src) in frames {
        let pts = secs * 1_000_000_000;
        m.write_frame_at(0, pts, true, &[1; 16], None, None, src, None)
            .unwrap();
    }
    m.finish().map(|_| ())
}

// The feed holds whole clip files, so marks on a small part of one drop more than they keep.
#[test]
fn a_clip_shown_for_under_half_of_its_file_is_written() {
    let one = [seam_clip("1", (100, 130), None)];
    let file = |base: u64| (0..100i64).map(move |s| (s, Some(base + 10 * s as u64)));
    seam_mux(make_video_track(), &one, (0..=200).map(|s| (s, None))).expect("one clip");

    let spans = [Some((0, 1000)), Some((1000, 2000))];
    let two = [
        seam_clip("1", (30, 60), spans[0]),
        seam_clip("2", (30, 60), spans[1]),
    ];
    seam_mux(make_video_track(), &two, file(0).chain(file(1000))).expect("two clips");

    let again = [
        seam_clip("1", (30, 60), spans[0]),
        seam_clip("2", (30, 60), spans[1]),
        seam_clip("1", (30, 60), spans[0]),
    ];
    seam_mux(make_video_track(), &again, file(0).chain(file(1000))).expect("a repeated clip");

    let gap = (0..=200).filter(|s| !(111..=119).contains(s));
    seam_mux(make_video_track(), &one, gap.map(|s| (s, None))).expect("a gap inside the marks");

    seam_mux(make_audio_track(), &one, (0..=200).map(|s| (s, None))).expect("audio alone");
}

// A one-clip plan drops a picture whose time is damaged as if the marks excluded it.
#[test]
fn a_damaged_far_timestamp_is_not_reported_as_a_trim() {
    let clips = [seam_clip("1", (0, 100), Some((0, 1_000_000)))];
    let mut m = MkvMuxer::new(
        Cursor::new(Vec::new()),
        &[make_video_track()],
        None,
        0.0,
        &[],
    )
    .unwrap();
    m.set_clips(&clips);
    for i in 0..250i64 {
        let far = if i == 126 { 3_600_000_000_000 } else { 0 };
        let pts = i * 40_000_000 + far;
        let src = Some(i as u64 * 100);
        m.write_frame_at(0, pts, i % 12 == 0, &[1; 16], None, None, src, None)
            .unwrap();
    }
    let (made, events) = crate::testlog::capture(|| m.finish());
    made.expect("finishes");
    let said = events
        .iter()
        .filter(|e| e.level == tracing::Level::WARN && e.message().contains("damaged timestamp"))
        .count();
    assert_eq!(said, 1, "{events:?}");
}

// An E-AC-3 track's Channels is what its access units carry, dependent substreams included.
#[test]
fn eac3_channels_come_from_the_bitstream() {
    let f = |b: &[u8]| {
        let mut v = b.to_vec();
        v.resize(128, 0);
        v
    };
    let surround = f(&[0x0B, 0x77, 0x00, 0x3F, 0x3F, 0x80]);
    assert_eq!(channels_written(ebml::CODEC_EAC3, 0, &surround), Some(6));
    let stereo = f(&[0x0B, 0x77, 0x00, 0x3F, 0x34, 0x80]);
    assert_eq!(channels_written(ebml::CODEC_EAC3, 6, &stereo), Some(2));
    let dependent = f(&[0x0B, 0x77, 0x40, 0x3F, 0x34, 0x80, 0x10, 0x20]);
    let seven_one = [surround, dependent].concat();
    assert_eq!(channels_written(ebml::CODEC_EAC3, 6, &seven_one), Some(8));
}

// A mux of `(track, PTS in seconds)` keyframes, and its bytes.
fn sound_mux(tracks: &[MkvTrack], frames: &[(usize, i64)]) -> io::Result<Vec<u8>> {
    let shared = Arc::new(Mutex::new(Cursor::new(Vec::new())));
    let writer = SharedWriter(shared.clone());
    let mut m = MkvMuxer::new(writer, tracks, None, 0.0, &[]).unwrap();
    for &(track, secs) in frames {
        m.write_frame(track, secs * 1_000_000_000, true, &[1; 8], None, None)
            .unwrap();
    }
    m.finish()?;
    Ok(shared.lock().unwrap().clone().into_inner())
}

// Without video no track may hold back the sound by starting late or staying silent.
#[test]
fn sound_is_kept_when_another_track_starts_late() {
    let of_track = |data: &[u8], n: u64| {
        all_simple_block_tracks(data)
            .into_iter()
            .filter(|&t| t == n)
            .count()
    };
    let cue_late: Vec<(usize, i64)> = (0..=12)
        .flat_map(|s| {
            let cue = (s == 10).then_some((0, s));
            std::iter::once((1, s)).chain(cue)
        })
        .collect();
    let data = sound_mux(&[make_subtitle_track(), make_audio_track()], &cue_late).unwrap();
    assert_eq!(of_track(&data, 2), 13, "a subtitle ahead of the sound");

    let audio = [make_audio_track(), make_audio_track()];
    let silent_first: Vec<(usize, i64)> = (0..5).map(|s| (1, s)).collect();
    let data = sound_mux(&audio, &silent_first).expect("the first track is silent");
    assert_eq!(of_track(&data, 2), 5);

    let late_first: Vec<(usize, i64)> = (0..10)
        .flat_map(|s| std::iter::once((1, s)).chain((s >= 5).then_some((0, s))))
        .collect();
    let data = sound_mux(&audio, &late_first).unwrap();
    assert_eq!((of_track(&data, 1), of_track(&data, 2)), (5, 10));
    let first = all_block_timestamps(&data).first().map(|b| b.2);
    assert_eq!(first, Some(0));
}

#[test]
fn an_unknown_video_size_is_said() {
    for (width, want) in [(0u32, 1usize), (1920, 0)] {
        let mut track = make_video_track();
        track.pixel_width = width;
        let (made, events) = crate::testlog::capture(|| {
            MkvMuxer::new(Cursor::new(Vec::new()), &[track], None, 0.0, &[]).map(|_| ())
        });
        made.unwrap();
        let said = events
            .iter()
            .filter(|e| e.level == tracing::Level::WARN && e.message().contains("size is unknown"))
            .count();
        assert_eq!(said, want, "{width}: {events:?}");
    }
}

// Marks on another clock than the frames keep one end, or a few strays, of what they select.
#[test]
fn marks_on_another_clock_are_still_refused() {
    let refused = |clips: &[crate::disc::Clip], times: Vec<i64>| {
        let frames = times.into_iter().map(|s| (s, None));
        let e = seam_mux(make_video_track(), clips, frames).expect_err("refused");
        assert_eq!(
            crate::error::error_code(&e),
            Some(crate::error::E_SEAM_PLAN_DROPPED_MOST)
        );
    };
    let one = [seam_clip("1", (100, 130), None)];
    refused(&one, (0..=115).collect());
    refused(&one, (0..=90).chain([101, 129]).collect());
    // Several clips that marks alone place: a frame may sit in the wrong one.
    let two = [
        seam_clip("1", (0, 1000), None),
        seam_clip("2", (1000, 2000), None),
    ];
    refused(&two, (0..3000).chain(0..3000).collect());
}

// Without video, subtitles are written although a sound track that never speaks is there.
#[test]
fn subtitles_beside_a_silent_sound_track_are_written() {
    let tracks = [make_subtitle_track(), make_audio_track()];
    let data = sound_mux(&tracks, &[(0, 0), (0, 5)]).expect("finishes");
    assert_eq!(all_block_groups(&data).len(), 2);

    let data = sound_mux(&tracks, &[(0, 0), (0, 5), (1, 10)]).expect("finishes");
    let cues: Vec<i64> = all_block_groups(&data)
        .iter()
        .map(|g| i64::from(g.rel_ts))
        .collect();
    assert_eq!(cues.len(), 2);
    let sound: Vec<i64> = all_block_timestamps(&data).iter().map(|b| b.2).collect();
    assert_eq!(sound, [100_000]);
    let clusters: Vec<i64> = find_clusters(&data).iter().map(|c| c.2 as i64).collect();
    let starts: Vec<i64> = clusters.iter().zip(&cues).map(|(c, r)| c + r).collect();
    assert_eq!(starts, [0, 50_000]);
}

// The block times, in 0.1 ms ticks, of one AC-3 track written at `times_ms`.
fn sound_block_ticks(times_ms: &[i64]) -> Vec<i64> {
    let shared = Arc::new(Mutex::new(Cursor::new(Vec::new())));
    let writer = SharedWriter(shared.clone());
    let mut m = MkvMuxer::new(writer, &[make_audio_track()], None, 0.0, &[]).unwrap();
    for &ms in times_ms {
        m.write_frame(0, ms * 1_000_000, true, &[1; 8], None, None)
            .unwrap();
    }
    m.finish().unwrap();
    let data = shared.lock().unwrap().clone().into_inner();
    all_block_timestamps(&data).iter().map(|b| b.2).collect()
}

// Without video the sound itself must open a new epoch where the clock restarts.
#[test]
fn sound_alone_goes_on_past_a_clock_reset() {
    let at = sound_block_ticks(&[9_600_000, 9_601_000, 1_000, 2_000]);
    assert_eq!(at.len(), 4);
    assert!(at.windows(2).all(|w| w[1] > w[0]), "{at:?}");
    assert!(at[3] >= 20_000, "{at:?}");
}

#[test]
fn a_damaged_sound_time_near_the_start_does_not_shift_the_rest() {
    let at = sound_block_ticks(&[0, 32, 5_000_000, 96, 128]);
    assert_eq!(at[at.len() - 2..], [960, 1280], "{at:?}");
}

#[test]
fn one_damaged_sound_time_does_not_shift_the_rest() {
    let mut times: Vec<i64> = (0..=20).map(|s| s * 1000).collect();
    times.extend([3_000, 20_500, 21_500]);
    let at = sound_block_ticks(&times);
    assert_eq!(at[at.len() - 2..], [205_000, 215_000], "{at:?}");
}

// A BlockGroup without a ReferenceBlock says the frame decodes alone.
#[test]
fn a_dependent_sound_unit_in_a_block_group_is_no_entry_point() {
    let shared = Arc::new(Mutex::new(Cursor::new(Vec::new())));
    let tracks = [
        make_video_track(),
        make_audio_track(),
        pgs_subtitle_track(0x1200, false),
    ];
    let mut muxer = MkvMuxer::new(SharedWriter(shared.clone()), &tracks, None, 0.0, &[]).unwrap();
    muxer
        .write_frame(0, 0, true, &[0xAA; 16], None, None)
        .unwrap();
    let dur = Some(833_333u64);
    muxer
        .write_frame(1, 0, true, &[0xBB; 8], dur, None)
        .unwrap();
    muxer
        .write_frame(1, 1_000_000, false, &[0xCC; 8], dur, None)
        .unwrap();
    muxer
        .write_frame(
            2,
            1_000_000,
            false,
            &[0x80, 0, 0],
            Some(1_000_000_000),
            None,
        )
        .unwrap();
    muxer.finish().unwrap();
    let data = shared.lock().unwrap().clone().into_inner();
    let references = |track: u64| -> Vec<Option<i64>> {
        all_block_groups(&data)
            .iter()
            .filter(|g| g.track == track)
            .map(|g| g.reference)
            .collect()
    };
    assert_eq!(references(2), [None, Some(0)], "sound");
    assert_eq!(references(3), [None], "subtitle");
}

// The opening of the title is missing: time 0 stays the clip's IN, as the chapters have it.
#[test]
fn a_lost_opening_keeps_the_clip_in_as_time_zero() {
    let times = |keys_ms: [i64; 2]| -> Vec<i64> {
        let shared = Arc::new(Mutex::new(Cursor::new(Vec::new())));
        let writer = SharedWriter(shared.clone());
        let tracks = [make_video_track()];
        let mut muxer = MkvMuxer::new(writer, &tracks, None, 0.0, &[]).unwrap();
        muxer.set_clips(&[seam_clip("1", (100, 400), None)]);
        for ms in keys_ms {
            muxer
                .write_frame(0, ms * 1_000_000, true, &[0x01; 16], None, None)
                .unwrap();
        }
        muxer.finish().unwrap();
        let data = shared.lock().unwrap().clone().into_inner();
        all_block_timestamps(&data).iter().map(|b| b.2).collect()
    };
    assert_eq!(times([120_000, 121_000]), [200_000, 210_000]);
    assert_eq!(times([100_020, 101_020]), [0, 10_000]);
}

// The same without video: the first held unit must not become time 0.
#[test]
fn a_lost_opening_without_video_keeps_the_clip_in_as_time_zero() {
    let times = |units_ms: [i64; 2]| -> Vec<i64> {
        let shared = Arc::new(Mutex::new(Cursor::new(Vec::new())));
        let writer = SharedWriter(shared.clone());
        let tracks = [make_audio_track()];
        let mut muxer = MkvMuxer::new(writer, &tracks, None, 0.0, &[]).unwrap();
        muxer.set_clips(&[seam_clip("1", (100, 400), None)]);
        for ms in units_ms {
            muxer
                .write_frame(0, ms * 1_000_000, true, &[0x01; 16], None, None)
                .unwrap();
        }
        muxer.finish().unwrap();
        let data = shared.lock().unwrap().clone().into_inner();
        all_block_timestamps(&data).iter().map(|b| b.2).collect()
    };
    assert_eq!(times([120_000, 121_000]), [200_000, 210_000]);
    assert_eq!(times([100_020, 101_020]), [0, 10_000]);
}
