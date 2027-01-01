use super::*;
use crate::disc::{
    AudioChannels, AudioStream, ColorSpace, ContentFormat, FrameRate, HdrFormat, LabelPurpose,
    Resolution, SampleRate, VideoStream,
};

// ── The language component is disc bytes ──────────────────────────────
// Language is three raw STN bytes via `from_utf8_lossy`, unsanitised. `00 00 00`
// (real Blu-ray "undefined") put a NUL in the path, failing `File::create`.

/// The stem stays one usable filename component whatever the disc says.
#[test]
fn a_hostile_language_code_cannot_break_the_output_filename() {
    let opts = DemuxOptions {
        base: "Movie".to_string(),
        ..Default::default()
    };
    assert!(matches!(opts.naming, Naming::Friendly), "default naming");

    for lang in ["\u{0}\u{0}\u{0}", "a/b", "..", "a\nb", "e:s"] {
        let stem = DemuxSink::stem_for(&opts, 1, 0x1100, lang, codec_names(Codec::Ac3).1);
        assert!(
            !stem.chars().any(|c| c.is_control()),
            "control character survived into the filename for {lang:?}: {stem:?}"
        );
        assert!(
            !stem.contains('/') && !stem.contains('\\') && !stem.contains(':'),
            "a path separator survived for {lang:?}: {stem:?}"
        );
        assert!(
            std::path::Path::new(&stem).components().count() == 1,
            "the stem must stay ONE component for {lang:?}: {stem:?}"
        );
    }
}

/// A legitimate language is still carried through untouched — the
/// sanitiser must not be so lossy that it stops naming the track.
#[test]
fn an_ordinary_language_code_survives_sanitising() {
    let opts = DemuxOptions {
        base: "Movie".to_string(),
        ..Default::default()
    };
    let stem = DemuxSink::stem_for(&opts, 1, 0x1100, "eng", codec_names(Codec::Ac3).1);
    assert!(stem.contains("eng"), "got {stem:?}");
}

fn video_stream(codec: Codec) -> DiscStream {
    DiscStream::Video(VideoStream {
        pid: 0x1011,
        codec,
        resolution: Resolution::R1080p,
        frame_rate: FrameRate::F23_976,
        hdr: HdrFormat::Sdr,
        color_space: ColorSpace::Bt709,
        display_aspect: None,
        secondary: false,
        label: Default::default(),
        measured_cicp: None,
    })
}

fn audio_stream(codec: Codec, lang: &str) -> DiscStream {
    DiscStream::Audio(AudioStream {
        pid: 0x1100,
        codec,
        channels: AudioChannels::Stereo,
        language: lang.into(),
        sample_rate: SampleRate::S48,
        secondary: false,
        purpose: LabelPurpose::Normal,
        label: Default::default(),
    })
}

fn subtitle_stream(codec: Codec, lang: &str) -> DiscStream {
    DiscStream::Subtitle(crate::disc::SubtitleStream {
        pid: 0x1200,
        codec,
        language: lang.into(),
        forced: false,
        qualifier: crate::disc::LabelQualifier::None,
        codec_data: None,
    })
}

fn title_with(streams: Vec<DiscStream>, privates: Vec<Option<Vec<u8>>>) -> DiscTitle {
    let mut t = DiscTitle::empty();
    t.streams = streams;
    t.codec_privates = privates;
    t.content_format = ContentFormat::BdTs;
    t
}

/// `audio://` and `sub://` are `demux://` with a kind filter: only tracks of
/// the selected class get a file; every other track is skipped entirely.
#[test]
fn kind_filter_keeps_only_the_selected_class() {
    let title = title_with(
        vec![
            video_stream(Codec::H264),
            audio_stream(Codec::Ac3, "eng"),
            subtitle_stream(Codec::Pgs, "eng"),
        ],
        vec![None, None, None],
    );
    let sub_opts = DemuxOptions {
        kind_filter: Some(TrackKind::Subtitle),
        export_chapters: false,
        ..Default::default()
    };
    let sub = DemuxSink::create(&tempdir(), &title, &sub_opts).unwrap();
    assert!(
        sub.tracks[0].is_none() && sub.tracks[1].is_none() && sub.tracks[2].is_some(),
        "sub:// keeps only the subtitle track"
    );
    let audio_opts = DemuxOptions {
        kind_filter: Some(TrackKind::Audio),
        export_chapters: false,
        ..Default::default()
    };
    let audio = DemuxSink::create(&tempdir(), &title, &audio_opts).unwrap();
    assert!(
        audio.tracks[0].is_none() && audio.tracks[1].is_some() && audio.tracks[2].is_none(),
        "audio:// keeps only the audio track"
    );
}

// `audio://` filters the video file out, but video is still the DELAY
// reference; must measure against its actual first PTS, not zero.
#[test]
fn audio_only_sink_delays_against_filtered_video_reference() {
    let dir = tempdir();
    let title = title_with(
        vec![video_stream(Codec::Mpeg2), audio_stream(Codec::Ac3, "eng")],
        vec![None, None],
    );
    let opts = DemuxOptions {
        base: "Ao".to_string(),
        kind_filter: Some(TrackKind::Audio),
        export_chapters: false,
        ..Default::default()
    };
    let mut sink = DemuxSink::create(&dir, &title, &opts).unwrap();
    // Video starts at 500ms, audio at 600ms → true delay is +100ms.
    sink.write(&PesFrame {
        discard_padding_ns: 0,
        coding: None,
        source: None,
        track: 0,
        pts: 500_000_000,
        keyframe: true,
        data: vec![0x00, 0x00, 0x01, 0xB3],
        duration_ns: None,
    })
    .unwrap();
    sink.write(&PesFrame {
        discard_padding_ns: 0,
        coding: None,
        source: None,
        track: 1,
        pts: 600_000_000,
        keyframe: true,
        data: vec![0x0B, 0x77],
        duration_ns: None,
    })
    .unwrap();
    sink.finish().unwrap();

    let names: Vec<String> = std::fs::read_dir(&dir)
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    assert!(
        names.iter().any(|n| n == "Ao t01 eng AC3 DELAY 100ms.ac3"),
        "audio delay must be relative to the filtered video reference \
             (500ms), got {names:?}"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// With no video reference at all (audio-only title), there is nothing to
/// measure the delay against. Omit the DELAY tag rather than emit one
/// computed against a fabricated zero reference.
#[test]
fn no_video_reference_omits_delay_tag() {
    let dir = tempdir();
    let title = title_with(vec![audio_stream(Codec::Ac3, "eng")], vec![None]);
    let opts = DemuxOptions {
        base: "NoRef".to_string(),
        export_chapters: false,
        ..Default::default()
    };
    let mut sink = DemuxSink::create(&dir, &title, &opts).unwrap();
    sink.write(&PesFrame {
        discard_padding_ns: 0,
        coding: None,
        source: None,
        track: 0,
        pts: 600_000_000,
        keyframe: true,
        data: vec![0x0B, 0x77],
        duration_ns: None,
    })
    .unwrap();
    sink.finish().unwrap();

    let names: Vec<String> = std::fs::read_dir(&dir)
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    assert!(
        names.iter().all(|n| !n.to_lowercase().contains("delay")),
        "no video reference → no DELAY tag, got {names:?}"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

// ── Annex-B reframing: covered in `crate::mux::hevc`; here we only assert
// sink-level wiring — param-set prepend and that a zero-length NAL mid-frame
// no longer truncates the rest of the AU.

#[test]
fn zero_length_nal_midframe_does_not_truncate_access_unit() {
    // The OLD local reframer `break`d on a zero-length NAL, dropping every
    // NAL after it. The canonical `append_length_prefixed_as_annex_b` skips
    // just the empty NAL and keeps going. Frame: NAL(2) | NAL(0) | NAL(3).
    let mut w = AnnexBWriter::new(Codec::H264, None);
    let mut out = Vec::new();
    let f = PesFrame {
        discard_padding_ns: 0,
        coding: None,
        source: None,
        track: 0,
        pts: 0,
        keyframe: true,
        data: vec![
            0, 0, 0, 2, 0xAA, 0xBB, // NAL #1 (len 2)
            0, 0, 0, 0, // zero-length NAL — must be skipped, not fatal
            0, 0, 0, 3, 0x01, 0x02, 0x03, // NAL #3 (len 3) — must survive
        ],
        duration_ns: None,
    };
    w.write_frame(&mut out, &f, 0).unwrap();
    // Both real NALs present; the empty NAL emitted nothing.
    assert_eq!(
        out,
        vec![0, 0, 0, 1, 0xAA, 0xBB, 0, 0, 0, 1, 0x01, 0x02, 0x03],
        "trailing NAL after a zero-length NAL must NOT be dropped"
    );
}

// Regression: an avcC may declare `lengthSizeMinusOne = 1` (2-octet NAL
// prefixes, ISO/IEC 14496-15 §5.3.3.1.2); assuming 4 octets silently
// wrote raw prefixed bytes as if Annex-B, with no start codes or error.
#[test]
fn annexb_writer_honours_the_records_declared_nal_length_size() {
    // avcC with byte 4 = 0xFD → lengthSizeMinusOne 1 → 2-octet prefixes.
    // numSPS = 1 (0xE1), SPS len 2 = [0x67 0x42], numPPS = 1, PPS len 1.
    let rec = [
        1, 0x42, 0x00, 0x1F, 0xFD, 0xE1, 0, 2, 0x67, 0x42, 1, 0, 1, 0x68,
    ];
    assert_eq!(nal_length_size(Codec::H264, Some(&rec)), 2);
    let mut w = AnnexBWriter::new(Codec::H264, Some(&rec));
    let mut out = Vec::new();
    let f = PesFrame {
        discard_padding_ns: 0,
        coding: None,
        source: None,
        track: 0,
        pts: 0,
        keyframe: true,
        // Two NALs with 2-octet length prefixes.
        data: vec![0, 2, 0xAA, 0xBB, 0, 3, 0x01, 0x02, 0x03],
        duration_ns: None,
    };
    w.write_frame(&mut out, &f, 0).unwrap();
    assert_eq!(
        out,
        vec![
            0, 0, 0, 1, 0x67, 0x42, // SPS
            0, 0, 0, 1, 0x68, // PPS
            0, 0, 0, 1, 0xAA, 0xBB, // frame NAL #1
            0, 0, 0, 1, 0x01, 0x02, 0x03, // frame NAL #2
        ],
        "2-octet-prefixed NALs must reach the ES as Annex B"
    );
}

#[test]
fn annexb_writer_prepends_params_once() {
    let rec = [
        1, 0x42, 0x00, 0x1F, 0xFF, 0xE1, 0, 2, 0x67, 0x42, 1, 0, 1, 0x68,
    ];
    let mut w = AnnexBWriter::new(Codec::H264, Some(&rec));
    let mut out = Vec::new();
    let f1 = PesFrame {
        discard_padding_ns: 0,
        coding: None,
        source: None,
        track: 0,
        pts: 0,
        keyframe: true,
        data: vec![0, 0, 0, 2, 0xAA, 0xBB],
        duration_ns: None,
    };
    w.write_frame(&mut out, &f1, 0).unwrap();
    // params (SPS+PPS as annexb) then the frame NAL.
    assert_eq!(
        out,
        vec![
            0, 0, 0, 1, 0x67, 0x42, // SPS
            0, 0, 0, 1, 0x68, // PPS
            0, 0, 0, 1, 0xAA, 0xBB // frame NAL
        ]
    );
    // Second frame: NO param re-prepend.
    let mut out2 = Vec::new();
    let f2 = PesFrame {
        discard_padding_ns: 0,
        coding: None,
        source: None,
        track: 0,
        pts: 0,
        keyframe: false,
        data: vec![0, 0, 0, 1, 0xCC],
        duration_ns: None,
    };
    w.write_frame(&mut out2, &f2, 0).unwrap();
    assert_eq!(out2, vec![0, 0, 0, 1, 0xCC]);
}

// ── Delay ────────────────────────────────────────────────────────────────

#[test]
fn delay_ms_sign_and_rounding() {
    // Audio later than video → positive (must be delayed).
    assert_eq!(delay_ms(1_000_000_000, 0), 1000);
    // Audio earlier than video → negative (must be advanced).
    assert_eq!(delay_ms(0, 248_000_000), -248);
    // Rounding to nearest ms.
    assert_eq!(delay_ms(1_600_000, 0), 2);
    assert_eq!(delay_ms(1_400_000, 0), 1);
    assert_eq!(delay_ms(-1_600_000, 0), -2);
}

#[test]
fn delay_token_matches_mkvmerge_regex() {
    // Convention: case-insensitive /delay\s+(-?\d+)/.
    let re = regex_lite_delay;
    assert_eq!(re("Movie eng AC3 DELAY -248ms.ac3"), Some(-248));
    assert_eq!(re(&format!("x {}.dts", delay_token(1000))), Some(1000));
    assert_eq!(re(&format!("x {}.thd", delay_token(0))), Some(0));
    assert_eq!(re(&format!("x {}.eac3", delay_token(-5))), Some(-5));
}

/// Minimal stand-in for the `delay\s+(-?\d+)` convention (case-insensitive).
fn regex_lite_delay(name: &str) -> Option<i64> {
    let lower = name.to_lowercase();
    let idx = lower.find("delay")?;
    let after = &name[idx + 5..];
    let after = after.trim_start();
    let mut chars = after.chars().peekable();
    let mut num = String::new();
    if chars.peek() == Some(&'-') {
        num.push('-');
        chars.next();
    }
    for c in chars {
        if c.is_ascii_digit() {
            num.push(c);
        } else {
            break;
        }
    }
    num.parse().ok()
}

// ── PGS .sup framing ─────────────────────────────────────────────────────

#[test]
fn pgs_sup_frames_each_segment_with_pg_header() {
    // One segment: type=0x16, size=2, payload=[0xDE,0xAD].
    let payload = [SEG_PCS, 0x00, 0x02, 0xDE, 0xAD];
    let mut out = Vec::new();
    let (written, _) = PgsSupWriter::emit_segments(&payload, 0x10, 0x10, &mut out).unwrap();
    assert_eq!(&out[0..2], &SUP_MAGIC);
    assert_eq!(&out[2..6], &0x10u32.to_be_bytes()); // PTS
    assert_eq!(&out[6..10], &0x10u32.to_be_bytes()); // DTS
    assert_eq!(&out[SUP_HEADER_LEN..], &payload); // segment body verbatim
    assert_eq!(written, out.len());
}

#[test]
fn pgs_frame_with_duration_emits_clear_segment() {
    // A display set with a real PCS (type 0x16) carrying 1920x1080, and a
    // duration → the writer must append a synthetic clear display set
    // (empty PCS + END) timestamped at pts + duration.
    let mut pcs = vec![SEG_PCS, 0x00, 0x0B];
    pcs.extend_from_slice(&[0x07, 0x80, 0x04, 0x38]); // 1920x1080
    pcs.extend_from_slice(&[0x10, 0x00, 0x00, 0x80, 0x00, 0x00, 0x01]); // 1 object
    let f = PesFrame {
        discard_padding_ns: 0,
        coding: None,
        source: None,
        track: 0,
        pts: 1_000_000_000, // 1s
        keyframe: true,
        data: pcs,
        duration_ns: Some(2_000_000_000), // 2s display → clear at 3s
    };
    let mut out = Vec::new();
    let mut w = PgsSupWriter::default();
    w.write_frame(&mut out, &f, f.pts).unwrap();
    w.finish(&mut out).unwrap();

    // Parse out every PG-framed segment: PG(2) PTS(4) DTS(4) type(1) size(2).
    let mut segs: Vec<(u8, u32)> = Vec::new();
    let mut pos = 0;
    while pos + SUP_HEADER_LEN <= out.len() {
        assert_eq!(
            &out[pos..pos + 2],
            &SUP_MAGIC,
            "each segment carries PG magic"
        );
        let pts = u32::from_be_bytes([out[pos + 2], out[pos + 3], out[pos + 4], out[pos + 5]]);
        let seg_type = out[pos + SUP_HEADER_LEN];
        let size =
            u16::from_be_bytes([out[pos + SUP_HEADER_LEN + 1], out[pos + SUP_HEADER_LEN + 2]])
                as usize;
        segs.push((seg_type, pts));
        pos += SUP_HEADER_LEN + PGS_SEG_HEADER_LEN + size;
    }
    // Display PCS at 1s (90k), then a clear PCS + END at 3s.
    let clear90 = ns_to_90k(3_000_000_000);
    assert!(
        segs.iter().any(|&(t, p)| t == SEG_PCS && p == clear90),
        "a clear PCS must be emitted at pts+duration, got {segs:?}"
    );
    assert!(
        segs.iter().any(|&(t, p)| t == SEG_END && p == clear90),
        "an END segment must terminate the clear display set, got {segs:?}"
    );
    // The clear composes onto the same 1920x1080 plane.
    assert_eq!(pcs_at(&out, clear90)[..4], [0x07, 0x80, 0x04, 0x38]);
    let open = PesFrame {
        duration_ns: None,
        ..f
    };
    let mut out = Vec::new();
    let mut w = PgsSupWriter::default();
    w.write_frame(&mut out, &open, open.pts).unwrap();
    w.finish(&mut out).unwrap();
    let cleared = ns_to_90k(open.pts + DEFAULT_PGS_DURATION_NS as i64);
    assert_eq!(pcs_at(&out, cleared)[..4], [0x07, 0x80, 0x04, 0x38]);
}

#[test]
fn pgs_frame_without_duration_emits_no_clear() {
    // No duration → no synthetic clear before the next set or `finish`.
    let mut out = Vec::new();
    let mut w = PgsSupWriter::default();
    w.write_frame(&mut out, &sup_frame(0, None, true), 0)
        .unwrap();
    let late = 5_000_000_000;
    w.write_frame(&mut out, &sup_frame(late, None, true), late)
        .unwrap();
    assert_eq!(sup_compositions(&out), [(0, 1), (450_000, 1)]);
    w.finish(&mut out).unwrap();
    let all = sup_compositions(&out);
    assert_eq!(all.len(), 3, "one clear at finish: {all:?}");
    assert_eq!(all[2].1, 0, "it holds no object");
}

// The payload of the composition segment stamped `pts`.
fn pcs_at(bytes: &[u8], pts: u32) -> &[u8] {
    let mut pos = 0;
    while pos < bytes.len() {
        let at = u32::from_be_bytes(bytes[pos + 2..pos + 6].try_into().unwrap());
        let data = &bytes[pos + SUP_HEADER_LEN..];
        let size = usize::from(u16::from_be_bytes([data[1], data[2]]));
        if data[0] == SEG_PCS && at == pts {
            return &data[PGS_SEG_HEADER_LEN..PGS_SEG_HEADER_LEN + size];
        }
        pos += SUP_HEADER_LEN + PGS_SEG_HEADER_LEN + size;
    }
    panic!("no composition at {pts}");
}

fn sup_frame(pts: i64, duration_ns: Option<u64>, visible: bool) -> PesFrame {
    let mut data = PgsSupWriter::synthetic_clear_display_set(1920, 1080);
    if visible {
        data[13] = 1;
        data[2] += 8;
        data.splice(14..14, [0, 0, 0, 0x40, 0, 0, 0, 0]);
    }
    PesFrame {
        discard_padding_ns: 0,
        track: 0,
        pts,
        duration_ns,
        data,
        keyframe: true,
        coding: None,
        source: None,
    }
}

fn sup_compositions(bytes: &[u8]) -> Vec<(u32, u8)> {
    let mut compositions = Vec::new();
    let mut pos = 0;
    while pos < bytes.len() {
        assert_eq!(&bytes[pos..pos + 2], &SUP_MAGIC);
        let pts = u32::from_be_bytes(bytes[pos + 2..pos + 6].try_into().unwrap());
        let data = &bytes[pos + SUP_HEADER_LEN..];
        let size = usize::from(u16::from_be_bytes([data[1], data[2]]));
        if data[0] == SEG_PCS {
            compositions.push((pts, data[13]));
        }
        pos += SUP_HEADER_LEN + PGS_SEG_HEADER_LEN + size;
    }
    assert_eq!(pos, bytes.len());
    compositions
}

// The parser emits a set before its end is known. The next set ends it, however late; the last
// one of a track, which nothing ends, is cleared after 5 s.
#[test]
fn pgs_sup_only_the_last_set_without_a_duration_is_cleared_at_finish() {
    let show = |pts| sup_frame(pts, None, true);
    let clear = |pts| sup_frame(pts, Some(0), false);
    let s = 1_000_000_000;
    let cases = [
        (vec![show(s)], vec![(90_000, 1), (540_000, 0)]),
        (
            vec![show(s), show(20 * s)],
            vec![(90_000, 1), (1_800_000, 1), (2_250_000, 0)],
        ),
        (
            vec![show(s), clear(20 * s)],
            vec![(90_000, 1), (1_800_000, 0)],
        ),
        (
            vec![show(s), sup_frame(2 * s, Some(s as u64), true)],
            vec![(90_000, 1), (180_000, 1), (270_000, 0)],
        ),
    ];
    for (frames, want) in cases {
        let mut writer = PgsSupWriter::default();
        let mut bytes = Vec::new();
        for f in &frames {
            writer.write_frame(&mut bytes, f, f.pts).unwrap();
        }
        writer.finish(&mut bytes).unwrap();
        writer.finish(&mut bytes).unwrap();
        assert_eq!(sup_compositions(&bytes), want);
    }
}

#[test]
fn pgs_sup_preserves_original_clear_without_a_duplicate_or_later_clear() {
    let mut writer = PgsSupWriter::default();
    let mut bytes = Vec::new();
    for frame in [
        sup_frame(1_000_000_000, Some(2_000_000_000), true),
        sup_frame(3_000_000_000, Some(100_000), false),
    ] {
        let before = bytes.len();
        let written = writer.write_frame(&mut bytes, &frame, frame.pts).unwrap();
        assert_eq!(written, bytes.len() - before);
    }
    writer.finish(&mut bytes).unwrap();
    assert_eq!(sup_compositions(&bytes), [(90_000, 1), (270_000, 0)]);
}

#[test]
fn pgs_sup_replacement_cancels_old_clear_before_or_at_its_deadline() {
    for replace_ns in [2_000_000_000, 3_000_000_000] {
        let mut writer = PgsSupWriter::default();
        let mut bytes = Vec::new();
        for frame in [
            sup_frame(1_000_000_000, Some(2_000_000_000), true),
            sup_frame(replace_ns, Some(4_000_000_000), true),
        ] {
            writer.write_frame(&mut bytes, &frame, frame.pts).unwrap();
        }
        writer.finish(&mut bytes).unwrap();
        assert_eq!(
            sup_compositions(&bytes),
            [
                (90_000, 1),
                (ns_to_90k(replace_ns), 1),
                (ns_to_90k(replace_ns + 4_000_000_000), 0)
            ]
        );
    }
}

// The parser caps a display at 30 s; an authored clear later than that is the real end.
#[test]
fn pgs_sup_authored_clear_beyond_a_capped_duration_is_not_preempted() {
    let mut writer = PgsSupWriter::default();
    let mut bytes = Vec::new();
    for frame in [
        sup_frame(0, Some(30_000_000_000), true),
        sup_frame(40_000_000_000, Some(0), false),
    ] {
        writer.write_frame(&mut bytes, &frame, frame.pts).unwrap();
    }
    writer.finish(&mut bytes).unwrap();
    assert_eq!(sup_compositions(&bytes), [(0, 1), (3_600_000, 0)]);
}

// A continuation segment stamped exactly at the wipe time follows the clear, not precedes it.
#[test]
fn pgs_sup_clear_precedes_a_non_pcs_frame_at_the_wipe_time() {
    let mut writer = PgsSupWriter::default();
    let mut bytes = Vec::new();
    let display = sup_frame(0, Some(2_000_000_000), true);
    writer.write_frame(&mut bytes, &display, 0).unwrap();
    let mut end = sup_frame(2_000_000_000, None, false);
    end.data = vec![SEG_END, 0, 0];
    writer.write_frame(&mut bytes, &end, end.pts).unwrap();
    writer.finish(&mut bytes).unwrap();
    let mut types = Vec::new();
    let mut pos = 0;
    while pos < bytes.len() {
        let size = usize::from(u16::from_be_bytes([
            bytes[pos + SUP_HEADER_LEN + 1],
            bytes[pos + SUP_HEADER_LEN + 2],
        ]));
        types.push(bytes[pos + SUP_HEADER_LEN]);
        pos += SUP_HEADER_LEN + PGS_SEG_HEADER_LEN + size;
    }
    // display PCS + END, clear PCS + END, then the continuation END.
    assert_eq!(types, [SEG_PCS, SEG_END, SEG_PCS, SEG_END, SEG_END]);
}

// sub:// / demux:// finish() must flush the writer so the last subtitle is cleared.
#[test]
fn sink_finish_writes_the_last_pgs_subtitles_synthetic_clear() {
    let dir = tempdir();
    let title = title_with(vec![subtitle_stream(Codec::Pgs, "eng")], vec![None]);
    let opts = DemuxOptions {
        base: "Sub".to_string(),
        export_chapters: false,
        ..Default::default()
    };
    let mut sink = DemuxSink::create(&dir, &title, &opts).unwrap();
    sink.write(&sup_frame(0, Some(2_000_000_000), true))
        .unwrap();
    sink.finish().unwrap();
    let sup = std::fs::read_dir(&dir)
        .unwrap()
        .map(|e| e.unwrap().path())
        .find(|p| p.extension().is_some_and(|e| e == "sup"))
        .expect("a .sup file");
    let bytes = std::fs::read(&sup).unwrap();
    assert_eq!(sup_compositions(&bytes), [(0, 1), (180_000, 0)]);
    let _ = std::fs::remove_dir_all(&dir);
}

// Hostile chapter names must not forge OGM lines or make the XML ill-formed.
#[test]
fn chapter_names_with_control_chars_are_neutralised() {
    let chaps = vec![Chapter {
        time_secs: 0.0,
        name: "x\nCHAPTER99=00:00:00.000\u{1}y".to_string(),
    }];
    let ogm = chapters_ogm(&chaps);
    assert_eq!(ogm.lines().count(), 2, "{ogm:?}");
    assert!(!ogm.lines().any(|l| l.starts_with("CHAPTER99")));
    let xml = chapters_xml(&chaps);
    assert!(!xml.contains('\u{1}'), "{xml:?}");
}

#[test]
fn pgs_sup_legacy_duration_only_input_clears_before_a_later_display() {
    let mut writer = PgsSupWriter::default();
    let mut bytes = Vec::new();
    for frame in [
        sup_frame(0, Some(2_000_000_000), true),
        sup_frame(3_600_000_000_000, Some(3_000_000_000), true),
    ] {
        writer.write_frame(&mut bytes, &frame, frame.pts).unwrap();
    }
    writer.finish(&mut bytes).unwrap();
    assert_eq!(
        sup_compositions(&bytes),
        [(0, 1), (180_000, 0), (324_000_000, 1), (324_270_000, 0)]
    );
}

#[test]
fn pgs_sup_clear_only_input_never_synthesizes_another_clear() {
    for duration in [None, Some(0), Some(100_000), Some(5_000_000_000)] {
        let mut writer = PgsSupWriter::default();
        let mut bytes = Vec::new();
        let frame = sup_frame(1_000_000_000, duration, false);
        writer.write_frame(&mut bytes, &frame, frame.pts).unwrap();
        writer.finish(&mut bytes).unwrap();
        assert_eq!(sup_compositions(&bytes), [(90_000, 0)]);
    }
}

#[test]
fn pgs_sup_continuation_does_not_cancel_or_create_a_pending_clear() {
    let mut writer = PgsSupWriter::default();
    let mut bytes = Vec::new();
    let frame = sup_frame(1_000_000_000, Some(2_000_000_000), true);
    writer.write_frame(&mut bytes, &frame, frame.pts).unwrap();
    let mut continuation = sup_frame(2_000_000_000, Some(5_000_000_000), false);
    continuation.data = vec![SEG_END, 0, 0];
    writer
        .write_frame(&mut bytes, &continuation, continuation.pts)
        .unwrap();
    writer.finish(&mut bytes).unwrap();
    assert_eq!(sup_compositions(&bytes), [(90_000, 1), (270_000, 0)]);
}

#[test]
fn pgs_sup_finish_is_idempotent() {
    let mut writer = PgsSupWriter::default();
    let mut bytes = Vec::new();
    let frame = sup_frame(0, Some(2_000_000_000), true);
    writer.write_frame(&mut bytes, &frame, 0).unwrap();
    writer.finish(&mut bytes).unwrap();
    let once = bytes.clone();
    writer.finish(&mut bytes).unwrap();
    assert_eq!(bytes, once);
}

#[test]
fn pgs_sup_huge_duration_saturates_instead_of_wrapping_into_the_past() {
    let streams = vec![subtitle_stream(Codec::Pgs, "eng")];
    let frames = [sup_frame(1_000_000_000, Some(u64::MAX), true)];
    let dir = demux_dir(streams, None, &frames);
    assert_eq!(
        sup_compositions(&bytes_of(&dir, "sup")),
        [(90_000, 1), (u32::MAX, 0)]
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn pgs_sup_truncated_segment_is_not_partially_written() {
    for data in [&[SEG_PCS][..], &[SEG_PCS, 0], &[SEG_PCS, 0, 2, 0xff]] {
        let mut bytes = Vec::new();
        assert_eq!(
            PgsSupWriter::emit_segments(data, 0, 0, &mut bytes).unwrap(),
            (0, data.len())
        );
        assert!(bytes.is_empty());
    }
    // A frame ending in a truncated segment is accounted, not silently lost.
    let mut writer = PgsSupWriter::default();
    let mut frame = sup_frame(0, None, true);
    frame.data.extend_from_slice(&[SEG_PCS, 0, 9, 1]);
    writer
        .write_frame(&mut Vec::new(), &frame, frame.pts)
        .unwrap();
    assert_eq!(writer.truncated_bytes, 4);
    assert_eq!(writer.lost(), 1);
}

#[test]
fn ns_to_90k_conversion() {
    assert_eq!(ns_to_90k(0), 0);
    // 1 second = 90000 ticks.
    assert_eq!(ns_to_90k(1_000_000_000), 90_000);
    assert_eq!(ns_to_90k(-5), 0);
}

// Per design J16 (S0b); do not change without a spec citation proving otherwise.
// The `.sup` header carries the disc's own tick for every residue mod 9, keeps the
// ≤ 0 → 0 clamp and saturates at u32::MAX.
#[test]
fn sup_ticks_round_trip_disc_ticks_exactly() {
    use crate::mux::codec::pts_to_ns;
    for p in (1..20_000i64).chain([u32::MAX as i64 - 9, u32::MAX as i64]) {
        assert_eq!(
            ns_to_90k(pts_to_ns(p)) as i64,
            p,
            "tick {p} (residue {})",
            p % 9
        );
    }
    assert_eq!(ns_to_90k(pts_to_ns(-4)), 0, "≤ 0 clamps to 0");
    assert_eq!(ns_to_90k(i64::MAX), u32::MAX, "saturates at u32::MAX");
}

// ── VobSub .idx ──────────────────────────────────────────────────────────

#[test]
fn vobsub_idx_synthesis() {
    let dir = tempdir();
    let idx = dir.join("sub.idx");
    let mut w = VobSubWriter::new(idx.clone(), Some(b"palette: 000000, ffffff"), "eng");
    let mut sub = Vec::new();
    let f1 = PesFrame {
        discard_padding_ns: 0,
        coding: None,
        source: None,
        track: 0,
        pts: 0,
        keyframe: true,
        data: vec![0xAA; 10],
        duration_ns: None,
    };
    let f2 = PesFrame {
        discard_padding_ns: 0,
        coding: None,
        source: None,
        track: 0,
        pts: 1_000_000_000,
        keyframe: true,
        data: vec![0xBB; 20],
        duration_ns: None,
    };
    w.write_frame(&mut sub, &f1, 0).unwrap();
    w.write_frame(&mut sub, &f2, 1_000_000_000).unwrap();
    w.finish(&mut sub).unwrap();
    let idx_text = std::fs::read_to_string(&idx).unwrap();
    assert!(idx_text.contains("palette: 000000, ffffff"));
    // The conventional `id:` line downstream muxers read to assign the language.
    assert!(
        idx_text.contains("id: en, index: 0"),
        "missing id: line, got:\n{idx_text}"
    );
    assert!(idx_text.contains("timestamp: 00:00:00:000, filepos: 000000000"));
    // Second SPU at 1s, in the second 2048-byte pack.
    assert!(idx_text.contains("timestamp: 00:00:01:000, filepos: 000000800"));
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn idx_timestamp_format() {
    assert_eq!(fmt_idx_timestamp(0), "00:00:00:000");
    assert_eq!(fmt_idx_timestamp(3_661_500_000_000), "01:01:01:500");
}

// ── Chapters ─────────────────────────────────────────────────────────────

#[test]
fn chapter_xml_and_ogm() {
    let chaps = vec![
        Chapter {
            time_secs: 0.0,
            name: "1".to_string(),
        },
        Chapter {
            time_secs: 65.5,
            name: "2".to_string(),
        },
    ];
    let xml = chapters_xml(&chaps);
    assert!(xml.contains("<ChapterTimeStart>00:00:00.000000000</ChapterTimeStart>"));
    assert!(xml.contains("<ChapterTimeStart>00:01:05.500000000</ChapterTimeStart>"));
    let ogm = chapters_ogm(&chaps);
    assert!(ogm.contains("CHAPTER01=00:00:00.000"));
    assert!(ogm.contains("CHAPTER02=00:01:05.500"));
    assert!(ogm.contains("CHAPTER02NAME=2"));
}

// Disc-sourced chapter names go straight into XML (`<ChapterString>`);
// `&`/`<`/`>` must be escaped, and `&` FIRST or the `<`/`>` replacements'
// ampersands get double-escaped (`<` rendering as literal `&lt;`).
#[test]
fn chapter_names_are_xml_escaped_so_a_disc_cannot_inject_markup() {
    let chaps = vec![Chapter {
        time_secs: 0.0,
        name: "</ChapterString><Injected/> Tom & Jerry <3 >:(".to_string(),
    }];
    let xml = chapters_xml(&chaps);

    assert!(
        xml.contains(
            "<ChapterString>&lt;/ChapterString&gt;&lt;Injected/&gt; \
                 Tom &amp; Jerry &lt;3 &gt;:(</ChapterString>"
        ),
        "every metacharacter escaped, and `&` escaped first so nothing is \
             double-escaped; got:\n{xml}"
    );
    // The injected element must not survive as markup anywhere in the file.
    assert!(
        !xml.contains("<Injected/>"),
        "a chapter name must not be able to open a new element"
    );
    // Exactly one ChapterString element pair — the name did not close it early.
    assert_eq!(xml.matches("<ChapterString>").count(), 1);
    assert_eq!(xml.matches("</ChapterString>").count(), 1);

    // A name with no metacharacters passes through byte-identical: escaping
    // must not rewrite ordinary text.
    let plain = chapters_xml(&[Chapter {
        time_secs: 0.0,
        name: "Opening Credits".to_string(),
    }]);
    assert!(plain.contains("<ChapterString>Opening Credits</ChapterString>"));
}

// ── Timeline continuity: the corrector itself is tested in `crate::mux::timeline`.
// Here we only confirm the sink drives it with the right `drives_epoch`: track 0
// is the epoch driver, every other track rides the same offset.

#[test]
fn timeline_track0_drives_epoch_others_ride() {
    let mut tl = TimelineContinuity::new();
    // Clip 1: video 0..10s (track 0 drives the epoch).
    assert_eq!(tl.adjust(0, true, 0), 0);
    assert_eq!(tl.adjust(0, false, 1), 0); // audio rides the same offset
    assert_eq!(tl.adjust(10_000_000_000, true, 0), 10_000_000_000);
    // Clip 2 seam: video PTS jumps back to ~0 (> 3s back) → new epoch.
    let out = tl.adjust(0, true, 0);
    assert!(out >= 10_000_000_000, "epoch must advance past prev high");
    // Audio in clip 2 (non-epoch) gets the SAME offset (A/V sync preserved).
    let a = tl.adjust(0, false, 1);
    assert_eq!(a, out);
}

// Regression: the epoch driver must follow `ref_video_track` (dynamic), not a hardcoded
// `frame.track == 0` — a PMT can list audio before video.
#[test]
fn epoch_driver_follows_ref_video_not_track_zero() {
    let dir = tempdir();
    // Audio FIRST (index 0), video SECOND (index 1).
    let title = title_with(
        vec![audio_stream(Codec::Ac3, "eng"), video_stream(Codec::H264)],
        vec![None, None],
    );
    let mut sink = DemuxSink::create(&dir, &title, &DemuxOptions::default()).unwrap();
    assert_eq!(
        sink.ref_video_track,
        Some(1),
        "video reference must be the first VIDEO stream (index 1), not 0"
    );

    let vid = |pts: i64, data: u8| PesFrame {
        discard_padding_ns: 0,
        coding: None,
        source: None,
        track: 1, // VIDEO is track 1 here
        pts,
        keyframe: true,
        data: vec![0x00, 0x00, 0x00, 0x01, data],
        duration_ns: None,
    };
    // Clip 1 video: 0s then 10s — advances the frontier.
    sink.write(&vid(0, 0xAA)).unwrap();
    sink.write(&vid(10_000_000_000, 0xBB)).unwrap();
    // Clip 2 seam: video PTS jumps back to ~0 (> 3s back) → NEW epoch. The
    // video track (index 1) must drive this, bumping the offset.
    sink.write(&vid(0, 0xCC)).unwrap();

    assert!(
        sink.timeline.offset_ns >= 10_000_000_000,
        "video (track 1) must drive the epoch: offset_ns should have advanced \
             past the previous high, got {}",
        sink.timeline.offset_ns
    );
    sink.finish().unwrap();
    let _ = std::fs::remove_dir_all(&dir);
}

// A second video track (Dolby Vision EL) rides the base layer's epoch: its
// old-clip straggler after a seam must not open a spurious epoch.
#[test]
fn second_video_track_does_not_drive_epochs() {
    let dir = tempdir();
    let title = title_with(
        vec![video_stream(Codec::H264), video_stream(Codec::H264)],
        vec![None, None],
    );
    let mut sink = DemuxSink::create(&dir, &title, &DemuxOptions::default()).unwrap();
    let fr = |track: usize, pts: i64| PesFrame {
        discard_padding_ns: 0,
        coding: None,
        source: None,
        track,
        pts,
        keyframe: true,
        data: vec![0x00, 0x00, 0x00, 0x01, 0xAA],
        duration_ns: None,
    };
    let s = 1_000_000_000i64;
    for f in [fr(0, 0), fr(1, 0), fr(0, 600 * s), fr(1, 600 * s), fr(0, 0)] {
        sink.write(&f).unwrap();
    }
    let seam = sink.timeline.offset_ns;
    assert!(seam >= 600 * s, "base layer reset opens the epoch");
    // Clip 1's EL tail, EL at the new clip's start, then BL continues.
    for f in [fr(1, 599 * s + s / 2), fr(1, 0), fr(0, 5 * s)] {
        sink.write(&f).unwrap();
    }
    assert_eq!(
        sink.timeline.offset_ns, seam,
        "the EL straggler must not open another epoch"
    );
    sink.finish().unwrap();
    let _ = std::fs::remove_dir_all(&dir);
}

// ── End-to-end sink ──────────────────────────────────────────────────────

#[test]
fn sink_keys_files_by_track_and_writes_all() {
    let dir = tempdir();
    let title = title_with(
        vec![video_stream(Codec::Mpeg2), audio_stream(Codec::Ac3, "eng")],
        vec![None, None],
    );
    let opts = DemuxOptions {
        base: "Test".to_string(),
        ..Default::default()
    };
    let mut sink = DemuxSink::create(&dir, &title, &opts).unwrap();

    // Video frame (track 0) and audio frame (track 1).
    sink.write(&PesFrame {
        discard_padding_ns: 0,
        coding: None,
        source: None,
        track: 0,
        pts: 0,
        keyframe: true,
        data: vec![0x00, 0x00, 0x01, 0xB3, 0xDE],
        duration_ns: None,
    })
    .unwrap();
    sink.write(&PesFrame {
        discard_padding_ns: 0,
        coding: None,
        source: None,
        track: 1,
        pts: 100_000_000, // audio 100ms late
        keyframe: true,
        data: vec![0x0B, 0x77, 0x01, 0x02],
        duration_ns: None,
    })
    .unwrap();
    sink.finish().unwrap();

    // Video file written verbatim (passthrough).
    let v = std::fs::read(dir.join("Test t00 MPEG2.m2v")).unwrap();
    assert_eq!(v, vec![0x00, 0x00, 0x01, 0xB3, 0xDE]);
    // Audio file renamed with the delay token (100ms → DELAY 100ms).
    let a = std::fs::read(dir.join("Test t01 eng AC3 DELAY 100ms.ac3")).unwrap();
    assert_eq!(a, vec![0x0B, 0x77, 0x01, 0x02]);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn sink_respects_track_selection() {
    let dir = tempdir();
    let title = title_with(
        vec![video_stream(Codec::Mpeg2), audio_stream(Codec::Ac3, "eng")],
        vec![None, None],
    );
    let opts = DemuxOptions {
        base: "Sel".to_string(),
        selection: Some(vec![0]), // video only
        ..Default::default()
    };
    let mut sink = DemuxSink::create(&dir, &title, &opts).unwrap();
    sink.write(&PesFrame {
        discard_padding_ns: 0,
        coding: None,
        source: None,
        track: 1,
        pts: 0,
        keyframe: true,
        data: vec![0xFF],
        duration_ns: None,
    })
    .unwrap(); // dropped — track 1 not selected
    sink.finish().unwrap();
    assert!(dir.join("Sel t00 MPEG2.m2v").exists());
    // No audio file created.
    let entries: Vec<_> = std::fs::read_dir(&dir)
        .unwrap()
        .filter_map(|e| e.ok())
        .filter(|e| e.path().extension().map(|x| x == "ac3").unwrap_or(false))
        .collect();
    assert!(entries.is_empty());
    let _ = std::fs::remove_dir_all(&dir);
}

// A demux export whose seam plan drops every frame must FAIL, not write empty track files
// and report success.
#[test]
fn a_demux_export_the_seam_plan_emptied_fails() {
    let dir = tempdir();
    let mut title = title_with(vec![video_stream(Codec::H264)], vec![None]);
    // Two clips (SeamPlan needs >= 2 with strictly increasing IN marks)
    // covering 100s..200s and 200s..300s in 45 kHz ticks.
    title.clips = vec![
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
    let mut sink = DemuxSink::create(&dir, &title, &DemuxOptions::default()).unwrap();

    // Frames far before the first IN mark: the plan places none of them.
    for (i, pts) in [0i64, 1_000_000_000].iter().enumerate() {
        let f = PesFrame {
            discard_padding_ns: 0,
            coding: None,
            source: None,
            track: 0,
            pts: *pts,
            keyframe: true,
            data: vec![0x00, 0x00, 0x00, 0x01, 0x09, 0x10, i as u8],
            duration_ns: None,
        };
        let _ = PesSink::write(&mut sink, &f);
    }

    let err = PesSink::finish(&mut sink).expect_err("an emptied export must fail");
    assert_eq!(
        crate::error::error_code(&err),
        Some(crate::error::E_SINK_WROTE_NOTHING),
        "a fully-dropped demux export must report SinkWroteNothing, not success"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// A demux export where the seam plan drops MORE frames than it persists must report
/// SeamPlanDroppedMost — even though at least one frame did persist (frames_mapped > 0).
/// The denominator counts persisted frames only, so a mostly-emptied export can no longer
/// slip past as success.
#[test]
fn a_demux_export_the_seam_plan_mostly_emptied_fails() {
    let dir = tempdir();
    let mut title = title_with(vec![video_stream(Codec::H264)], vec![None]);
    title.clips = vec![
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
    let mut sink = DemuxSink::create(&dir, &title, &DemuxOptions::default()).unwrap();

    // Two frames before the first IN mark (dropped) …
    for (i, pts) in [0i64, 1_000_000_000].iter().enumerate() {
        let f = PesFrame {
            discard_padding_ns: 0,
            coding: None,
            source: None,
            track: 0,
            pts: *pts,
            keyframe: true,
            data: vec![0x00, 0x00, 0x00, 0x01, 0x09, 0x10, i as u8],
            duration_ns: None,
        };
        let _ = PesSink::write(&mut sink, &f);
    }
    // … and one frame inside the first clip (150 s, in ns) that DOES persist,
    // so frames_mapped > 0 while seam_dropped (2) still exceeds it (1).
    let inside = PesFrame {
        discard_padding_ns: 0,
        coding: None,
        source: None,
        track: 0,
        pts: 150_000_000_000,
        keyframe: true,
        data: vec![0x00, 0x00, 0x00, 0x01, 0x09, 0x10, 0x42],
        duration_ns: None,
    };
    PesSink::write(&mut sink, &inside).unwrap();

    let err = PesSink::finish(&mut sink).expect_err("a mostly-emptied export must fail");
    assert_eq!(
        crate::error::error_code(&err),
        Some(crate::error::E_SEAM_PLAN_DROPPED_MOST),
        "more frames dropped than persisted must report SeamPlanDroppedMost"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// A FILTERED export (`audio://`) must NOT trip the drop gates on drops that belong to a
/// track it never persists. The video track is dropped hard at the clip join (2 frames, all
/// outside the marks), while the persisted audio track loses nothing. `dropped_total()`
/// would fold the video drops (2) into the numerator and, exceeding the persisted count
/// (1), wrongly report SeamPlanDroppedMost; `dropped_for(persisted_tracks)` sees 0 and
/// passes.
#[test]
fn a_filtered_export_ignores_drops_on_non_persisted_tracks() {
    let dir = tempdir();
    let mut title = title_with(
        vec![video_stream(Codec::H264), audio_stream(Codec::Ac3, "eng")],
        vec![None, None],
    );
    title.clips = vec![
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
    // `audio://`: only the audio track is persisted; video is filtered out.
    let opts = DemuxOptions {
        base: "Filt".to_string(),
        kind_filter: Some(TrackKind::Audio),
        export_chapters: false,
        ..Default::default()
    };
    let mut sink = DemuxSink::create(&dir, &title, &opts).unwrap();
    assert!(
        sink.tracks[0].is_none() && sink.tracks[1].is_some(),
        "audio:// must not persist the video track"
    );

    // Two VIDEO frames before the first IN mark: the plan drops both, but the
    // video track has no file — these drops are not this export's shortfall.
    for (i, pts) in [0i64, 1_000_000_000].iter().enumerate() {
        let f = PesFrame {
            discard_padding_ns: 0,
            coding: None,
            source: None,
            track: 0,
            pts: *pts,
            keyframe: true,
            data: vec![0x00, 0x00, 0x00, 0x01, 0x09, 0x10, i as u8],
            duration_ns: None,
        };
        let _ = PesSink::write(&mut sink, &f);
    }
    // One AUDIO frame inside the first clip (150 s): placed and persisted.
    PesSink::write(
        &mut sink,
        &PesFrame {
            discard_padding_ns: 0,
            coding: None,
            source: None,
            track: 1,
            pts: 150_000_000_000,
            keyframe: true,
            data: vec![0x0B, 0x77],
            duration_ns: None,
        },
    )
    .unwrap();

    // Gate must PASS: the only drops were on the filtered-out video track.
    PesSink::finish(&mut sink)
        .expect("a filtered export must not fail on drops it never persisted");
    // And the audio file was actually written with its payload.
    let wrote_audio = std::fs::read_dir(&dir)
        .unwrap()
        .filter_map(|e| e.ok())
        .any(|e| {
            e.path().extension().map(|x| x == "ac3").unwrap_or(false)
                && std::fs::metadata(e.path())
                    .map(|m| m.len() > 0)
                    .unwrap_or(false)
        });
    assert!(
        wrote_audio,
        "the persisted audio track must have received bytes"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

// `audio://` where every AUDIO frame falls outside the marks but video frames
// map: filtered video must not count as written, so the export fails loudly.
#[test]
fn a_filtered_export_whose_persisted_track_was_emptied_fails() {
    let dir = tempdir();
    let mut title = title_with(
        vec![video_stream(Codec::H264), audio_stream(Codec::Ac3, "eng")],
        vec![None, None],
    );
    title.clips = (0..2u32)
        .map(|i| crate::disc::Clip {
            marks_on_pes_clock: true,
            feed_span: None,
            clip_id: format!("0000{i}").into(),
            in_time: (100 + 100 * i) * 45_000,
            out_time: (200 + 100 * i) * 45_000,
            duration_secs: 100.0,
            source_packets: 0,
        })
        .collect();
    let opts = DemuxOptions {
        base: "Empty".to_string(),
        kind_filter: Some(TrackKind::Audio),
        export_chapters: false,
        ..Default::default()
    };
    let mut sink = DemuxSink::create(&dir, &title, &opts).unwrap();
    let frame = |track: usize, pts: i64| PesFrame {
        discard_padding_ns: 0,
        coding: None,
        source: None,
        track,
        pts,
        keyframe: true,
        data: vec![0x0B, 0x77],
        duration_ns: None,
    };
    for s in [150i64, 151, 152] {
        let _ = PesSink::write(&mut sink, &frame(0, s * 1_000_000_000));
    }
    for s in [0i64, 1] {
        let _ = PesSink::write(&mut sink, &frame(1, s * 1_000_000_000));
    }
    let err = PesSink::finish(&mut sink).expect_err("no audio was written");
    assert_eq!(
        crate::error::error_code(&err),
        Some(crate::error::E_SINK_WROTE_NOTHING)
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// Tiny unique temp dir helper (avoids a dev-dependency on `tempfile`).
fn tempdir() -> PathBuf {
    use std::sync::atomic::{AtomicU64, Ordering};
    static N: AtomicU64 = AtomicU64::new(0);
    let n = N.fetch_add(1, Ordering::Relaxed);
    let p = std::env::temp_dir().join(format!("fmkv_demux_test_{}_{}", std::process::id(), n));
    std::fs::create_dir_all(&p).unwrap();
    p
}

// `write_chapters` returning `Ok(())` without writing would report success
// with no chapter files. Both formats requested + checked with distinct
// names/timestamps, so a missing/wrong/empty writer output can't pass.
#[test]
fn finish_exports_both_chapter_formats_with_real_content() {
    let dir = tempdir();
    let mut title = title_with(vec![video_stream(Codec::Mpeg2)], vec![None]);
    title.chapters = vec![
        crate::disc::Chapter {
            time_secs: 0.0,
            name: "Opening".into(),
        },
        crate::disc::Chapter {
            time_secs: 62.5,
            name: "Second".into(),
        },
    ];
    let opts = DemuxOptions {
        base: "ChapTitle".into(),
        export_chapters: true,
        chapters_fmt: ChaptersFmt::Both,
        ..Default::default()
    };
    let mut sink = DemuxSink::create(&dir, &title, &opts).unwrap();
    sink.finish().unwrap();

    let xml = std::fs::read_to_string(dir.join("ChapTitle chapters.xml"))
        .expect("chapters.xml must exist after finish");
    let ogm = std::fs::read_to_string(dir.join("ChapTitle chapters.txt"))
        .expect("chapters.txt must exist after finish");

    // Content, not merely existence: both chapters, both names, and the
    // 62.5 s timestamp formatted per its format.
    assert!(
        xml.contains("Opening") && xml.contains("Second"),
        "xml: {xml}"
    );
    assert!(
        xml.contains("00:01:02.500"),
        "xml must carry the real chapter time: {xml}"
    );
    assert!(
        ogm.contains("CHAPTER01=") && ogm.contains("CHAPTER02="),
        "ogm: {ogm}"
    );
    assert!(
        ogm.contains("Opening") && ogm.contains("Second"),
        "ogm names: {ogm}"
    );
    assert!(
        ogm.contains("00:01:02.500"),
        "ogm must carry the real chapter time: {ogm}"
    );

    let _ = std::fs::remove_dir_all(&dir);
}

/// The other side of the gate: with the export switched off, no chapter
/// file is written at all. Without this the test above would also pass for
/// a `write_chapters` that ignored `opts.export_chapters`.
#[test]
fn chapters_are_not_exported_when_the_option_is_off() {
    let dir = tempdir();
    let mut title = title_with(vec![video_stream(Codec::Mpeg2)], vec![None]);
    title.chapters = vec![crate::disc::Chapter {
        time_secs: 0.0,
        name: "Opening".into(),
    }];
    let opts = DemuxOptions {
        base: "ChapTitle".into(),
        export_chapters: false,
        chapters_fmt: ChaptersFmt::Both,
        ..Default::default()
    };
    let mut sink = DemuxSink::create(&dir, &title, &opts).unwrap();
    sink.finish().unwrap();
    assert!(!dir.join("ChapTitle chapters.xml").exists());
    assert!(!dir.join("ChapTitle chapters.txt").exists());
    let _ = std::fs::remove_dir_all(&dir);
}

// Filenames are built from disc-controlled text (volume/track labels);
// `sanitize` is all that stands between that text and the filesystem — a
// surviving `/` escapes the output dir, other chars break Windows/SMB.
#[test]
fn sanitize_neutralises_every_path_hostile_character() {
    for c in ['/', '\\', ':', '*', '?', '"', '<', '>', '|'] {
        let got = sanitize(&format!("a{c}b"));
        assert_eq!(got, "a_b", "{c:?} must be replaced, got {got:?}");
    }
    // A traversal attempt in a disc label cannot escape the output directory:
    // no separator survives, so the whole thing stays ONE component.
    let escaped = sanitize("../../etc/passwd");
    assert_eq!(escaped, ".._.._etc_passwd");
    assert!(
        !std::path::Path::new(&escaped)
            .components()
            .any(|c| matches!(c, std::path::Component::ParentDir)),
        "the sanitized name must not decompose into a parent-directory hop"
    );
    // Ordinary characters — including spaces, dots, unicode and other
    // punctuation — are preserved, so the replacement is targeted, not a
    // blanket scrub that would mangle real titles.
    assert_eq!(
        sanitize("Amélie (2001) - Chapter 1.5 [Director's Cut]"),
        "Amélie (2001) - Chapter 1.5 [Director's Cut]"
    );
}

/// End-to-end witness that `sanitize` is actually applied on the write path:
/// a disc label containing a separator must produce ONE file inside the
/// chosen directory, never a write into a sibling/parent path.
#[test]
fn a_disc_label_with_a_separator_cannot_write_outside_the_output_directory() {
    let dir = tempdir();
    let title = title_with(vec![video_stream(Codec::Mpeg2)], vec![None]);
    let opts = DemuxOptions {
        base: "../evil/Title".into(),
        export_chapters: false,
        ..Default::default()
    };
    let mut sink = DemuxSink::create(&dir, &title, &opts).unwrap();
    sink.write(&PesFrame {
        discard_padding_ns: 0,
        coding: None,
        source: None,
        track: 0,
        pts: 0,
        keyframe: true,
        data: vec![0x00, 0x00, 0x01, 0xB3, 0xAA],
        duration_ns: None,
    })
    .unwrap();
    sink.finish().unwrap();

    let names: Vec<String> = std::fs::read_dir(&dir)
        .unwrap()
        .filter_map(|e| e.ok())
        .map(|e| e.file_name().to_string_lossy().into_owned())
        .collect();
    assert_eq!(names.len(), 1, "exactly one output file; got {names:?}");
    assert!(
        names[0].starts_with(".._evil_Title"),
        "the separators must be neutralised in the real filename; got {names:?}"
    );
    assert!(
        !dir.parent().unwrap().join("evil").exists(),
        "nothing may be created outside the output directory"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

fn plain_frame(data: Vec<u8>) -> PesFrame {
    PesFrame {
        discard_padding_ns: 0,
        coding: None,
        source: None,
        track: 0,
        pts: 0,
        keyframe: true,
        data,
        duration_ns: None,
    }
}

#[test]
fn es_writer_for_picks_a_reframing_writer_per_codec() {
    let nal = vec![0, 0, 0, 2, 0xAA, 0xBB];
    for codec in [Codec::H264, Codec::Hevc] {
        let mut w = es_writer_for(codec, None, None, "eng");
        let mut out = Vec::new();
        w.write_frame(&mut out, &plain_frame(nal.clone()), 0)
            .unwrap();
        assert_eq!(out, vec![0, 0, 0, 1, 0xAA, 0xBB], "{codec:?} is Annex B");
    }
    // Everything else passes through byte for byte.
    let mut w = es_writer_for(Codec::Ac3, None, None, "eng");
    let mut out = Vec::new();
    w.write_frame(&mut out, &plain_frame(nal.clone()), 0)
        .unwrap();
    assert_eq!(out, nal);
    // PGS frames get a `PG` header.
    let mut w = es_writer_for(Codec::Pgs, None, None, "eng");
    let mut out = Vec::new();
    w.write_frame(&mut out, &plain_frame(vec![0x16, 0, 0]), 0)
        .unwrap();
    assert_eq!(&out[..2], b"PG");
}

#[test]
fn annexb_param_sets_come_from_the_codecs_own_record() {
    let avcc = [
        1, 0x42, 0x00, 0x1F, 0xFF, 0xE1, 0, 2, 0x67, 0x42, 1, 0, 1, 0x68,
    ];
    assert_eq!(
        annexb_param_sets(Codec::H264, &avcc),
        vec![0, 0, 0, 1, 0x67, 0x42, 0, 0, 0, 1, 0x68]
    );
    assert!(annexb_param_sets(Codec::Ac3, &avcc).is_empty());
    // An hvcC is not an avcC: the HEVC path does not read the H.264 record.
    assert!(annexb_param_sets(Codec::Hevc, &avcc).is_empty());
}

#[test]
fn pgs_pcs_dimensions_are_read_only_from_a_whole_pcs() {
    let mut pcs = vec![0u8; PCS_WIDTH_OFFSET + 4];
    pcs[0] = SEG_PCS;
    pcs[PCS_WIDTH_OFFSET..PCS_WIDTH_OFFSET + 4].copy_from_slice(&[0x07, 0x80, 0x04, 0x38]);
    assert_eq!(PgsSupWriter::pcs_dimensions(&pcs), (1920, 1080));
    assert_eq!(
        PgsSupWriter::pcs_dimensions(&pcs[..pcs.len() - 1]),
        (0, 0),
        "height cut short"
    );
    let mut other = pcs.clone();
    other[0] = 0x17;
    assert_eq!(PgsSupWriter::pcs_dimensions(&other), (0, 0), "not a PCS");
}

#[test]
fn idx_timestamps_split_into_hours_minutes_seconds_and_millis() {
    let ms = ((2 * 3600 + 5 * 60 + 7) * 1000 + 9) as i64;
    assert_eq!(fmt_idx_timestamp(ms * 1_000_000), "02:05:07:009");
    assert_eq!(fmt_idx_timestamp(59_999 * 1_000_000), "00:00:59:999");
    assert_eq!(fmt_idx_timestamp(3_600_000 * 1_000_000), "01:00:00:000");
    assert_eq!(fmt_idx_timestamp(-5), "00:00:00:000");
}

// Create a one-audio-track demux with no delay tag, run `feed`, finish, and return the
// track file's bytes and the sink's undelivered list.
fn demux_one_audio(
    codec: Codec,
    codec_private: Option<Vec<u8>>,
    feed: impl FnOnce(&mut DemuxSink),
) -> (Vec<u8>, Vec<usize>) {
    let dir = tempdir();
    let title = title_with(vec![audio_stream(codec, "eng")], vec![codec_private]);
    let opts = DemuxOptions {
        delay_mode: DelayMode::None,
        ..Default::default()
    };
    let mut sink = DemuxSink::create(&dir, &title, &opts).unwrap();
    feed(&mut sink);
    sink.finish().unwrap();
    let path = std::fs::read_dir(&dir)
        .unwrap()
        .next()
        .expect("one track file")
        .unwrap()
        .path();
    let bytes = std::fs::read(path).unwrap();
    let undelivered = sink.undelivered_streams();
    let _ = std::fs::remove_dir_all(&dir);
    (bytes, undelivered)
}

const ADTS_123: [u8; 10] = [0xFF, 0xF1, 0x4C, 0x80, 0x01, 0x5F, 0xFC, 0x01, 0x02, 0x03];

#[test]
fn aac_is_written_as_adts() {
    let (bytes, _) = demux_one_audio(Codec::Aac, Some(vec![0x11, 0x90]), |s| {
        s.write(&plain_frame(vec![1, 2, 3])).unwrap();
    });
    assert_eq!(bytes, ADTS_123);
}

#[test]
fn aac_config_that_arrives_late_frames_the_track() {
    let (bytes, _) = demux_one_audio(Codec::Aac, None, |s| {
        assert!(PesSink::set_codec_private(s, 0, &[0x11, 0x90]).unwrap());
        s.write(&plain_frame(vec![1, 2, 3])).unwrap();
    });
    assert_eq!(bytes, ADTS_123);
}

#[test]
fn aac_or_opus_without_a_container_is_reported() {
    for codec in [Codec::Aac, Codec::Opus] {
        let (bytes, undelivered) = demux_one_audio(codec, None, |s| {
            s.write(&plain_frame(vec![1, 2, 3])).unwrap();
        });
        assert_eq!(bytes, vec![1, 2, 3], "{codec:?}");
        assert_eq!(undelivered, vec![0], "{codec:?}");
    }
}

#[test]
fn flac_header_is_written_once() {
    let header = b"fLaC\x80\0\0\0".to_vec();
    let (bytes, _) = demux_one_audio(Codec::Flac, Some(header.clone()), |s| {
        s.write(&plain_frame(vec![1, 2])).unwrap();
        s.write(&plain_frame(vec![3, 4])).unwrap();
    });
    assert_eq!(bytes, [header, vec![1, 2, 3, 4]].concat());
}

#[test]
fn delay_reference_is_the_earliest_presented_picture() {
    let dir = tempdir();
    let title = title_with(
        vec![video_stream(Codec::Mpeg2), audio_stream(Codec::Ac3, "eng")],
        vec![None, None],
    );
    let mut sink = DemuxSink::create(&dir, &title, &DemuxOptions::default()).unwrap();
    for (track, pts) in [(0, 66_666_667), (0, 0), (0, 33_333_333), (1, 0)] {
        let mut f = plain_frame(vec![0, 0, 1, 0xB3]);
        f.track = track;
        f.pts = pts;
        sink.write(&f).unwrap();
    }
    sink.finish().unwrap();
    let names: Vec<String> = std::fs::read_dir(&dir)
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    assert!(
        names.iter().any(|n| n.contains("DELAY 0ms")),
        "got {names:?}"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn a_failed_finish_is_not_ok_on_retry() {
    let dir = tempdir();
    let mut title = title_with(vec![], vec![]);
    title.chapters = vec![crate::disc::Chapter {
        time_secs: 0.0,
        name: "1".into(),
    }];
    let mut sink = DemuxSink::create(&dir, &title, &DemuxOptions::default()).unwrap();
    std::fs::remove_dir_all(&dir).unwrap();
    assert!(sink.finish().is_err());
    assert!(sink.finish().is_err(), "a retry must not report success");
}

#[test]
fn delay_of_extreme_timestamps() {
    assert_eq!(delay_ms(i64::MAX, -1), 9_223_372_036_855);
}

#[test]
fn idx_language_is_the_iso_639_1_code() {
    let dir = tempdir();
    for (lang, want) in [
        ("eng", "en"),
        ("spa", "es"),
        ("swe", "sv"),
        ("jpn", "ja"),
        ("ger", "de"),
        ("deu", "de"),
        ("est", "et"),
        ("und", ""),
        ("", ""),
    ] {
        let idx = dir.join(format!("{lang}.idx"));
        let mut w = VobSubWriter::new(idx.clone(), None, lang);
        w.finish(&mut Vec::new()).unwrap();
        let text = std::fs::read_to_string(&idx).unwrap();
        assert!(
            text.contains(&format!("id: {want}, index: 0\n")),
            "{lang:?}: {text}"
        );
    }
    let _ = std::fs::remove_dir_all(&dir);
}

// The private_stream_1 payloads of one 2048-byte pack, without the substream id byte.
fn pack_payload(pack: &[u8]) -> Vec<u8> {
    assert_eq!(&pack[..4], &[0, 0, 1, 0xBA]);
    let mut out = Vec::new();
    let mut pos = 14 + usize::from(pack[13] & 7);
    while pos < pack.len() {
        assert_eq!(&pack[pos..pos + 3], &[0, 0, 1]);
        let end = pos + 6 + usize::from(u16::from_be_bytes([pack[pos + 4], pack[pos + 5]]));
        if pack[pos + 3] == 0xBD {
            let payload = pos + 9 + usize::from(pack[pos + 8]);
            assert_eq!(pack[payload], 0x20, "substream id");
            out.extend_from_slice(&pack[payload + 1..end]);
        } else {
            assert_eq!(pack[pos + 3], 0xBE, "only padding besides the subtitle");
            assert!(end > pos + 6, "an empty padding packet");
        }
        pos = end;
    }
    out
}

#[test]
fn vobsub_sub_is_a_program_stream() {
    let dir = tempdir();
    let idx = dir.join("s.idx");
    let mut w = VobSubWriter::new(idx.clone(), None, "eng");
    // 3000 bytes need two packs; 2017 leaves a gap too small for a padding packet.
    let spus: Vec<Vec<u8>> = [3000usize, 100, 2017]
        .iter()
        .map(|&n| (0..n).map(|i| (i % 251) as u8).collect())
        .collect();
    let mut sub = Vec::new();
    for spu in &spus {
        w.write_frame(&mut sub, &plain_frame(spu.clone()), 0)
            .unwrap();
    }
    w.finish(&mut sub).unwrap();
    assert_eq!(sub.len(), 4 * 2048);
    let packs: Vec<Vec<u8>> = sub.chunks(2048).map(pack_payload).collect();
    assert_eq!([&packs[0][..], &packs[1][..]].concat(), spus[0]);
    assert_eq!(packs[2], spus[1]);
    assert_eq!(packs[3], spus[2]);
    let text = std::fs::read_to_string(&idx).unwrap();
    for filepos in ["000000000", "000001000", "000001800"] {
        assert!(text.contains(&format!("filepos: {filepos}")), "{text}");
    }
    let _ = std::fs::remove_dir_all(&dir);
}

// Demux `frames` into a fresh directory, no chapters, and return the directory.
fn demux_dir(streams: Vec<DiscStream>, kind: Option<TrackKind>, frames: &[PesFrame]) -> PathBuf {
    let dir = tempdir();
    let privates = vec![None; streams.len()];
    let title = title_with(streams, privates);
    let opts = DemuxOptions {
        kind_filter: kind,
        export_chapters: false,
        ..Default::default()
    };
    let mut sink = DemuxSink::create(&dir, &title, &opts).unwrap();
    for f in frames {
        sink.write(f).unwrap();
    }
    sink.finish().unwrap();
    dir
}

// The bytes of the one file in `dir` with extension `ext`.
fn bytes_of(dir: &Path, ext: &str) -> Vec<u8> {
    let path = std::fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().path())
        .find(|p| p.extension().is_some_and(|e| e == ext))
        .expect("a file with the extension");
    std::fs::read(path).unwrap()
}

// A subtitle set on track 1, then the reference video's two pictures at 600 s (the later
// one first, as a leading picture decodes after it), then a second set.
fn subtitles_around_video(set: impl Fn(i64) -> PesFrame) -> Vec<PesFrame> {
    let s = 1_000_000_000;
    let video = |pts| PesFrame {
        pts,
        ..plain_frame(vec![0, 0, 1, 0xB3])
    };
    let sub = |pts| PesFrame {
        track: 1,
        ..set(pts)
    };
    vec![
        sub(599 * s),
        video(600 * s + 66_666_667),
        video(600 * s),
        sub(610 * s),
    ]
}

#[test]
fn subtitle_times_count_from_the_first_picture() {
    for kind in [None, Some(TrackKind::Subtitle)] {
        let streams = vec![
            video_stream(Codec::Mpeg2),
            subtitle_stream(Codec::Pgs, "eng"),
        ];
        let frames = subtitles_around_video(|pts| sup_frame(pts, None, true));
        let dir = demux_dir(streams, kind, &frames);
        let bytes = bytes_of(&dir, "sup");
        assert_eq!(
            sup_compositions(&bytes),
            [(0, 1), (900_000, 1), (1_350_000, 0)],
            "{kind:?}"
        );
        assert_eq!(bytes[2..6], bytes[6..10], "PTS and DTS agree");
        let _ = std::fs::remove_dir_all(&dir);
    }
}

#[test]
fn idx_times_count_from_the_first_picture() {
    let streams = vec![
        video_stream(Codec::Mpeg2),
        subtitle_stream(Codec::DvdSub, "eng"),
    ];
    let frames = subtitles_around_video(|pts| PesFrame {
        pts,
        ..plain_frame(vec![0x11; 10])
    });
    let dir = demux_dir(streams, None, &frames);
    let idx = String::from_utf8(bytes_of(&dir, "idx")).unwrap();
    for line in [
        "timestamp: 00:00:00:000, filepos: 000000000",
        "timestamp: 00:00:10:000, filepos: 000000800",
    ] {
        assert!(idx.contains(line), "{idx}");
    }
    let _ = std::fs::remove_dir_all(&dir);
}

// A raw decoder needs the access unit delimiter first, before the in-band parameter sets.
#[test]
fn parameter_sets_follow_a_leading_access_unit_delimiter() {
    let write = |codec, record: &[u8], data: Vec<u8>| {
        let mut w = AnnexBWriter::new(codec, Some(record));
        let mut out = Vec::new();
        w.write_frame(&mut out, &plain_frame(data), 0).unwrap();
        out
    };
    let avcc = [
        1, 0x42, 0x00, 0x1F, 0xFF, 0xE1, 0, 2, 0x67, 0x42, 1, 0, 1, 0x68,
    ];
    let out = write(
        Codec::H264,
        &avcc,
        vec![0, 0, 0, 2, 0x09, 0xF0, 0, 0, 0, 2, 0x65, 0x88],
    );
    assert_eq!(
        out,
        [
            0, 0, 0, 1, 0x09, 0xF0, 0, 0, 0, 1, 0x67, 0x42, 0, 0, 0, 1, 0x68, 0, 0, 0, 1, 0x65,
            0x88
        ]
    );
    let mut hvcc = vec![0u8; 23];
    hvcc[21] = 3;
    hvcc[22] = 1;
    hvcc.extend_from_slice(&[0xA0, 0, 1, 0, 2, 0x40, 0x01]);
    let out = write(
        Codec::Hevc,
        &hvcc,
        vec![0, 0, 0, 3, 0x46, 0x01, 0x50, 0, 0, 0, 2, 0x26, 0x01],
    );
    assert_eq!(
        out,
        [
            0, 0, 0, 1, 0x46, 0x01, 0x50, 0, 0, 0, 1, 0x40, 0x01, 0, 0, 0, 1, 0x26, 0x01
        ]
    );
}

#[test]
fn av1_without_temporal_delimiters_is_reported() {
    let dir = tempdir();
    let title = title_with(vec![video_stream(Codec::Av1)], vec![None]);
    let opts = DemuxOptions {
        export_chapters: false,
        ..Default::default()
    };
    let mut sink = DemuxSink::create(&dir, &title, &opts).unwrap();
    sink.write(&plain_frame(vec![1, 2, 3])).unwrap();
    sink.finish().unwrap();
    assert_eq!(bytes_of(&dir, "obu"), [1, 2, 3]);
    assert_eq!(sink.undelivered_streams(), [0]);
    let _ = std::fs::remove_dir_all(&dir);
}

// With no video track there is no zero to count from: the source's own times stay.
#[test]
fn subtitle_times_without_a_video_track_are_kept() {
    let streams = vec![subtitle_stream(Codec::Pgs, "eng")];
    let frames = [sup_frame(610_000_000_000, None, true)];
    let dir = demux_dir(streams, None, &frames);
    assert_eq!(
        sup_compositions(&bytes_of(&dir, "sup")),
        [(54_900_000, 1), (55_350_000, 0)]
    );
    let _ = std::fs::remove_dir_all(&dir);
}

// The `.sup` clock value of a timeline time.
fn ns_to_90k(ns: i64) -> u32 {
    sup_clock(crate::mux::codec::ns_to_ticks(ns))
}

// Storage whose chunk flush takes this long.
struct SlowChunkOps(std::time::Duration);

impl crate::io::FlushOps for SlowChunkOps {
    fn chunk(&self, _: &File) -> io::Result<()> {
        std::thread::sleep(self.0);
        Ok(())
    }
    fn range(&self, _: &File, _: u64, _: u64) -> Option<io::Result<()>> {
        None
    }
    fn finish(&self, _: &File) -> io::Result<()> {
        Ok(())
    }
    fn sample(&self) -> Option<u64> {
        None
    }
}

fn default_stall() -> std::time::Duration {
    crate::io::FlushTiming::default().stall
}

// The file of `track` again, on slow storage flushing `chunk` bytes at a time, with the counters
// `open` gave it. Returns its path.
fn put_on_slow_storage(
    sink: &mut DemuxSink,
    halt: &crate::halt::Halt,
    track: usize,
    chunk: u64,
    flush_secs: u64,
    stall: std::time::Duration,
) -> PathBuf {
    let t = sink.tracks[track].as_mut().unwrap();
    let path = t.path.clone();
    let progress = t.w.get_ref().flush_progress().clone();
    let file = std::fs::OpenOptions::new().write(true).open(&path).unwrap();
    let timing = crate::io::FlushTiming {
        stall,
        chunk_min: chunk,
        chunk_max: chunk,
        ..Default::default()
    };
    let ops = std::sync::Arc::new(SlowChunkOps(std::time::Duration::from_secs(flush_secs)));
    let mut w = WritebackFile::with_flush_ops(file, ops, timing).unwrap();
    w.set_flush_progress(progress);
    w.set_halt(halt.clone());
    t.w = BufWriter::with_capacity(4096, w);
    path
}

// A track file is part of the committed close: a Stop during it keeps the tail.
#[test]
fn a_committed_demux_close_writes_the_tails_after_a_stop() {
    let title = title_with(vec![video_stream(Codec::Mpeg2)], vec![None]);
    let flush = crate::io::FlushProgress::new(crate::halt::Liveness::new());
    let halt = crate::halt::Halt::new();
    let shared = crate::mux::resolve::OutputFlush {
        progress: &flush,
        halt: &halt,
    };
    let dir = tempfile::tempdir().unwrap();
    let opts = DemuxOptions::default();
    let mut sink = DemuxSink::open(dir.path(), &title, &opts, Some(&shared)).unwrap();

    let path = put_on_slow_storage(&mut sink, &halt, 0, 1024, 2, default_stall());
    let t = sink.tracks[0].as_mut().unwrap();
    // Leaves the flusher behind, so the buffered tail has to wait for room.
    t.w.write_all(&[7; 4096]).unwrap();
    sink.write(&PesFrame {
        discard_padding_ns: 0,
        track: 0,
        pts: 0,
        keyframe: true,
        data: vec![7; 100],
        duration_ns: None,
        source: None,
        coding: None,
    })
    .unwrap();

    halt.cancel();
    flush.begin_close();
    sink.finish().expect("a committed close completes");
    assert!(std::fs::metadata(&path).unwrap().len() >= 4196);
}

#[test]
fn a_stop_on_one_slow_track_still_settles_the_others() {
    let mut title = title_with(
        vec![
            video_stream(Codec::Mpeg2),
            subtitle_stream(Codec::Pgs, "eng"),
        ],
        vec![None, None],
    );
    title.chapters = vec![crate::disc::Chapter {
        time_secs: 0.0,
        name: "Opening".into(),
    }];
    let flush = crate::io::FlushProgress::new(crate::halt::Liveness::new());
    let halt = crate::halt::Halt::new();
    let shared = crate::mux::resolve::OutputFlush {
        progress: &flush,
        halt: &halt,
    };
    let dir = tempfile::tempdir().unwrap();
    let opts = DemuxOptions::default();
    let mut sink = DemuxSink::open(dir.path(), &title, &opts, Some(&shared)).unwrap();

    put_on_slow_storage(&mut sink, &halt, 0, 1024, 30, default_stall());
    // Leaves the flusher behind, so the buffered tail has to wait for room.
    let t = sink.tracks[0].as_mut().unwrap();
    t.w.write_all(&[7; 4096]).unwrap();
    // Room to spare, but draining it takes the slow drive's 30 seconds.
    put_on_slow_storage(&mut sink, &halt, 1, 1 << 20, 30, default_stall());
    sink.write(&PesFrame {
        pts: 600_000_000_000,
        ..plain_frame(vec![7; 100])
    })
    .unwrap();
    sink.write(&PesFrame {
        track: 1,
        ..sup_frame(610_000_000_000, None, true)
    })
    .unwrap();

    halt.cancel();
    let started = std::time::Instant::now();
    let e = sink.finish().expect_err("stopped");
    let took = started.elapsed();
    assert_eq!(
        crate::error::error_code(&e),
        Some(crate::error::E_HALTED),
        "{e}"
    );
    assert_eq!(
        sup_compositions(&bytes_of(dir.path(), "sup")),
        [(900_000, 1), (1_350_000, 0)]
    );
    assert!(!bytes_of(dir.path(), "xml").is_empty(), "chapters");
    assert!(took < std::time::Duration::from_secs(15), "{took:?}");
}

#[test]
fn every_small_gap_at_the_end_of_a_vobsub_pack_is_filled() {
    let dir = tempdir();
    // Gaps 8..=0, in the first pack and in the second.
    for n in (2011usize..=2019).chain(4035..=4043) {
        let mut w = VobSubWriter::new(dir.join("g.idx"), None, "eng");
        let spu: Vec<u8> = (0..n).map(|i| (i % 251) as u8).collect();
        let mut sub = Vec::new();
        w.write_frame(&mut sub, &plain_frame(spu.clone()), 0)
            .unwrap();
        assert_eq!(sub.len() % 2048, 0, "{n}");
        let got: Vec<u8> = sub.chunks(2048).flat_map(pack_payload).collect();
        assert_eq!(got, spu, "{n}");
    }
    let _ = std::fs::remove_dir_all(&dir);
}

// The times inside the `.sub` count from the same zero as the `.idx`.
#[test]
fn sub_pack_times_count_from_the_first_picture() {
    let streams = vec![
        video_stream(Codec::Mpeg2),
        subtitle_stream(Codec::DvdSub, "eng"),
    ];
    let frames = subtitles_around_video(|pts| PesFrame {
        pts,
        ..plain_frame(vec![0x11; 3000])
    });
    let dir = demux_dir(streams, None, &frames);
    let sub = bytes_of(&dir, "sub");
    assert_eq!(sub.len(), 4 * 2048);
    let packs: Vec<&[u8]> = sub.chunks(2048).collect();
    for (i, ticks) in [(0, 0u64), (1, 0), (2, 900_000), (3, 900_000)] {
        assert_eq!(
            packs[i][..14],
            pack_header(ticks * 300, DVD_MUX_RATE, 0)[..],
            "SCR of pack {i}"
        );
        if i % 2 == 0 {
            let fields = PesFields {
                pts: Some(ticks),
                ..Default::default()
            };
            assert_eq!(
                packs[i][23..28],
                pes_header(PRIVATE_STREAM_1, &fields, 0)[9..14],
                "PTS of pack {i}"
            );
        } else {
            assert_eq!(packs[i][21] & 0x80, 0, "no PTS in pack {i}");
        }
    }
    let spu = [pack_payload(packs[2]), pack_payload(packs[3])].concat();
    assert_eq!(spu, vec![0x11; 3000]);
    let _ = std::fs::remove_dir_all(&dir);
}

fn one_chapter() -> Vec<crate::disc::Chapter> {
    vec![crate::disc::Chapter {
        time_secs: 0.0,
        name: "Opening".into(),
    }]
}

// The chapters file and the `.idx` are flushed to storage like the track files.
#[test]
fn sidecars_report_their_flush() {
    let mut chapters_only = title_with(Vec::new(), Vec::new());
    chapters_only.chapters = one_chapter();
    let idx_only = title_with(vec![subtitle_stream(Codec::DvdSub, "eng")], vec![None]);
    for (title, ext) in [(chapters_only, "xml"), (idx_only, "idx")] {
        let flush = crate::io::FlushProgress::new(crate::halt::Liveness::new());
        let halt = crate::halt::Halt::new();
        let shared = crate::mux::resolve::OutputFlush {
            progress: &flush,
            halt: &halt,
        };
        let dir = tempfile::tempdir().unwrap();
        let opts = DemuxOptions::default();
        let mut sink = DemuxSink::open(dir.path(), &title, &opts, Some(&shared)).unwrap();
        sink.finish().unwrap();
        assert!(!bytes_of(dir.path(), ext).is_empty(), "{ext}");
        assert!(flush.progress().get() > 0, "{ext}");
    }
}

// One file that cannot be finished costs neither the other tracks nor the chapters.
#[test]
fn a_failed_track_still_settles_the_others() {
    let mut title = title_with(
        vec![
            video_stream(Codec::Mpeg2),
            subtitle_stream(Codec::DvdSub, "eng"),
            subtitle_stream(Codec::Pgs, "eng"),
        ],
        vec![None, None, None],
    );
    title.chapters = one_chapter();
    let dir = tempfile::tempdir().unwrap();
    let opts = DemuxOptions::default();
    let mut sink = DemuxSink::create(dir.path(), &title, &opts).unwrap();
    // A folder where the DvdSub `.idx` goes: that write fails.
    let stem = DemuxSink::stem_for(&opts, 1, 0x1200, "eng", codec_names(Codec::DvdSub).1);
    std::fs::create_dir(dir.path().join(format!("{stem}.idx"))).unwrap();

    sink.write(&PesFrame {
        pts: 600_000_000_000,
        ..plain_frame(vec![7; 100])
    })
    .unwrap();
    sink.write(&PesFrame {
        track: 1,
        pts: 605_000_000_000,
        ..plain_frame(vec![7; 100])
    })
    .unwrap();
    sink.write(&PesFrame {
        track: 2,
        ..sup_frame(610_000_000_000, None, true)
    })
    .unwrap();

    assert!(sink.finish().is_err());
    assert_eq!(
        sup_compositions(&bytes_of(dir.path(), "sup")),
        [(900_000, 1), (1_350_000, 0)]
    );
    assert!(!bytes_of(dir.path(), "xml").is_empty(), "chapters");
}

// An export that cannot start leaves none of the files it had just made.
#[test]
fn a_failed_open_leaves_no_new_track_file() {
    let title = title_with(
        vec![
            video_stream(Codec::Mpeg2),
            subtitle_stream(Codec::Pgs, "eng"),
        ],
        vec![None, None],
    );
    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir(dir.path().join("track01.sup")).unwrap();
    let opts = DemuxOptions {
        naming: Naming::Track,
        ..Default::default()
    };
    assert!(DemuxSink::create(dir.path(), &title, &opts).is_err());
    assert!(!dir.path().join("track00.m2v").exists());
}

// The disc's `.idx` header text adds settings, never entries or control characters.
#[test]
fn a_codec_private_cannot_add_idx_entries() {
    let dir = tempdir();
    let idx = dir.join("s.idx");
    let private = b"size: 720x576\npalette: 000000, ffffff\nid: en, index: 0\ntimestamp: 00:00:01:000, filepos: 000000000\n\x1b]0;x\x07\n\0";
    let mut w = VobSubWriter::new(idx.clone(), Some(private), "eng");
    w.finish(&mut Vec::new()).unwrap();
    let text = std::fs::read_to_string(&idx).unwrap();
    let starting = |p: &str| text.lines().filter(|l| l.starts_with(p)).count();
    assert_eq!(starting("id:"), 1, "{text:?}");
    assert_eq!(starting("timestamp:"), 0, "{text:?}");
    assert_eq!(starting("size: 720x576"), 1, "{text:?}");
    assert_eq!(starting("palette: 000000, ffffff"), 1, "{text:?}");
    assert!(
        text.chars().all(|c| c == '\n' || !c.is_control()),
        "{text:?}"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

// A storage that stopped answering is not touched again: a create or a rename can hang there.
#[test]
fn a_storage_given_up_on_is_left_alone() {
    let mut title = title_with(vec![video_stream(Codec::Mpeg2)], vec![None]);
    title.chapters = one_chapter();
    let flush = crate::io::FlushProgress::new(crate::halt::Liveness::new());
    let halt = crate::halt::Halt::new();
    let shared = crate::mux::resolve::OutputFlush {
        progress: &flush,
        halt: &halt,
    };
    let dir = tempfile::tempdir().unwrap();
    let opts = DemuxOptions::default();
    let mut sink = DemuxSink::open(dir.path(), &title, &opts, Some(&shared)).unwrap();
    let t = sink.tracks[0].as_mut().unwrap();
    let progress = t.w.get_ref().flush_progress().clone();
    let file = std::fs::OpenOptions::new()
        .write(true)
        .open(&t.path)
        .unwrap();
    let timing = crate::io::FlushTiming {
        stall: std::time::Duration::from_millis(200),
        chunk_min: 1024,
        chunk_max: 1024,
        ..Default::default()
    };
    let ops = std::sync::Arc::new(SlowChunkOps(std::time::Duration::from_secs(30)));
    let mut w = WritebackFile::with_flush_ops(file, ops, timing).unwrap();
    w.set_flush_progress(progress);
    t.w = BufWriter::with_capacity(4096, w);
    sink.write(&plain_frame(vec![7; 100])).unwrap();
    let e = sink.finish().expect_err("stalled");
    assert_eq!(
        crate::error::error_code(&e),
        Some(crate::error::E_SYNC_TIMEOUT),
        "{e}"
    );
    let xml = |p: PathBuf| p.extension().is_some_and(|x| x == "xml");
    let mut files = std::fs::read_dir(dir.path()).unwrap();
    assert!(!files.any(|f| xml(f.unwrap().path())));
}

// A sink of `streams` on an output that shares `flush` and `halt` with a mux.
fn shared_sink(
    dir: &Path,
    title: &DiscTitle,
    flush: &crate::io::FlushProgress,
    halt: &crate::halt::Halt,
) -> DemuxSink {
    let shared = crate::mux::resolve::OutputFlush {
        progress: flush,
        halt,
    };
    DemuxSink::open(dir, title, &DemuxOptions::default(), Some(&shared)).unwrap()
}

// A drive that stopped answering is not written to by the sink's drop either.
#[test]
fn a_given_up_storage_gets_nothing_from_the_drop() {
    let title = title_with(
        vec![
            video_stream(Codec::Mpeg2),
            subtitle_stream(Codec::Pgs, "eng"),
        ],
        vec![None, None],
    );
    let flush = crate::io::FlushProgress::new(crate::halt::Liveness::new());
    let halt = crate::halt::Halt::new();
    let dir = tempfile::tempdir().unwrap();
    let mut sink = shared_sink(dir.path(), &title, &flush, &halt);
    let stall = std::time::Duration::from_millis(200);
    put_on_slow_storage(&mut sink, &halt, 0, 1024, 30, stall);
    sink.write(&plain_frame(vec![7; 100])).unwrap();
    sink.write(&PesFrame {
        track: 1,
        ..sup_frame(1_000_000_000, None, true)
    })
    .unwrap();

    let e = sink.finish().expect_err("stalled");
    assert_eq!(
        crate::error::error_code(&e),
        Some(crate::error::E_SYNC_TIMEOUT),
        "{e}"
    );
    drop(sink);
    assert!(bytes_of(dir.path(), "sup").is_empty());
}

// The give-up is the storage's, whatever error the failed track returns first.
#[test]
fn a_give_up_behind_a_failed_sidecar_stops_the_rest() {
    let title = title_with(
        vec![
            video_stream(Codec::Mpeg2),
            subtitle_stream(Codec::DvdSub, "eng"),
            subtitle_stream(Codec::Pgs, "eng"),
        ],
        vec![None, None, None],
    );
    let flush = crate::io::FlushProgress::new(crate::halt::Liveness::new());
    let halt = crate::halt::Halt::new();
    let dir = tempfile::tempdir().unwrap();
    let mut sink = shared_sink(dir.path(), &title, &flush, &halt);
    let opts = DemuxOptions::default();
    let stem = DemuxSink::stem_for(&opts, 1, 0x1200, "eng", codec_names(Codec::DvdSub).1);
    std::fs::create_dir(dir.path().join(format!("{stem}.idx"))).unwrap();
    let stall = std::time::Duration::from_millis(200);
    put_on_slow_storage(&mut sink, &halt, 1, 1024, 30, stall);
    sink.write(&PesFrame {
        track: 1,
        ..plain_frame(vec![7; 100])
    })
    .unwrap();
    sink.write(&PesFrame {
        track: 2,
        ..sup_frame(1_000_000_000, None, true)
    })
    .unwrap();

    assert!(sink.finish().is_err());
    assert!(bytes_of(dir.path(), "sup").is_empty(), "after finish");
    drop(sink);
    assert!(bytes_of(dir.path(), "sup").is_empty(), "after the drop");
}

#[test]
fn a_stop_before_finish_waits_for_no_flush() {
    let title = title_with(
        vec![
            video_stream(Codec::Mpeg2),
            subtitle_stream(Codec::Pgs, "eng"),
        ],
        vec![None, None],
    );
    let flush = crate::io::FlushProgress::new(crate::halt::Liveness::new());
    let halt = crate::halt::Halt::new();
    let dir = tempfile::tempdir().unwrap();
    let mut sink = shared_sink(dir.path(), &title, &flush, &halt);
    // Room to spare on both, but a flush takes 30 seconds.
    put_on_slow_storage(&mut sink, &halt, 0, 1 << 20, 30, default_stall());
    put_on_slow_storage(&mut sink, &halt, 1, 1 << 20, 30, default_stall());
    sink.write(&PesFrame {
        pts: 600_000_000_000,
        ..plain_frame(vec![7; 100])
    })
    .unwrap();
    sink.write(&PesFrame {
        track: 1,
        ..sup_frame(610_000_000_000, None, true)
    })
    .unwrap();

    halt.cancel();
    let started = std::time::Instant::now();
    let e = sink.finish().expect_err("stopped");
    let took = started.elapsed();
    assert_eq!(
        crate::error::error_code(&e),
        Some(crate::error::E_HALTED),
        "{e}"
    );
    assert!(took < std::time::Duration::from_secs(15), "{took:?}");
    assert_eq!(
        sup_compositions(&bytes_of(dir.path(), "sup")),
        [(900_000, 1), (1_350_000, 0)]
    );
}

// One PGS track on slow storage with 4 KiB of clear sets written: the next write waits.
fn pgs_track_behind(dir: &Path, halt: &crate::halt::Halt) -> DemuxSink {
    let title = title_with(vec![subtitle_stream(Codec::Pgs, "eng")], vec![None]);
    let flush = crate::io::FlushProgress::new(crate::halt::Liveness::new());
    let mut sink = shared_sink(dir, &title, &flush, halt);
    put_on_slow_storage(&mut sink, halt, 0, 1024, 30, default_stall());
    let (lo, hi) = sup_stamp(600_000_000_000);
    let clear = PgsSupWriter::synthetic_clear_display_set(1920, 1080);
    let mut sets: Vec<u8> = Vec::new();
    while sets.len() < 4096 {
        PgsSupWriter::emit_segments(&clear, lo, hi, &mut sets).unwrap();
    }
    sink.tracks[0].as_mut().unwrap().w.write_all(&sets).unwrap();
    sink
}

// `finish` after a Stop: `Halted`, with the last set and its clear, times counted from zero.
fn assert_the_tail_is_kept(mut sink: DemuxSink, dir: &Path) {
    let e = sink.finish().expect_err("stopped");
    assert_eq!(
        crate::error::error_code(&e),
        Some(crate::error::E_HALTED),
        "{e}"
    );
    let bytes = bytes_of(dir, "sup");
    let sets = sup_compositions(&bytes);
    assert_eq!(
        sets[sets.len().saturating_sub(2)..],
        [(54_900_000, 1), (55_350_000, 0)]
    );
    assert_eq!(bytes[2..6], bytes[6..10], "PTS and DTS agree");
}

#[test]
fn a_stop_keeps_the_tail_of_a_track_that_is_behind() {
    let halt = crate::halt::Halt::new();
    let dir = tempfile::tempdir().unwrap();
    let mut sink = pgs_track_behind(dir.path(), &halt);
    sink.write(&sup_frame(610_000_000_000, None, true)).unwrap();
    halt.cancel();
    assert_the_tail_is_kept(sink, dir.path());
}

// A Stop that finds a write waiting for room ends the wait, not the write.
#[test]
fn a_stop_during_a_write_is_not_an_error() {
    let halt = crate::halt::Halt::new();
    let dir = tempfile::tempdir().unwrap();
    let mut sink = pgs_track_behind(dir.path(), &halt);
    let mut frame = sup_frame(610_000_000_000, None, true);
    // An object segment larger than the sink's buffer, so the write reaches the file.
    frame.data.extend_from_slice(&[0x15, 0x20, 0x00]);
    frame.data.resize(frame.data.len() + 0x2000, 0);
    halt.cancel();
    sink.write(&frame).expect("a stop is not a failed write");
    assert_the_tail_is_kept(sink, dir.path());
}

// Demux one picture at each of `pts_ns` and return the XML and OGM chapter files.
fn exported_chapters(title: &DiscTitle, pts_ns: &[i64]) -> (String, String) {
    let dir = tempdir();
    let opts = DemuxOptions {
        base: "ChapTime".into(),
        export_chapters: true,
        chapters_fmt: ChaptersFmt::Both,
        ..Default::default()
    };
    let mut sink = DemuxSink::create(&dir, title, &opts).unwrap();
    for &pts in pts_ns {
        let f = PesFrame {
            pts,
            ..plain_frame(vec![0, 0, 1, 0xB3])
        };
        PesSink::write(&mut sink, &f).unwrap();
    }
    PesSink::finish(&mut sink).unwrap();
    let read = |ext: &str| std::fs::read_to_string(dir.join(format!("ChapTime chapters.{ext}")));
    let files = (read("xml").unwrap(), read("txt").unwrap());
    let _ = std::fs::remove_dir_all(&dir);
    files
}

fn chapter(time_secs: f64, name: &str) -> crate::disc::Chapter {
    crate::disc::Chapter {
        time_secs,
        name: name.into(),
    }
}

#[test]
fn chapters_count_from_the_first_written_picture() {
    let mut title = title_with(vec![video_stream(Codec::Mpeg2)], vec![None]);
    title.clips = vec![crate::disc::Clip {
        marks_on_pes_clock: true,
        feed_span: None,
        clip_id: "00000".into(),
        in_time: 100 * 45_000,
        out_time: 200 * 45_000,
        duration_secs: 100.0,
        source_packets: 0,
    }];
    title.chapters = vec![chapter(0.0, "Opening"), chapter(10.0, "Second")];
    let (xml, ogm) = exported_chapters(&title, &[100_800_000_000, 100_840_000_000]);
    for file in [xml, ogm] {
        assert!(file.contains("00:00:09.200"), "{file}");
        assert!(file.contains("00:00:00.000"), "{file}");
    }
}

// Without a seam plan the first picture is on the source's own clock, which chapters are not.
#[test]
fn chapters_keep_their_times_on_a_source_clock() {
    let mut title = title_with(vec![video_stream(Codec::Mpeg2)], vec![None]);
    title.chapters = vec![chapter(62.5, "Second")];
    let (xml, ogm) = exported_chapters(&title, &[600_000_000_000]);
    for file in [xml, ogm] {
        assert!(file.contains("00:01:02.500"), "{file}");
    }
}

// WMV3 packets have no start codes, so the file written cannot be split into pictures.
#[test]
fn wmv3_without_start_codes_is_reported() {
    for (fourcc, undelivered) in [(b"WMV3", vec![0usize]), (b"WVC1", vec![])] {
        let mut cp = vec![0u8; 40];
        cp[16..20].copy_from_slice(fourcc);
        let title = title_with(vec![video_stream(Codec::Vc1)], vec![Some(cp)]);
        let dir = tempdir();
        let mut sink = DemuxSink::create(&dir, &title, &DemuxOptions::default()).unwrap();
        sink.write(&PesFrame {
            discard_padding_ns: 0,
            coding: None,
            source: None,
            track: 0,
            pts: 0,
            keyframe: true,
            data: vec![0, 0, 1, 0x0D, 1, 2],
            duration_ns: None,
        })
        .unwrap();
        sink.finish().unwrap();
        assert_eq!(sink.undelivered_streams(), undelivered, "{fourcc:?}");
        let _ = std::fs::remove_dir_all(&dir);
    }
}

// Marks on under half of the clip's file: more is dropped than kept, and the export is whole.
#[test]
fn a_half_shown_clip_finishes() {
    let dir = tempdir();
    let mut title = title_with(vec![video_stream(Codec::H264)], vec![None]);
    title.clips = vec![crate::disc::Clip {
        marks_on_pes_clock: true,
        feed_span: None,
        clip_id: "00000".into(),
        in_time: 100 * 45_000,
        out_time: 130 * 45_000,
        duration_secs: 30.0,
        source_packets: 0,
    }];
    let mut sink = DemuxSink::create(&dir, &title, &DemuxOptions::default()).unwrap();
    for i in 0..=200i64 {
        let f = PesFrame {
            discard_padding_ns: 0,
            coding: None,
            source: None,
            track: 0,
            pts: i * 1_000_000_000,
            keyframe: true,
            data: vec![0x00, 0x00, 0x00, 0x01, 0x09, 0x10],
            duration_ns: None,
        };
        PesSink::write(&mut sink, &f).unwrap();
    }
    PesSink::finish(&mut sink).expect("finishes");
    let _ = std::fs::remove_dir_all(&dir);
}

// One clip, 100..130 s, with a video track and `other`.
fn half_shown_title(other: DiscStream) -> DiscTitle {
    let mut title = title_with(vec![video_stream(Codec::H264), other], vec![None, None]);
    title.clips = vec![crate::disc::Clip {
        marks_on_pes_clock: true,
        feed_span: None,
        clip_id: "00000".into(),
        in_time: 100 * 45_000,
        out_time: 130 * 45_000,
        duration_secs: 30.0,
        source_packets: 0,
    }];
    title
}

// Export `kind` of `half_shown_title(other)`: video every second of 0..=200, then `frames`.
fn export_half_shown(
    other: DiscStream,
    kind: TrackKind,
    frames: &[PesFrame],
) -> (io::Result<()>, Vec<usize>, usize) {
    let dir = tempdir();
    let opts = DemuxOptions {
        kind_filter: Some(kind),
        export_chapters: false,
        ..Default::default()
    };
    let mut sink = DemuxSink::create(&dir, &half_shown_title(other), &opts).unwrap();
    let (result, events) = crate::testlog::capture(|| {
        for i in 0..=200i64 {
            let video = PesFrame {
                pts: i * 1_000_000_000,
                ..plain_frame(vec![0x00, 0x00, 0x00, 0x01, 0x09, 0x10])
            };
            sink.write(&video).unwrap();
        }
        for f in frames {
            sink.write(f).unwrap();
        }
        sink.finish()
    });
    let warns = events
        .iter()
        .filter(|e| e.level == tracing::Level::WARN)
        .filter(|e| e.message().contains("outside the playlist's clip marks"))
        .count();
    let undelivered = sink.undelivered_streams();
    let _ = std::fs::remove_dir_all(&dir);
    (result, undelivered, warns)
}

fn subtitle_sets(secs: &[i64]) -> Vec<PesFrame> {
    secs.iter()
        .map(|&s| PesFrame {
            track: 1,
            ..sup_frame(s * 1_000_000_000, None, true)
        })
        .collect()
}

fn sound_at(secs: impl IntoIterator<Item = i64>) -> Vec<PesFrame> {
    secs.into_iter()
        .map(|s| PesFrame {
            track: 1,
            pts: s * 1_000_000_000,
            ..plain_frame(vec![0x0B, 0x77])
        })
        .collect()
}

#[test]
fn a_silent_track_inside_right_marks_is_an_empty_file() {
    let (result, _, warns) = export_half_shown(
        subtitle_stream(Codec::Pgs, "eng"),
        TrackKind::Subtitle,
        &subtitle_sets(&[10, 20]),
    );
    result.expect("right marks do not fail an export");
    assert_eq!(warns, 1);
}

#[test]
fn mostly_lost_sound_of_a_filtered_export_is_said() {
    let (result, _, warns) = export_half_shown(
        audio_stream(Codec::Ac3, "eng"),
        TrackKind::Audio,
        &sound_at((0..=90).chain([101])),
    );
    result.expect("right marks do not fail an export");
    assert_eq!(warns, 1);
}

#[test]
fn sound_wholly_outside_right_marks_is_undelivered() {
    let (result, undelivered, _) = export_half_shown(
        audio_stream(Codec::Ac3, "eng"),
        TrackKind::Audio,
        &sound_at(0..=90),
    );
    result.expect("right marks do not fail an export");
    assert_eq!(undelivered, vec![1]);
}

// A length-prefixed H.264 frame of one NAL.
fn h264_unit(nal: [u8; 2]) -> PesFrame {
    plain_frame(vec![0, 0, 0, 2, nal[0], nal[1]])
}

#[test]
fn a_video_unit_with_no_whole_nal_is_left_out() {
    let frames = [
        h264_unit([0x65, 0x88]),
        plain_frame(vec![0xFF; 32]),
        h264_unit([0x41, 0x9A]),
    ];
    let dir = demux_dir(vec![video_stream(Codec::H264)], None, &frames);
    assert_eq!(
        bytes_of(&dir, "h264"),
        [0, 0, 0, 1, 0x65, 0x88, 0, 0, 0, 1, 0x41, 0x9A]
    );
    let _ = std::fs::remove_dir_all(&dir);
}

// The names of the tracks `demux://` could not use, for one H.264 track of `frame`.
fn undelivered_h264(frame: PesFrame) -> Vec<usize> {
    let dir = tempdir();
    let title = title_with(vec![video_stream(Codec::H264)], vec![None]);
    let mut sink = DemuxSink::create(&dir, &title, &DemuxOptions::default()).unwrap();
    sink.write(&frame).unwrap();
    sink.finish().unwrap();
    let out = sink.undelivered_streams();
    let _ = std::fs::remove_dir_all(&dir);
    out
}

#[test]
fn a_video_track_with_no_whole_unit_is_named() {
    assert_eq!(undelivered_h264(plain_frame(vec![0xFF; 32])), vec![0]);
}

#[test]
fn h264_without_parameter_sets_is_reported() {
    assert_eq!(undelivered_h264(h264_unit([0x65, 0x88])), vec![0]);
    let with_sps = plain_frame(vec![0, 0, 0, 2, 0x67, 0x42, 0, 0, 0, 2, 0x65, 0x88]);
    assert!(undelivered_h264(with_sps).is_empty());
}

#[test]
fn flac_without_its_header_is_reported() {
    let (bytes, undelivered) = demux_one_audio(Codec::Flac, None, |s| {
        s.write(&plain_frame(vec![1, 2])).unwrap();
    });
    assert_eq!(bytes, vec![1, 2]);
    assert_eq!(undelivered, vec![0]);
}

// One byte that is not UTF-8 costs its line, not the whole header.
#[test]
fn a_damaged_vobsub_header_keeps_its_good_lines() {
    let dir = tempdir();
    let idx = dir.join("s.idx");
    let private = b"size: 720x576\npalette: 000000, ffffff\norg: 0\xFF, 0\n# caf\xE9\n";
    let ((), events) = crate::testlog::capture(|| {
        let mut w = VobSubWriter::new(idx.clone(), Some(private), "eng");
        w.finish(&mut Vec::new()).unwrap();
    });
    let text = std::fs::read_to_string(&idx).unwrap();
    let starting = |p: &str| text.lines().filter(|l| l.starts_with(p)).count();
    assert_eq!(starting("size: 720x576"), 1, "{text:?}");
    assert_eq!(starting("palette: 000000, ffffff"), 1, "{text:?}");
    assert_eq!(starting("org:"), 0, "{text:?}");
    let warns = events.iter().filter(|e| e.level == tracing::Level::WARN);
    assert_eq!(warns.count(), 1);
    let _ = std::fs::remove_dir_all(&dir);
}

// Subtitles are sparse: a few of them inside the marks are no sign of a loss.
#[test]
fn sparse_subtitles_inside_right_marks_are_no_alarm() {
    let (result, _, warns) = export_half_shown(
        subtitle_stream(Codec::Pgs, "eng"),
        TrackKind::Subtitle,
        &subtitle_sets(&[10, 20, 30, 40, 105, 125]),
    );
    result.expect("right marks do not fail an export");
    assert_eq!(warns, 0);
}

// The export counts a damaged video unit, and names a track of which nothing was whole.
#[test]
fn a_cut_video_unit_is_counted_by_the_export() {
    let rec = vec![
        1, 0x42, 0x00, 0x1F, 0xFF, 0xE1, 0, 2, 0x67, 0x42, 1, 0, 1, 0x68,
    ];
    let title = title_with(vec![video_stream(Codec::H264)], vec![Some(rec)]);
    let export = |frames: &[&[u8]]| {
        let flush = crate::io::FlushProgress::new(crate::halt::Liveness::new());
        let halt = crate::halt::Halt::new();
        let dir = tempfile::tempdir().unwrap();
        let mut sink = shared_sink(dir.path(), &title, &flush, &halt);
        for data in frames {
            sink.write(&plain_frame(data.to_vec())).unwrap();
        }
        let _ = sink.finish();
        (flush.lost(), sink.undelivered_streams())
    };
    let whole: &[u8] = &[0, 0, 0, 2, 0x65, 0x88];
    let part: &[u8] = &[0, 0, 0, 2, 0x41, 0x9A, 0, 0, 0, 9, 0x41];
    assert_eq!(export(&[whole, part]), (1, vec![]));
    assert_eq!(export(&[&[0, 0, 0, 9, 0x65]]), (1, vec![0]));
}

// An H.264 title, its `avcC` naming an SPS `67 42` and a PPS `68`.
fn h264_record_title() -> DiscTitle {
    let rec = vec![
        1, 0x42, 0x00, 0x1F, 0xFF, 0xE1, 0, 2, 0x67, 0x42, 1, 0, 1, 0x68,
    ];
    title_with(vec![video_stream(Codec::H264)], vec![Some(rec)])
}

// The units counted and the `.h264` file of an export of `(milliseconds, keyframe, data)`.
fn export_h264(frames: &[(i64, bool, &[u8])]) -> (u64, Vec<u8>) {
    let flush = crate::io::FlushProgress::new(crate::halt::Liveness::new());
    let halt = crate::halt::Halt::new();
    let dir = tempfile::tempdir().unwrap();
    let mut sink = shared_sink(dir.path(), &h264_record_title(), &flush, &halt);
    for &(ms, keyframe, data) in frames {
        sink.write(&PesFrame {
            pts: ms * 1_000_000,
            keyframe,
            ..plain_frame(data.to_vec())
        })
        .unwrap();
    }
    sink.finish().unwrap();
    (flush.lost(), bytes_of(dir.path(), "h264"))
}

// The parameter sets of `h264_record_title`, then `nals`, as Annex B.
fn annex_b(nals: &[[u8; 2]]) -> Vec<u8> {
    let mut out = vec![0, 0, 0, 1, 0x67, 0x42, 0, 0, 0, 1, 0x68];
    for nal in nals {
        out.extend_from_slice(&[0, 0, 0, 1, nal[0], nal[1]]);
    }
    out
}

#[test]
fn pictures_behind_a_lost_keyframe_are_left_out_of_the_export() {
    let idr: &[u8] = &[0, 0, 0, 2, 0x65, 0x88];
    let p: &[u8] = &[0, 0, 0, 2, 0x41, 0x9A];
    for bad in [&[0u8; 64][..], &[0, 0, 0, 9, 0x65, 0x88][..]] {
        let (lost, file) = export_h264(&[
            (0, true, idr),
            (40, false, p),
            (80, true, bad),
            (120, false, p),
            (160, false, p),
            (200, true, idr),
            (240, false, p),
        ]);
        assert_eq!(lost, 3, "{bad:?}");
        let idr_p = [[0x65, 0x88], [0x41, 0x9A]];
        assert_eq!(file, annex_b(&[idr_p, idr_p].concat()), "{bad:?}");
    }
}

#[test]
fn leading_pictures_behind_a_lost_keyframe_are_left_out_of_the_export() {
    let p: &[u8] = &[0, 0, 0, 2, 0x41, 0x9A];
    let run = |key: u8| {
        let key = [0, 0, 0, 2, key, 0x88];
        export_h264(&[
            (0, true, &[0; 64]),
            (1000, true, &key),
            (960, false, p),
            (1040, false, p),
        ])
    };
    let trail = [0x41, 0x9A];
    assert_eq!(run(0x41), (2, annex_b(&[[0x41, 0x88], trail])));
    assert_eq!(run(0x65), (1, annex_b(&[[0x65, 0x88], trail, trail])));
}

#[test]
fn a_lost_first_keyframe_is_not_the_delay_reference() {
    let dir = tempdir();
    let title = title_with(
        vec![video_stream(Codec::H264), audio_stream(Codec::Ac3, "eng")],
        vec![None, None],
    );
    let opts = DemuxOptions {
        export_chapters: false,
        delay_mode: DelayMode::Filename,
        ..Default::default()
    };
    let mut sink = DemuxSink::create(&dir, &title, &opts).unwrap();
    sink.write(&plain_frame(vec![0; 64])).unwrap();
    sink.write(&PesFrame {
        pts: 1_000_000_000,
        ..h264_unit([0x65, 0x88])
    })
    .unwrap();
    for f in sound_at([1]) {
        sink.write(&f).unwrap();
    }
    sink.finish().unwrap();
    let names: Vec<String> = std::fs::read_dir(&dir)
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    assert!(names.iter().any(|n| n.contains("DELAY 0ms")), "{names:?}");
    let _ = std::fs::remove_dir_all(&dir);
}

// A video track the marks emptied is a track the export did not deliver.
#[test]
fn video_wholly_outside_right_marks_is_undelivered() {
    let dir = tempdir();
    let title = half_shown_title(audio_stream(Codec::Ac3, "eng"));
    let opts = DemuxOptions {
        export_chapters: false,
        ..Default::default()
    };
    let mut sink = DemuxSink::create(&dir, &title, &opts).unwrap();
    for i in 0..=90i64 {
        let video = PesFrame {
            pts: i * 1_000_000_000,
            ..h264_unit([0x65, 0x88])
        };
        sink.write(&video).unwrap();
    }
    for i in 0..200i64 {
        let sound = PesFrame {
            track: 1,
            pts: 100_000_000_000 + i * 150_000_000,
            ..plain_frame(vec![0x0B, 0x77])
        };
        sink.write(&sound).unwrap();
    }
    sink.finish().unwrap();
    assert_eq!(sink.undelivered_streams(), vec![0]);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn an_audio_unit_left_out_is_not_the_delay_reference() {
    let dir = tempdir();
    let title = title_with(
        vec![video_stream(Codec::H264), audio_stream(Codec::Aac, "eng")],
        vec![None, Some(vec![0x11, 0x90])],
    );
    let opts = DemuxOptions {
        export_chapters: false,
        delay_mode: DelayMode::Filename,
        ..Default::default()
    };
    let mut sink = DemuxSink::create(&dir, &title, &opts).unwrap();
    sink.write(&h264_unit([0x65, 0x88])).unwrap();
    // Too long for an ADTS header, so nothing of it is written.
    for (pts, data) in [(0, vec![0; 8185]), (21_333_333, vec![1, 2, 3])] {
        sink.write(&PesFrame {
            track: 1,
            pts,
            ..plain_frame(data)
        })
        .unwrap();
    }
    sink.finish().unwrap();
    let names: Vec<String> = std::fs::read_dir(&dir)
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    assert!(names.iter().any(|n| n.contains("DELAY 21ms")), "{names:?}");
    let _ = std::fs::remove_dir_all(&dir);
}
