use super::*;
use crate::disc::{
    AudioChannels, AudioStream, Codec, ColorSpace, DiscTitle, FrameRate, HdrFormat, LabelPurpose,
    Resolution, SampleRate, Stream as DiscStream, SubtitleStream, VideoStream,
};
use crate::labels::LabelQualifier;

fn hevc_video() -> DiscStream {
    DiscStream::Video(VideoStream {
        pid: 0x1011,
        codec: Codec::Hevc,
        resolution: Resolution::R2160p,
        frame_rate: FrameRate::F23_976,
        hdr: HdrFormat::Hdr10,
        color_space: ColorSpace::Bt2020,
        display_aspect: None,
        secondary: false,
        label: Default::default(),
        measured_cicp: None,
    })
}

fn audio(codec: Codec, lang: &str) -> DiscStream {
    DiscStream::Audio(AudioStream {
        pid: 0x1100,
        codec,
        channels: AudioChannels::Surround51,
        language: lang.into(),
        sample_rate: SampleRate::S48,
        secondary: false,
        purpose: LabelPurpose::Normal,
        label: Default::default(),
    })
}

fn subtitle() -> DiscStream {
    DiscStream::Subtitle(SubtitleStream {
        pid: 0x1200,
        codec: Codec::Pgs,
        language: "eng".into(),
        forced: false,
        qualifier: LabelQualifier::None,
        codec_data: None,
    })
}

fn title(streams: Vec<DiscStream>, cps: Vec<Option<Vec<u8>>>) -> DiscTitle {
    let mut t = DiscTitle::empty();
    t.streams = streams;
    t.codec_privates = cps;
    t
}

// An AAC track the esds cannot describe (no ASC, PCE layout) is planned out, not
// promised and then dropped at finish().
#[test]
fn fit_report_includes_aac_only_with_a_describable_config() {
    let t = title(
        vec![
            hevc_video(),
            audio(Codec::Aac, "eng"),
            audio(Codec::Aac, "eng"),
            audio(Codec::Aac, "eng"),
            audio(Codec::Mp3, "eng"),
        ],
        vec![
            Some(vec![1, 2, 3]),
            Some(vec![0x11, 0x90]),
            None,
            Some(vec![0x11, 0x80]),
            None,
        ],
    );
    let r = fit_report(&t);
    assert_eq!(r.included, vec![0, 1, 4]);
    let skip = SkipReason::UnmappableAudio;
    assert_eq!(r.skipped, vec![(2, skip), (3, skip)]);
}

#[test]
fn fit_report_includes_video_and_dolby_only() {
    let t = title(
        vec![
            hevc_video(),
            audio(Codec::TrueHd, "eng"),
            audio(Codec::Ac3, "eng"),
            audio(Codec::Ac3Plus, "fra"),
            subtitle(),
        ],
        vec![Some(vec![1, 2, 3]), None, None, None, None],
    );
    let r = fit_report(&t);
    assert_eq!(r.included, vec![0, 2, 3], "video + AC3 + EAC3");
    // TrueHD (unmappable audio) and PGS (bitmap subtitle) are skipped.
    assert!(r.skipped.contains(&(1, SkipReason::UnmappableAudio)));
    assert!(r.skipped.contains(&(4, SkipReason::BitmapSubtitle)));
}

#[test]
fn fit_report_labels_unsupported_primary_video() {
    // A primary video whose codec the MP4 writer can't carry (VC-1) must be
    // skipped as UnmappableVideo, NOT SecondaryVideo (which means an MVC view).
    let mut vc1 = match hevc_video() {
        DiscStream::Video(v) => v,
        _ => unreachable!(),
    };
    vc1.codec = Codec::Vc1;
    let t = title(
        vec![DiscStream::Video(vc1), audio(Codec::Ac3, "eng")],
        vec![None, None],
    );
    let r = fit_report(&t);
    assert!(r.skipped.contains(&(0, SkipReason::UnmappableVideo)));
    assert_eq!(r.included, vec![1], "only the AC-3 audio is carried");
}

// A video track whose resolution never resolved must FAIL the mux, not be written as a 0x0
// track (ISO/IEC 14496-12 mandates width/height).
#[test]
fn a_video_track_with_no_resolved_resolution_is_an_error_not_a_zero_sized_track() {
    let DiscStream::Video(mut v) = hevc_video() else {
        unreachable!("hevc_video builds a video stream")
    };
    v.resolution = Resolution::Unknown;
    let t = title(
        vec![DiscStream::Video(v), audio(Codec::Ac3, "eng")],
        vec![Some(vec![0x01, 0x02, 0x03]), None],
    );

    let err = match Mp4Sink::create(std::io::Cursor::new(Vec::new()), &t) {
        Ok(_) => panic!("an unrenderable 0x0 track must not be written silently"),
        Err(e) => e,
    };
    // `From<Error> for io::Error` stringifies as "E<code>[: ...]", so the
    // code round-trips in the message.
    assert!(
        err.to_string()
            .starts_with(&format!("E{}", crate::error::E_MP4_UNKNOWN_RESOLUTION)),
        "the failure must name the missing dimensions, not a generic mux \
             error; got {err}"
    );
}

#[test]
fn no_video_track_is_an_error() {
    let t = title(vec![audio(Codec::Ac3, "eng")], vec![None]);
    let err = match Mp4Sink::create(std::io::Cursor::new(Vec::new()), &t) {
        Ok(_) => panic!("expected no-video-track error"),
        Err(e) => e,
    };
    assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
}

fn frame(track: usize, pts_ns: i64, key: bool, data: Vec<u8>) -> PesFrame {
    PesFrame {
        discard_padding_ns: 0,
        track,
        pts: pts_ns,
        keyframe: key,
        data,
        duration_ns: None,
        source: None,
        coding: None,
    }
}

// A `len`-byte unit holding one whole length-prefixed NAL of `fill` bytes.
fn nal(len: usize, fill: u8) -> Vec<u8> {
    let mut unit = ((len - 4) as u32).to_be_bytes().to_vec();
    unit.resize(len, fill);
    unit
}

// A minimal AC-3 5.1 frame the audio parser accepts. Underscores mark
// BITFIELD boundaries in the header (e.g. 5-bit then 3-bit fields), not
// thousands-grouping; regrouping them uniformly would destroy that meaning.
#[allow(clippy::unusual_byte_groupings)]
fn ac3_frame() -> Vec<u8> {
    vec![
        0x0B,
        0x77,
        0x00,
        0x00,
        0b00_010110,
        0b01000_000,
        0b111_00_00_1,
        0x00,
        0xFF,
        0xFF,
    ]
}

fn walk(buf: &[u8]) -> Vec<([u8; 4], usize, usize)> {
    let mut out = Vec::new();
    let mut pos = 0;
    while pos + 8 <= buf.len() {
        let size = u32::from_be_bytes([buf[pos], buf[pos + 1], buf[pos + 2], buf[pos + 3]]);
        let size = if size == 1 {
            u64::from_be_bytes([
                buf[pos + 8],
                buf[pos + 9],
                buf[pos + 10],
                buf[pos + 11],
                buf[pos + 12],
                buf[pos + 13],
                buf[pos + 14],
                buf[pos + 15],
            ]) as usize
        } else {
            size as usize
        };
        let bt = [buf[pos + 4], buf[pos + 5], buf[pos + 6], buf[pos + 7]];
        assert!(size >= 8 && pos + size <= buf.len(), "box {bt:?} bad size");
        out.push((bt, pos, size));
        pos += size;
    }
    assert_eq!(pos, buf.len(), "top-level boxes tile exactly");
    out
}

// Direct child lookup by box type, one level, returning its payload. A
// minimal box walker duplicated here for tests — the reader's own
// box-walking (find_box) lives in read.rs and is private to that module.
fn find_child<'a>(buf: &'a [u8], want: &[u8; 4]) -> Option<&'a [u8]> {
    let mut pos = 0;
    while pos + 8 <= buf.len() {
        let size =
            u32::from_be_bytes([buf[pos], buf[pos + 1], buf[pos + 2], buf[pos + 3]]) as usize;
        if size < 8 || pos + size > buf.len() {
            break;
        }
        if &buf[pos + 4..pos + 8] == want {
            return Some(&buf[pos + 8..pos + size]);
        }
        pos += size;
    }
    None
}

/// An MPEG-2 multichannel extension track (IFO coding mode 3) is reported only once its
/// `0xD0|n` packets arrive; declared alone it is in neither the plan nor the report.
#[test]
fn mp2_extension_is_reported_only_once_its_packets_arrive() {
    let ext = || {
        let mut a = audio(Codec::Mp2, "eng");
        if let DiscStream::Audio(x) = &mut a {
            x.pid = 0x00D0;
            x.label = crate::disc::MP2_EXTENSION_LABEL.into();
        }
        a
    };
    let t = title(
        vec![hevc_video(), ext()],
        vec![Some(vec![1, 2, 3, 4]), None],
    );
    assert!(fit_report(&t).skipped.is_empty(), "declared only: no note");
    let mut quiet = Mp4Sink::create(std::io::Cursor::new(Vec::new()), &t).unwrap();
    quiet.write(&frame(0, 0, true, nal(800, 0xAB))).unwrap();
    quiet.finish().unwrap();
    assert!(quiet.undelivered_streams().is_empty());
    let mut s = Mp4Sink::create(std::io::Cursor::new(Vec::new()), &t).unwrap();
    s.write(&frame(0, 0, true, nal(800, 0xAB))).unwrap();
    s.write(&frame(1, 0, true, vec![0x7F, 0xF0, 0x00])).unwrap();
    s.write(&frame(1, 0, true, vec![0x7F, 0xF0, 0x00])).unwrap();
    s.finish().unwrap();
    assert_eq!(s.undelivered_streams(), vec![1]);
    assert_eq!(
        s.final_report().skipped,
        vec![(1, SkipReason::Mp2Extension)]
    );
}

// A multi-clip playlist's source PTS restarts at a join: the sink must place the next
// clip after the first (the timeline corrector the MKV muxer uses), never on top of it.
#[test]
fn a_clip_join_pts_reset_continues_the_timeline() {
    let t = title(vec![hevc_video()], vec![Some(vec![1, 2, 3, 4])]);
    let mut s = Mp4Sink::create(std::io::Cursor::new(Vec::new()), &t).unwrap();
    for _clip in 0..2 {
        for i in 0..150i64 {
            let key = i % 25 == 0;
            s.write(&frame(0, i * 40_000_000, key, nal(64, 0xAB)))
                .unwrap();
        }
    }
    let pts: Vec<i64> = s.tracks[0].samples.iter().map(|x| x.pts_ns).collect();
    assert_eq!(pts.len(), 300);
    assert!(
        pts.windows(2).all(|w| w[1] > w[0]),
        "clip 2 must follow clip 1: {:?}",
        &pts[148..152]
    );
}

// An audio track whose frames never yield a parseable sample entry must be dropped from
// moov, not written as an stsd around an empty entry, while the frames still reach mdat.
#[test]
fn audio_track_with_no_parseable_sample_entry_is_dropped_not_emitted_empty() {
    let t = title(
        vec![hevc_video(), audio(Codec::Ac3, "eng")],
        vec![Some(vec![1, 2, 3, 4]), None],
    );
    let mut s = Mp4Sink::create(std::io::Cursor::new(Vec::new()), &t).unwrap();
    s.write(&frame(0, 0, true, nal(800, 0xAB))).unwrap();
    // Not an AC-3 syncframe: dolby_dts_sample_entry cannot parse it, ever.
    let junk = vec![0x5Au8; 64];
    s.write(&frame(1, 0, true, junk.clone())).unwrap();
    s.write(&frame(1, 32_000_000, true, junk.clone())).unwrap();
    s.finish().unwrap();
    let buf = s.writer.into_inner();

    let boxes = walk(&buf);
    let (_, ms, msz) = *boxes.iter().find(|(t, _, _)| t == b"moov").unwrap();
    let moov = &buf[ms + 8..ms + msz];
    let mut traks = 0;
    let mut pos = 0;
    while pos + 8 <= moov.len() {
        let size =
            u32::from_be_bytes([moov[pos], moov[pos + 1], moov[pos + 2], moov[pos + 3]]) as usize;
        if &moov[pos + 4..pos + 8] == b"trak" {
            traks += 1;
        }
        if size < 8 {
            break;
        }
        pos += size;
    }
    assert_eq!(
        traks, 1,
        "only the video trak may be described; the undescribable audio track is dropped"
    );

    // The audio bytes were still WRITTEN (no silent frame loss) — they simply
    // end up unreferenced in mdat rather than being discarded at write time.
    assert!(
        buf.windows(junk.len()).any(|w| w == &junk[..]),
        "audio frames must reach mdat rather than being dropped by write()"
    );
}

// Dropping the undescribable audio track keeps the export succeeding, but
// final_report()/undelivered_streams() must stop claiming that stream afterward.
#[test]
fn dropped_audio_track_is_reported_not_just_logged() {
    let t = title(
        vec![hevc_video(), audio(Codec::Ac3, "eng")],
        vec![Some(vec![1, 2, 3, 4]), None],
    );

    // The PRE-mux plan promises the audio stream. It cannot know better: the
    // codec fits, only the frames turn out to be unparseable.
    let plan = fit_report(&t);
    assert_eq!(plan.included, vec![0, 1], "the plan promises both streams");

    let mut s = Mp4Sink::create(std::io::Cursor::new(Vec::new()), &t).unwrap();
    s.write(&frame(0, 0, true, nal(800, 0xAB))).unwrap();
    // Not an AC-3 syncframe — `dolby_dts_sample_entry` can never parse it.
    s.write(&frame(1, 0, true, vec![0x5Au8; 64])).unwrap();
    assert!(
        s.undelivered_streams().is_empty(),
        "nothing is decided before finish()"
    );
    s.finish().unwrap();

    let actual = s.final_report();
    assert_eq!(
        actual.included,
        vec![0],
        "the post-mux report must list only the video the file actually carries"
    );
    assert!(
        actual
            .skipped
            .contains(&(1, SkipReason::UndescribableAudio)),
        "the dropped audio stream must appear as skipped with its reason: {:?}",
        actual.skipped
    );
    assert_eq!(
        s.undelivered_streams(),
        vec![1],
        "the driver's programmatic loss signal must name stream 1"
    );
}

// mvhd.next_track_id must EXCEED every track_ID in the file (ISO/IEC 14496-12 §8.2.2), not
// be derived from the retained track count.
#[test]
fn mvhd_next_track_id_exceeds_every_retained_track_id() {
    let t = title(
        vec![
            hevc_video(),
            audio(Codec::Ac3, "eng"), // track_id 2 — gets no samples, dropped
            audio(Codec::Ac3, "fra"), // track_id 3 — survives
        ],
        vec![Some(vec![1, 2, 3, 4]), None, None],
    );
    let mut s = Mp4Sink::create(std::io::Cursor::new(Vec::new()), &t).unwrap();
    s.write(&frame(0, 0, true, nal(800, 0xAB))).unwrap();
    // Nothing for stream 1; stream 2 gets real AC-3.
    s.write(&frame(2, 0, true, ac3_frame())).unwrap();
    s.write(&frame(2, 32_000_000, true, ac3_frame())).unwrap();
    s.finish().unwrap();

    // The middle track really was dropped (ids 1 and 3 retained).
    assert_eq!(s.undelivered_streams(), vec![1]);
    assert!(
        s.final_report()
            .skipped
            .contains(&(1, SkipReason::NoSamples))
    );
    let retained_ids: Vec<u32> = s.tracks.iter().map(|t| t.track_id).collect();
    assert_eq!(retained_ids, vec![1, 3]);

    let buf = s.writer.into_inner();
    let boxes = walk(&buf);
    let (_, ms, msz) = *boxes.iter().find(|(t, _, _)| t == b"moov").unwrap();
    let moov = &buf[ms + 8..ms + msz];
    // mvhd is moov's first child; next_track_id is its last 4 bytes.
    let mvhd_size = u32::from_be_bytes([moov[0], moov[1], moov[2], moov[3]]) as usize;
    assert_eq!(&moov[4..8], b"mvhd");
    let next_id = u32::from_be_bytes([
        moov[mvhd_size - 4],
        moov[mvhd_size - 3],
        moov[mvhd_size - 2],
        moov[mvhd_size - 1],
    ]);
    assert!(
        retained_ids.iter().all(|&id| next_id > id),
        "next_track_id {next_id} must exceed every used id {retained_ids:?}"
    );
    assert_eq!(next_id, 4);
}

#[test]
fn av_mux_has_two_traks_and_tiles() {
    let t = title(
        vec![hevc_video(), audio(Codec::Ac3, "eng")],
        vec![Some(vec![1, 2, 3, 4]), None],
    );
    let d = 41_708_333;
    let mut s = Mp4Sink::create(std::io::Cursor::new(Vec::new()), &t).unwrap();
    // Two video frames (track 0) + two AC-3 frames (track 1).
    s.write(&frame(0, 0, true, nal(800, 0xAB))).unwrap();
    s.write(&frame(1, 0, true, ac3_frame())).unwrap();
    s.write(&frame(0, d, false, nal(400, 0xCD))).unwrap();
    s.write(&frame(1, 32_000_000, true, ac3_frame())).unwrap();
    s.finish().unwrap();
    let buf = s.writer.into_inner();
    let boxes = walk(&buf);
    let types: Vec<[u8; 4]> = boxes.iter().map(|(t, _, _)| *t).collect();
    // Faststart layout: ftyp, moov, free (reserve slack), mdat — moov BEFORE mdat.
    assert_eq!(
        types,
        vec![*b"ftyp", *b"moov", *b"free", *b"mdat"],
        "faststart: moov precedes mdat"
    );
    // moov must contain exactly two trak boxes.
    let (_, ms, msz) = *boxes.iter().find(|(t, _, _)| t == b"moov").unwrap();
    let moov = &buf[ms + 8..ms + msz];
    let trak_count = {
        let mut n = 0;
        let mut pos = 0;
        while pos + 8 <= moov.len() {
            let size = u32::from_be_bytes([moov[pos], moov[pos + 1], moov[pos + 2], moov[pos + 3]])
                as usize;
            if &moov[pos + 4..pos + 8] == b"trak" {
                n += 1;
            }
            if size < 8 {
                break;
            }
            pos += size;
        }
        n
    };
    assert_eq!(trak_count, 2, "one video + one audio trak");
    // mdat = header + 800+400 video + two AC-3 frames.
    let (_, _, mdat_sz) = *boxes.iter().find(|(t, _, _)| t == b"mdat").unwrap();
    assert_eq!(mdat_sz, 16 + 800 + 400 + ac3_frame().len() * 2);
}

#[test]
fn reserve_rounds_to_4mb_plus_buffer() {
    // round_up_4MB(x) + 4 MiB, floored at 8 MiB. Must saturate rather than wrap:
    // div_ceil(GRAIN) * GRAIN overflows within one grain of u64::MAX, and a
    // wrapped product is SMALL, turning the largest estimate into a tiny reserve.
    assert!(
        round_up_grain(u64::MAX) >= u64::MAX - (4 << 20),
        "round_up_grain must saturate near u64::MAX, not wrap to a small value"
    );
    // The reserve the writer emits must fit the `free` box's 32-bit size field.
    assert!(RESERVE_CAP <= u32::MAX as u64);
    assert_eq!(RESERVE_CAP % RESERVE_GRAIN, 0);
    assert_eq!(round_up_grain(1), 4 << 20);
    assert_eq!(round_up_grain(4 << 20), 4 << 20);
    assert_eq!(round_up_grain((4 << 20) + 1), 8 << 20);
    // A 2 hr feature, 24 fps video + one AC-3 track: ~173k + ~225k samples
    // × 20 B ≈ 8.0 MB → round to 8 MB → +4 MB buffer = 12 MB (floor also 8+4).
    let mut t = title(vec![hevc_video(), audio(Codec::Ac3, "eng")], vec![]);
    t.duration_secs = 7200.0;
    let r = estimate_reserve(&t, &[0, 1]);
    assert!(
        r.is_multiple_of(4 << 20),
        "reserve is 4 MiB-aligned + 4 MiB buffer"
    );
    assert!(
        (12 << 20..=20 << 20).contains(&r),
        "≈12-16 MB for a 2h feature, got {r}"
    );

    // The case above is dominated by the floor+buffer (per-sample term ~8.0 MB
    // is under the floor), so BYTES_PER_SAMPLE=0 stays green there. Pin a case
    // (2h HEVC + 8 AC-3 tracks) where per-sample dominates: ~37.6 MiB → 44 MiB.
    let mut streams = vec![hevc_video()];
    streams.extend((0..8).map(|_| audio(Codec::Ac3, "eng")));
    let mut t = title(streams, vec![]);
    t.duration_secs = 7200.0;
    let included: Vec<usize> = (0..9).collect();
    let r = estimate_reserve(&t, &included);
    assert_eq!(
        r,
        44 << 20,
        "per-sample term must dominate: 1.97M samples × 20 B → 40 MiB + 4 MiB buffer"
    );
    assert!(
        r > RESERVE_FLOOR + RESERVE_BUFFER,
        "this case must NOT be reachable from the floor alone"
    );
}

#[test]
fn detect_rate_snaps_23_976() {
    let d = 41_708_333;
    let samples: Vec<Sample> = (0..10)
        .map(|i| Sample {
            offset: 0,
            size: 1,
            pts_ns: i as i64 * d,
            keyframe: i == 0,
        })
        .collect();
    assert_eq!(detect_rate(&samples), (24000, 1001));
}

// ── colr (ITU-T H.273 / CICP) ────────────────────────────────────────────

/// Decode `(primaries, transfer, matrix, full_range)` back out of the `colr`
/// nclx box of an emitted visual sample entry, so the assertion is on the
/// bytes that reach the file. `None` when no `colr` box was written.
fn colr_of(v: &VideoStream) -> Option<(u16, u16, u16, bool)> {
    // `codec_private` is a byte pattern that cannot itself contain "colr".
    let stsd = build_visual_stsd(
        Codec::Hevc,
        &[0u8; 8],
        1920,
        1080,
        video_colr(&DiscStream::Video(v.clone())),
        None,
    );
    let i = stsd.windows(4).position(|w| w == b"colr")?;
    let p = &stsd[i + 4..];
    assert_eq!(&p[..4], b"nclx", "only the nclx colour type is written");
    Some((
        u16::from_be_bytes([p[4], p[5]]),
        u16::from_be_bytes([p[6], p[7]]),
        u16::from_be_bytes([p[8], p[9]]),
        p[10] & 0x80 != 0,
    ))
}

fn video_stream() -> VideoStream {
    match hevc_video() {
        DiscStream::Video(v) => v,
        _ => unreachable!(),
    }
}

#[test]
fn colr_transfer_is_hlg_for_an_hlg_title_not_pq() {
    // ITU-T H.273 Table 3: transfer 18 = HLG, 16 = PQ. `video_colr` used to
    // hardcode 16 for every BT.2020 stream, wrongly applying PQ EOTF to HLG.
    let mut v = video_stream();
    v.hdr = HdrFormat::Hlg;
    v.color_space = ColorSpace::Bt2020;
    assert_eq!(
        colr_of(&v).expect("colr written"),
        (9, 18, 9, false),
        "BT.2020 primaries/matrix (9) with the HLG transfer (18)"
    );
}

#[test]
fn colr_transfer_is_bt470bg_for_a_pal_dvd_not_bt601() {
    // ITU-T H.273: transfer 5 = ITU-R BT.470-6 System B/G, 6 = BT.601.
    // A PAL DVD is System B/G in all three code points.
    let mut v = video_stream();
    v.hdr = HdrFormat::Sdr;
    v.color_space = ColorSpace::Bt470bg;
    assert_eq!(colr_of(&v).expect("colr written"), (5, 5, 5, false));
}

#[test]
fn colr_agrees_with_the_shared_cicp_resolver_for_every_color_space() {
    // One resolver, every sink: the `colr` box must carry exactly what
    // `mkv::cicp_for_video` returns for the same stream, so an mp4:// rip and
    // an mkv:// rip of one title can never describe different colour.
    for cs in [
        ColorSpace::Bt709,
        ColorSpace::Bt2020,
        ColorSpace::Bt470bg,
        ColorSpace::Smpte170m,
    ] {
        for hdr in [
            HdrFormat::Sdr,
            HdrFormat::Hdr10,
            HdrFormat::Hdr10Plus,
            HdrFormat::Hlg,
            HdrFormat::DolbyVision,
        ] {
            let mut v = video_stream();
            v.color_space = cs;
            v.hdr = hdr;
            let (m, t, p, r) = crate::mux::mkv::cicp_for_video(&v);
            assert_eq!(
                colr_of(&v).expect("colr written"),
                (p as u16, t as u16, m as u16, r == 2),
                "colr disagrees with the shared resolver for {cs:?} / {hdr:?}"
            );
        }
    }
    // Unknown colorimetry: no usable colour info, so no `colr` box at all —
    // an absent box and an "unspecified" (2/2/2) box mean the same thing, and
    // writing nothing is what this sink has always done.
    let mut v = video_stream();
    v.color_space = ColorSpace::Unknown;
    assert!(colr_of(&v).is_none());
}

// ── detect_rate ──────────────────────────────────────────────────────────

/// Mux a video-only MP4 whose samples are exactly `delta_ns` apart and return
/// the `(mdhd.timescale, stts.sample_delta)` decoded out of the emitted file.
fn muxed_video_timing(delta_ns: i64) -> (u32, u32) {
    let t = title(vec![hevc_video()], vec![Some(vec![1, 2, 3, 4])]);
    let mut s = Mp4Sink::create(std::io::Cursor::new(Vec::new()), &t).unwrap();
    for i in 0..10i64 {
        s.write(&frame(0, i * delta_ns, i == 0, nal(16, 0xAB)))
            .unwrap();
    }
    s.finish().unwrap();
    let buf = s.writer.into_inner();

    // One trak → exactly one `mdhd` and one `stts`.
    let i = buf.windows(4).position(|w| w == b"mdhd").expect("mdhd");
    // After the type: version+flags(4), creation(8), modification(8), timescale(4).
    let timescale = u32::from_be_bytes(buf[i + 24..i + 28].try_into().unwrap());
    let j = buf.windows(4).position(|w| w == b"stts").expect("stts");
    // After the type: version+flags(4), entry_count(4), sample_count(4), sample_delta(4).
    let delta = u32::from_be_bytes(buf[j + 16..j + 20].try_into().unwrap());
    (timescale, delta)
}

#[test]
fn exact_integer_frame_rates_are_not_declared_as_their_fractional_twins() {
    // `detect_rate` used to return the FIRST STD_RATES entry within 0.5 fps, so
    // 24/30/60 fps were always written as their 1000/1001 twins. Read the
    // declared timescale/sample_delta back out of the muxed file to check.
    for (delta_ns, want) in [
        (41_666_667i64, (24u32, 1u32)), // 24.000
        (33_333_333, (30, 1)),          // 30.000
        (16_666_667, (60, 1)),          // 60.000
        (40_000_000, (25, 1)),          // 25.000
        (20_000_000, (50, 1)),          // 50.000
        (41_708_333, (24_000, 1001)),   // 23.976
        (33_366_667, (30_000, 1001)),   // 29.97
        (16_683_333, (60_000, 1001)),   // 59.94
    ] {
        assert_eq!(
            muxed_video_timing(delta_ns),
            want,
            "{delta_ns} ns/frame must be declared as {want:?}"
        );
    }
}

// ── pack_language ────────────────────────────────────────────────────────

// Bit-twiddles pinned against hand-computed values; three mutants proven equivalent.
#[test]
fn pack_language_packs_three_lowercase_letters_into_15_bits() {
    // "bcd": b=2, c=3, d=4 → (2<<10)|(3<<5)|4 = 2048+96+4 = 0x0864.
    assert_eq!(pack_language("bcd"), [0x08, 0x64]);
    // ISO 639-2 "eng", cross-checked against read.rs's `mdhd_language`
    // fixture, which decodes the same packed constant back to "eng".
    assert_eq!(pack_language("eng"), [0x15, 0xC7]);
}

/// Every rejection path falls back to the fixed "und" encoding: wrong
/// length (both shorter and longer than 3) and not-all-lowercase (upper
/// case, a digit, a non-ASCII byte).
#[test]
fn pack_language_falls_back_to_und_for_anything_not_three_lowercase_letters() {
    const UND: [u8; 2] = [0x55, 0xC4];
    assert_eq!(pack_language("en"), UND, "too short");
    assert_eq!(pack_language("engl"), UND, "too long");
    assert_eq!(pack_language("ENG"), UND, "not lowercase");
    assert_eq!(pack_language("e1g"), UND, "not all letters");
    assert_eq!(pack_language(""), UND, "empty");
}

// ── faststart reserve sizing constants and guards ──────────────────────────

#[test]
fn reserve_floor_is_8_mebibytes() {
    // A shifted-the-wrong-way `8 << 20` silently becomes 0, collapsing the
    // floor. Every other reserve test builds on this constant, so pin it
    // directly rather than only through their derived numbers.
    assert_eq!(RESERVE_FLOOR, 8 * 1024 * 1024);
}

// estimate_reserve's per-stream fps uses the stream's own rate only when n > 0 && d > 0,
// else a flat 24.0 fallback; a film-rate (23.976) fixture is the one that can tell the two
// apart.
#[test]
fn estimate_reserve_uses_the_streams_own_fps_not_the_24fps_fallback() {
    let mut t = title(vec![hevc_video()], vec![]);
    t.duration_secs = 78_700.0;
    let r = estimate_reserve(&t, &[0]);
    assert_eq!(
        r, 41_943_040,
        "23.976 fps must be used verbatim, not rounded up to a flat 24.0"
    );
}

// Complementary case: FrameRate::Unknown (n=0) must take the 24.0 fallback branch, not
// compute 0/1 = 0.0 fps.
#[test]
fn estimate_reserve_unknown_frame_rate_falls_back_to_24fps_not_zero() {
    let mut vc1 = match hevc_video() {
        DiscStream::Video(v) => v,
        _ => unreachable!(),
    };
    vc1.frame_rate = FrameRate::Unknown;
    let mut t = title(vec![DiscStream::Video(vc1)], vec![]);
    t.duration_secs = 78_700.0;
    let r = estimate_reserve(&t, &[0]);
    // Same duration, taking the 24.0 fallback: lands in a DIFFERENT grain
    // than the 23.976 fps case above (46_137_344 vs 41_943_040), and far
    // above the floor+buffer a 0-fps collapse would produce (12_582_912).
    assert_eq!(
        r, 46_137_344,
        "an unknown frame rate must estimate as if it were 24 fps, not 0"
    );
}

// estimate_reserve models DTS at 512 samples/AU, a third of the 1536 (E-)AC-3 default;
// losing the DTS arm under-reserves DTS titles 3x.
#[test]
fn estimate_reserve_models_dts_at_512_samples_per_frame_not_1536() {
    let t_dts = {
        let mut t = title(vec![audio(Codec::Dts, "eng")], vec![]);
        t.duration_secs = 100_000.0;
        t
    };
    let r_dts = estimate_reserve(&t_dts, &[0]);
    assert_eq!(
        r_dts, 192_937_984,
        "a DTS track must be modelled at 512 samples/frame"
    );

    let t_ac3 = {
        let mut t = title(vec![audio(Codec::Ac3, "eng")], vec![]);
        t.duration_secs = 100_000.0;
        t
    };
    let r_ac3 = estimate_reserve(&t_ac3, &[0]);
    assert_eq!(
        r_ac3, 67_108_864,
        "an AC-3 track (the `_` arm) is modelled at 1536 samples/frame"
    );
    assert_ne!(
        r_dts, r_ac3,
        "DTS and AC-3 must not be modelled identically — one is a third of the other"
    );
}

// Track timing arithmetic: tests above never pin a NUMBER out of the
// PTS→ticks/duration/tkhd_dur/ctts chain, so any operator there (`+`↔`-`,
// `*`↔`/`) could flip with the suite green. These pin exact chosen values.

/// `VideoTiming::derive`'s composition ticks are `(pts - min_pts) * ts / NS`.
/// `min_pts` is deliberately non-zero: with min_pts == 0 a mutated `+` gives
/// the same answer as `-` and the mutant survives for free.
#[test]
fn video_timing_derive_subtracts_the_minimum_pts_not_adds_it() {
    let offset = 5_000_000_000i64; // 5 s, so min_pts != 0
    let d = 40_000_000i64; // 40 ms/frame — exact 25 fps
    // Decode order carries a classic I-P-B-B reorder (P presents last).
    let samples = vec![
        Sample {
            offset: 0,
            size: 1,
            pts_ns: offset,
            keyframe: true,
        },
        Sample {
            offset: 0,
            size: 1,
            pts_ns: offset + 3 * d,
            keyframe: false,
        },
        Sample {
            offset: 0,
            size: 1,
            pts_ns: offset + d,
            keyframe: false,
        },
        Sample {
            offset: 0,
            size: 1,
            pts_ns: offset + 2 * d,
            keyframe: false,
        },
    ];
    let timing = VideoTiming::derive(&samples);
    assert_eq!(timing.timescale, 25, "exact 25 fps snaps to timescale 25");
    assert_eq!(timing.sample_dur, 1);
    assert_eq!(
        timing.cts,
        vec![0, 3, 1, 2],
        "cts must be (pts - min_pts) * ts / NS, in decode order"
    );
}

/// `VideoTiming::total_duration` is `sample_count * sample_dur`. `sample_dur`
/// is deliberately not 1 — `*` and `/` by 1 are the same function, so a
/// mutated `/` would survive a `sample_dur == 1` fixture for free.
#[test]
fn video_timing_total_duration_multiplies_count_by_sample_duration() {
    let timing = VideoTiming::new(24_000, 1001, vec![0, 1001, 2002, 3003]);
    assert_eq!(timing.total_duration(), 4 * 1001);
}

/// `VideoTiming::ctts` is `cts[i] - i * sample_dur`. `sample_dur` is again
/// not 1, so `*` and `/` disagree.
#[test]
fn video_timing_ctts_subtracts_index_times_sample_duration() {
    let timing = VideoTiming::new(25, 2, vec![0, 4, 2]);
    // [0 - 0*2, 4 - 1*2, 2 - 2*2] = [0, 2, -2].
    assert_eq!(timing.ctts(), vec![0, 2, -2]);
}

// tkhd.duration = secs * MOVIE_TIMESCALE, a separate 90 kHz computation from mdhd's
// media-timescale duration (ISO/IEC 14496-12 §8.3.2). Read straight from emitted tkhd
// bytes.
#[test]
fn tkhd_duration_is_seconds_times_movie_timescale_for_both_media_types() {
    fn tkhd_duration(trak: &[u8]) -> u64 {
        let tkhd = find_child(&trak[8..], b"tkhd").expect("tkhd");
        u64::from_be_bytes(tkhd[28..36].try_into().unwrap())
    }

    // Video: 4 samples at exact 25 fps → total_duration 4 ticks @ ts 25 →
    // secs = 0.16 → tkhd_dur = 0.16 * 90_000 = 14_400 exactly.
    let video = Track {
        media: Media::Video,
        track_id: 1,
        stream_idx: 0,
        codec: Codec::Hevc,
        codec_private: vec![0xAA, 0xBB],
        width: 1920,
        height: 1080,
        aspect: None,
        colr: None,
        language: [0x55, 0xC4],
        audio_entry: None,
        audio_timescale: 0,
        samples: (0..4)
            .map(|i| Sample {
                offset: 0,
                size: 1,
                pts_ns: i * 40_000_000,
                keyframe: i == 0,
            })
            .collect(),
    };
    let (vtrak, vsecs) = build_trak_at(&video, 0);
    assert_eq!(vsecs, 0.16);
    assert_eq!(
        tkhd_duration(&vtrak),
        14_400,
        "video tkhd.duration must be secs * MOVIE_TIMESCALE"
    );

    // Audio: 2 samples 32 ms apart at 48 kHz → per-sample duration 1536
    // ticks (exact), media_dur = 2 * 1536 = 3072, secs = 3072/48000 = 0.064
    // → tkhd_dur = 0.064 * 90_000 = 5_760 exactly.
    let audio = Track {
        media: Media::Audio,
        track_id: 2,
        stream_idx: 1,
        codec: Codec::Ac3,
        codec_private: Vec::new(),
        width: 0,
        height: 0,
        aspect: None,
        colr: None,
        language: [0x55, 0xC4],
        audio_entry: Some(vec![0x0B, 0x77]),
        audio_timescale: 48_000,
        samples: vec![
            Sample {
                offset: 0,
                size: 10,
                pts_ns: 0,
                keyframe: true,
            },
            Sample {
                offset: 10,
                size: 10,
                pts_ns: 32_000_000,
                keyframe: true,
            },
        ],
    };
    let (atrak, asecs) = build_trak_at(&audio, 0);
    assert_eq!(
        asecs,
        3072.0 / 48_000.0,
        "audio secs must be media_dur / timescale, not any other combination"
    );
    assert_eq!(
        tkhd_duration(&atrak),
        5_760,
        "audio tkhd.duration must be secs * MOVIE_TIMESCALE"
    );
}

// The earliest sample across tracks is t=0; a track that starts later keeps its offset
// through an empty edit, and video before its first keyframe is not stored.
#[test]
fn a_later_starting_track_keeps_its_offset_through_an_empty_edit() {
    let mk = |media, id, first_ns: i64| Track {
        media,
        track_id: id,
        stream_idx: 0,
        codec: Codec::Hevc,
        codec_private: vec![1],
        width: 16,
        height: 16,
        aspect: None,
        colr: None,
        language: [0x55, 0xC4],
        audio_entry: Some(vec![0x0B, 0x77]),
        audio_timescale: 48_000,
        samples: (0..2)
            .map(|i| Sample {
                offset: 0,
                size: 1,
                pts_ns: first_ns + i * 40_000_000,
                keyframe: i == 0,
            })
            .collect(),
    };
    let tracks = [mk(Media::Video, 1, 40_000_000), mk(Media::Audio, 2, 0)];
    let delays = start_delays_ns(&tracks);
    assert_eq!(delays, vec![40_000_000, 0]);
    let elst = |t: &Track, d| {
        let (trak, _) = build_trak_at(t, d);
        let edts = find_child(&trak[8..], b"edts")?;
        let e = find_child(edts, b"elst")?;
        Some(e.to_vec())
    };
    let e = elst(&tracks[0], delays[0]).expect("video track carries an edit list");
    // version 1: entry_count, then (segment_duration u64, media_time i64, rate)
    assert_eq!(u32::from_be_bytes(e[4..8].try_into().unwrap()), 2);
    assert_eq!(u64::from_be_bytes(e[8..16].try_into().unwrap()), 3_600);
    assert_eq!(i64::from_be_bytes(e[16..24].try_into().unwrap()), -1);
    assert_eq!(i64::from_be_bytes(e[36..44].try_into().unwrap()), 0);
    assert!(
        elst(&tracks[1], delays[1]).is_none(),
        "the earliest track needs no edit"
    );
}

// Frames lost to a damaged span leave the last CTS past n*d; the edit list must still
// cover the whole presentation or players cut the tail.
#[test]
fn edit_list_covers_the_last_frame_when_frames_were_lost() {
    let mut samples: Vec<Sample> = (0..4)
        .map(|i| Sample {
            offset: 0,
            size: 1,
            pts_ns: i * 40_000_000,
            keyframe: i == 0,
        })
        .collect();
    samples.push(Sample {
        offset: 0,
        size: 1,
        pts_ns: 10_000_000_000,
        keyframe: false,
    });
    let t = Track {
        media: Media::Video,
        track_id: 1,
        stream_idx: 0,
        codec: Codec::Hevc,
        codec_private: vec![1],
        width: 16,
        height: 16,
        aspect: None,
        colr: None,
        language: [0x55, 0xC4],
        audio_entry: None,
        audio_timescale: 0,
        samples,
    };
    let (trak, secs) = build_trak_at(&t, 40_000_000);
    let edts = find_child(&trak[8..], b"edts").unwrap();
    let e = find_child(edts, b"elst").unwrap();
    let seg = u64::from_be_bytes(e[28..36].try_into().unwrap());
    assert!(seg >= 10 * MOVIE_TIMESCALE as u64, "segment {seg}");
    assert!(secs >= 10.04, "{secs}");
}

// AAC / MP3 entries come from the MPEG branch; a rate the title could not name is
// taken from the entry for the mdhd timescale.
#[test]
fn mp3_track_gets_an_entry_and_its_rate_from_the_first_frame() {
    let mut mp3 = audio(Codec::Mp3, "eng");
    if let DiscStream::Audio(a) = &mut mp3 {
        a.sample_rate = SampleRate::Unknown;
    }
    let t = title(vec![hevc_video(), mp3], vec![Some(vec![1, 2, 3, 4]), None]);
    let mut s = Mp4Sink::create(std::io::Cursor::new(Vec::new()), &t).unwrap();
    s.write(&frame(0, 0, true, nal(800, 0xAB))).unwrap();
    // MPEG-2 Layer III header, 22.05 kHz, mono.
    let mp3_frame = vec![0xFF, 0xF3, 0x90, 0xC4, 0, 0, 0, 0];
    s.write(&frame(1, 0, true, mp3_frame.clone())).unwrap();
    s.write(&frame(1, 26_122_449, true, mp3_frame)).unwrap();
    s.finish().unwrap();
    assert!(s.undelivered_streams().is_empty());
    assert_eq!(s.tracks[1].audio_timescale, 22_050);
    assert!(s.tracks[1].audio_entry.is_some());
}

// Extreme first timestamps (a clamped reader) must not overflow the start delay.
#[test]
fn start_delays_saturate_on_extreme_timestamps() {
    let mk = |id, pts_ns| Track {
        media: Media::Audio,
        track_id: id,
        stream_idx: 0,
        codec: Codec::Ac3,
        codec_private: Vec::new(),
        width: 0,
        height: 0,
        aspect: None,
        colr: None,
        language: [0x55, 0xC4],
        audio_entry: None,
        audio_timescale: 48_000,
        samples: vec![Sample {
            offset: 0,
            size: 1,
            pts_ns,
            keyframe: true,
        }],
    };
    let delays = start_delays_ns(&[mk(1, i64::MAX), mk(2, i64::MIN)]);
    assert_eq!(delays, vec![i64::MAX, 0]);
}

#[test]
fn video_before_its_first_keyframe_is_not_stored() {
    let t = title(vec![hevc_video()], vec![Some(vec![1, 2, 3, 4])]);
    let mut s = Mp4Sink::create(std::io::Cursor::new(Vec::new()), &t).unwrap();
    s.write(&frame(0, 0, false, nal(8, 1))).unwrap();
    s.write(&frame(0, 40_000_000, true, nal(8, 2))).unwrap();
    s.write(&frame(0, 80_000_000, false, nal(8, 3))).unwrap();
    assert_eq!(s.tracks[0].samples.len(), 2);
    assert_eq!(s.tracks[0].samples[0].pts_ns, 40_000_000);
}

// audio_sample_durations' per-sample ticks are ns*ts/NS; inter-sample delta is
// ticks(next)-ticks(prev), last duration repeated for the trailing sample.
#[test]
fn audio_sample_durations_computes_exact_tick_deltas_and_repeats_the_last() {
    let samples = vec![
        Sample {
            offset: 0,
            size: 1,
            pts_ns: 0,
            keyframe: true,
        },
        Sample {
            offset: 0,
            size: 1,
            pts_ns: 32_000_000, // 1536 ticks @ 48 kHz, exact
            keyframe: true,
        },
        Sample {
            offset: 0,
            size: 1,
            pts_ns: 64_000_000, // 3072 ticks @ 48 kHz, exact
            keyframe: true,
        },
    ];
    let durs = audio_sample_durations(&samples, 48_000);
    assert_eq!(
        durs,
        vec![1536, 1536, 1536],
        "two 1536-tick deltas, and the trailing sample repeats the last"
    );
}

// Single-sample fallback pushes timescale/30, guarded by !samples.is_empty(); windows(2)
// yields nothing so it's the only source of a duration.
#[test]
fn audio_sample_durations_single_sample_uses_timescale_over_30_fallback() {
    let samples = vec![Sample {
        offset: 0,
        size: 1,
        pts_ns: 0,
        keyframe: true,
    }];
    assert_eq!(
        audio_sample_durations(&samples, 48_000),
        vec![48_000 / 30],
        "a lone sample gets one fallback duration, timescale/30"
    );
}

#[test]
fn detect_rate_picks_the_nearest_std_rate_regardless_of_table_order() {
    // Order-independence: every entry must resolve to itself when its own exact
    // rate is measured, regardless of position in STD_RATES (unlike first-match).
    for &(ts, dur, rate) in STD_RATES {
        let d = (NS as f64 / rate).round() as i64;
        let samples: Vec<Sample> = (0..10)
            .map(|i| Sample {
                offset: 0,
                size: 1,
                pts_ns: i as i64 * d,
                keyframe: i == 0,
            })
            .collect();
        assert_eq!(
            detect_rate(&samples),
            (ts, dur),
            "{rate} fps must resolve to its own STD_RATES entry"
        );
    }
}

// Fewer than 2 samples can't measure a delta: fixed 90 kHz/3003 fallback. Exactly 2 samples
// is the boundary, not just "fewer than 2".
#[test]
fn detect_rate_needs_at_least_two_samples_not_more() {
    assert_eq!(detect_rate(&[]), (90_000, 3_003));
    assert_eq!(
        detect_rate(&[Sample {
            offset: 0,
            size: 1,
            pts_ns: 0,
            keyframe: true
        }]),
        (90_000, 3_003)
    );
    let two = vec![
        Sample {
            offset: 0,
            size: 1,
            pts_ns: 0,
            keyframe: true,
        },
        Sample {
            offset: 0,
            size: 1,
            pts_ns: 40_000_000, // exact 25 fps
            keyframe: false,
        },
    ];
    assert_eq!(
        detect_rate(&two),
        (25, 1),
        "exactly 2 samples is enough to measure a real rate, not the fallback"
    );
}

// Only positive deltas are considered (filter(|&d| d > 0)); letting zero deltas through
// shifts the median index and collapses fps to infinity.
#[test]
fn detect_rate_filters_zero_deltas_not_just_negative_ones() {
    let samples: Vec<Sample> = vec![0, 0, 0, 40_000_000]
        .into_iter()
        .map(|pts_ns| Sample {
            offset: 0,
            size: 1,
            pts_ns,
            keyframe: pts_ns == 0,
        })
        .collect();
    assert_eq!(
        detect_rate(&samples),
        (25, 1),
        "the three duplicate zero deltas must be filtered out entirely, \
             leaving the one real 25 fps delta as the (only, hence median) value"
    );
}

// A rate with no nearby STD_RATES entry takes the fallback: timescale 90_000, duration =
// (median * 90_000) / NS. 5 fps gives an exact multiple.
#[test]
fn detect_rate_fallback_duration_is_median_times_90khz_over_ns() {
    let samples: Vec<Sample> = (0..10)
        .map(|i| Sample {
            offset: 0,
            size: 1,
            pts_ns: i as i64 * 200_000_000, // 5 fps — far outside every STD_RATES window
            keyframe: i == 0,
        })
        .collect();
    assert_eq!(
        detect_rate(&samples),
        (90_000, 18_000),
        "median 200_000_000 ns * 90_000 / 1e9 = 18_000 exactly"
    );
}

// ── build_ftyp ───────────────────────────────────────────────────────────

#[test]
fn build_ftyp_names_the_codec_specific_compatible_brand() {
    let hevc = build_ftyp(Codec::Hevc);
    assert!(
        hevc.windows(4).any(|w| w == b"hvc1"),
        "an HEVC title must declare the hvc1 compatible brand"
    );
    let h264 = build_ftyp(Codec::H264);
    assert!(
        h264.windows(4).any(|w| w == b"avc1"),
        "an H.264 title must declare the avc1 compatible brand"
    );
    assert_ne!(
        hevc, h264,
        "the two codec brands must not collapse to the same ftyp"
    );
}

// ── build_audio_stbl run-length coalescing ─────────────────────────────────

#[test]
fn build_audio_stbl_coalesces_equal_adjacent_durations_only() {
    let samples: Vec<Sample> = (0..5)
        .map(|i| Sample {
            offset: i as u64 * 10,
            size: 10,
            pts_ns: 0,
            keyframe: true,
        })
        .collect();
    // Two distinct adjacent runs: [5,5] then [7,7,7]. Catches a coalescing
    // guard that always (mis)matches or an inverted `==`/`!=`.
    let durs = vec![5u32, 5, 7, 7, 7];
    let stbl = build_audio_stbl(vec![0u8; 4], &samples, &durs);
    let stts = find_child(&stbl[8..], b"stts").expect("stts");
    let entry_count = u32::from_be_bytes(stts[4..8].try_into().unwrap());
    assert_eq!(
        entry_count, 2,
        "5,5,7,7,7 must coalesce into exactly two runs"
    );
    assert_eq!(
        &stts[8..16],
        &[0, 0, 0, 2, 0, 0, 0, 5][..],
        "first run: count=2 value=5"
    );
    assert_eq!(
        &stts[16..24],
        &[0, 0, 0, 3, 0, 0, 0, 7][..],
        "second run: count=3 value=7"
    );
}

// ── faststart_fits ───────────────────────────────────────────────────────

#[test]
fn faststart_fits_zero_or_at_least_eight_bytes_only() {
    assert!(faststart_fits(0), "an exact fill needs no free box");
    for g in 1..8 {
        assert!(
            !faststart_fits(g),
            "{g} bytes cannot be expressed as any box (min header is 8)"
        );
    }
    assert!(faststart_fits(8), "8 bytes is exactly one empty free box");
    assert!(faststart_fits(1_000_000));
}

// ── Stream::read is write-only ──────────────────────────────────────────

#[test]
fn write_after_finish_is_rejected() {
    let t = title(vec![hevc_video()], vec![Some(vec![1, 2, 3])]);
    let mut s = Mp4Sink::create(std::io::Cursor::new(Vec::new()), &t).unwrap();
    s.write(&frame(0, 0, true, nal(8, 1))).unwrap();
    s.finish().unwrap();
    let err = s
        .write(&frame(0, 40_000_000, false, nal(8, 4)))
        .unwrap_err();
    assert!(
        err.to_string()
            .starts_with(&format!("E{}", crate::error::E_STREAM_CLOSED)),
        "write after finish must be StreamClosed; got {err}"
    );
}

#[test]
fn video_cts_rounds_to_nearest_tick() {
    let samples: Vec<Sample> = (0..5i64)
        .map(|i| Sample {
            offset: 0,
            size: 1,
            pts_ns: i * 1001 * 1_000_000_000 / 24000,
            keyframe: true,
        })
        .collect();
    let timing = VideoTiming::derive(&samples);
    assert_eq!(timing.timescale, 24000);
    assert!(
        timing.ctts().iter().all(|&c| c == 0),
        "CFR video must have zero ctts; got {:?}",
        timing.ctts()
    );
}

// Audio samples at the given millisecond PTS.
fn at_ms(ms: &[i64]) -> Vec<Sample> {
    ms.iter()
        .map(|&ms| Sample {
            offset: 0,
            size: 1,
            pts_ns: ms * 1_000_000,
            keyframe: true,
        })
        .collect()
}

// Their durations after the damaged times are repaired.
fn repaired_durs(ms: &[i64]) -> Vec<u32> {
    let mut samples = at_ms(ms);
    repair_audio_times(&mut samples);
    audio_sample_durations(&samples, 48_000)
}

#[test]
fn a_real_audio_step_back_is_not_repaired() {
    let times: Vec<i64> = (0..10)
        .map(|n| 5_000 + n * 32)
        .chain((0..80).map(|n| 1_000 + n * 32))
        .collect();
    assert_eq!(repair_audio_times(&mut at_ms(&times)), 0);
}

#[test]
fn an_audio_backstep_is_paid_back() {
    let durs = audio_sample_durations(&at_ms(&[0, 32, 64, 34, 66, 98]), 48_000);
    assert_eq!(durs, vec![1536, 1536, 0, 96, 1536, 1536]);
}

#[test]
fn mixed_frame_durations_do_not_drift() {
    let mut pts = 0i64;
    let samples: Vec<Sample> = (0..1000)
        .map(|i| {
            let s = Sample {
                offset: 0,
                size: 1,
                pts_ns: pts,
                keyframe: i == 0,
            };
            pts += if i % 2 == 0 { 33_366_667 } else { 50_050_000 };
            s
        })
        .collect();
    let t = VideoTiming::derive(&samples);
    let secs = t.total_duration() as f64 / t.timescale as f64;
    assert!((secs - 41.708).abs() < 0.06, "{secs}");
    let limit = 2 * i64::from(t.sample_dur);
    assert!(t.ctts().iter().all(|&c| i64::from(c).abs() <= limit));
}

// The payload of the first box at `path`, one level per element.
fn box_at<'a>(mut buf: &'a [u8], path: &[&[u8; 4]]) -> Option<&'a [u8]> {
    for want in path {
        buf = find_child(buf, want)?;
    }
    Some(buf)
}

// tkhd size, sample-entry size and `pasp` of a one-frame H.264 mux.
#[allow(clippy::type_complexity)]
fn muxed_geometry(
    resolution: Resolution,
    aspect: Option<(u32, u32)>,
    codec_private: Vec<u8>,
) -> ((u32, u32), (u16, u16), Option<(u32, u32)>) {
    let DiscStream::Video(mut v) = hevc_video() else {
        unreachable!("hevc_video builds a video stream")
    };
    v.codec = Codec::H264;
    v.resolution = resolution;
    v.display_aspect = aspect;
    let t = title(vec![DiscStream::Video(v)], vec![Some(codec_private)]);
    let mut s = Mp4Sink::create(std::io::Cursor::new(Vec::new()), &t).unwrap();
    s.write(&frame(0, 0, true, nal(16, 1))).unwrap();
    s.finish().unwrap();
    let buf = s.writer.into_inner();
    let trak = box_at(&buf, &[b"moov", b"trak"]).expect("trak");
    let be = |b: &[u8], o: usize| u32::from_be_bytes(b[o..o + 4].try_into().unwrap());
    let tkhd = box_at(trak, &[b"tkhd"]).expect("tkhd");
    let stsd = box_at(trak, &[b"mdia", b"minf", b"stbl", b"stsd"]).expect("stsd");
    let entry = box_at(&stsd[8..], &[b"avc1"]).expect("avc1");
    let be16 = |o: usize| u16::from_be_bytes([entry[o], entry[o + 1]]);
    (
        (be(tkhd, 88) >> 16, be(tkhd, 92) >> 16),
        (be16(24), be16(26)),
        box_at(&entry[78..], &[b"pasp"]).map(|p| (be(p, 0), be(p, 4))),
    )
}

fn avcc_of(width_mbs: u32, height_map_units: u32) -> Vec<u8> {
    use crate::mux::decode_ts::test_es::{H264Sps, avcc};
    let sps = H264Sps {
        width_mbs,
        height_map_units,
        ..Default::default()
    };
    avcc(&sps.nal())
}

#[test]
fn display_aspect_reaches_tkhd_and_pasp() {
    let cropped = muxed_geometry(Resolution::R1080p, Some((12, 5)), avcc_of(120, 50));
    assert_eq!(cropped, ((1920, 800), (1920, 800), None));
    let anamorphic = muxed_geometry(Resolution::R480p, Some((16, 9)), avcc_of(45, 30));
    assert_eq!(anamorphic, ((853, 480), (720, 480), Some((32, 27))));
}

#[test]
fn a_secondary_video_is_never_the_main_video() {
    let DiscStream::Video(mut vc1) = hevc_video() else {
        unreachable!("hevc_video builds a video stream")
    };
    vc1.codec = Codec::Vc1;
    let mut pip = vc1.clone();
    pip.codec = Codec::H264;
    pip.secondary = true;
    let t = title(
        vec![DiscStream::Video(vc1), DiscStream::Video(pip)],
        vec![None, Some(vec![1, 2, 3, 4])],
    );
    let r = fit_report(&t);
    assert!(r.included.is_empty(), "{:?}", r.included);
    assert_eq!(
        r.skipped,
        vec![
            (0, SkipReason::UnmappableVideo),
            (1, SkipReason::SecondaryVideo)
        ]
    );
    let err = match Mp4Sink::create(std::io::Cursor::new(Vec::new()), &t) {
        Ok(_) => panic!("expected no-video-track error"),
        Err(e) => e,
    };
    assert!(
        err.to_string()
            .starts_with(&format!("E{}", crate::error::E_MP4_NO_VIDEO_TRACK)),
        "{err}"
    );
}

#[test]
fn a_declared_duration_cannot_ask_for_a_huge_hole() {
    let mut t = title(vec![hevc_video()], vec![None]);
    t.duration_secs = 1e12;
    assert!(estimate_reserve(&t, &[0]) <= 256 << 20);
}

#[test]
fn a_failed_finish_is_not_ok_on_retry() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    struct Failing {
        inner: std::io::Cursor<Vec<u8>>,
        fail: Arc<AtomicBool>,
    }
    impl Write for Failing {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            if self.fail.load(Ordering::Relaxed) {
                return Err(io::ErrorKind::Other.into());
            }
            self.inner.write(buf)
        }
        fn flush(&mut self) -> io::Result<()> {
            self.inner.flush()
        }
    }
    impl Seek for Failing {
        fn seek(&mut self, pos: SeekFrom) -> io::Result<u64> {
            self.inner.seek(pos)
        }
    }
    let fail = Arc::new(AtomicBool::new(false));
    let writer = Failing {
        inner: std::io::Cursor::new(Vec::new()),
        fail: fail.clone(),
    };
    let t = title(vec![hevc_video()], vec![Some(vec![1, 2, 3])]);
    let mut s = Mp4Sink::create(writer, &t).unwrap();
    s.write(&frame(0, 0, true, nal(8, 1))).unwrap();
    fail.store(true, Ordering::Relaxed);
    assert!(s.finish().is_err());
    assert!(s.finish().is_err(), "a retry must not report success");
}

#[test]
fn an_extreme_pts_span_does_not_overflow() {
    let samples: Vec<Sample> = [i64::MIN, i64::MAX]
        .into_iter()
        .map(|pts_ns| Sample {
            offset: 0,
            size: 1,
            pts_ns,
            keyframe: true,
        })
        .collect();
    assert_eq!(VideoTiming::derive(&samples).cts.len(), 2);
}

// A forward outlier far past the 3 s limit must not swallow the durations after it.
#[test]
fn an_absurd_audio_pts_does_not_collapse_what_follows() {
    let durs = repaired_durs(&[0, 32, 64, 3_600_096, 128, 160, 192]);
    assert_eq!(durs[4..], [1536, 1536, 1536]);
}

#[test]
fn a_picture_with_no_other_shape_or_size_keeps_the_bucket() {
    let plain = muxed_geometry(Resolution::R1080p, None, avcc_of(120, 68));
    assert_eq!(plain, ((1920, 1080), (1920, 1080), None));
    // An unreadable SPS: the coded size is unknown, so the aspect is not applied.
    let unread = muxed_geometry(Resolution::R480p, Some((16, 9)), vec![1, 2, 3]);
    assert_eq!(unread, ((720, 480), (720, 480), None));
}

#[test]
fn a_lone_secondary_video_is_still_the_main_video() {
    let DiscStream::Video(mut v) = hevc_video() else {
        unreachable!("hevc_video builds a video stream")
    };
    v.secondary = true;
    let t = title(vec![DiscStream::Video(v)], vec![Some(vec![1, 2, 3, 4])]);
    assert_eq!(fit_report(&t).included, vec![0]);
}

// Two adjacent clips covering 100 s..300 s, in 45 kHz ticks.
fn two_clip_title() -> DiscTitle {
    let mut t = title(vec![hevc_video()], vec![Some(vec![1, 2, 3, 4])]);
    t.clips = [(100u32, "00000"), (200, "00001")]
        .into_iter()
        .map(|(start, id)| crate::disc::Clip {
            marks_on_pes_clock: true,
            feed_span: None,
            clip_id: id.into(),
            in_time: start * 45_000,
            out_time: (start + 100) * 45_000,
            duration_secs: 100.0,
            source_packets: 0,
        })
        .collect();
    t
}

// Finish a mux of two frames before the first IN mark, then those at `inside`.
fn finish_with_dropped_frames(inside: &[i64]) -> io::Error {
    let mut s = Mp4Sink::create(std::io::Cursor::new(Vec::new()), &two_clip_title()).unwrap();
    for &pts in [0, 1_000_000_000].iter().chain(inside) {
        let _ = s.write(&frame(0, pts, true, nal(8, 1)));
    }
    s.finish().expect_err("the seam plan dropped the title")
}

#[test]
fn a_seam_plan_that_empties_the_mux_fails() {
    assert_eq!(
        crate::error::error_code(&finish_with_dropped_frames(&[])),
        Some(crate::error::E_SINK_WROTE_NOTHING)
    );
}

#[test]
fn a_seam_plan_that_drops_most_of_the_mux_fails() {
    assert_eq!(
        crate::error::error_code(&finish_with_dropped_frames(&[150_000_000_000])),
        Some(crate::error::E_SEAM_PLAN_DROPPED_MOST)
    );
}

#[test]
fn a_moov_larger_than_the_hole_goes_to_the_end() {
    use crate::pes::PesSource as _;
    let t = title(vec![hevc_video()], vec![Some(vec![1, 2, 3, 4])]);
    let mut s = Mp4Sink::create(std::io::Cursor::new(Vec::new()), &t).unwrap();
    s.reserve = 16; // the `free` header on disk keeps its size
    for i in 0..3 {
        s.write(&frame(0, i * 40_000_000, i == 0, nal(8, i as u8)))
            .unwrap();
    }
    s.finish().unwrap();
    let buf = s.writer.into_inner();
    let types: Vec<[u8; 4]> = walk(&buf).iter().map(|b| b.0).collect();
    assert_eq!(types, [*b"ftyp", *b"free", *b"mdat", *b"moov"]);
    let mut rd = Mp4Reader::from_reader(std::io::Cursor::new(buf), "end".into()).unwrap();
    let mut frames = 0;
    while rd.read().unwrap().is_some() {
        frames += 1;
    }
    assert_eq!(frames, 3);
}

#[test]
fn one_far_backward_audio_pts_does_not_delay_the_track() {
    let durs = repaired_durs(&[10_000, 10_032, 10_064, 2_000, 10_128, 10_160]);
    assert_eq!(durs, [1536; 6]);
    // Two damaged times in a row, first back and then ahead.
    let durs = repaired_durs(&[100_000, 100_032, 10_000, 190_096, 100_128, 100_160]);
    assert_eq!(durs, [1536; 6]);
}

#[test]
fn a_damaged_audio_time_far_ahead_adds_no_time() {
    for times in [
        [0, 32, 64, 3_600_096, 128, 160, 192],
        [0, 32, 64, 3_600_096, 3_600_128, 160, 192],
    ] {
        let durs = repaired_durs(&times);
        assert_eq!(durs, [1536; 7], "{times:?}");
    }
}

#[test]
fn audio_times_round_to_the_nearest_tick() {
    let samples: Vec<Sample> = [0, 10_666_667, 21_333_333, 32_000_000, 42_666_667]
        .into_iter()
        .map(|pts_ns| Sample {
            offset: 0,
            size: 1,
            pts_ns,
            keyframe: true,
        })
        .collect();
    assert_eq!(audio_sample_durations(&samples, 48_000), [512; 5]);
}

#[test]
fn pack_language_writes_the_terminology_code() {
    assert_eq!(pack_language("fre"), pack_language("fra"));
    assert_eq!(pack_language("ger"), pack_language("deu"));
    assert_ne!(pack_language("fra"), [0x55, 0xC4]);
}

// 24 fps, and display numbers in decode order.
const PICTURE_NS: i64 = 41_666_667;
const DECODE_ORDER: [i64; 22] = [
    0, 3, 1, 2, 6, 4, 5, 9, 7, 8, 12, 10, 11, 15, 13, 14, 18, 16, 17, 21, 19, 20,
];

// Every stored picture sits in its own slot, and the track ends after the last one.
fn assert_pictures_in_place(samples: &[Sample], what: &str) {
    let got: Vec<i64> = samples.iter().map(|s| s.pts_ns).collect();
    assert_eq!(got.len(), DECODE_ORDER.len(), "{what}");
    for (pts, n) in got.iter().zip(DECODE_ORDER) {
        assert!((pts - n * PICTURE_NS).abs() < 1_000_000, "{what}: {got:?}");
    }
    let timing = VideoTiming::derive(samples);
    assert_eq!(timing.timescale, 24, "{what}");
    assert_eq!(timing.presentation_end(), 22, "{what}");
}

#[test]
fn a_damaged_picture_time_takes_its_free_slot() {
    // A reference picture and a B picture, each read an hour ahead.
    for damaged in [15, 10] {
        let t = title(vec![hevc_video()], vec![Some(vec![1, 2, 3, 4])]);
        let mut s = Mp4Sink::create(std::io::Cursor::new(Vec::new()), &t).unwrap();
        for n in DECODE_ORDER {
            let hour = if n == damaged { 3_600_000_000_000 } else { 0 };
            s.write(&frame(0, n * PICTURE_NS + hour, n == 0, nal(8, 0xAB)))
                .unwrap();
        }
        s.finish().unwrap();
        assert_pictures_in_place(&s.tracks[0].samples, &format!("picture {damaged}"));
    }
}

fn sample_at(pts_ns: i64) -> Sample {
    Sample {
        offset: 0,
        size: 1,
        pts_ns,
        keyframe: pts_ns == 0,
    }
}

// A still held for 12 s, with B pictures coded after the picture that ends it.
#[test]
fn a_real_gap_with_b_pictures_across_it_is_kept() {
    let order: [i64; 16] = [0, 3, 1, 2, 6, 4, 5, 9, 7, 8, 300, 10, 11, 303, 301, 302];
    let mut samples = order.map(|n| sample_at(n * PICTURE_NS));
    repair_far_pictures(&mut samples);
    assert_eq!(samples.map(|s| s.pts_ns), order.map(|n| n * PICTURE_NS));
}

// 2:3 pulldown: pictures last 2 and 3 fields in turn. The free slot is the missing picture's.
#[test]
fn a_damaged_picture_among_pulldown_steps_takes_its_own_slot() {
    let field = |n: i64| n * 1_001_000_000_000 / 60_000;
    let mut fields: Vec<i64> = (0..120).map(|n| n / 2 * 5 + n % 2 * 2).collect();
    // Two more short steps, so that the short one is the rate found.
    fields.extend([fields[119] + 2, fields[119] + 4]);
    let mut samples: Vec<Sample> = fields.iter().map(|&n| sample_at(field(n))).collect();
    samples[80].pts_ns += 3_600_000_000_000;
    repair_far_pictures(&mut samples);
    let off = samples[80].pts_ns - field(fields[80]);
    assert!(off.abs() <= field(1) + 1, "off by {off} ns");
}

// A Blu-ray title places by its clip marks, so a damaged time inside them arrives as is.
#[test]
fn a_damaged_picture_time_inside_the_clip_marks_takes_its_free_slot() {
    let mut t = title(vec![hevc_video()], vec![Some(vec![1, 2, 3, 4])]);
    t.clips = vec![crate::disc::Clip {
        marks_on_pes_clock: true,
        feed_span: Some((0, 1 << 20)),
        clip_id: "00000".into(),
        in_time: 100 * 45_000,
        out_time: 300 * 45_000,
        duration_secs: 200.0,
        source_packets: 0,
    }];
    let mut s = Mp4Sink::create(std::io::Cursor::new(Vec::new()), &t).unwrap();
    for (byte, n) in DECODE_ORDER.into_iter().enumerate() {
        let off = if n == 10 { 50_000_000_000 } else { 0 };
        let mut f = frame(
            0,
            100_000_000_000 + n * PICTURE_NS + off,
            n == 0,
            nal(8, 0xAB),
        );
        f.source = Some(crate::pes::SourcePos::at_byte(byte as u64));
        s.write(&f).unwrap();
    }
    s.finish().unwrap();
    assert_pictures_in_place(&s.tracks[0].samples, "inside the marks");
}

// A video keyframe at 100 s, then 400 AC-3 frames from `start_ns`, frame 300 at `bad_ns`.
fn audio_with_one_bad_time(start_ns: i64, bad_ns: i64) -> Mp4Sink<std::io::Cursor<Vec<u8>>> {
    let mut t = title(
        vec![hevc_video(), audio(Codec::Ac3, "eng")],
        vec![Some(vec![1, 2, 3, 4]), None],
    );
    t.clips = vec![crate::disc::Clip {
        marks_on_pes_clock: true,
        feed_span: Some((0, 1 << 20)),
        clip_id: "00000".into(),
        in_time: 100 * 45_000,
        out_time: 300 * 45_000,
        duration_secs: 200.0,
        source_packets: 0,
    }];
    let mut s = Mp4Sink::create(std::io::Cursor::new(Vec::new()), &t).unwrap();
    let mut key = frame(0, 100_000_000_000, true, nal(8, 0xAB));
    key.source = Some(crate::pes::SourcePos::at_byte(0));
    s.write(&key).unwrap();
    for n in 0..400u32 {
        let pts = if n == 300 {
            bad_ns
        } else {
            start_ns + i64::from(n) * 32_000_000
        };
        let mut f = frame(1, pts, true, ac3_frame());
        f.source = Some(crate::pes::SourcePos::at_byte(u64::from(n) + 1));
        s.write(&f).unwrap();
    }
    s
}

#[test]
fn one_audio_time_damaged_backward_does_not_delay_the_track() {
    const S: i64 = 1_000_000_000;
    for (start, bad) in [(100 * S, 105 * S), (105 * S, 101 * S)] {
        let mut s = audio_with_one_bad_time(start, bad);
        s.finish().unwrap();
        let durs = audio_sample_durations(&s.tracks[1].samples, 48_000);
        assert_eq!(durs, vec![1536; 400], "{start} {bad}");
        assert_eq!(start_delays_ns(&s.tracks), vec![0, start - 100 * S]);
    }
}

// As `a_damaged_picture_among_pulldown_steps_takes_its_own_slot`, with no step to spare.
#[test]
fn a_damaged_picture_in_even_pulldown_takes_its_own_slot() {
    let field = |n: i64| n * 1_001_000_000_000 / 60_000;
    let fields: Vec<i64> = (0..120).map(|n| n / 2 * 5 + n % 2 * 2).collect();
    for damaged in [80, 81] {
        let mut samples: Vec<Sample> = fields.iter().map(|&n| sample_at(field(n))).collect();
        samples[damaged].pts_ns += 3_600_000_000_000;
        repair_far_pictures(&mut samples);
        let off = samples[damaged].pts_ns - field(fields[damaged]);
        assert!(off.abs() <= field(1) + 2, "{damaged}: off by {off} ns");
    }
}

#[test]
fn replaced_timestamps_are_reported() {
    let t = title(vec![hevc_video()], vec![Some(vec![1, 2, 3, 4])]);
    let mut video = Mp4Sink::create(std::io::Cursor::new(Vec::new()), &t).unwrap();
    for n in DECODE_ORDER {
        let hour = if n == 15 { 3_600_000_000_000 } else { 0 };
        video
            .write(&frame(0, n * PICTURE_NS + hour, n == 0, nal(8, 0xAB)))
            .unwrap();
    }
    let audio = audio_with_one_bad_time(100_000_000_000, 105_000_000_000);
    for (mut sink, stream) in [(video, "0"), (audio, "1")] {
        let (result, events) = crate::testlog::capture(|| sink.finish());
        result.unwrap();
        let reports: Vec<_> = events
            .iter()
            .filter(|e| e.level == tracing::Level::WARN && e.field("samples") == Some("1"))
            .collect();
        assert_eq!(reports.len(), 1, "stream {stream}: {events:?}");
        assert_eq!(reports[0].field("stream"), Some(stream));
    }
}

#[test]
fn picture_times_far_apart_do_not_overflow_the_repair() {
    let far = -9_000_000_000_000_000_000;
    let mut samples = [far, 0, 20_000_000_000, 0].map(sample_at);
    repair_far_pictures(&mut samples);
}

// Steps of half the usual length are another rate, not pulldown.
#[test]
fn a_damaged_picture_after_a_part_at_double_rate_takes_its_own_slot() {
    let at = |n: i64| 20_000_000 * n.min(60) + 40_000_000 * (n - 60).max(0);
    let mut samples: Vec<Sample> = (0..160).map(|n| sample_at(at(n))).collect();
    samples[120].pts_ns += 3_600_000_000_000;
    repair_far_pictures(&mut samples);
    assert_eq!(samples[120].pts_ns, at(120));
}

#[test]
fn a_picture_smaller_than_its_bucket_states_its_own_size() {
    let small = muxed_geometry(Resolution::R1080p, None, avcc_of(80, 45));
    assert_eq!(small, ((1280, 720), (1280, 720), None));
    // 1440x1088: 1080 lines, squeezed in width.
    let squeezed = muxed_geometry(Resolution::R1080p, None, avcc_of(90, 68));
    assert_eq!(squeezed, ((1920, 1080), (1440, 1080), Some((4, 3))));
}

// AAC frames are 1024 samples: counting them as 1536 left the hole too small for `moov`.
#[test]
fn estimate_reserve_holds_the_tables_of_a_long_aac_title() {
    let mut t = title(
        vec![
            hevc_video(),
            audio(Codec::Aac, "eng"),
            audio(Codec::Aac, "eng"),
        ],
        vec![],
    );
    t.duration_secs = 10_800.0;
    assert_eq!(estimate_reserve(&t, &[0, 1, 2]), 33_554_432);
}

#[test]
fn audio_tracks_are_alternates_of_one_another() {
    let group = |audio| {
        let b = build_tkhd(1, 0, 0, 0, audio);
        u16::from_be_bytes([b[54], b[55]])
    };
    assert_eq!((group(false), group(true)), (0, 1));
}

#[test]
fn whole_macroblock_lines_are_not_picture_lines() {
    let hd = muxed_geometry(Resolution::R1080p, Some((16, 9)), avcc_of(120, 68));
    assert_eq!(hd, ((1920, 1080), (1920, 1080), None));
    let uhd = muxed_geometry(Resolution::R2160p, Some((16, 9)), avcc_of(240, 136));
    assert_eq!(uhd, ((3840, 2160), (3840, 2160), None));
}

// Marks on under half of the clip's file: more is dropped than kept, and the mux is whole.
#[test]
fn a_half_shown_clip_finishes() {
    let mut t = two_clip_title();
    t.clips.truncate(1);
    t.clips[0].out_time = 130 * 45_000;
    let mut s = Mp4Sink::create(std::io::Cursor::new(Vec::new()), &t).unwrap();
    for i in 0..=200 {
        s.write(&frame(0, i * 1_000_000_000, true, nal(8, 1)))
            .unwrap();
    }
    s.finish().expect("finishes");
}

// A 1920x1088 picture stated as 30:17 has square pixels on every coded line.
#[test]
fn a_picture_of_1088_lines_keeps_them() {
    let whole = muxed_geometry(Resolution::R1080p, Some((30, 17)), avcc_of(120, 68));
    assert_eq!(whole, ((1920, 1088), (1920, 1088), None));
}

// ISO/IEC 14496-12 8.3.2: the audio tracks share one alternate_group, video is in none.
#[test]
fn audio_tracks_share_an_alternate_group() {
    let t = title(
        vec![
            hevc_video(),
            audio(Codec::Ac3, "eng"),
            audio(Codec::Ac3, "fra"),
        ],
        vec![Some(vec![1, 2, 3, 4]), None, None],
    );
    let mut s = Mp4Sink::create(std::io::Cursor::new(Vec::new()), &t).unwrap();
    s.write(&frame(0, 0, true, nal(8, 1))).unwrap();
    s.write(&frame(1, 0, true, ac3_frame())).unwrap();
    s.write(&frame(2, 0, true, ac3_frame())).unwrap();
    let groups: Vec<[u8; 2]> = (s.tracks.iter())
        .map(|track| {
            let (trak, _) = build_trak_at(track, 0);
            let tkhd = box_at(&trak[8..], &[b"tkhd"]).expect("tkhd");
            [tkhd[46], tkhd[47]]
        })
        .collect();
    assert_eq!(groups, [[0, 0], [0, 1], [0, 1]]);
}

// One rule for a picture of 1088 lines, whatever the container.
#[test]
fn square_1088_lines_are_kept_by_every_writer() {
    let settled = |aspect| {
        let DiscStream::Video(mut v) = hevc_video() else {
            unreachable!("hevc_video builds a video stream")
        };
        v.codec = Codec::H264;
        v.resolution = Resolution::R1080p;
        v.display_aspect = Some(aspect);
        crate::mux::decode_ts::settled_picture(&v, &avcc_of(120, 68))
    };
    assert_eq!(settled((30, 17)), Some(((1920, 1088), (30, 17))));
    assert_eq!(settled((16, 9)), Some(((1920, 1080), (16, 9))));
}

#[test]
fn video_ahead_of_the_first_keyframe_is_said() {
    let run = |keys: &[bool]| {
        let t = title(vec![hevc_video()], vec![Some(vec![1, 2, 3, 4])]);
        let mut s = Mp4Sink::create(std::io::Cursor::new(Vec::new()), &t).unwrap();
        for (i, &key) in keys.iter().enumerate() {
            let pts = i as i64 * 40_000_000;
            s.write(&frame(0, pts, key, nal(8, 1))).unwrap();
        }
        let (result, events) = crate::testlog::capture(|| s.finish());
        result.expect("finishes");
        events
            .iter()
            .filter(|e| e.level == tracing::Level::WARN)
            .filter(|e| e.message().contains("before the first keyframe"))
            .map(|e| e.field("dropped").map(str::to_string))
            .collect::<Vec<_>>()
    };
    assert_eq!(run(&[false, false, true]), [Some("2".to_string())]);
    assert!(run(&[true]).is_empty());
}

// The sample sizes and the units counted of an HEVC mux of `(milliseconds, keyframe, data)`.
fn stored_video(frames: Vec<(i64, bool, Vec<u8>)>) -> (Vec<u32>, u64) {
    let t = title(vec![hevc_video()], vec![Some(vec![1, 2, 3, 4])]);
    let mut s = Mp4Sink::create(std::io::Cursor::new(Vec::new()), &t).unwrap();
    let flush = crate::io::FlushProgress::default();
    s.set_flush(flush.clone());
    for (ms, key, data) in frames {
        s.write(&frame(0, ms * 1_000_000, key, data)).unwrap();
    }
    s.finish().unwrap();
    let sizes = s.tracks[0].samples.iter().map(|x| x.size).collect();
    (sizes, flush.lost())
}

#[test]
fn a_damaged_video_unit_is_not_stored_as_good() {
    let mut cut = nal(16, 5);
    cut.extend_from_slice(&[0, 0, 0, 9, 0x41]);
    let units = [
        (true, nal(64, 1)),
        (false, vec![0xFF; 32]),
        (false, nal(48, 2)),
        (true, vec![0; 64]),
        (false, nal(40, 3)),
        (false, nal(40, 3)),
        (true, nal(56, 4)),
        (false, cut),
    ];
    let frames = units
        .into_iter()
        .enumerate()
        .map(|(i, (key, data))| (i as i64 * 40, key, data))
        .collect();
    assert_eq!(stored_video(frames), (vec![64, 48, 56, 16], 5));
}

// A keyframe that is no IDR takes no leading picture that predicts from a lost GOP.
#[test]
fn leading_pictures_behind_a_lost_keyframe_are_not_stored() {
    // One HEVC NAL of type `t`, `len` bytes with its length prefix.
    let unit = |t: u8, len: usize| {
        let mut u = nal(len, 1);
        u[4] = t << 1;
        u
    };
    let run = |key: u8| {
        stored_video(vec![
            (0, true, vec![0; 64]),
            (1000, true, unit(key, 24)),
            (960, false, unit(9, 32)),
            (1040, false, unit(1, 40)),
        ])
    };
    assert_eq!(run(21), (vec![24, 40], 2));
    assert_eq!(run(19), (vec![24, 32, 40], 1));
}

#[test]
fn fit_report_tells_text_subtitles_from_bitmap_ones() {
    let sub = |codec| {
        let mut s = subtitle();
        if let DiscStream::Subtitle(s) = &mut s {
            s.codec = codec;
        }
        s
    };
    let t = title(
        vec![
            hevc_video(),
            sub(Codec::Srt),
            sub(Codec::Unknown(0)),
            sub(Codec::DvdSub),
            sub(Codec::Pgs),
        ],
        vec![Some(vec![1, 2, 3]), None, None, None, None],
    );
    let (text, bitmap) = (SkipReason::UnmappableSubtitle, SkipReason::BitmapSubtitle);
    assert_eq!(
        fit_report(&t).skipped,
        vec![(1, text), (2, text), (3, bitmap), (4, bitmap)]
    );
}

// The core header names the core's bit rate only; a `dtsh` track declares what it holds.
#[test]
fn a_dts_hd_track_declares_its_measured_rate() {
    let rates = |hd: bool| {
        let mut au = vec![
            0x7F, 0xFE, 0x80, 0x01, 0x00, 0x3C, 0x05, 0xF2, 0x77, 0x00, 0x02, 0x00,
        ];
        au.resize(96, 0);
        if hd {
            au.extend_from_slice(&[0x64, 0x58, 0x20, 0x25]);
            au.resize(2000, 0);
        }
        let t = title(
            vec![hevc_video(), audio(Codec::DtsHdMa, "eng")],
            vec![Some(vec![1, 2, 3, 4]), None],
        );
        let mut s = Mp4Sink::create(std::io::Cursor::new(Vec::new()), &t).unwrap();
        s.write(&frame(0, 0, true, nal(800, 0xAB))).unwrap();
        for i in 0..100i64 {
            let pts = i * 512 * 1_000_000_000 / 48_000;
            s.write(&frame(1, pts, true, au.clone())).unwrap();
        }
        s.finish().unwrap();
        let buf = s.writer.into_inner();
        let at = buf.windows(4).position(|w| w == b"ddts").unwrap();
        let be = |i: usize| u32::from_be_bytes(buf[i..i + 4].try_into().unwrap());
        (be(at + 8), be(at + 12))
    };
    let (max, avg) = rates(true);
    assert_eq!(max, 0, "the maximum is unknown");
    assert!(avg.abs_diff(1_500_000) <= 15_000, "{avg}");
    assert_eq!(rates(false), (72_000, 72_000));
}
