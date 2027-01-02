use super::*;
use crate::bytes::{be16, be32, be64};
use packetizer::SourcePos;
use packetizer::decode_ts::test_es::{H264Sps, avcc};
use packetizer::test_util::{dolby::ac3_frame_5_1, dts::make_dts_core, pes_frame};
use titles::test_util::{audio_stream, clip, subtitle_stream, video_stream};
use titles::{
    AudioStream, ColorSpace, FrameRate, HdrFormat, MeasuredCicp, Resolution, SampleRate,
    VideoStream,
};

type Out = io::Cursor<Vec<u8>>;

const MS: i64 = 1_000_000;
const HOUR: i64 = 3_600 * NS;

fn main_video() -> VideoStream {
    VideoStream {
        resolution: Resolution::R2160p,
        hdr: HdrFormat::Hdr10,
        color_space: ColorSpace::Bt2020,
        ..video_stream(0x1011, Codec::Hevc)
    }
}

fn audio(codec: Codec) -> DiscStream {
    DiscStream::Audio(audio_stream(0x1100, codec))
}

// A title of these streams, each with its codec configuration.
fn title_of(streams: Vec<(DiscStream, Option<Vec<u8>>)>) -> DiscTitle {
    let mut t = DiscTitle::empty();
    (t.streams, t.codec_privates) = streams.into_iter().unzip();
    t
}

// The main video and audio tracks of these codecs.
fn title_with(codecs: &[Codec]) -> DiscTitle {
    let mut streams = vec![(DiscStream::Video(main_video()), Some(vec![1, 2, 3, 4]))];
    streams.extend(codecs.iter().map(|&c| (audio(c), None)));
    title_of(streams)
}

// As `title_with`, placed by the marks of one clip, 100 s to 300 s.
fn marked_title(codecs: &[Codec]) -> DiscTitle {
    let mut t = title_with(codecs);
    t.clips = vec![titles::Clip {
        feed_span: Some((0, 1 << 20)),
        ..clip("00000", 100 * 45_000, 300 * 45_000)
    }];
    t
}

fn sink(t: &DiscTitle) -> Mp4Sink<Out> {
    Mp4Sink::create(Out::default(), t).unwrap()
}

fn mux(t: &DiscTitle, frames: impl IntoIterator<Item = Frame>) -> Mp4Sink<Out> {
    let mut s = sink(t);
    for f in frames {
        s.write(&f).unwrap();
    }
    s.finish().unwrap();
    s
}

fn refused(t: &DiscTitle) -> Error {
    let err = Mp4Sink::create(Out::default(), t).err().expect("refused");
    err.downcast().unwrap()
}

// What a successful `finish` warns of.
fn warnings(s: &mut Mp4Sink<Out>) -> Vec<crate::testlog::CapturedEvent> {
    let (result, mut events) = crate::testlog::capture(|| s.finish());
    result.unwrap();
    events.retain(|e| e.level == tracing::Level::WARN);
    events
}

// A `len`-byte unit holding one whole length-prefixed NAL of `fill` bytes.
pub(crate) fn nal(len: usize, fill: u8) -> Vec<u8> {
    let mut unit = ((len - 4) as u32).to_be_bytes().to_vec();
    unit.resize(len, fill);
    unit
}

fn picture(pts: i64, key: bool) -> Frame {
    pes_frame(0, pts, key, nal(16, 0xAB))
}

fn ac3(track: usize, pts: i64) -> Frame {
    pes_frame(track, pts, true, ac3_frame_5_1())
}

fn samples(pts: &[i64]) -> Vec<Sample> {
    let sample = |&pts_ns: &i64| Sample {
        offset: 0,
        size: 1,
        pts_ns,
        keyframe: true,
    };
    pts.iter().map(sample).collect()
}

fn at_ms(ms: &[i64]) -> Vec<Sample> {
    samples(&ms.iter().map(|ms| ms * MS).collect::<Vec<_>>())
}

fn times(samples: &[Sample]) -> Vec<i64> {
    samples.iter().map(|s| s.pts_ns).collect()
}

fn track(media: Media, track_id: u32, pts: &[i64]) -> Track {
    let (codec, audio_entry) = match media {
        Media::Video => (Codec::Hevc, None),
        Media::Audio => (Codec::Ac3, Some(vec![0x0B, 0x77])),
    };
    Track {
        media,
        track_id,
        stream_idx: 0,
        codec,
        codec_private: vec![1],
        width: 16,
        height: 16,
        aspect: None,
        colr: None,
        dolby_vision: false,
        language: LANG_UND,
        audio_entry,
        audio_timescale: 48_000,
        samples: samples(pts),
    }
}

// Type and payload of the boxes that tile `buf`.
fn boxes(mut buf: &[u8]) -> Vec<([u8; 4], &[u8])> {
    let mut out = Vec::new();
    while !buf.is_empty() {
        let (size, header) = match be32(buf, 0) {
            1 => (be64(buf, 8) as usize, 16),
            size => (size as usize, 8),
        };
        out.push((be32(buf, 4).to_be_bytes(), &buf[header..size]));
        buf = &buf[size..];
    }
    out
}

// The payload of the first box at `path`, one level per element.
fn box_at<'a>(mut buf: &'a [u8], path: &[&[u8; 4]]) -> Option<&'a [u8]> {
    for &want in path {
        buf = boxes(buf).into_iter().find(|(kind, _)| kind == want)?.1;
    }
    Some(buf)
}

fn trak_count(file: &[u8]) -> usize {
    let moov = box_at(file, &[b"moov"]).expect("moov");
    let traks = boxes(moov).into_iter().filter(|(kind, _)| kind == b"trak");
    traks.count()
}

// ── the plan ─────────────────────────────────────────────────────────────

#[test]
fn fit_report_takes_the_audio_mp4_can_describe_and_no_subtitle() {
    let unmapped = Some(SkipReason::UnmappableAudio);
    let text = Some(SkipReason::UnmappableSubtitle);
    let bitmap = Some(SkipReason::BitmapSubtitle);
    let sub = |codec| DiscStream::Subtitle(subtitle_stream(0x1200, codec));
    let rows = [
        (DiscStream::Video(main_video()), Some(vec![1, 2, 3]), None),
        (audio(Codec::TrueHd), None, unmapped),
        (audio(Codec::Lpcm), None, unmapped),
        (audio(Codec::Ac3), None, None),
        (audio(Codec::Ac3Plus), None, None),
        (audio(Codec::Dts), None, None),
        (audio(Codec::DtsHdMa), None, None),
        (audio(Codec::DtsHdHr), None, None),
        (audio(Codec::Mp2), None, None),
        (audio(Codec::Mp3), None, None),
        (audio(Codec::Aac), Some(vec![0x11, 0x90]), None),
        // No configuration, and one that leaves the channels to a PCE.
        (audio(Codec::Aac), None, unmapped),
        (audio(Codec::Aac), Some(vec![0x11, 0x80]), unmapped),
        (sub(Codec::Srt), None, text),
        (sub(Codec::Unknown(0)), None, text),
        (sub(Codec::DvdSub), None, bitmap),
        (sub(Codec::Pgs), None, bitmap),
        // One video track to a file, whatever the title calls it.
        (
            DiscStream::Video(video_stream(0x1012, Codec::H264)),
            Some(vec![1]),
            Some(SkipReason::SecondaryVideo),
        ),
    ];
    let (mut streams, mut included, mut skipped) = (Vec::new(), Vec::new(), Vec::new());
    for (i, (stream, private, why)) in rows.into_iter().enumerate() {
        streams.push((stream, private));
        match why {
            None => included.push(i),
            Some(why) => skipped.push((i, why)),
        }
    }
    assert_eq!(
        fit_report(&title_of(streams)),
        FitReport { included, skipped }
    );
}

// Each title ends with an AC-3 track, which makes no file on its own.
#[test]
fn a_title_needs_a_main_video_mp4_carries() {
    let (unmapped, second) = (SkipReason::UnmappableVideo, SkipReason::SecondaryVideo);
    let (main, pip) = (false, true);
    for (videos, skipped) in [
        (vec![], vec![]),
        (vec![(Codec::Vc1, main)], vec![(0, unmapped)]),
        (
            vec![(Codec::Vc1, main), (Codec::H264, pip)],
            vec![(0, unmapped), (1, second)],
        ),
    ] {
        let video = |(codec, secondary)| {
            let v = VideoStream {
                codec,
                secondary,
                ..main_video()
            };
            (DiscStream::Video(v), Some(vec![1, 2, 3, 4]))
        };
        let included = vec![videos.len()];
        let mut streams: Vec<_> = videos.into_iter().map(video).collect();
        streams.push((audio(Codec::Ac3), None));
        let t = title_of(streams);
        assert_eq!(fit_report(&t), FitReport { included, skipped });
        assert_eq!(refused(&t), Error::NoVideoTrack);
    }
}

#[test]
fn a_lone_secondary_video_is_still_the_main_video() {
    let v = VideoStream {
        secondary: true,
        ..main_video()
    };
    let t = title_of(vec![(DiscStream::Video(v), None)]);
    assert_eq!(fit_report(&t).included, [0]);
}

// ISO/IEC 14496-12 mandates width and height: no 0x0 track is written.
#[test]
fn a_video_of_unknown_size_is_refused() {
    let v = VideoStream {
        resolution: Resolution::Unknown,
        ..main_video()
    };
    let t = title_of(vec![(DiscStream::Video(v), Some(vec![1, 2, 3]))]);
    assert_eq!(refused(&t), Error::UnknownResolution);
}

// ── what becomes of the tracks ───────────────────────────────────────────

// An MPEG-2 multichannel extension track is only declared (IFO coding mode 3) until its
// `0xD0|n` packets arrive.
#[test]
fn mp2_extension_is_reported_only_once_its_packets_arrive() {
    let mut t = title_with(&[Codec::Mp2]);
    t.streams[1] = DiscStream::Audio(AudioStream {
        label: titles::MP2_EXTENSION_LABEL.into(),
        ..audio_stream(0x00D0, Codec::Mp2)
    });
    assert!(fit_report(&t).skipped.is_empty());
    let quiet = mux(&t, [picture(0, true)]);
    assert!(quiet.undelivered_streams().is_empty());

    let packet = || pes_frame(1, 0, true, vec![0x7F, 0xF0, 0x00]);
    let s = mux(&t, [picture(0, true), packet(), packet()]);
    assert_eq!(s.undelivered_streams(), [1]);
    assert_eq!(s.final_report().skipped, [(1, SkipReason::Mp2Extension)]);
}

// The codec fits, so the plan promises the track; only the frames show that nothing
// describes it. Their bytes still reach `mdat`.
#[test]
fn an_audio_track_no_frame_describes_is_dropped_and_reported() {
    let t = title_with(&[Codec::Ac3]);
    assert_eq!(fit_report(&t).included, [0, 1]);
    let junk = [0x5A; 64];
    let mut s = sink(&t);
    s.write(&picture(0, true)).unwrap();
    for pts in [0, 32 * MS] {
        s.write(&pes_frame(1, pts, true, junk.to_vec())).unwrap();
    }
    assert!(s.undelivered_streams().is_empty(), "decided at finish");
    s.finish().unwrap();
    assert_eq!(s.undelivered_streams(), [1]);
    let report = FitReport {
        included: vec![0],
        skipped: vec![(1, SkipReason::UndescribableAudio)],
    };
    assert_eq!(s.final_report(), report);
    let buf = s.writer.into_inner();
    assert_eq!(trak_count(&buf), 1);
    assert!(buf.windows(junk.len()).any(|w| w == junk));
}

// ISO/IEC 14496-12 §8.2.2: above every track_ID in use, not one more than their count.
#[test]
fn next_track_id_exceeds_the_ids_left_after_a_drop() {
    let t = title_with(&[Codec::Ac3, Codec::Ac3]);
    let s = mux(&t, [picture(0, true), ac3(2, 0), ac3(2, 32 * MS)]);
    assert_eq!(s.undelivered_streams(), [1]);
    assert_eq!(s.final_report().skipped, [(1, SkipReason::NoSamples)]);
    let ids: Vec<u32> = s.tracks.iter().map(|t| t.track_id).collect();
    assert_eq!(ids, [1, 3]);
    let buf = s.writer.into_inner();
    let mvhd = box_at(&buf, &[b"moov", b"mvhd"]).expect("mvhd");
    assert_eq!(be32(mvhd, mvhd.len() - 4), 4);
}

// A rate the title could not name is taken from the first frame.
#[test]
fn mp3_track_gets_an_entry_and_its_rate_from_the_first_frame() {
    let mut t = title_with(&[Codec::Mp3]);
    t.streams[1] = DiscStream::Audio(AudioStream {
        sample_rate: SampleRate::Unknown,
        ..audio_stream(0x1100, Codec::Mp3)
    });
    // MPEG-2 Layer III, 22.05 kHz, mono.
    let mp3 = |pts| pes_frame(1, pts, true, vec![0xFF, 0xF3, 0x90, 0xC4, 0, 0, 0, 0]);
    let s = mux(&t, [picture(0, true), mp3(0), mp3(26_122_449)]);
    assert!(s.undelivered_streams().is_empty());
    assert_eq!(s.tracks[1].audio_timescale, 22_050);
    assert!(s.tracks[1].audio_entry.is_some());
}

// ── layout of the file ───────────────────────────────────────────────────

#[test]
fn moov_goes_into_the_hole_ahead_of_mdat() {
    let frames = [
        pes_frame(0, 0, true, nal(800, 0xAB)),
        ac3(1, 0),
        pes_frame(0, 41_708_333, false, nal(400, 0xCD)),
        ac3(1, 32 * MS),
    ];
    let buf = mux(&title_with(&[Codec::Ac3]), frames).writer.into_inner();
    let top = boxes(&buf);
    let kinds: Vec<[u8; 4]> = top.iter().map(|b| b.0).collect();
    assert_eq!(kinds, [*b"ftyp", *b"moov", *b"free", *b"mdat"]);
    assert_eq!(top[3].1.len(), 800 + 400 + 2 * ac3_frame_5_1().len());
    assert_eq!(trak_count(&buf), 2);
}

#[test]
fn a_moov_larger_than_the_hole_goes_to_the_end() {
    use packetizer::FrameSource as _;
    let mut s = sink(&title_with(&[]));
    s.reserve = 16; // the `free` header on disk keeps its size
    for i in 0..3 {
        s.write(&picture(i * 40 * MS, i == 0)).unwrap();
    }
    let said = warnings(&mut s);
    assert!(
        said.iter().any(|e| e.message().contains("index")),
        "{said:?}"
    );
    let buf = s.writer.into_inner();
    let kinds: Vec<[u8; 4]> = boxes(&buf).iter().map(|b| b.0).collect();
    assert_eq!(kinds, [*b"ftyp", *b"free", *b"mdat", *b"moov"]);
    let mut rd = Mp4Reader::from_reader(io::Cursor::new(buf), "end".into()).unwrap();
    let mut frames = 0;
    while rd.read().unwrap().is_some() {
        frames += 1;
    }
    assert_eq!(frames, 3);
}

// No box is shorter than its 8-byte header.
#[test]
fn faststart_fits_zero_or_at_least_eight_bytes_only() {
    let fits: Vec<u64> = (0..=8).filter(|&gap| faststart_fits(gap)).collect();
    assert_eq!(fits, [0, 8]);
    assert!(faststart_fits(1_000_000));
}

#[test]
fn round_up_grain_saturates() {
    for (x, want) in [
        (1, 4 << 20),
        (4 << 20, 4 << 20),
        ((4 << 20) + 1, 8 << 20),
        (u64::MAX, u64::MAX),
    ] {
        assert_eq!(round_up_grain(x), want, "{x}");
    }
}

#[test]
fn the_reserve_follows_the_samples_a_title_can_have() {
    let hevc = || DiscStream::Video(main_video());
    let no_rate = DiscStream::Video(VideoStream {
        frame_rate: FrameRate::Unknown,
        ..main_video()
    });
    let sound = |codec, hz| {
        DiscStream::Audio(AudioStream {
            sample_rate: SampleRate::from_hz(hz),
            ..audio_stream(0x1100, codec)
        })
    };
    let mut nine = vec![hevc()];
    nine.extend((0..8).map(|_| audio(Codec::Ac3)));
    for (streams, secs, mib) in [
        (vec![hevc()], 0.0, 12), // the floor
        (vec![hevc(), audio(Codec::Ac3)], 7_200.0, 12),
        (nine, 7_200.0, 44),
        // The length at which 23.976 and 24 fps, for an unknown rate, round apart.
        (vec![hevc()], 78_700.0, 40),
        (vec![no_rate], 78_700.0, 44),
        // 512, 1536 and 1024 samples in a frame.
        (vec![audio(Codec::Dts)], 100_000.0, 184),
        (vec![audio(Codec::Ac3)], 100_000.0, 64),
        (vec![audio(Codec::Mp3)], 100_000.0, 84),
        // A DTS frame counts core samples, at most 48 kHz. An unknown rate counts as 48 kHz.
        (vec![sound(Codec::DtsHdMa, 96_000)], 100_000.0, 184),
        (vec![sound(Codec::Ac3, 0)], 100_000.0, 64),
        (
            vec![hevc(), audio(Codec::Aac), audio(Codec::Aac)],
            10_800.0,
            32,
        ),
        // The declared duration is untrusted.
        (vec![hevc()], 1e12, 256),
    ] {
        let included: Vec<usize> = (0..streams.len()).collect();
        let mut t = title_of(streams.into_iter().map(|s| (s, None)).collect());
        t.duration_secs = secs;
        let got = estimate_reserve(&t, &included);
        assert_eq!(got, mib << 20, "{secs} s of {included:?}");
    }
}

#[test]
fn build_ftyp_names_the_codec_specific_compatible_brand() {
    assert!(build_ftyp(Codec::Hevc).ends_with(b"hvc1"));
    assert!(build_ftyp(Codec::H264).ends_with(b"avc1"));
}

// ── the end of a mux ─────────────────────────────────────────────────────

#[test]
fn write_after_finish_is_rejected() {
    let mut s = mux(&title_with(&[]), [picture(0, true)]);
    let err = s.write(&picture(40 * MS, false)).unwrap_err();
    let err: packetizer::Error = err.downcast().unwrap();
    assert_eq!(err, packetizer::Error::Closed);
}

// An output that is full once it took `left` more bytes.
struct Full {
    out: Out,
    left: usize,
}

impl Write for Full {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let n = buf.len().min(self.left);
        if n == 0 && !buf.is_empty() {
            return Err(io::ErrorKind::StorageFull.into());
        }
        self.left -= n;
        self.out.write(&buf[..n])
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl Seek for Full {
    fn seek(&mut self, to: SeekFrom) -> io::Result<u64> {
        self.out.seek(to)
    }
}

// Part of a sample may be in the file: everything behind it would be at a wrong offset.
#[test]
fn nothing_is_written_after_a_failed_write() {
    let left = usize::MAX;
    let out = Full {
        out: Out::default(),
        left,
    };
    let mut s = Mp4Sink::create(out, &title_with(&[])).unwrap();
    s.write(&picture(0, true)).unwrap();
    s.writer.left = 7;
    s.write(&picture(40 * MS, false)).unwrap_err();
    s.writer.left = left;
    for late in [s.write(&picture(80 * MS, false)), s.finish()] {
        let err: packetizer::Error = late.unwrap_err().downcast().unwrap();
        assert_eq!(err, packetizer::Error::Closed);
    }
}

// Two adjacent clips covering 100 s..300 s, in 45 kHz ticks.
fn two_clip_title() -> DiscTitle {
    let mut t = title_with(&[]);
    t.clips = vec![
        clip("00000", 100 * 45_000, 200 * 45_000),
        clip("00001", 200 * 45_000, 300 * 45_000),
    ];
    t
}

// Two frames lie before the first IN mark; the others are at `inside`.
#[test]
fn a_seam_plan_that_drops_the_title_fails_also_on_retry() {
    let run = |inside: &[i64]| {
        let mut s = sink(&two_clip_title());
        for &pts in [0, NS].iter().chain(inside) {
            s.write(&picture(pts, true)).unwrap();
        }
        let mut failure = || -> packetizer::Error { s.finish().unwrap_err().downcast().unwrap() };
        let first = failure();
        assert_eq!(failure(), packetizer::Error::Closed);
        first
    };
    assert_eq!(run(&[]), packetizer::Error::NothingWritten);
    let most = run(&[150 * NS]);
    assert!(matches!(most, packetizer::Error::MostDropped { .. }));
}

// Marks on under half of the clip's file: more is dropped than kept, and the mux is whole.
#[test]
fn a_half_shown_clip_finishes() {
    let mut t = two_clip_title();
    t.clips.truncate(1);
    t.clips[0].out_time = 130 * 45_000;
    mux(&t, (0..=200).map(|i| picture(i * NS, true)));
}

// ── colour, language and picture size ────────────────────────────────────

// (primaries, transfer, matrix, full range) in the `colr` of the sample entry.
fn colr_of(v: &VideoStream) -> Option<(u16, u16, u16, bool)> {
    let colr = video_colr(&DiscStream::Video(v.clone()));
    let stsd = build_visual_stsd(Codec::Hevc, &[0; 8], 1920, 1080, colr, None);
    let entry = box_at(&stsd[16..], &[b"hvc1"]).expect("hvc1");
    let p = box_at(&entry[78..], &[b"colr"])?;
    assert_eq!(&p[..4], b"nclx");
    Some((be16(p, 4), be16(p, 6), be16(p, 8), p[10] & 0x80 != 0))
}

// Code points of ITU-T H.273, from the resolver every container shares.
#[test]
fn colr_carries_the_shared_colour_code_points() {
    let video = |color_space, hdr| VideoStream {
        color_space,
        hdr,
        ..main_video()
    };
    let hlg = video(ColorSpace::Bt2020, HdrFormat::Hlg);
    assert_eq!(colr_of(&hlg), Some((9, 18, 9, false)));
    let pal = video(ColorSpace::Bt470bg, HdrFormat::Sdr);
    assert_eq!(colr_of(&pal), Some((5, 5, 5, false)));
    // An absent box means "unspecified".
    let unknown = video(ColorSpace::Unknown, HdrFormat::Hdr10);
    assert_eq!(colr_of(&unknown), None);
    let measured = VideoStream {
        measured_cicp: Some(MeasuredCicp {
            primaries: 9,
            transfer: 16,
            matrix: 10,
            range: 2,
        }),
        ..unknown
    };
    assert_eq!(colr_of(&measured), Some((9, 16, 10, true)));

    use ColorSpace::{Bt470bg, Bt709, Bt2020, Smpte170m};
    use HdrFormat::{DolbyVision, Hdr10, Hdr10Plus, Hlg, Sdr};
    for cs in [Bt709, Bt2020, Bt470bg, Smpte170m] {
        for hdr in [Sdr, Hdr10, Hdr10Plus, Hlg, DolbyVision] {
            let v = video(cs, hdr);
            let (m, t, p, range) = titles::cicp::cicp_for_video(&v);
            let want = (p.into(), t.into(), m.into(), range == 2);
            assert_eq!(colr_of(&v), Some(want), "{cs:?} / {hdr:?}");
        }
    }
}

// MP4 has no place in this writer for what a player needs to show it as Dolby Vision.
#[test]
fn a_dolby_vision_picture_is_said_to_be_written_without_its_signal() {
    for (hdr, want) in [(HdrFormat::DolbyVision, 1), (HdrFormat::Hdr10, 0)] {
        let video = DiscStream::Video(VideoStream {
            hdr,
            ..main_video()
        });
        let title = title_of(vec![(video, Some(vec![1]))]);
        // Not for a trial over no file, which never gets to `finish`.
        let (mut s, events) = crate::testlog::capture(|| sink(&title));
        assert!(!events.iter().any(|e| e.message().contains("Dolby Vision")));
        s.write(&picture(0, true)).unwrap();
        let events = warnings(&mut s);
        let said = (events.iter()).filter(|e| e.message().contains("Dolby Vision"));
        assert_eq!(said.count(), want, "{hdr:?}");
    }
}

#[test]
fn a_file_carries_the_colour_of_its_title() {
    let file = mux(&title_with(&[]), [picture(0, true)])
        .writer
        .into_inner();
    let path = [b"moov", b"trak", b"mdia", b"minf", b"stbl", b"stsd"];
    let stsd = box_at(&file, &path).expect("stsd");
    // BT.2020, PQ, BT.2020 non-constant, limited.
    let colr = b"colrnclx\0\x09\0\x10\0\x09\0";
    assert!(stsd.windows(colr.len()).any(|w| w == colr));
}

#[test]
fn pack_language_packs_three_letters_or_und() {
    for (lang, want) in [
        ("bcd", [0x08, 0x64]), // (2 << 10) | (3 << 5) | 4
        ("eng", [0x15, 0xC7]),
        // Bibliographic codes as their terminology ones, "fra" and "deu".
        ("fre", [0x1A, 0x41]),
        ("ger", [0x10, 0xB5]),
        ("", [0x55, 0xC4]),
        ("en", [0x55, 0xC4]),
        ("engl", [0x55, 0xC4]),
        ("ENG", [0x55, 0xC4]),
        ("e1g", [0x55, 0xC4]),
    ] {
        assert_eq!(pack_language(lang), want, "{lang:?}");
    }
    assert_eq!(pack_language("fra"), pack_language("fre"));
    assert_eq!(pack_language("deu"), pack_language("ger"));
}

fn h264_video(resolution: Resolution, display_aspect: Option<(u32, u32)>) -> VideoStream {
    VideoStream {
        codec: Codec::H264,
        resolution,
        display_aspect,
        ..main_video()
    }
}

fn avcc_of(width_mbs: u32, height_map_units: u32) -> Vec<u8> {
    let sps = H264Sps {
        width_mbs,
        height_map_units,
        ..Default::default()
    };
    avcc(&sps.nal())
}

// Width and height in `tkhd` and then in the sample entry, and the `pasp`.
#[test]
fn a_track_states_its_coded_size_and_display_shape() {
    use Resolution::{R480p, R1080p, R2160p};
    let (wide, scope, square) = (Some((16, 9)), Some((12, 5)), Some((30, 17)));
    for (resolution, aspect, (mbs, rows), sizes, pasp) in [
        (R1080p, None, (120, 68), [1920, 1080, 1920, 1080], None),
        (R1080p, wide, (120, 68), [1920, 1080, 1920, 1080], None),
        (R2160p, wide, (240, 136), [3840, 2160, 3840, 2160], None),
        // Square pixels over every coded line: none is padding.
        (R1080p, square, (120, 68), [1920, 1088, 1920, 1088], None),
        (R1080p, scope, (120, 50), [1920, 800, 1920, 800], None),
        (R1080p, None, (80, 45), [1280, 720, 1280, 720], None),
        // 1080 lines, squeezed in width.
        (
            R1080p,
            None,
            (90, 68),
            [1920, 1080, 1440, 1080],
            Some([4, 3]),
        ),
        (R480p, wide, (45, 30), [853, 480, 720, 480], Some([32, 27])),
        // An unreadable SPS: the coded size is unknown, so the aspect is not applied.
        (R480p, wide, (0, 0), [720, 480, 720, 480], None),
    ] {
        let unreadable = mbs == 0;
        let private = if unreadable {
            vec![1, 2, 3]
        } else {
            avcc_of(mbs, rows)
        };
        let video = DiscStream::Video(h264_video(resolution, aspect));
        let t = title_of(vec![(video, Some(private))]);
        let buf = mux(&t, [picture(0, true)]).writer.into_inner();
        let trak = box_at(&buf, &[b"moov", b"trak"]).expect("trak");
        let tkhd = box_at(trak, &[b"tkhd"]).expect("tkhd");
        let stsd = box_at(trak, &[b"mdia", b"minf", b"stbl", b"stsd"]).expect("stsd");
        let entry = box_at(&stsd[8..], &[b"avc1"]).expect("avc1");
        let got = [
            be32(tkhd, 88) >> 16,
            be32(tkhd, 92) >> 16,
            be16(entry, 24).into(),
            be16(entry, 26).into(),
        ];
        let got_pasp = box_at(&entry[78..], &[b"pasp"]).map(|p| [be32(p, 0), be32(p, 4)]);
        assert_eq!((got, got_pasp), (sizes, pasp), "{resolution:?} {aspect:?}");
    }
}

// The rule of the other containers for a picture of 1088 lines is the one above.
#[test]
fn square_1088_lines_are_kept_by_every_writer() {
    for (aspect, lines) in [((30, 17), 1088), ((16, 9), 1080)] {
        let v = h264_video(Resolution::R1080p, Some(aspect));
        let settled = packetizer::picture::settled_picture(&v, &avcc_of(120, 68));
        assert_eq!(settled, Some(((1920, lines), aspect)));
    }
}

// ── video timing ─────────────────────────────────────────────────────────

#[test]
fn a_constant_rate_is_declared_as_its_exact_ratio() {
    for (step, want) in [
        (41_666_667, (24, 1)),
        (33_333_333, (30, 1)),
        (16_666_667, (60, 1)),
        (40_000_000, (25, 1)),
        (20_000_000, (50, 1)),
        (41_708_333, (24_000, 1001)),
        (33_366_667, (30_000, 1001)),
        (16_683_333, (60_000, 1001)),
    ] {
        let frames = (0..10).map(|i| picture(i * step, i == 0));
        let buf = mux(&title_with(&[]), frames).writer.into_inner();
        let mdia = box_at(&buf, &[b"moov", b"trak", b"mdia"]).expect("mdia");
        let mdhd = box_at(mdia, &[b"mdhd"]).expect("mdhd");
        let stts = box_at(mdia, &[b"minf", b"stbl", b"stts"]).expect("stts");
        assert_eq!((be32(mdhd, 20), be32(stts, 12)), want, "{step} ns");
    }
}

#[test]
fn detect_rate_needs_one_step_above_zero() {
    let unknown = (90_000, 3_003);
    let cases: [(&[i64], (u32, u32)); 6] = [
        (&[], unknown),
        (&[0], unknown),
        (&[0, 0], unknown),
        (&[0, 40], (25, 1)),
        (&[0, 0, 0, 40], (25, 1)),
        // 5 fps is near no standard rate.
        (&[0, 200, 400, 600], (90_000, 18_000)),
    ];
    for (ms, want) in cases {
        assert_eq!(detect_rate(&at_ms(ms)), want, "{ms:?}");
    }
}

// I-P-B-B in decode order, from 5 s on.
#[test]
fn composition_times_count_from_the_earliest_picture() {
    let timing = VideoTiming::derive(&at_ms(&[5_000, 5_120, 5_040, 5_080]));
    assert_eq!((timing.timescale, timing.sample_dur), (25, 1));
    assert_eq!(timing.cts, [0, 3, 1, 2]);
}

// A frame of two ticks: with one, a product and a quotient are the same.
#[test]
fn offsets_and_duration_count_in_frame_durations() {
    let timing = VideoTiming::new(25, 2, vec![0, 4, 2]);
    assert_eq!(timing.ctts(), [0, 2, -2]);
    assert_eq!(timing.total_duration(), 6);
}

#[test]
fn video_cts_rounds_to_nearest_tick() {
    let pts: Vec<i64> = (0..5).map(|i| i * 1001 * NS / 24_000).collect();
    let timing = VideoTiming::derive(&samples(&pts));
    assert_eq!(timing.timescale, 24_000);
    assert_eq!(timing.ctts(), [0; 5]);
}

#[test]
fn an_extreme_pts_span_does_not_overflow() {
    let timing = VideoTiming::derive(&samples(&[i64::MIN, i64::MAX]));
    assert_eq!(timing.cts.len(), 2);
}

#[test]
fn mixed_frame_durations_do_not_drift() {
    // 33.37 ms and 50.05 ms in turn.
    let at = |i: i64| i / 2 * 83_416_667 + i % 2 * 33_366_667;
    let pts: Vec<i64> = (0..1000).map(at).collect();
    let t = VideoTiming::derive(&samples(&pts));
    let secs = t.total_duration() as f64 / t.timescale as f64;
    assert!((secs - 41.708).abs() < 0.06, "{secs}");
    let limit = 2 * i64::from(t.sample_dur);
    assert!(t.ctts().iter().all(|&c| i64::from(c).abs() <= limit));
}

// ── track headers and edit lists ─────────────────────────────────────────

// ISO/IEC 14496-12 §8.3.2: the duration is in the movie timescale, and the audio tracks are
// alternates of one another while video is in no group.
#[test]
fn tkhd_states_movie_time_and_the_audio_group() {
    let audio = |id| track(Media::Audio, id, &[0, 32 * MS]);
    let video = track(Media::Video, 1, &[0, 40 * MS, 80 * MS, 120 * MS]);
    for (track, secs, ticks, group) in [
        (video, 0.16, 14_400, 0),
        (audio(2), 0.064, 5_760, 1),
        (audio(3), 0.064, 5_760, 1),
    ] {
        let (trak, end) = build_trak_at(&track, 0);
        let tkhd = box_at(&trak, &[b"trak", b"tkhd"]).expect("tkhd");
        let got = (end, be64(tkhd, 28), be16(tkhd, 46));
        assert_eq!(got, (secs, ticks, group), "track {}", track.track_id);
    }
}

// The `elst` of a track written with this delay, and where the track ends in seconds.
fn edit_list(t: &Track, delay: i64) -> (Option<Vec<u8>>, f64) {
    let (trak, end) = build_trak_at(t, delay);
    let elst = box_at(&trak, &[b"trak", b"edts", b"elst"]);
    (elst.map(<[u8]>::to_vec), end)
}

#[test]
fn a_later_starting_track_keeps_its_offset_through_an_empty_edit() {
    let tracks = [
        track(Media::Video, 1, &[40 * MS, 80 * MS]),
        track(Media::Audio, 2, &[0, 40 * MS]),
    ];
    assert_eq!(start_delays_ns(&tracks), [40 * MS, 0]);
    let e = edit_list(&tracks[0], 40 * MS).0.expect("elst");
    // Two entries of duration, media time and rate; media time -1 is the empty edit.
    let got = (be32(&e, 4), be64(&e, 8), be64(&e, 16), be64(&e, 36));
    assert_eq!(got, (2, 3_600, u64::MAX, 0));
    assert!(edit_list(&tracks[1], 0).0.is_none());
}

// Frames lost to a damaged span leave the last picture past the decode duration.
#[test]
fn edit_list_covers_the_last_frame_when_frames_were_lost() {
    let t = track(Media::Video, 1, &times(&at_ms(&[0, 40, 80, 120, 10_000])));
    let (elst, end) = edit_list(&t, 40 * MS);
    let segment = be64(&elst.expect("elst"), 28);
    assert!(segment >= 10 * u64::from(MOVIE_TIMESCALE), "{segment}");
    assert!(end >= 10.04, "{end}");
}

#[test]
fn start_delays_saturate_on_extreme_timestamps() {
    let tracks = [i64::MAX, i64::MIN].map(|pts| track(Media::Audio, 1, &[pts]));
    assert_eq!(start_delays_ns(&tracks), [i64::MAX, 0]);
}

// ── audio timing ─────────────────────────────────────────────────────────

#[test]
fn audio_durations_are_steps_rounded_to_ticks() {
    let durs = |samples: &[Sample]| audio_sample_durations(samples, 48_000);
    // The last sample repeats the one before; a lone one lasts 1/30 s.
    assert_eq!(durs(&at_ms(&[0, 32, 64])), [1536; 3]);
    assert_eq!(durs(&at_ms(&[0])), [1600]);
    // A step back is paid back by the samples after it.
    let back = durs(&at_ms(&[0, 32, 64, 34, 66, 98]));
    assert_eq!(back, [1536, 1536, 0, 96, 1536, 1536]);
    // One of over 3 s is not.
    let far = durs(&at_ms(&[0, 10_000, 4_000, 4_032, 4_064]));
    assert_eq!(far, [480_000, 0, 1536, 1536, 1536]);
    // A gap ahead of the last sample is not that sample's length.
    let gap = durs(&at_ms(&[0, 32, 64, 10_064]));
    assert_eq!(gap, [1536, 1536, 480_000, 1536]);
    assert_eq!(durs(&at_ms(&[0, 32, 10_032])), [1536, 480_000, 1536]);
    assert_eq!(durs(&at_ms(&[0, 10_000])), [480_000, 1600]);
    let thirds = samples(&[0, 10_666_667, 21_333_333, 32_000_000, 42_666_667]);
    assert_eq!(durs(&thirds), [512; 5]);
}

#[test]
fn build_audio_stbl_coalesces_equal_adjacent_durations_only() {
    let stbl = build_audio_stbl(vec![0; 4], &samples(&[0; 5]), &[5, 5, 7, 7, 7]);
    let stts = box_at(&stbl, &[b"stbl", b"stts"]).expect("stts");
    // Two runs, each a count and a duration.
    let want = [2u32, 2, 5, 3, 7].map(u32::to_be_bytes).concat();
    assert_eq!(stts[4..], want);
}

#[test]
fn damaged_audio_times_are_spread_between_their_neighbours() {
    for ms in [
        &[0, 32, 64, 3_600_096, 128, 160, 192][..],
        &[0, 32, 64, 3_600_096, 3_600_128, 160, 192],
        &[10_000, 10_032, 10_064, 2_000, 10_128, 10_160],
        // First back and then ahead.
        &[100_000, 100_032, 10_000, 190_096, 100_128, 100_160],
    ] {
        let mut samples = at_ms(ms);
        repair_audio_times(&mut samples);
        let durs = audio_sample_durations(&samples, 48_000);
        assert_eq!(durs, vec![1536; ms.len()], "{ms:?}");
    }
}

#[test]
fn a_real_audio_step_back_is_not_repaired() {
    let before = (0..10).map(|n| 5_000 + n * 32);
    let after = (0..80).map(|n| 1_000 + n * 32);
    let ms: Vec<i64> = before.chain(after).collect();
    assert_eq!(repair_audio_times(&mut at_ms(&ms)), 0);
}

// A keyframe at 100 s, then 400 AC-3 frames from `start`, frame 300 at `bad`.
fn audio_with_one_bad_time(start: i64, bad: i64) -> Mp4Sink<Out> {
    let mut s = sink(&marked_title(&[Codec::Ac3]));
    let sound = |n: i64| ac3(1, if n == 300 { bad } else { start + n * 32 * MS });
    let frames = std::iter::once(picture(100 * NS, true)).chain((0..400).map(sound));
    for (byte, mut f) in (0..).zip(frames) {
        f.source = Some(SourcePos::at_byte(byte));
        s.write(&f).unwrap();
    }
    s
}

#[test]
fn one_damaged_audio_time_does_not_delay_the_track() {
    for (start, bad) in [(100 * NS, 105 * NS), (105 * NS, 101 * NS)] {
        let mut s = audio_with_one_bad_time(start, bad);
        s.finish().unwrap();
        let durs = audio_sample_durations(&s.tracks[1].samples, 48_000);
        assert_eq!(durs, [1536; 400], "{start} {bad}");
        assert_eq!(start_delays_ns(&s.tracks), [0, start - 100 * NS]);
    }
}

// The durations then count from the first sample, and so must the delay.
#[test]
fn a_damaged_last_audio_time_does_not_move_the_track() {
    let video = track(Media::Video, 1, &[100 * NS]);
    let mut pts: Vec<i64> = (0..20).map(|n| 105 * NS + n * 32 * MS).collect();
    pts.push(101 * NS);
    let tracks = [video, track(Media::Audio, 2, &pts)];
    assert_eq!(start_delays_ns(&tracks), [0, 5 * NS]);
}

// A source without clip marks whose first sound is stamped 0 and all else 600 s. Sound that
// goes on from 0 on another track makes the gap a real one.
#[test]
fn a_damaged_first_audio_time_does_not_open_a_gap() {
    for (other_from_zero, first) in [(false, 1536), (true, 600 * 48_000)] {
        let mut frames = vec![ac3(1, 0)];
        if other_from_zero {
            frames.extend((0..5).map(|n| ac3(2, n * 32 * MS)));
        }
        frames.push(picture(600 * NS, true));
        for n in 0..50 {
            let at = 600 * NS + n * 32 * MS;
            frames.extend([ac3(1, at), ac3(2, at)]);
        }
        let s = mux(&title_with(&[Codec::Ac3; 2]), frames);
        let durs = audio_sample_durations(&s.tracks[1].samples, 48_000);
        assert_eq!(durs[0], first, "other sound from 0: {other_from_zero}");
        let latest = start_delays_ns(&s.tracks).into_iter().max().unwrap();
        assert_eq!(latest > NS, other_from_zero, "{latest}");
    }
}

// Both sound tracks can begin with a packet of a damaged time, here of one frame and of three.
#[test]
fn damaged_first_times_of_two_sound_tracks_open_no_gap() {
    let mut frames = vec![ac3(1, 0)];
    frames.extend((0..3).map(|n| ac3(2, n * 32 * MS)));
    frames.push(picture(600 * NS, true));
    for n in 0..50 {
        let at = 600 * NS + n * 32 * MS;
        frames.extend([ac3(1, at), ac3(2, at)]);
    }
    let mut s = sink(&title_with(&[Codec::Ac3; 2]));
    for f in frames {
        s.write(&f).unwrap();
    }
    let said = warnings(&mut s);
    let moved: Vec<_> = said.iter().filter_map(|e| e.field("samples")).collect();
    assert_eq!(moved, ["1", "3"]);
    for t in &s.tracks[1..] {
        let durs = audio_sample_durations(&t.samples, 48_000);
        assert!(durs.iter().all(|&d| d == 1536), "{durs:?}");
    }
    assert!(start_delays_ns(&s.tracks).iter().all(|&d| d < NS));
}

// ── damaged picture times ────────────────────────────────────────────────

// A multi-clip playlist restarts its times at each join.
#[test]
fn a_clip_join_pts_reset_continues_the_timeline() {
    let clip = || (0..150).map(|i| picture(i * 40 * MS, i % 25 == 0));
    let mut s = sink(&title_with(&[]));
    for f in clip().chain(clip()) {
        s.write(&f).unwrap();
    }
    let pts = times(&s.tracks[0].samples);
    assert_eq!(pts.len(), 300);
    assert!(pts.is_sorted_by(|a, b| a < b), "{:?}", &pts[148..152]);
}

// 24 fps, and display numbers in decode order.
const PICTURE_NS: i64 = 41_666_667;
const DECODE_ORDER: [i64; 22] = [
    0, 3, 1, 2, 6, 4, 5, 9, 7, 8, 12, 10, 11, 15, 13, 14, 18, 16, 17, 21, 19, 20,
];

// A sink that got DECODE_ORDER from `start` on, picture `damaged` too late by `off`.
fn with_damaged_picture(t: &DiscTitle, start: i64, damaged: i64, off: i64) -> Mp4Sink<Out> {
    let mut s = sink(t);
    for (byte, n) in (0..).zip(DECODE_ORDER) {
        let off = if n == damaged { off } else { 0 };
        let mut f = picture(start + n * PICTURE_NS + off, n == 0);
        f.source = Some(SourcePos::at_byte(byte));
        s.write(&f).unwrap();
    }
    s
}

#[test]
fn a_damaged_picture_time_takes_its_free_slot() {
    let plain = title_with(&[]);
    for (t, start, damaged, off) in [
        (&plain, 0, 15, HOUR), // a reference picture
        (&plain, 0, 10, HOUR), // a B picture
        // Clip marks place the title, so a damaged time inside them arrives as is.
        (&marked_title(&[]), 100 * NS, 10, 50 * NS),
        (&marked_title(&[]), 150 * NS, 10, -40 * NS),
        (&marked_title(&[]), 150 * NS, 15, -40 * NS),
    ] {
        let mut s = with_damaged_picture(t, start, damaged, off);
        s.finish().unwrap();
        let samples = &s.tracks[0].samples;
        let got = times(samples);
        assert_eq!(got.len(), DECODE_ORDER.len());
        for (pts, n) in got.iter().zip(DECODE_ORDER) {
            let want = got[0] + n * PICTURE_NS;
            assert!((pts - want).abs() < MS, "{damaged}: {got:?}");
        }
        let timing = VideoTiming::derive(samples);
        let end = (timing.timescale, timing.presentation_end());
        assert_eq!(end, (24, 22), "{damaged}");
    }
}

#[test]
fn replaced_timestamps_are_reported() {
    let video = with_damaged_picture(&title_with(&[]), 0, 15, HOUR);
    let audio = audio_with_one_bad_time(100 * NS, 105 * NS);
    for (mut s, stream) in [(video, "0"), (audio, "1")] {
        let mut reports = warnings(&mut s);
        reports.retain(|e| e.field("samples") == Some("1"));
        assert_eq!(reports.len(), 1, "stream {stream}: {reports:?}");
        assert_eq!(reports[0].field("stream"), Some(stream));
    }
}

// Stills of 12 s: the B picture between two of them is coded after the second.
#[test]
fn a_b_picture_inside_a_real_gap_is_kept() {
    let film = (1..60).map(|n| 24_000 + n * 40);
    let ms: Vec<i64> = [0, 24_000, 12_000].into_iter().chain(film).collect();
    let mut s = at_ms(&ms);
    assert_eq!(repair_far_pictures(&mut s), 0);
    assert_eq!(times(&s), times(&at_ms(&ms)));
}

#[test]
fn a_last_picture_damaged_far_back_is_repaired() {
    let mut ms: Vec<i64> = (0..60).map(|n| 50_000 + n * 40).collect();
    ms.push(10_000);
    let mut s = at_ms(&ms);
    assert_eq!(repair_far_pictures(&mut s), 1);
    assert_eq!(s[60].pts_ns, 52_400 * MS);
}

// A playlist can show the second part of a file before the first: the times step back once.
#[test]
fn pictures_of_a_playlist_out_of_file_order_are_kept() {
    let part = |from: i64| (0..60).map(move |n| from + n * 40);
    let ms: Vec<i64> = part(50_000).chain(part(0)).collect();
    let mut s = at_ms(&ms);
    assert_eq!(repair_far_pictures(&mut s), 0);
    assert_eq!(times(&s), times(&at_ms(&ms)));
}

// Behind a real gap (50.8 s to 80 s): a time from before it, and one inside it long after it.
#[test]
fn a_damaged_picture_behind_a_real_gap_is_repaired() {
    for (n, damaged) in [(10, 5_000), (40, 65_000)] {
        let mut ms: Vec<i64> = (0..20).map(|n| 50_000 + n * 40).collect();
        ms.extend((0..80).map(|n| 80_000 + n * 40));
        let want = times(&at_ms(&ms));
        ms[20 + n] = damaged;
        let mut s = at_ms(&ms);
        assert_eq!(repair_far_pictures(&mut s), 1, "{damaged}");
        assert_eq!(times(&s), want, "{damaged}");
    }
}

// A still held for 12 s, with B pictures coded after the picture that ends it.
#[test]
fn a_real_gap_with_b_pictures_across_it_is_kept() {
    let pts = [0, 3, 1, 2, 6, 4, 5, 9, 7, 8, 300, 10, 11, 303, 301, 302].map(|n| n * PICTURE_NS);
    let mut samples = samples(&pts);
    repair_far_pictures(&mut samples);
    assert_eq!(times(&samples), pts);
}

// 2:3 pulldown: pictures last 2 and 3 fields in turn. The free slot is the missing picture's.
#[test]
fn a_damaged_picture_among_pulldown_steps_takes_its_own_slot() {
    let field = |n: i64| n * 1_001 * NS / 60_000;
    let even: Vec<i64> = (0..120).map(|n| n / 2 * 5 + n % 2 * 2).collect();
    // Two more short steps, so that the short one is the rate found.
    let more_short = [&even[..], &[even[119] + 2, even[119] + 4]].concat();
    for (fields, damaged, slack) in [(&more_short, 80, 1), (&even, 80, 2), (&even, 81, 2)] {
        let pts: Vec<i64> = fields.iter().map(|&n| field(n)).collect();
        let mut samples = samples(&pts);
        samples[damaged].pts_ns += HOUR;
        repair_far_pictures(&mut samples);
        let off = samples[damaged].pts_ns - pts[damaged];
        assert!(off.abs() <= field(1) + slack, "{damaged}: off by {off} ns");
    }
}

// Steps of half the usual length are another rate, not pulldown.
#[test]
fn a_damaged_picture_after_a_part_at_double_rate_takes_its_own_slot() {
    let at = |n: i64| 20 * MS * n.min(60) + 40 * MS * (n - 60).max(0);
    let mut samples = samples(&(0..160).map(at).collect::<Vec<_>>());
    samples[120].pts_ns += HOUR;
    repair_far_pictures(&mut samples);
    assert_eq!(samples[120].pts_ns, at(120));
}

// Nothing to assert but that the arithmetic does not overflow.
#[test]
fn picture_times_far_apart_do_not_overflow_the_repair() {
    repair_far_pictures(&mut samples(&[-9_000_000_000 * NS, 0, 20 * NS, 0]));
}

// ── what is not stored ───────────────────────────────────────────────────

#[test]
fn video_ahead_of_the_first_keyframe_is_left_out_and_said() {
    let run = |keys: &[bool]| {
        let mut s = sink(&title_with(&[]));
        for (i, &key) in (0..).zip(keys) {
            s.write(&picture(i * 40 * MS, key)).unwrap();
        }
        let said: Vec<_> = (warnings(&mut s).iter())
            .filter(|e| e.message().contains("before the first keyframe"))
            .map(|e| e.field("dropped").map(str::to_string))
            .collect();
        (times(&s.tracks[0].samples), said)
    };
    let (stored, said) = run(&[false, false, true, false]);
    assert_eq!(stored, [80 * MS, 120 * MS]);
    assert_eq!(said, [Some("2".to_string())]);
    assert!(run(&[true]).1.is_empty());
}

// The sample sizes and the units counted of an HEVC mux of `(milliseconds, keyframe, data)`.
fn stored_video(frames: Vec<(i64, bool, Vec<u8>)>) -> (Vec<u32>, u64) {
    let mut s = sink(&title_with(&[]));
    let lost = packetizer::LostUnits::default();
    s.set_lost(lost.clone());
    for (ms, key, data) in frames {
        s.write(&pes_frame(0, ms * MS, key, data)).unwrap();
    }
    s.finish().unwrap();
    let sizes = s.tracks[0].samples.iter().map(|x| x.size).collect();
    (sizes, lost.get())
}

#[test]
fn a_damaged_video_unit_is_not_stored_as_good() {
    let mut cut = nal(16, 5);
    cut.extend_from_slice(&[0, 0, 0, 9, 0x41]);
    let frames = vec![
        (0, true, nal(64, 1)),
        (40, false, vec![0xFF; 32]),
        (80, false, nal(48, 2)),
        (120, true, vec![0; 64]),
        (160, false, nal(40, 3)),
        (200, false, nal(40, 3)),
        (240, true, nal(56, 4)),
        (280, false, cut),
    ];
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

// The core header names the core's bit rate only; a `dtsh` track declares what it holds.
#[test]
fn a_dts_hd_track_declares_its_measured_rate() {
    let rates = |hd: bool| {
        let mut au = make_dts_core(96);
        if hd {
            au.extend_from_slice(&[0x64, 0x58, 0x20, 0x25]);
            au.resize(2000, 0);
        }
        let sound = (0..100).map(|i| pes_frame(1, i * 512 * NS / 48_000, true, au.clone()));
        let frames = std::iter::once(picture(0, true)).chain(sound);
        let s = mux(&title_with(&[Codec::DtsHdMa]), frames);
        let buf = s.writer.into_inner();
        let at = buf.windows(4).position(|w| w == b"ddts").unwrap();
        (be32(&buf, at + 8), be32(&buf, at + 12))
    };
    let (max, avg) = rates(true);
    assert_eq!(max, 0, "the maximum is unknown");
    assert!(avg.abs_diff(1_500_000) <= 15_000, "{avg}");
    assert_eq!(rates(false), (72_000, 72_000));
}
