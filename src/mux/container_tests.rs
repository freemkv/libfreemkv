use super::*;
use crate::disc::{AudioChannels, AudioStream, Codec, ContentFormat, Stream as DiscStream};
use crate::error::{
    E_MKV_INVALID, E_MKV_SOURCE_INVALID, E_MP4_NO_VIDEO_TRACK, E_MPG_NO_VIDEO_TRACK, E_MUX_EMPTY,
    error_code, is_halt,
};
use crate::mux::{meta, resolve};
use crate::test_util::parts::{audio_stream, pes_frame, video_stream};
use packetizer::test_util::dolby::ac3_frame_5_1;
use std::io::Cursor;
use std::path::Path;
use std::sync::{Arc, Mutex};

// A `len`-byte HEVC IDR picture: one length-prefixed NAL unit.
fn idr(len: usize, fill: u8) -> Vec<u8> {
    let mut unit = ((len - 4) as u32).to_be_bytes().to_vec();
    unit.extend([19 << 1, 0x01]);
    unit.resize(len, fill);
    unit
}

// HEVC video with a configuration of one parameter set, and `sounds` AC-3 tracks.
fn title(sounds: u16) -> DiscTitle {
    let mut hvcc = vec![0u8; 22];
    hvcc[0] = 1;
    hvcc[21] = 3; // lengths of four bytes
    hvcc.extend([1, 32, 0, 1, 0, 4, 0x40, 0x01, 0x0C, 0x01]);
    let mut t = DiscTitle::empty();
    t.streams = vec![DiscStream::Video(video_stream(0x1011, Codec::Hevc))];
    t.streams.extend((0..sounds).map(|n| {
        DiscStream::Audio(AudioStream {
            channels: AudioChannels::Surround51,
            ..audio_stream(0x1100 + n, Codec::Ac3)
        })
    }));
    t.codec_privates = vec![None; t.streams.len()];
    t.codec_privates[0] = Some(hvcc);
    t
}

// An MP4 file of two pictures and as many frames of each sound track.
fn mp4_file(path: &Path, sounds: u16) -> Vec<u8> {
    let t = title(sounds);
    let mut buf = Cursor::new(Vec::new());
    let mut sink = Mp4Sink::create(&mut buf, &t).unwrap();
    for n in 0..2u8 {
        let video = idr(700 - usize::from(n) * 350, 0x11 + n);
        sink.write(&pes_frame(0, i64::from(n) * 41_708_333, n == 0, video))
            .unwrap();
        for track in 1..t.streams.len() {
            let mut sound = ac3_frame_5_1();
            sound.extend([n, track as u8]);
            sink.write(&pes_frame(track, i64::from(n) * 32_000_000, true, sound))
                .unwrap();
        }
    }
    sink.finish().unwrap();
    drop(sink);
    std::fs::write(path, buf.get_ref()).unwrap();
    buf.into_inner()
}

fn frames(source: &mut dyn FrameSource) -> Vec<(usize, bool, Vec<u8>)> {
    std::iter::from_fn(|| source.read().unwrap())
        .map(|f| (f.track, f.keyframe, f.data))
        .collect()
}

// `mp4://` reads a file through the decryption stage: a clear container (Opaque) is handed
// through untouched, seeks included. A Stop ends the next read of the file.
#[test]
fn an_mp4_url_reads_what_the_reader_reads_until_a_stop() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("t.mp4");
    let bytes = mp4_file(&path, 1);
    let want = frames(&mut mp4::Mp4Reader::from_reader(Cursor::new(bytes), "t".into()).unwrap());
    assert_eq!(want.len(), 4);

    let url = format!("mp4://{}", path.display());
    let open = |ctx: &crate::ctx::Ctx| resolve::input(&url, &Default::default(), ctx).unwrap();
    assert_eq!(frames(&mut *open(&Default::default())), want);
    let ctx = crate::ctx::Ctx::default();
    let mut stopped = open(&ctx);
    ctx.halt.cancel();
    assert!(is_halt(&stopped.read().expect_err("stopped")));
}

// A sound track in a form of PCM the reader does not know is in no output, and is named.
#[test]
fn an_unread_pcm_track_is_reported_as_undelivered() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("pcm.mp4");
    let mut bytes = mp4_file(&path, 2);
    let nth = |bytes: &[u8], name: &[u8], n| {
        let mut hits = (bytes.windows(4).enumerate()).filter(|(_, w)| *w == name);
        hits.nth(n).expect("the second sound track").0
    };
    let at = nth(&bytes, b"ac-3", 1);
    bytes[at..at + 4].copy_from_slice(b"sowt");
    // One size for all samples, as PCM has: the field before the count and the table.
    let at = nth(&bytes, b"stsz", 2);
    bytes.copy_within(at + 16..at + 20, at + 8);
    std::fs::write(&path, &bytes).unwrap();
    let done = crate::mux::mux_url(
        &format!("mp4://{}", path.display()),
        None,
        &format!("demux://{}", dir.path().join("out").display()),
        &crate::mux::MuxOptions::default(),
        &crate::ctx::Ctx::default(),
    )
    .unwrap();
    assert!(done.completed);
    assert_eq!(done.errors, 0);
    assert_eq!(done.undelivered_streams, vec![2]);
}

#[derive(Clone, Default)]
struct Shared(Arc<Mutex<Vec<u8>>>);

impl Write for Shared {
    fn write(&mut self, b: &[u8]) -> io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(b);
        Ok(b.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

// The header in front of an `m2ts://` file describes what was written, whatever the source was.
#[test]
fn an_m2ts_file_starts_with_the_header_of_the_written_title() {
    let mut t = title(1);
    t.content_format = ContentFormat::MpegPs;
    // No Blu-ray LPCM at 44.1 kHz: this track is left out.
    t.streams.push(DiscStream::Audio(AudioStream {
        sample_rate: crate::disc::SampleRate::S44_1,
        ..audio_stream(0x1101, Codec::Lpcm)
    }));
    t.codec_privates.push(None);
    let file = Shared::default();
    let mut sink = M2tsStream::create(file.clone(), &t).unwrap();
    sink.write(&pes_frame(0, 0, true, idr(200, 0x11))).unwrap();
    sink.finish().unwrap();
    drop(sink);
    let bytes = file.0.lock().unwrap().clone();
    let mut at = Cursor::new(&bytes);
    let header = meta::read_header(&mut at).unwrap().expect("a header");
    let written = header.to_title();
    assert_eq!(written.content_format, ContentFormat::BdTs);
    assert_eq!(written.streams.len(), 2);
    assert_eq!(written.codec_privates[0], t.codec_privates[0]);
    let stream = &bytes[at.position() as usize..];
    assert_eq!(stream.len() % 192, 0);
    assert_eq!(stream[4], 0x47);
}

// An error of a format crate has the number it had before the crates, from `create` on.
#[test]
fn the_errors_of_the_format_crates_have_numbers() {
    let none = DiscTitle::empty();
    let refused = Mp4Sink::create(Cursor::new(Vec::new()), &none).err();
    assert_eq!(error_code(&refused.unwrap()), Some(E_MP4_NO_VIDEO_TRACK));
    let refused = MpgSink::create(Vec::new(), &none).err();
    assert_eq!(error_code(&refused.unwrap()), Some(E_MPG_NO_VIDEO_TRACK));
    let empty = M2tsStream::create(io::sink(), &title(0)).unwrap().finish();
    let empty = empty.expect_err("no frame was written");
    assert_eq!(error_code(&empty), Some(E_MUX_EMPTY));
    assert_eq!(empty.kind(), io::ErrorKind::InvalidData);
    let empty = Box::new(Cursor::new(Vec::new()));
    let empty = MkvStream::create(empty, &title(0), None).unwrap().finish();
    let empty = empty.expect_err("no frame was written");
    assert_eq!(error_code(&empty), Some(E_MKV_INVALID));
    let damaged = || Cursor::new(vec![0u8; 64]);
    for refused in [
        MkvStream::open(damaged()).err(),
        probe_mkv(damaged()).err(),
        probe_mkv_with_cues(damaged()).err(),
    ] {
        assert_eq!(error_code(&refused.unwrap()), Some(E_MKV_SOURCE_INVALID));
    }
}

// A reader of MKV files treats those of older releases in their own way, so the name that the
// library writes has to hold its version in the form that reader knows.
#[test]
fn the_name_in_an_mkv_file_holds_the_version_of_the_library() {
    let want: Vec<u32> = env!("FREEMKV_VERSION")
        .split(['.', '-'])
        .take(3)
        .map(|n| n.parse().unwrap())
        .collect();
    let (a, b, c) = mkv::parse_freemkv_version(crate::MUX_APP).unwrap();
    assert_eq!(vec![a, b, c], want);

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("t.mkv");
    let file = Box::new(std::fs::File::create(&path).unwrap());
    let mut sink = MkvStream::create(file, &title(0), None).unwrap();
    sink.write(&pes_frame(0, 0, true, idr(200, 0x11))).unwrap();
    sink.finish().unwrap();
    drop(sink);
    let probe = probe_mkv(std::fs::File::open(&path).unwrap()).unwrap();
    assert_eq!(probe.writing_app.as_deref(), Some(WRITING_APP));
}

// `MuxOptions::default_audio_language` reaches the MKV writer through the whole mux: the
// requested track alone is the default one in the output; without it, the first is.
#[test]
fn the_default_audio_language_option_reaches_the_output_file() {
    let dir = tempfile::tempdir().unwrap();
    let audio = |pid: u16, lang: &str| {
        DiscStream::Audio(AudioStream {
            language: lang.into(),
            ..audio_stream(pid, Codec::Ac3)
        })
    };
    let title = DiscTitle {
        streams: vec![audio(0x1100, "eng"), audio(0x1101, "deu")],
        codec_privates: vec![None, None],
        ..DiscTitle::empty()
    };
    let src = dir.path().join("in.mkv");
    let file = std::fs::File::create(&src).unwrap();
    let mut s = MkvStream::create(Box::new(file), &title, None).unwrap();
    for i in 0..10i64 {
        for track in 0..2 {
            let frame = pes_frame(track, i * 32_000_000, true, ac3_frame_5_1());
            s.write(&frame).unwrap();
        }
    }
    s.finish().unwrap();
    drop(s);

    let defaults = |lang: Option<&str>| -> Vec<bool> {
        let dst = dir
            .path()
            .join(format!("out-{}.mkv", lang.unwrap_or("none")));
        crate::mux::mux_url(
            &format!("mkv://{}", src.display()),
            None,
            &format!("mkv://{}", dst.display()),
            &crate::mux::MuxOptions {
                default_audio_language: lang.map(str::to_string),
                ..Default::default()
            },
            &crate::ctx::Ctx::default(),
        )
        .unwrap();
        let back = MkvStream::open(std::fs::File::open(&dst).unwrap()).unwrap();
        let declared = &back.info().selection_evidence.declared;
        declared.iter().map(|d| d.default).collect()
    };
    assert_eq!(defaults(None), [true, false]);
    assert_eq!(defaults(Some("de")), [false, true]);
}
