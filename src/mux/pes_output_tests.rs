use super::*;
use std::io::Write as _;

/// Round-4 (engine): a sink that created its file and then failed to open removes that
/// file, so no empty or truncated output is left at the final name before OutputOpened.
#[test]
fn a_sink_that_fails_to_open_removes_the_file_it_created() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("t.mp4");
    // mp4 refuses a title without video, after its file is created.
    let r = PesOutput::Mp4(&path).open(&DiscTitle::empty(), None, None);
    assert!(r.is_err());
    assert!(
        std::fs::symlink_metadata(&path).is_err(),
        "created file left"
    );
}

// A file that was there before is never removed, whatever the open did to it.
#[test]
fn a_sink_that_fails_to_open_keeps_a_file_that_was_there() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("t.mp4");
    std::fs::write(&path, b"earlier").unwrap();
    let r = PesOutput::Mp4(&path).open(&DiscTitle::empty(), None, None);
    assert!(r.is_err());
    assert!(path.is_file());
}

// A sink that opens keeps its file.
#[test]
fn a_sink_that_opens_keeps_its_file() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("t.json");
    PesOutput::Json(&path)
        .open(&DiscTitle::empty(), None, None)
        .unwrap();
    assert!(std::fs::metadata(&path).unwrap().len() > 0);
}

/// Round-5 tests LOW: another file renamed in at the path between create and the failure
/// is not the file we created, so it is kept.
#[test]
fn a_failed_open_keeps_another_file_renamed_in() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("t.mkv");
    let other = dir.path().join("other.mkv");
    let r = created(&path, || {
        std::fs::write(&other, b"theirs").unwrap();
        std::fs::rename(&other, &path).unwrap();
        Err(io::ErrorKind::Other.into())
    });
    assert!(r.is_err());
    assert_eq!(std::fs::read(&path).unwrap(), b"theirs");
}

/// Round-5 security LOW: a symlink at the path is never taken for our file, even one
/// that resolves to it.
#[cfg(unix)]
#[test]
fn a_failed_open_keeps_a_symlink_to_the_created_file() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("t.mkv");
    let moved = dir.path().join("moved.mkv");
    let r = created(&path, || {
        std::fs::rename(&path, &moved).unwrap();
        std::os::unix::fs::symlink(&moved, &path).unwrap();
        Err(io::ErrorKind::Other.into())
    });
    assert!(r.is_err());
    let link = std::fs::symlink_metadata(&path).expect("symlink kept");
    assert!(link.file_type().is_symlink());
}

/// Round-6 tests LOW: the created file's identity comes from its handle, so another file
/// renamed in right after the create is never taken for ours and removed.
#[test]
fn a_failed_open_keeps_a_file_renamed_in_before_the_identity_is_read() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("t.mkv");
    let other = dir.path().join("other.mkv");
    let swap = || {
        std::fs::write(&other, b"theirs").unwrap();
        std::fs::rename(&other, &path).unwrap();
    };
    let r = created_then(&path, swap, || Err(io::ErrorKind::Other.into()));
    assert!(r.is_err());
    assert_eq!(std::fs::read(&path).unwrap(), b"theirs");
}

// A title `mpg://` or `mp4://` refuses costs nothing: the file already there is untouched.
#[test]
fn a_refused_title_leaves_the_existing_file_alone() {
    let dir = tempfile::tempdir().unwrap();
    for name in ["t.mpg", "t.mp4"] {
        let path = dir.path().join(name);
        std::fs::write(&path, b"earlier").unwrap();
        let out = match name {
            "t.mpg" => PesOutput::Mpg(&path),
            _ => PesOutput::Mp4(&path),
        };
        assert!(out.open(&DiscTitle::empty(), None, None).is_err());
        assert_eq!(std::fs::read(&path).unwrap(), b"earlier", "{name}");
    }
}

#[test]
fn a_track_the_container_cannot_carry_is_logged() {
    use crate::disc::{
        AudioChannels, AudioStream, Codec, ColorSpace, FrameRate, HdrFormat, LabelPurpose,
        Resolution, SampleRate, Stream, SubtitleStream, VideoStream,
    };
    let mut title = DiscTitle::empty();
    title.streams = vec![
        Stream::Video(VideoStream {
            pid: 0x1011,
            codec: Codec::Mpeg2,
            resolution: Resolution::R480i,
            frame_rate: FrameRate::F29_97,
            hdr: HdrFormat::Sdr,
            color_space: ColorSpace::Bt709,
            display_aspect: None,
            secondary: false,
            label: Default::default(),
            measured_cicp: None,
        }),
        Stream::Audio(AudioStream {
            pid: 0x1100,
            codec: Codec::TrueHd,
            channels: AudioChannels::Surround51,
            language: "eng".into(),
            sample_rate: SampleRate::S48,
            secondary: false,
            purpose: LabelPurpose::Normal,
            label: Default::default(),
        }),
        Stream::Subtitle(SubtitleStream {
            pid: 0x1200,
            codec: Codec::Pgs,
            language: "eng".into(),
            forced: false,
            qualifier: crate::disc::LabelQualifier::None,
            codec_data: None,
        }),
    ];
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("t.mpg");
    let (opened, ev) =
        crate::testlog::capture(|| PesOutput::Mpg(&path).open(&title, None, None).map(drop));
    opened.unwrap();
    let left: Vec<_> = ev
        .iter()
        .filter(|e| e.level == tracing::Level::WARN && e.message().contains("left out"))
        .filter_map(|e| e.field("stream"))
        .collect();
    assert_eq!(left, ["1", "2"], "{ev:?}");
}

// A folder sink takes any name of a folder, one without a final component included.
#[test]
fn a_folder_sink_named_by_dot_dot_opens() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir(dir.path().join("sub")).unwrap();
    let target = dir.path().join("sub/..");
    let r = PesOutput::Demux(&target).open(&DiscTitle::empty(), None, None);
    assert!(r.is_ok());
}

fn mpeg2_video() -> crate::disc::Stream {
    use crate::disc::{ColorSpace, FrameRate, HdrFormat, Resolution};
    crate::disc::Stream::Video(crate::disc::VideoStream {
        pid: 0x1011,
        codec: crate::disc::Codec::Mpeg2,
        resolution: Resolution::R480i,
        frame_rate: FrameRate::F29_97,
        hdr: HdrFormat::Sdr,
        color_space: ColorSpace::Bt709,
        display_aspect: None,
        secondary: false,
        label: Default::default(),
        measured_cicp: None,
    })
}

fn keyframe(track: usize, data: Vec<u8>) -> crate::pes::PesFrame {
    crate::pes::PesFrame {
        discard_padding_ns: 0,
        track,
        pts: 0,
        keyframe: true,
        data,
        duration_ns: None,
        source: None,
        coding: None,
    }
}

#[test]
fn demux_tracks_report_their_flush_as_progress() {
    let mut title = DiscTitle::empty();
    title.streams = vec![mpeg2_video()];
    let flush = crate::io::FlushProgress::new(crate::halt::Liveness::new());
    let halt = crate::halt::Halt::new();
    let dir = tempfile::tempdir().unwrap();
    let shared = OutputFlush {
        progress: &flush,
        halt: &halt,
    };
    let (mut sink, _) = PesOutput::Demux(dir.path())
        .open(&title, None, Some(&shared))
        .unwrap();
    sink.write(&keyframe(0, vec![0; 4096])).unwrap();
    sink.finish().unwrap();
    assert!(flush.progress().get() > 0);
    assert_eq!(flush.bytes_durable(), 4096);
    assert_eq!(flush.bytes_total(), 4096);
}

// The title is container text with no bound of its own; file names have one (255 bytes).
#[test]
fn a_long_title_still_demuxes() {
    use crate::disc::{
        AudioChannels, AudioStream, Chapter, Codec, LabelPurpose, SampleRate, Stream,
    };
    for playlist in ["x".repeat(300), "é".repeat(200)] {
        let mut title = DiscTitle::empty();
        title.playlist = playlist;
        title.streams = vec![
            mpeg2_video(),
            Stream::Audio(AudioStream {
                pid: 0x1100,
                codec: Codec::Ac3,
                channels: AudioChannels::Stereo,
                language: "eng".into(),
                sample_rate: SampleRate::S48,
                secondary: false,
                purpose: LabelPurpose::Normal,
                label: Default::default(),
            }),
        ];
        title.chapters = vec![Chapter {
            time_secs: 0.0,
            name: "1".into(),
        }];
        let dir = tempfile::tempdir().unwrap();
        let (mut sink, _) = PesOutput::Demux(dir.path())
            .open(&title, None, None)
            .unwrap();
        sink.write(&keyframe(0, vec![0, 0, 1, 0xB3])).unwrap();
        sink.write(&keyframe(1, vec![0x0B, 0x77])).unwrap();
        sink.finish().unwrap();
        let lengths: Vec<usize> = std::fs::read_dir(dir.path())
            .unwrap()
            .map(|e| e.unwrap().file_name().len())
            .collect();
        assert_eq!(lengths.len(), 3, "{lengths:?}");
        assert!(lengths.iter().all(|&n| n <= 255), "{lengths:?}");
    }
}

// A Stop before the connect is a Stop, whether or not anything listens.
#[test]
fn a_stopped_network_open_ends_as_a_stop() {
    use std::net::TcpListener;
    let halt = crate::halt::Halt::new();
    halt.cancel();
    let progress = crate::io::FlushProgress::default();
    let flush = OutputFlush {
        progress: &progress,
        halt: &halt,
    };
    let live = TcpListener::bind("127.0.0.1:0").unwrap();
    let dead = TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap();
    for addr in [live.local_addr().unwrap(), dead] {
        let addr = addr.to_string();
        let r = PesOutput::Network(&addr).open(&DiscTitle::empty(), None, Some(&flush));
        let err = r.err().expect("stopped");
        assert!(crate::error::is_halt(&err), "{err}");
    }
}

// A title larger than any disk is written without a reservation.
#[cfg(unix)]
#[test]
fn an_output_larger_than_the_disk_is_not_reserved() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("t.m2ts");
    let title = DiscTitle {
        size_bytes: u64::MAX,
        ..DiscTitle::empty()
    };
    let (opened, events) =
        crate::testlog::capture(|| PesOutput::M2ts(&path).open(&title, None, None).map(drop));
    opened.expect("opens");
    assert!(
        !events
            .iter()
            .any(|e| e.message().contains("size_hint=18446744073709551615")),
        "{events:?}"
    );
}

// The reservation leaves 1 GiB free, counting what truncating the old file gives back.
#[test]
fn a_reservation_fits_only_with_the_headroom_left() {
    let size: u64 = 5 << 30;
    let exact = size + RESERVE_HEADROOM;
    assert!(reservation_fits(size, None, 0));
    assert!(reservation_fits(size, Some(exact), 0));
    assert!(!reservation_fits(size, Some(exact - 1), 0));
    assert!(reservation_fits(size, Some(exact - 1), 1));
    assert!(!reservation_fits(u64::MAX, Some(40 << 30), 0));
}

// The single-file output `scheme` names, at `path`.
fn file_output<'a>(scheme: &str, path: &'a Path) -> PesOutput<'a> {
    match scheme {
        "mkv" => PesOutput::Mkv(path),
        "mp4" => PesOutput::Mp4(path),
        "mpg" => PesOutput::Mpg(path),
        "m2ts" => PesOutput::M2ts(path),
        "fvi" => PesOutput::Fvi(path),
        "chapters" => PesOutput::Chapters(path),
        "json" => PesOutput::Json(path),
        other => panic!("not a file output: {other}"),
    }
}

// The text outputs are flushed to storage, and say so to the mux.
#[test]
fn text_outputs_report_their_flush() {
    let mut title = DiscTitle::empty();
    title.streams = vec![mpeg2_video()];
    title.chapters = vec![crate::disc::Chapter {
        time_secs: 0.0,
        name: "1".into(),
    }];
    let dir = tempfile::tempdir().unwrap();
    for scheme in ["fvi", "chapters", "json"] {
        let path = dir.path().join(format!("t.{scheme}"));
        let flush = crate::io::FlushProgress::new(crate::halt::Liveness::new());
        let halt = crate::halt::Halt::new();
        let shared = OutputFlush {
            progress: &flush,
            halt: &halt,
        };
        let (mut sink, _) = file_output(scheme, &path)
            .open(&title, None, Some(&shared))
            .unwrap();
        sink.finish().unwrap();
        assert!(flush.progress().get() > 0, "{scheme}");
        let len = std::fs::metadata(&path).unwrap().len();
        assert_eq!(flush.bytes_total(), len, "{scheme}");
    }
}

// Opening `out` over the input at `source` is refused and leaves `input` as it was.
fn assert_refused(scheme: &str, out: &Path, source: &str, input: &Path) {
    let mut title = DiscTitle::empty();
    title.streams = vec![mpeg2_video()];
    let source = SourceInfo {
        path: source.to_string(),
        ..Default::default()
    };
    let opened = file_output(scheme, out).open(&title, Some(&source), None);
    let what = format!("{scheme} over {}", out.display());
    let err = opened.err().unwrap_or_else(|| panic!("{what} opened"));
    assert_eq!(
        crate::error::error_code(&err),
        Some(crate::error::E_STREAM_URL_INVALID),
        "{what}: {err}"
    );
    assert_eq!(std::fs::read(input).unwrap(), b"source bytes", "{what}");
}

// A mux never truncates its own input, under whatever name the output gives it.
#[test]
fn an_output_never_overwrites_its_input() {
    for scheme in ["mkv", "mp4", "mpg", "m2ts", "fvi", "chapters", "json"] {
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("a.bin");
        std::fs::write(&input, b"source bytes").unwrap();
        let url = format!("m2ts://{}", input.display());
        assert_refused(scheme, &input, &url, &input);
        #[cfg(unix)]
        {
            let link = dir.path().join("link");
            std::os::unix::fs::symlink(&input, &link).unwrap();
            assert_refused(scheme, &link, &url, &input);
        }
        let hard = dir.path().join("hard");
        std::fs::hard_link(&input, &hard).unwrap();
        assert_refused(scheme, &hard, &url, &input);
        // Only a volume that folds case names the same file this way.
        let upper = dir.path().join("A.BIN");
        if std::fs::metadata(&upper).is_ok() {
            assert_refused(scheme, &upper, &url, &input);
        }

        let disc = tempfile::tempdir().unwrap();
        let url = format!("dir://{}", disc.path().display());
        for inside in ["BDMV/STREAM/00001.m2ts", "SCAA/Unit_Key.inf"] {
            let file = disc.path().join(inside);
            std::fs::create_dir_all(file.parent().unwrap()).unwrap();
            std::fs::write(&file, b"source bytes").unwrap();
            assert_refused(scheme, &file, &url, &file);
        }
    }
}

// Only the input and the disc it is read from are protected.
#[test]
fn an_output_may_replace_a_file_that_is_not_its_input() {
    let disc = tempfile::tempdir().unwrap();
    let from = |path: String| SourceInfo {
        path,
        ..Default::default()
    };
    let input = disc.path().join("a.bin");
    std::fs::write(&input, b"source bytes").unwrap();
    let other = disc.path().join("other.json");
    std::fs::write(&other, b"earlier").unwrap();
    let movie = disc.path().join("movie.json");
    std::fs::write(&movie, b"earlier").unwrap();
    for (out, source) in [
        (&other, from(format!("m2ts://{}", input.display()))),
        (&movie, from(format!("dir://{}", disc.path().display()))),
    ] {
        PesOutput::Json(out)
            .open(&DiscTitle::empty(), Some(&source), None)
            .unwrap();
        assert_ne!(std::fs::read(out).unwrap(), b"earlier");
    }
    #[cfg(unix)]
    {
        let null = Path::new("/dev/null");
        PesOutput::Json(null)
            .open(&DiscTitle::empty(), Some(&from("/dev/null".into())), None)
            .unwrap();
    }
}

// A device or a pipe has no position and no flush: a text output writes to it as it is.
#[cfg(unix)]
#[test]
fn a_text_output_to_a_device_still_opens() {
    let mut title = DiscTitle::empty();
    title.streams = vec![mpeg2_video()];
    title.chapters = vec![crate::disc::Chapter {
        time_secs: 0.0,
        name: "1".into(),
    }];
    let flush = crate::io::FlushProgress::new(crate::halt::Liveness::new());
    let halt = crate::halt::Halt::new();
    let shared = OutputFlush {
        progress: &flush,
        halt: &halt,
    };
    let null = Path::new("/dev/null");
    for scheme in ["fvi", "chapters", "json"] {
        let (mut sink, _) = file_output(scheme, null)
            .open(&title, None, Some(&shared))
            .unwrap();
        sink.finish().unwrap();
    }

    let dir = tempfile::tempdir().unwrap();
    let fifo = dir.path().join("chapters.txt");
    let made = std::process::Command::new("mkfifo").arg(&fifo).status();
    assert!(made.unwrap().success());
    let from = fifo.clone();
    let reader = std::thread::spawn(move || std::fs::read(from).unwrap());
    let (mut sink, _) = PesOutput::Chapters(&fifo)
        .open(&title, None, Some(&shared))
        .unwrap();
    sink.finish().unwrap();
    drop(sink);
    assert!(!reader.join().unwrap().is_empty());
}

// A Stop ends the wait on a stalled text output; a committed close sits it out.
#[test]
fn a_stop_ends_the_flush_of_a_text_output() {
    struct SlowChunkOps(std::time::Duration);
    impl crate::io::FlushOps for SlowChunkOps {
        fn chunk(&self, _: &std::fs::File) -> io::Result<()> {
            std::thread::sleep(self.0);
            Ok(())
        }
        fn range(&self, _: &std::fs::File, _: u64, _: u64) -> Option<io::Result<()>> {
            None
        }
        fn finish(&self, _: &std::fs::File) -> io::Result<()> {
            Ok(())
        }
        fn sample(&self) -> Option<u64> {
            None
        }
    }
    let dir = tempfile::tempdir().unwrap();
    let stopped_text = |name: &str, secs: u64, closing: bool| {
        let file = std::fs::File::create(dir.path().join(name)).unwrap();
        let timing = crate::io::FlushTiming {
            chunk_min: 1024,
            chunk_max: 1024,
            ..Default::default()
        };
        let ops = std::sync::Arc::new(SlowChunkOps(std::time::Duration::from_secs(secs)));
        let mut w = crate::io::WritebackFile::with_flush_ops(file, ops, timing).unwrap();
        let flush = crate::io::FlushProgress::new(crate::halt::Liveness::new());
        let halt = crate::halt::Halt::new();
        w.set_flush_progress(flush.clone());
        w.set_halt(halt.clone());
        let mut text = TextFile::Paced(Box::new(w));
        text.write_all(&[7; 4096]).unwrap();
        if closing {
            flush.begin_close();
        }
        halt.cancel();
        text
    };
    let mut stalled = stopped_text("a", 30, false);
    let started = std::time::Instant::now();
    let e = stalled.flush().expect_err("stopped");
    assert!(crate::error::is_halt(&e), "{e}");
    assert!(started.elapsed() < std::time::Duration::from_secs(15));
    stopped_text("b", 1, true)
        .flush()
        .expect("a committed close");
}

// A name that is not UTF-8 still names the input. Linux only: macOS volumes refuse such names.
#[cfg(target_os = "linux")]
#[test]
fn an_input_with_a_non_utf8_name_is_not_overwritten() {
    use std::os::unix::ffi::OsStrExt as _;
    let dir = tempfile::tempdir().unwrap();
    let input = dir.path().join(std::ffi::OsStr::from_bytes(b"a\xFF.bin"));
    std::fs::write(&input, b"source bytes").unwrap();
    let hard = dir.path().join("hard");
    std::fs::hard_link(&input, &hard).unwrap();
    let url = format!("m2ts://{}", input.display());
    assert_refused("json", &hard, &url, &input);
}

// An hvcC with 1-byte NAL lengths and one VPS.
fn hvcc() -> Vec<u8> {
    let marker = [0x40, 0x01, 0x0C, 0x01];
    let mut hvcc = vec![0u8; 22];
    hvcc.extend_from_slice(&[1, 32, 0, 1, 0, marker.len() as u8]);
    hvcc.extend_from_slice(&marker);
    hvcc
}

// One whole IDR NAL, as `hvcc` frames it.
fn hevc_picture() -> Vec<u8> {
    let mut data = vec![0, 0, 0, 202, 19 << 1, 0x01];
    data.extend(0..200u8);
    data
}

// Picture `i` of MPEG-2 video in GOPs of 12, display order being decode order.
fn mpeg2_picture(i: u64) -> Vec<u8> {
    let k = (i % 12) as u8;
    let coding = if k == 0 { 1 } else { 2 };
    let mut data = Vec::new();
    if k == 0 {
        // 13818-2 sequence header (720x576, 25 fps), its extension and a closed GOP header.
        let bits: u64 = (720 << 52)
            | (576 << 40)
            | (2 << 36)
            | (3 << 32)
            | (0x3FFFF << 14)
            | (1 << 13)
            | (112 << 3);
        data.extend_from_slice(&[0, 0, 1, 0xB3]);
        data.extend_from_slice(&bits.to_be_bytes());
        data.extend_from_slice(&[0, 0, 1, 0xB5, 0x14, 0x82, 0, 1, 0, 0]);
        data.extend_from_slice(&[0, 0, 1, 0xB8, 0x00, 0x08, 0x00, 0x40]);
    }
    let mut pic = crate::mux::decode_ts::test_es::mpeg2_pic(coding, 3);
    // temporal_reference: the display index in the GOP.
    pic[4] = k >> 2;
    pic[5] = ((k & 3) << 6) | (coding << 3);
    data.extend(pic);
    data.resize(600, 0x55);
    data
}

// A clip of 250 pictures 40 ms apart under marks of 0 to 100 s; picture 126 is an hour ahead.
#[test]
fn a_damaged_time_is_counted_by_every_file_output() {
    use crate::disc::{ColorSpace, FrameRate, HdrFormat, Resolution};
    let hevc = crate::disc::Stream::Video(crate::disc::VideoStream {
        pid: 0x1011,
        codec: crate::disc::Codec::Hevc,
        resolution: Resolution::R1080p,
        frame_rate: FrameRate::F24,
        hdr: HdrFormat::Sdr,
        color_space: ColorSpace::Bt709,
        display_aspect: None,
        secondary: false,
        label: Default::default(),
        measured_cicp: None,
    });
    let dir = tempfile::tempdir().unwrap();
    for scheme in ["mkv", "mp4", "mpg", "demux"] {
        let mpg = scheme == "mpg";
        let mut title = DiscTitle::empty();
        title.streams = vec![if mpg { mpeg2_video() } else { hevc.clone() }];
        title.codec_privates = vec![(!mpg).then(hvcc)];
        title.clips = vec![crate::disc::Clip {
            clip_id: "00001".into(),
            in_time: 0,
            out_time: 4_500_000,
            duration_secs: 100.0,
            source_packets: 0,
            feed_span: Some((0, 1_000_000)),
            marks_on_pes_clock: true,
        }];
        let path = dir.path().join(format!("t.{scheme}"));
        let out = match scheme {
            "mkv" => PesOutput::Mkv(&path),
            "mp4" => PesOutput::Mp4(&path),
            "mpg" => PesOutput::Mpg(&path),
            _ => PesOutput::Demux(&path),
        };
        let flush = crate::io::FlushProgress::new(crate::halt::Liveness::new());
        let halt = crate::halt::Halt::new();
        let shared = OutputFlush {
            progress: &flush,
            halt: &halt,
        };
        let (mut sink, _) = out.open(&title, None, Some(&shared)).unwrap();
        for i in 0..250u64 {
            let mut f = keyframe(
                0,
                if mpg {
                    mpeg2_picture(i)
                } else {
                    hevc_picture()
                },
            );
            let hour = i64::from(i == 126) * 3_600_000_000_000;
            f.pts = i as i64 * 40_000_000 + hour;
            f.keyframe = i % 12 == 0;
            f.source = Some(crate::pes::SourcePos::at_byte(i * 100));
            sink.write(&f).unwrap();
        }
        sink.finish().unwrap();
        assert_eq!(flush.lost(), 6, "{scheme}");
    }
}

// A title whose every track the container refuses costs nothing either.
#[test]
fn a_title_with_only_refused_tracks_leaves_the_existing_file_alone() {
    use crate::disc::{AudioChannels, AudioStream, Codec, LabelPurpose, SampleRate, Stream};
    let title = |codec| {
        let mut t = DiscTitle::empty();
        t.streams = vec![Stream::Audio(AudioStream {
            pid: 0x1100,
            codec,
            channels: AudioChannels::Stereo,
            language: "eng".into(),
            sample_rate: SampleRate::S48,
            secondary: false,
            purpose: LabelPurpose::Normal,
            label: Default::default(),
        })];
        t.codec_privates = vec![None];
        t
    };
    let dir = tempfile::tempdir().unwrap();
    for (name, codec, code) in [
        ("t.mkv", Codec::Unknown(0), crate::error::E_MKV_INVALID),
        ("t.m2ts", Codec::Aac, crate::error::E_MUX_EMPTY),
    ] {
        let path = dir.path().join(name);
        std::fs::write(&path, b"earlier").unwrap();
        let out = match name {
            "t.mkv" => PesOutput::Mkv(&path),
            _ => PesOutput::M2ts(&path),
        };
        let Err(err) = out.open(&title(codec), None, None) else {
            panic!("{name} opened");
        };
        let want = format!("E{code}");
        assert!(err.to_string().starts_with(&want), "{name}: {err}");
        assert_eq!(std::fs::read(&path).unwrap(), b"earlier", "{name}");
    }
}
