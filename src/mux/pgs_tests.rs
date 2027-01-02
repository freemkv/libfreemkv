//! PGS subtitles through Matroska and over the wire, and what FFmpeg makes of them.

use crate::disc::Codec;
use crate::mux::mkv::{MkvMuxer, MkvTrack};
use crate::mux::mkvstream::MkvStream;
use crate::test_util::parts::{pes_frame, subtitle_stream};
use packetizer::codec::pgs::PgsParser;
use packetizer::codec::{AccessUnit, CodecParser};
use packetizer::test_util::pgs::{clear, display, packet, sparse_sequence};
use packetizer::{Frame, FrameSource};
use std::io::Cursor;
use std::path::Path;
use std::process::Command;

fn subtitle_track() -> MkvTrack {
    MkvTrack::subtitle(&subtitle_stream(0x1200, Codec::Pgs))
}

fn mux(frames: &[AccessUnit]) -> Vec<u8> {
    let mut bytes = Cursor::new(Vec::new());
    let mut muxer = MkvMuxer::new(&mut bytes, &[subtitle_track()], None, 0.0, &[]).unwrap();
    for frame in frames {
        muxer
            .write_frame(
                0,
                frame.pts_ns,
                frame.keyframe,
                &frame.data,
                frame.duration_ns,
                None,
            )
            .unwrap();
    }
    muxer.finish().unwrap();
    bytes.into_inner()
}

fn read_mkv(bytes: Vec<u8>) -> Vec<Frame> {
    let mut reader = MkvStream::open(Cursor::new(bytes)).unwrap();
    let mut frames = Vec::new();
    while let Some(frame) = reader.read().unwrap() {
        frames.push(frame);
    }
    frames
}

#[test]
fn mkv_roundtrip_preserves_display_clear_bytes_and_timestamps() {
    let original = sparse_sequence();
    let bytes = mux(&original);
    let decoded = read_mkv(bytes.clone());
    assert_eq!(decoded.len(), 4);
    for (index, (before, after)) in original.iter().zip(decoded).enumerate() {
        // A subtitle-only MKV is rebased to its first input timestamp.
        assert_eq!(before.pts_ns - original[0].pts_ns, after.pts);
        assert_eq!(before.data, after.data);
        assert_eq!(
            after.duration_ns,
            Some(if index % 2 == 0 {
                3_000_000_000
            } else {
                100_000
            }),
            "a display lasts until its clear"
        );
    }
    let reader = MkvStream::open(Cursor::new(bytes)).unwrap();
    assert!(reader.info().subtitle_streams().next().unwrap().forced);
}

#[test]
fn two_subtitle_tracks_keep_independent_clear_times_and_forced_flags_in_mkv() {
    let mut parsers = [PgsParser::new(), PgsParser::new()];
    let mut frames = Vec::new();
    for (track, start, stop, forced) in [(0, 0, 270_000, true), (1, 90_000, 450_000, false)] {
        for (data, pts) in [(display(forced, 0), start), (clear(1), stop)] {
            for frame in parsers[track].parse(&packet(data, Some(pts))) {
                frames.push((track, frame));
            }
        }
    }
    frames.sort_by_key(|(_, f)| f.pts_ns);
    let mut bytes = Cursor::new(Vec::new());
    let mut muxer = MkvMuxer::new(
        &mut bytes,
        &[subtitle_track(), subtitle_track()],
        None,
        0.0,
        &[],
    )
    .unwrap();
    for (track, frame) in &frames {
        muxer
            .write_frame(
                *track,
                frame.pts_ns,
                true,
                &frame.data,
                frame.duration_ns,
                None,
            )
            .unwrap();
    }
    muxer.finish().unwrap();
    let mut reader = MkvStream::open(Cursor::new(bytes.into_inner())).unwrap();
    assert_eq!(
        reader
            .info()
            .subtitle_streams()
            .map(|s| s.forced)
            .collect::<Vec<_>>(),
        [true, false]
    );
    for (track, expected) in frames {
        let actual = reader.read().unwrap().unwrap();
        assert_eq!(actual.track, track);
        assert_eq!(actual.pts, expected.pts_ns);
        assert_eq!(actual.data, expected.data);
    }
    assert!(reader.read().unwrap().is_none());
}

#[test]
fn pes_wire_roundtrip_preserves_clear_payload_and_zero_duration() {
    let original = sparse_sequence();
    for frame in original {
        let pes = Frame {
            duration_ns: frame.duration_ns,
            ..pes_frame(2, frame.pts_ns, true, frame.data.clone())
        };
        let mut wire = Vec::new();
        crate::pes::serialize(&pes, &mut wire).unwrap();
        let result = crate::pes::deserialize(&mut wire.as_slice())
            .unwrap()
            .unwrap();
        assert_eq!(result.track, 2);
        assert_eq!(result.pts, frame.pts_ns);
        assert_eq!(result.data, frame.data);
        assert_eq!(result.duration_ns, frame.duration_ns);
    }
}

fn run(command: &mut Command) -> std::process::Output {
    let output = command
        .output()
        .expect("install ffmpeg and ffprobe to run this test");
    assert!(
        output.status.success(),
        "{command:?}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    output
}

fn probe(path: &Path, frames: bool) -> serde_json::Value {
    let output = run(Command::new("ffprobe")
        .args(["-v", "warning", "-of", "json"])
        .arg(if frames {
            "-show_frames"
        } else {
            "-show_packets"
        })
        .arg(path));
    assert!(
        output.stderr.is_empty(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    serde_json::from_slice(&output.stdout).unwrap()
}

#[test]
#[ignore = "requires ffmpeg and ffprobe; run explicitly in CI"]
fn ffmpeg_decodes_timed_empty_compositions() {
    let dir = crate::mux::interop_tests::fixture_dir("pgs-decode");
    let input = dir.path().join("forced.mkv");
    std::fs::write(&input, mux(&sparse_sequence())).unwrap();
    let json = probe(&input, true);
    let subtitles = json["frames"].as_array().unwrap();
    assert_eq!(subtitles.len(), 4, "{json}");
    for (index, (pts, rects)) in [(0.0, 1), (3.0, 0), (3600.0, 1), (3603.0, 0)]
        .iter()
        .enumerate()
    {
        assert_eq!(subtitles[index]["num_rects"], *rects, "{json}");
        assert_eq!(
            subtitles[index]["pts_time"]
                .as_str()
                .unwrap()
                .parse::<f64>()
                .unwrap(),
            *pts
        );
    }
}

#[test]
#[ignore = "requires ffmpeg and ffprobe; run explicitly in CI"]
fn ffmpeg_remux_keeps_all_subtitle_timestamps_without_warnings() {
    let dir = crate::mux::interop_tests::fixture_dir("pgs-remux");
    let input = dir.path().join("input.mkv");
    let output = dir.path().join("remux.mkv");
    std::fs::write(&input, mux(&sparse_sequence())).unwrap();
    let result = run(Command::new("ffmpeg")
        .args(["-nostdin", "-y", "-v", "warning", "-copyts", "-i"])
        .arg(&input)
        .args(["-map", "0", "-c", "copy"])
        .arg(&output));
    assert!(
        result.stderr.is_empty(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    let json = probe(&output, false);
    let packets = json["packets"].as_array().unwrap();
    assert_eq!(packets.len(), 4, "{json}");
    for (packet, pts) in packets.iter().zip([0.0, 3.0, 3600.0, 3603.0]) {
        assert_eq!(
            packet["pts_time"].as_str().unwrap().parse::<f64>().unwrap(),
            pts
        );
        assert!(!packet["flags"].as_str().unwrap().contains('C'), "{packet}");
    }
    // Remuxing must preserve both clear commands as empty compositions.
    let json = probe(&output, true);
    assert_eq!(json["frames"][1]["num_rects"], 0, "{json}");
    assert_eq!(json["frames"][3]["num_rects"], 0, "{json}");
}
