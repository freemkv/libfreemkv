use super::*;
use std::fs::File;

// What `record` leaves of a capture of `tracks` tracks: the counters, and the size of the file.
fn captured(
    name: &str,
    tracks: usize,
    record: impl FnOnce(&mut OpeningCapture),
) -> (Vec<usize>, u64) {
    let path = std::env::temp_dir().join(format!("fmk-diag-{name}-{}.bin", std::process::id()));
    let mut cap = OpeningCapture {
        file: File::create(&path).unwrap(),
        counts: vec![0; tracks],
    };
    record(&mut cap);
    let len = std::fs::metadata(&path).unwrap().len();
    let _ = std::fs::remove_file(&path);
    (cap.counts, len)
}

// A track index that does not fit the u8 record field is skipped, not aliased.
#[test]
fn opening_capture_skips_track_indices_above_255() {
    for (track, want) in [(255, (1, 15)), (256, (0, 0))] {
        let (counts, len) = captured("hi", 300, |cap| cap.record(track, 0, true, b"x"));
        assert_eq!((counts[track], len), want, "track {track}");
    }
}

// A failed write may leave a torn record, so capture stops on every track.
#[test]
fn opening_capture_write_error_disables_all_tracks() {
    let (counts, _) = captured("ro", 2, |cap| {
        // Open for reading only: writes fail.
        cap.file = File::open(std::env::current_exe().unwrap()).unwrap();
        cap.record(0, 0, true, b"x");
    });
    assert_eq!(counts, [OPENING_FRAMES_PER_TRACK; 2]);
}

#[test]
fn opening_capture_caps_each_track_and_ignores_unknown_tracks() {
    let (counts, len) = captured("cap", 2, |cap| {
        for _ in 0..OPENING_FRAMES_PER_TRACK + 5 {
            cap.record(0, 0, true, b"x");
        }
        cap.record(1, 0, false, b"y");
        cap.record(2, 0, true, b"z");
    });
    assert_eq!(counts, [OPENING_FRAMES_PER_TRACK, 1]);
    assert_eq!(len as usize, (OPENING_FRAMES_PER_TRACK + 1) * 15);
}

// A frame past the bound of the file, for all tracks together, ends its track's capture.
#[test]
fn opening_capture_is_bounded_in_bytes() {
    let big = vec![0u8; 20 << 20];
    let (counts, len) = captured("bytes", 2, |cap| {
        cap.record(0, 0, true, &big);
        cap.record(1, 0, true, &big);
        cap.record(0, 0, false, b"y");
    });
    assert_eq!(counts, [2, OPENING_FRAMES_PER_TRACK]);
    assert_eq!(len, (20 << 20) + 14 + 15);
}

#[test]
fn opening_capture_new_is_none_when_diag_is_off() {
    let path = std::env::temp_dir().join(format!("fmk-diag-off-{}.mkv", std::process::id()));
    assert!(OpeningCapture::new(&path, 3).is_none());
    let mut side = path.into_os_string();
    side.push(".opening.bin");
    assert!(!std::path::Path::new(&side).exists());
}

#[test]
fn codec_private_hex_renders_caps_and_handles_empty() {
    assert_eq!(codec_private_hex(None), "none");
    assert_eq!(codec_private_hex(Some(&[])), "none");
    assert_eq!(codec_private_hex(Some(&[0, 0, 1, 0xB3])), "000001B3");
    let blob = [0xAB; CODEC_PRIVATE_HEX_CAP + 5];
    let full = "AB".repeat(CODEC_PRIVATE_HEX_CAP);
    let at_cap = codec_private_hex(Some(&blob[..CODEC_PRIVATE_HEX_CAP]));
    assert_eq!(at_cap, full);
    assert_eq!(codec_private_hex(Some(&blob)), full + "..(+5B)");
}

#[test]
fn the_line_of_a_track_gives_its_field_order() {
    let stream = titles::test_util::video_stream(0x1011, titles::Codec::Hevc);
    for (field_order, want) in [(1, "TFF"), (6, "BFF"), (255, "—"), (14, "14")] {
        let track = crate::MkvTrack {
            field_order,
            ..crate::MkvTrack::video(&stream)
        };
        let (_, events) = crate::testlog::capture(|| dump_mkv_track(1, &track));
        let want = format!("field_order={want} ");
        assert!(events[0].message().contains(&want), "{want}");
    }
}

// A reader splits the side file by this: track, keyframe flag, pts, length, bytes.
#[test]
fn frame_record_layout_is_parseable() {
    let data = [0xDE, 0xAD, 0xBE, 0xEF];
    let pts = (-40_000_000i64).to_le_bytes();
    let want = [&[2, 1][..], &pts, &[4, 0, 0, 0], &data].concat();
    assert_eq!(frame_record(2, -40_000_000, true, &data), want);
    assert_eq!(frame_record(0, 0, false, &[]), [0; 14]);
}
