use super::*;

// A track index that does not fit the u8 record field is skipped, not aliased.
#[test]
fn opening_capture_skips_track_indices_above_255() {
    let path = std::env::temp_dir().join(format!("fmk-diag-hi-{}.bin", std::process::id()));
    let file = std::fs::File::create(&path).unwrap();
    let mut cap = OpeningCapture {
        file,
        counts: vec![0; 300],
    };
    cap.record(256, 0, true, b"x");
    let len = std::fs::metadata(&path).unwrap().len();
    let _ = std::fs::remove_file(&path);
    assert_eq!(len, 0, "idx 256 must not write an aliased track-0 record");
    assert_eq!(cap.counts[256], 0);
}

// A failed write may leave a torn record, so capture stops on every track.
#[test]
fn opening_capture_write_error_disables_all_tracks() {
    let path = std::env::temp_dir().join(format!("fmk-diag-ro-{}.bin", std::process::id()));
    std::fs::write(&path, b"").unwrap();
    let file = std::fs::File::open(&path).unwrap(); // read-only: writes fail
    let mut cap = OpeningCapture {
        file,
        counts: vec![0; 2],
    };
    cap.record(0, 0, true, b"x");
    let _ = std::fs::remove_file(&path);
    assert_eq!(
        cap.counts[1], OPENING_FRAMES_PER_TRACK,
        "other tracks must stop after a write error"
    );
}

// The per-track cap stops one track at OPENING_FRAMES_PER_TRACK records without
// affecting another, and an out-of-range track index is ignored.
#[test]
fn opening_capture_caps_each_track_and_ignores_unknown_tracks() {
    let path = std::env::temp_dir().join(format!("fmk-diag-cap-{}.bin", std::process::id()));
    let file = std::fs::File::create(&path).unwrap();
    let mut cap = OpeningCapture {
        file,
        counts: vec![0; 2],
    };
    for _ in 0..OPENING_FRAMES_PER_TRACK + 5 {
        cap.record(0, 0, true, b"x");
    }
    cap.record(1, 0, false, b"y");
    cap.record(2, 0, true, b"z");
    let len = std::fs::metadata(&path).unwrap().len();
    let _ = std::fs::remove_file(&path);
    assert_eq!(cap.counts, vec![OPENING_FRAMES_PER_TRACK, 1]);
    assert_eq!(len as usize, (OPENING_FRAMES_PER_TRACK + 1) * 15);
}

// With the diag target off, no side file is created and the rip is unaffected.
#[test]
fn opening_capture_new_is_none_when_diag_is_off() {
    let path = std::env::temp_dir().join(format!("fmk-diag-off-{}.mkv", std::process::id()));
    assert!(OpeningCapture::new(&path, 3).is_none());
    let mut side = path.as_os_str().to_os_string();
    side.push(".opening.bin");
    assert!(!std::path::Path::new(&side).exists());
}

// The side file is bounded in bytes too: a frame past the bound ends its track's capture.
#[test]
fn opening_capture_is_bounded_in_bytes() {
    let path = std::env::temp_dir().join(format!("fmk-diag-bytes-{}.bin", std::process::id()));
    let file = std::fs::File::create(&path).unwrap();
    let mut cap = OpeningCapture {
        file,
        counts: vec![0; 2],
    };
    cap.record(0, 0, true, &vec![0u8; 33 << 20]);
    cap.record(1, 0, false, b"y");
    let len = std::fs::metadata(&path).unwrap().len();
    let _ = std::fs::remove_file(&path);
    assert_eq!(cap.counts, vec![OPENING_FRAMES_PER_TRACK, 1]);
    assert_eq!(len, 15);
}

#[test]
fn codec_private_hex_renders_caps_and_handles_empty() {
    // None / empty → "none" (no hex). The Windows-fps diagnosis only needs
    // the seq-header prefix, so render it but cap long blobs.
    assert_eq!(codec_private_hex(None), "none");
    assert_eq!(codec_private_hex(Some(&[])), "none");
    // Short blob: full uppercase hex, no suffix. An MPEG-2 seq header starts
    // 00 00 01 B3 — exactly what a reader greps for in a bug log.
    assert_eq!(
        codec_private_hex(Some(&[0x00, 0x00, 0x01, 0xB3])),
        "000001B3"
    );
    // Over the cap: first CODEC_PRIVATE_HEX_CAP bytes + a "..(+NB)" summary.
    let big = vec![0xABu8; CODEC_PRIVATE_HEX_CAP + 5];
    let s = codec_private_hex(Some(&big));
    assert!(s.starts_with(&"AB".repeat(CODEC_PRIVATE_HEX_CAP)), "{s}");
    assert!(s.ends_with("..(+5B)"), "{s}");
}

#[test]
fn frame_record_layout_is_parseable() {
    // The .opening.bin record framing must round-trip so a future tool can
    // split the side file back into frames without the disc:
    // [track:u8][keyframe:u8][pts_ns:i64 LE][len:u32 LE][raw bytes].
    let data = [0xDEu8, 0xAD, 0xBE, 0xEF];
    let rec = frame_record(2, -40_000_000, true, &data);
    assert_eq!(rec.len(), 14 + data.len());
    assert_eq!(rec[0], 2, "track index");
    assert_eq!(rec[1], 1, "keyframe flag");
    assert_eq!(
        i64::from_le_bytes(rec[2..10].try_into().unwrap()),
        -40_000_000,
        "pts_ns survives (signed — opening back-anchor can be negative)"
    );
    assert_eq!(
        u32::from_le_bytes(rec[10..14].try_into().unwrap()),
        4,
        "len"
    );
    assert_eq!(&rec[14..], &data, "raw frame bytes follow");
    // A non-keyframe records the flag as 0.
    let delta = frame_record(0, 0, false, &[]);
    assert_eq!(delta[1], 0);
    assert_eq!(u32::from_le_bytes(delta[10..14].try_into().unwrap()), 0);
}
