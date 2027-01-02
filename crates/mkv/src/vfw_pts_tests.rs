use super::*;
use packetizer::test_util::pes_frame;

// 1/24 s in ns: the frame period of the fixtures.
const T: i64 = 41_666_667;

const SEQ: [u8; 10] = [0x00, 0x00, 0x01, 0x0F, 0xC0, 0, 0, 0, 0, 0];

fn pic(ptype: u8) -> Vec<u8> {
    vec![0x00, 0x00, 0x01, 0x0D, ptype]
}
const I: u8 = 0xC0;
const P: u8 = 0x00;
const B: u8 = 0x80;

fn frame(track: usize, pts: i64, data: Vec<u8>) -> Frame {
    pes_frame(track, pts, false, data)
}

// Tracks `0..tracks` are VC-1, each with its sequence header in the codec private.
fn vc1(tracks: usize) -> VfwPts {
    VfwPts::new((0..tracks).map(|t| (t, Some(SEQ.to_vec())))).unwrap()
}

fn drain(v: &mut VfwPts) -> Vec<(usize, i64)> {
    std::iter::from_fn(|| v.pop())
        .map(|f| (f.track, f.pts))
        .collect()
}

// Decode order I P B B P B B with DTS one frame apart, as every VfW writer stamps it:
// each anchor is presented when the next anchor decodes, each B as it decodes. So are
// access units without a frame start code (WVC1 from an ASF source).
#[test]
fn anchors_take_the_next_anchors_dts_and_b_pictures_their_own() {
    let payloads: [fn(u8) -> Vec<u8>; 2] = [pic, |ptype| vec![ptype, 0x55]];
    for payload in payloads {
        let mut v = vc1(1);
        for (k, ptype) in (0..).zip([I, P, B, B, P, B, B]) {
            v.push(frame(0, k * T, payload(ptype)));
        }
        v.finish();
        let pts: Vec<i64> = drain(&mut v).into_iter().map(|(_, p)| p / T).collect();
        // Display order 0..7: I0 P3 B1 B2 P6 B4 B5 (one frame of decoder delay).
        assert_eq!(pts, [1, 4, 2, 3, 7, 5, 6]);
    }
}

// Another track's frames keep their read order and timestamps; one read behind a
// waiting anchor waits with it.
#[test]
fn other_tracks_pass_through_in_read_order() {
    let mut v = vc1(1);
    v.push(frame(0, 0, [&SEQ[..], &pic(I)].concat()));
    v.push(frame(1, 5, vec![0xAA]));
    assert!(v.pop().is_none(), "the I waits for the next anchor");
    v.push(frame(0, T, pic(P)));
    assert_eq!(drain(&mut v), [(0, T), (1, 5)]);
    v.finish();
    assert_eq!(drain(&mut v), [(0, 2 * T)]);
}

// The sequence header can come in band only; until one is seen no picture type is
// known, and such frames keep their timestamp.
#[test]
fn a_sequence_header_in_band_is_used_and_unknown_frames_keep_their_timestamp() {
    let mut v = VfwPts::new([(0, None)]).unwrap();
    v.push(frame(0, 0, pic(I)));
    assert_eq!(drain(&mut v), [(0, 0)]);
    v.push(frame(0, T, [&SEQ[..], &pic(I)].concat()));
    v.push(frame(0, 2 * T, pic(P)));
    assert_eq!(drain(&mut v), [(0, 2 * T)]);
}

#[test]
fn no_vc1_track_needs_no_rebuild() {
    assert!(VfwPts::new(std::iter::empty()).is_none());
}

// A stream that never shows another anchor cannot hold every later frame: past the
// bound the waiting anchor is placed one frame (none measured yet: the fallback period)
// after the last DTS.
#[test]
fn a_waiting_anchor_is_placed_once_the_held_run_outgrows_its_bound() {
    let mut v = vc1(1);
    v.push(frame(0, 0, [&SEQ[..], &pic(I)].concat()));
    for k in 1..=MAX_HELD as i64 {
        v.push(frame(1, k, vec![0]));
    }
    v.push(frame(0, T, pic(B)));
    let out = drain(&mut v);
    // One frame at 23.976 fps.
    assert_eq!(out[0], (0, 41_708_333));
    assert_eq!(out[MAX_HELD + 1], (0, T));
    assert_eq!(out.len(), MAX_HELD + 2);
}

// The hold is bounded in bytes as well as frames: large frames behind a waiting anchor
// leave once more than 64 MiB are held, however many VC-1 tracks have an anchor in front.
#[test]
fn the_held_run_is_bounded_in_bytes() {
    const BLOCK: usize = 8 << 20;
    const BOUND: usize = 64 << 20;
    for vc1_tracks in [1, 3] {
        let mut v = vc1(vc1_tracks);
        for t in 0..vc1_tracks {
            v.push(frame(t, 0, pic(I)));
        }
        let mut held = 0;
        let mut out = Vec::new();
        for k in 1..=20 {
            v.push(frame(vc1_tracks, k, vec![0; BLOCK]));
            held += BLOCK;
            while let Some(f) = v.pop() {
                if f.track == vc1_tracks {
                    held -= f.data.len();
                }
                out.push((f.track, f.pts));
            }
            assert!(held <= BOUND, "{vc1_tracks} VC-1 tracks: {held} bytes held");
            assert_eq!(
                out.is_empty(),
                k < 8,
                "{vc1_tracks} VC-1 tracks: the anchor waits up to the bound ({k})"
            );
        }
        for (t, got) in out.iter().take(vc1_tracks).enumerate() {
            assert_eq!(*got, (t, FALLBACK_PERIOD_NS), "placed as at the frame cap");
        }
        assert_eq!(out.len(), vc1_tracks + 20, "read order, nothing lost");
    }
}

// A damaged block time behind a picture does not show it before it decodes.
#[test]
fn a_waiting_anchor_is_never_placed_before_its_own_dts() {
    let mut v = vc1(1);
    v.push(frame(0, 5_000 * T, pic(I)));
    v.push(frame(0, 2 * T, pic(P)));
    assert_eq!(drain(&mut v), [(0, 5_000 * T)]);
}

// A crafted unit must not leave its megabytes behind as the track's sequence header.
#[test]
fn an_in_band_sequence_header_is_kept_bounded() {
    let mut v = VfwPts::new([(0, None)]).unwrap();
    let mut unit = SEQ.to_vec();
    unit.resize(8 << 20, 0x55);
    v.push(frame(0, 0, unit));
    let kept = v.tracks[0].as_ref().unwrap().seq_header.as_ref().unwrap();
    assert!(kept.starts_with(&SEQ));
    assert!(kept.len() <= 64 << 10, "{} bytes kept", kept.len());
}

// Pictures whose type cannot be read keep their decode timestamp as PTS, which may be
// wrong: said once per track.
#[test]
fn unreadable_picture_types_are_reported_once_per_track() {
    let (out, events) = crate::testlog::capture(|| {
        let mut v = VfwPts::new([(0, None), (1, None)]).unwrap();
        for k in 0..4 {
            v.push(frame(0, k * T, pic(I)));
            v.push(frame(1, k * T, pic(P)));
        }
        drain(&mut v)
    });
    let want: Vec<_> = (0..4).flat_map(|k| [(0, k * T), (1, k * T)]).collect();
    assert_eq!(out, want);
    let warned: Vec<_> = events
        .iter()
        .filter(|e| e.target == "mkv" && e.level == tracing::Level::WARN)
        .filter_map(|e| e.field("track"))
        .collect();
    assert_eq!(warned, ["0", "1"]);
}

// The last anchor is placed from the pictures around it, not from a damaged block timestamp
// far ahead of them.
#[test]
fn the_last_anchor_is_placed_after_the_latest_picture_not_the_largest_timestamp() {
    let mut v = vc1(1);
    for (dts, ptype) in [(0, I), (T, P), (2 * T, P), (5_000 * T, B), (4 * T, P)] {
        v.push(frame(0, dts, pic(ptype)));
    }
    v.finish();
    assert_eq!(drain(&mut v).last(), Some(&(0, 5 * T)));
}
