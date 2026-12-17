use super::*;

// 1/24 s in ns: the frame period of the fixtures.
const T: i64 = 41_666_667;

const SEQ: [u8; 10] = [0x00, 0x00, 0x01, 0x0F, 0xC0, 0, 0, 0, 0, 0];

fn pic(ptype: u8) -> Vec<u8> {
    vec![0x00, 0x00, 0x01, 0x0D, ptype]
}
const I: u8 = 0xC0;
const P: u8 = 0x00;
const B: u8 = 0x80;

fn frame(track: usize, pts: i64, data: Vec<u8>) -> PesFrame {
    PesFrame {
        track,
        pts,
        keyframe: false,
        data,
        duration_ns: None,
        discard_padding_ns: 0,
        source: None,
        coding: None,
    }
}

fn drain(v: &mut VfwPts) -> Vec<(usize, i64)> {
    std::iter::from_fn(|| v.pop())
        .map(|f| (f.track, f.pts))
        .collect()
}

// Decode order I P B B P B B with DTS one frame apart, as every VfW writer stamps it:
// each anchor is presented when the next anchor decodes, each B as it decodes.
#[test]
fn anchors_take_the_next_anchors_dts_and_b_pictures_their_own() {
    let mut v = VfwPts::new([(0, Some(SEQ.to_vec()))]).unwrap();
    let order = [I, P, B, B, P, B, B];
    for (k, &t) in order.iter().enumerate() {
        v.push(frame(0, k as i64 * T, pic(t)));
    }
    v.finish();
    let pts: Vec<i64> = drain(&mut v).into_iter().map(|(_, p)| p / T).collect();
    // Display order 0..7: I0 P3 B1 B2 P6 B4 B5 (one frame of decoder delay).
    assert_eq!(pts, [1, 4, 2, 3, 7, 5, 6]);
}

// Another track's frames keep their read order and timestamps; one read behind a
// waiting anchor waits with it.
#[test]
fn other_tracks_pass_through_in_read_order() {
    let mut v = VfwPts::new([(0, Some(SEQ.to_vec()))]).unwrap();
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
    let mut v = VfwPts::new([(0, Some(SEQ.to_vec()))]).unwrap();
    v.push(frame(0, 0, [&SEQ[..], &pic(I)].concat()));
    for k in 1..=MAX_HELD as i64 {
        v.push(frame(1, k, vec![0]));
    }
    v.push(frame(0, T, pic(B)));
    let out = drain(&mut v);
    assert!(
        (41_700_000..=41_720_000).contains(&FALLBACK_PERIOD_NS),
        "23.976 fps fallback period must be ~41.7 ms, got {FALLBACK_PERIOD_NS} ns"
    );
    assert_eq!(out[0], (0, FALLBACK_PERIOD_NS));
    assert_eq!(out[MAX_HELD + 1], (0, T));
    assert_eq!(out.len(), MAX_HELD + 2);
}
