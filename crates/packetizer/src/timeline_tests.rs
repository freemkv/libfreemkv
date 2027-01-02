use super::*;
use crate::codec::coding::CodingType;
use crate::test_util;
use crate::test_util::pes_packet;

const S: i64 = 1_000_000_000; // 1 second in ns

// Convenience: a video frame drives epoch decisions; non-video rides the
// current offset. These wrappers make the test intent explicit.
fn adj_video(tc: &mut TimelineContinuity, p: i64) -> i64 {
    tc.adjust(p, true, 0)
}
fn adj_other(tc: &mut TimelineContinuity, p: i64) -> i64 {
    tc.adjust(p, false, 1)
}

// Characterization of the BUG: two clips concatenated with a PTS reset at the boundary must
// come out monotonic and continuous.
#[test]
fn continuity_rebases_clip_boundary_reset() {
    // Clip1 video rising to 10s, then clip2 RESETS near 0 — non-seamless.
    let clip1: Vec<i64> = (0..=10).map(|i| i * S).collect(); // 0..10s
    let clip2: Vec<i64> = (0..=10).map(|i| i * S).collect(); // resets to 0..10s
    let raw: Vec<i64> = clip1.iter().chain(clip2.iter()).copied().collect();

    // Uncorrected (the bug): the sequence is NOT monotonic — clip2's first
    // frame (0) is 10s below clip1's last (10s).
    assert!(
        raw.windows(2).any(|w| w[1] < w[0]),
        "precondition: raw clip-reset sequence is non-monotonic"
    );

    // Corrected: strictly non-decreasing, and clip2 continues AFTER clip1.
    let mut tc = TimelineContinuity::new();
    let out: Vec<i64> = raw.iter().map(|&p| adj_video(&mut tc, p)).collect();
    assert!(
        out.windows(2).all(|w| w[1] >= w[0]),
        "corrected timeline must be monotonic non-decreasing, got {out:?}"
    );
    // Clip2's first frame lands just after clip1's last (10s) + the gap.
    assert_eq!(out[11], 10 * S + DISCONTINUITY_GAP_NS);
    // Clip2's last frame is offset by the whole of clip1, not back near 0.
    assert!(out[21] > 19 * S);
}

/// Regression guard: NORMAL B-frame reorder (a small backward dip, well
/// under the discontinuity threshold) on VIDEO must pass through UNCHANGED.
#[test]
fn continuity_preserves_bframe_reorder() {
    let mut tc = TimelineContinuity::new();
    // I, P(+3 frames), B, B, B — presentation PTS dips backward by ~2
    // frames (~83ms), far under the 3s threshold.
    let raw = [0i64, 125_000_000, 42_000_000, 83_000_000, 250_000_000];
    let out: Vec<i64> = raw.iter().map(|&p| adj_video(&mut tc, p)).collect();
    assert_eq!(out, raw, "B-frame reorder must pass through unchanged");
    assert_eq!(tc.offset_ns, 0, "no rebase for sub-threshold reorder");
}

/// A legitimate FORWARD gap (a real timing gap within a clip) on VIDEO must
/// be PRESERVED, not clamped — only backward video clip-boundary jumps are
/// rebased.
#[test]
fn continuity_preserves_forward_gap() {
    let mut tc = TimelineContinuity::new();
    let raw = [0i64, S, 2 * S + 500_000_000, 4 * S]; // a 1.5s gap mid-stream
    let out: Vec<i64> = raw.iter().map(|&p| adj_video(&mut tc, p)).collect();
    assert_eq!(out, raw, "forward gap preserved verbatim");
    assert_eq!(tc.offset_ns, 0, "no rebase on forward progression");
}

// The output timeline must never go BACKWARDS at a clip join. Audit finding, measured
// against the real 00801.mpls marks.
#[test]
fn a_clip_join_never_rewinds_the_output_timeline() {
    let clips = seamless_branching_clips();
    let mut plan = SeamPlan::from_clips(&clips).expect("the real table must plan");
    let a = plan
        .place(7_910_000_000_000, 0, true, None)
        .expect("a frame inside clip 5 is placed");
    // Clip 6's file opens 8s below its own IN mark.
    let b = plan.place(7_845_000_000_000, 0, true, None);
    if let Some(b) = b {
        assert!(
            b >= a,
            "output rewound {}s at a clip join (from {a} to {b})",
            (a - b) as f64 / 1e9
        );
    } else {
        // Dropped as pre-mark material — correct, and it must be COUNTED so
        // the volume gates in the sinks can see it.
        assert!(
            plan.dropped_total() > 0,
            "a dropped frame must be counted, or the finish() gates are blind to it"
        );
    }
}

// A glitched PTS must not strand a track on a later clip forever. Audit finding against the
// large-backstep branch.
#[test]
fn a_glitched_pts_does_not_strand_a_track_on_a_later_clip() {
    let clips = seamless_branching_clips();
    let mut plan = SeamPlan::from_clips(&clips).expect("plan");
    // Clip 0 is (188955000, 271486824) -> 4199.0s .. 6033.04s
    let good = plan
        .place(5_000_000_000_000, 1, false, None)
        .expect("a frame inside clip 0 is placed");
    // A damaged PTS well below clip 0's IN: a >3s backstep that is NOT a
    // clip change. It should be dropped, and the cursor must not move.
    assert!(
        plan.place(4_000_000_000_000, 1, false, None).is_none(),
        "a frame before the first clip's IN is not placeable"
    );
    // The very next good frame must still be placed, on the same clip.
    let after = plan
        .place(5_001_000_000_000, 1, false, None)
        .expect("the track must recover on the next good frame, not be stranded");
    assert_eq!(
        after - good,
        1_000_000_000,
        "the recovered frame must land 1s after the last good one, on the same clip"
    );
}

// The three placements audit round 7 enumerated. A track's output never runs backwards, and
// a bad frame never strands the cursor.
#[test]
fn output_never_rewinds_and_a_bad_frame_never_strands() {
    let clips = seamless_branching_clips();

    // (1) A clip opening ON its IN mark after a tail frame past the previous
    //     clip's OUT: the old guard misread this as a crossing, dropping ~28 min.
    let mut plan = SeamPlan::from_clips(&clips).expect("plan");
    let tail = plan
        .place(7_910_830_000_000, 0, true, None)
        .expect("tail placed");
    let open = plan.place(7_853_000_000_000, 0, true, None);
    if let Some(open) = open {
        assert!(open >= tail, "clip 6 opening rewound the output");
    }
    // Whatever happened to that frame, the clip must still play: a frame
    // well inside clip 6 has to be placed, not stranded.
    let mid = plan.place(9_000_000_000_000, 0, true, None);
    assert!(mid.is_some(), "clip 6 was stranded and 28 minutes lost");

    // (2) The LAST clip. The old guard skipped itself there (`clip + 1 <
    //     len`), leaving the rewind completely unguarded at the 9->10 seam.
    let mut plan = SeamPlan::from_clips(&clips).expect("plan");
    let a = plan
        .place(10_030_000_000_000, 1, false, None)
        .expect("clip 9 tail");
    if let Some(b) = plan.place(9_954_375_000_000, 1, false, None) {
        assert!(
            b >= a,
            "the last clip rewound the output by {}s",
            (a - b) as f64 / 1e9
        );
    }

    // (3) A glitch in the MIDDLE of a long clip. It satisfies "inside the
    //     current clip", so the old guard advanced and stranded the rest.
    let mut plan = SeamPlan::from_clips(&clips).expect("plan");
    let good = plan
        .place(9_000_000_000_000, 0, true, None)
        .expect("clip 6 frame");
    let _ = plan.place(8_995_000_000_000, 0, true, None); // glitched, may drop
    let after = plan
        .place(9_001_000_000_000, 0, true, None)
        .expect("the clip must keep playing after one bad timestamp");
    assert!(after >= good, "a mid-clip glitch rewound the output");
}

// The output offset `from_clips` computes for a clip: the sum of every
// earlier clip's playable duration, minus its own IN.
fn plan_offset_for(clips: &[titles::Clip], want: &titles::Clip) -> i64 {
    let mut cum = 0i64;
    for c in clips {
        let in_ns = mpls_ticks_to_ns(c.in_time);
        let out_ns = mpls_ticks_to_ns(c.out_time);
        if c.clip_id == want.clip_id && c.in_time == want.in_time {
            return cum;
        }
        cum += out_ns - in_ns;
    }
    cum
}

fn clips_with_spans() -> Vec<titles::Clip> {
    let mut clips = seamless_branching_clips();
    // Each clip's stream occupies a contiguous run of the feed. Sizes are
    // arbitrary but ordered and contiguous, which is what the plan checks.
    let mut pos = 0u64;
    for c in clips.iter_mut() {
        let len = 1_000_000u64;
        c.feed_span = Some((pos, pos + len));
        pos += len;
    }
    clips
}

/// The case four rounds of mark heuristics could not get right: inside an
/// overlap, clip k's OUT is AFTER clip k+1's IN, so one timestamp is valid
/// in both. The byte offset says which clip the frame actually came from.
#[test]
fn provenance_picks_the_clip_the_frame_came_from_inside_an_overlap() {
    let clips = clips_with_spans();
    let mut plan = SeamPlan::from_clips(&clips).expect("plan");
    // 7900s is inside clip 5 [7707.875, 7910.786] AND clip 6 [7853, 9539].
    let raw = 7_900_000_000_000i64;
    let in5 = plan
        .place(raw, 0, true, Some(5_500_000))
        .expect("clip 5 byte");
    let mut plan2 = SeamPlan::from_clips(&clips).expect("plan");
    let in6 = plan2
        .place(raw, 0, true, Some(6_500_000))
        .expect("clip 6 byte");
    assert_ne!(
        in5, in6,
        "the same timestamp from different clips must place differently — \
             that difference is exactly what marks alone cannot see"
    );
}

// Every track of a clip lives in the SAME stream file, so provenance makes video, audio and
// subtitles agree by construction.
#[test]
fn all_tracks_of_one_clip_agree_under_provenance() {
    let clips = clips_with_spans();
    let mut plan = SeamPlan::from_clips(&clips).expect("plan");
    let raw = 7_900_000_000_000i64;
    let byte = Some(5_500_000);
    let video = plan.place(raw, 0, true, byte).expect("video");
    let audio = plan.place(raw, 1, false, byte).expect("audio");
    let subs = plan.place(raw, 2, false, byte).expect("subtitle");
    assert_eq!(video, audio, "audio must land where video did");
    assert_eq!(video, subs, "subtitles must land where video did");
}

/// A clip's file is not trimmed to its marks, so it can carry material the
/// playlist excludes. That material is dropped — and COUNTED, or the volume
/// gates in the sinks are blind to it.
#[test]
fn material_outside_its_own_clips_marks_is_dropped_and_counted() {
    let clips = clips_with_spans();
    let mut plan = SeamPlan::from_clips(&clips).expect("plan");
    // Clip 5 spans [7707.875, 7910.786]; 7700s is before its IN.
    assert!(
        plan.place(7_700_000_000_000, 0, true, Some(5_500_000))
            .is_none(),
        "pre-mark material must not be emitted"
    );
    assert_eq!(plan.dropped_total(), 1, "and it must be counted");
}

// A distrusted plan places a frame with a byte offset as a fresh plan places it without one.
fn places_by_marks(plan: &mut SeamPlan, clips: &[titles::Clip]) {
    let mut fresh = SeamPlan::from_clips(clips).expect("plan");
    assert_eq!(
        plan.place(7_900_000_000_000, 0, true, Some(6_500_000)),
        fresh.place(7_900_000_000_000, 0, true, None)
    );
}

/// If the spans do not tile the feed, an offset means nothing — so the plan
/// must IGNORE provenance rather than trust a broken map, and fall back to
/// the mark heuristics (the 1.6.0 behaviour).
#[test]
fn a_broken_span_map_is_not_trusted() {
    let mut clips = clips_with_spans();
    clips[3].feed_span = None; // a hole
    let mut plan = SeamPlan::from_clips(&clips).expect("plan");
    assert!(
        !plan.spans_trusted,
        "a gap in the spans must disable provenance, not select a wrong clip"
    );
    places_by_marks(&mut plan, &clips);

    let mut gapped = clips_with_spans();
    gapped[4].feed_span = Some((99_000_000, 99_100_000)); // discontiguous
    let mut plan = SeamPlan::from_clips(&gapped).expect("plan");
    assert!(
        !plan.spans_trusted,
        "a discontiguous span must not be trusted"
    );
    places_by_marks(&mut plan, &gapped);

    let good = SeamPlan::from_clips(&clips_with_spans()).expect("plan");
    assert!(
        good.spans_trusted,
        "contiguous spans from 0 must be trusted"
    );
}

// A clip FILE referenced by two adjacent PlayItems shares one feed span but each carries
// its OWN marks; both halves must be kept.
#[test]
fn a_clip_split_across_two_play_items_keeps_both_halves() {
    // One file, one span. Two PlayItems: [0s,10s) then [10s,20s).
    const SPAN: (u64, u64) = (0, 4_000_000);
    let mk = |in_t: u32, out_t: u32| titles::Clip {
        feed_span: Some(SPAN),
        duration_secs: 10.0,
        ..test_util::clip("00001", in_t, out_t)
    };
    // 45 kHz ticks: 10 s = 450_000, 20 s = 900_000.
    let clips = vec![mk(0, 450_000), mk(450_000, 900_000)];
    let mut plan = SeamPlan::from_clips(&clips).expect("two PlayItems, one file");
    assert!(plan.spans_trusted, "one file legitimately has one span");

    // A frame from the SECOND PlayItem's range, read from within the file.
    let raw = mpls_ticks_to_ns(600_000); // 13.33 s — inside [10s, 20s)
    let placed = plan.place(raw, 0, false, Some(2_000_000));
    assert!(
        placed.is_some(),
        "a frame in the second PlayItem's marks must be kept — it resolves \
             to the same span as the first, so only its timestamp can say which \
             half of the file it belongs to"
    );
    assert_eq!(
        plan.dropped_total(),
        0,
        "nothing from a legitimately referenced half may be dropped"
    );
}

/// A coded-type-only picture: the keyframe I, else a P.
fn pic(keyframe: bool) -> SeamPic {
    use crate::codec::PictureInfo;
    let ct = if keyframe {
        CodingType::I
    } else {
        CodingType::P
    };
    SeamPic {
        keyframe,
        coding: Some(PictureInfo::coding_type_only(ct)),
    }
}

// A PlayItem's IN mark need not sit on a GOP's I-picture: a player decodes from the
// preceding entry point and suppresses display until IN. The plan trims by each frame's
// own PTS, so a picture predicted from the I it trimmed before IN must go too.
#[test]
fn the_in_mark_never_keeps_a_picture_whose_reference_it_dropped() {
    const F: i64 = 41_708_333; // one 23.976 fps frame (ns)
    let clips = vec![titles::Clip {
        marks_on_pes_clock: true,
        feed_span: Some((0, 1_000_000)),
        clip_id: "00001".into(),
        in_time: 45_000, // IN = 1 s, mid-GOP
        out_time: 450_000,
        duration_secs: 9.0,
        source_packets: 0,
    }];
    let mut plan = SeamPlan::from_clips(&clips).expect("one clip");
    // Decode order: I (display 0.958 s, before IN), then P predicted from it
    // (display 1.083 s, after IN).
    let i_kept = plan
        .place_picture(S - F, 0, true, Some(0), pic(true))
        .is_some();
    let p_kept = plan
        .place_picture(S + 2 * F, 0, true, Some(100), pic(false))
        .is_some();
    assert!(
        i_kept || !p_kept,
        "the P is kept but its reference I was dropped (i_kept={i_kept}, p_kept={p_kept})"
    );
}

/// One clip, IN = 1 s, OUT = 10 s, and a placer of `(display ns, keyframe, coding type)`
/// pictures in decode order returning which were kept.
fn place_run(pics: &[(i64, bool, CodingType)]) -> (Vec<bool>, u64) {
    let clips = vec![titles::Clip {
        feed_span: Some((0, 1_000_000)),
        ..test_util::clip("00001", 45_000, 450_000)
    }];
    let mut plan = SeamPlan::from_clips(&clips).expect("one clip");
    let kept = pics
        .iter()
        .enumerate()
        .map(|(i, &(ns, keyframe, ct))| {
            let p = SeamPic {
                keyframe,
                coding: Some(crate::codec::PictureInfo::coding_type_only(ct)),
            };
            plan.place_picture(ns, 0, true, Some(i as u64), p).is_some()
        })
        .collect();
    (kept, plan.dropped_for(0))
}

const F: i64 = 41_708_333; // one 23.976 fps frame (ns)

// The OUT mark trims an anchor displayed after it, which B-pictures displayed before it
// were decoded after and predict from.
#[test]
fn the_out_mark_never_keeps_a_picture_whose_reference_it_dropped() {
    use CodingType::*;
    let out = 10 * S;
    let (kept, dropped) = place_run(&[
        (out - 3 * F, true, I),
        (out + F, false, P),
        (out - 2 * F, false, B),
        (out - F, false, B),
    ]);
    assert_eq!(kept, [true, false, false, false]);
    assert_eq!(dropped, 3);
}

// The common opening: IN on the I-picture, its leading B-pictures before IN. Nothing
// after the I predicts from them.
#[test]
fn leading_pictures_trimmed_before_the_in_mark_keep_the_rest_of_the_gop() {
    use CodingType::*;
    let (kept, dropped) = place_run(&[
        (S, true, I),
        (S - 2 * F, false, B),
        (S - F, false, B),
        (S + 3 * F, false, P),
        (S + F, false, B),
        (S + 2 * F, false, B),
    ]);
    assert_eq!(kept, [true, false, false, true, true, true]);
    assert_eq!(dropped, 2);
}

// After a trimmed I the track resumes at the next keyframe, without that keyframe's
// leading pictures (they predict from the dropped P), and with its trailing ones.
#[test]
fn a_mid_gop_in_mark_resumes_at_the_next_keyframe_without_its_leading_pictures() {
    use CodingType::*;
    let (kept, _) = place_run(&[
        (S - F, true, I),
        (S + 2 * F, false, P),
        (S + 5 * F, true, I),
        (S + 3 * F, false, B),
        (S + 8 * F, false, P),
        (S + 6 * F, false, B),
    ]);
    assert_eq!(kept, [false, false, true, false, true, true]);
}

#[test]
fn a_repeated_clip_shares_one_span_and_is_still_trusted() {
    let mut clips = clips_with_spans();
    let dup = clips[2].feed_span;
    clips[3].feed_span = dup;
    // Re-tile the rest so the run stays contiguous after the duplicate.
    let (_, end) = dup.unwrap();
    let mut pos = end;
    for c in clips.iter_mut().skip(4) {
        c.feed_span = Some((pos, pos + 1_000_000));
        pos += 1_000_000;
    }
    let plan = SeamPlan::from_clips(&clips).expect("plan");
    assert!(
        plan.spans_trusted,
        "a repeated clip reusing its first reference's span is legitimate"
    );
}

// A source that stamps no provenance (a mkv:// remux) must still work by falling back to
// the mark heuristics.
#[test]
fn no_provenance_still_places_by_marks() {
    let clips = clips_with_spans();
    let mut plan = SeamPlan::from_clips(&clips).expect("plan");
    // `is_some()` alone would pass even for the WRONG clip. This timestamp sits
    // in a real OVERLAP, so pinning one clip would assert a coin-flip; the
    // invariant checked instead is that the placement matches SOME clip whose marks contain it.
    let raw = 7_900_000_000_000i64;
    let placed = plan
        .place(raw, 0, true, None)
        .expect("a frame with no source offset must still be placed");

    let candidates: Vec<i64> = clips
        .iter()
        .filter(|c| raw >= mpls_ticks_to_ns(c.in_time) && raw <= mpls_ticks_to_ns(c.out_time))
        .map(|c| raw - mpls_ticks_to_ns(c.in_time) + plan_offset_for(&clips, c))
        .collect();
    assert!(
        !candidates.is_empty(),
        "fixture check: the probe timestamp must sit inside at least one clip"
    );
    assert!(
        candidates.contains(&placed),
        "placed at {placed}, but no clip containing this timestamp maps it there \
             (candidates {candidates:?}) — a frame was given a clip it does not belong to"
    );
}

// On frames that are NOT ambiguous, provenance and the mark heuristics must give the SAME
// answer — the strongest available cross-check.
#[test]
fn provenance_agrees_with_marks_wherever_marks_are_unambiguous() {
    let clips = clips_with_spans();
    let plain = seamless_branching_clips();
    let mut disagreements = Vec::new();

    for (i, c) in clips.iter().enumerate() {
        let in_ns = mpls_ticks_to_ns(c.in_time);
        let out_ns = mpls_ticks_to_ns(c.out_time);
        // Sample across the clip.
        for f in [1u32, 2, 4, 8] {
            let raw = in_ns + (out_ns - in_ns) / f as i64;
            // Unambiguous = inside THIS clip's marks and no other's.
            let owners = clips
                .iter()
                .filter(|o| {
                    raw >= mpls_ticks_to_ns(o.in_time) && raw <= mpls_ticks_to_ns(o.out_time)
                })
                .count();
            if owners != 1 {
                continue;
            }
            let (s, _) = c.feed_span.expect("span");
            let mut a = SeamPlan::from_clips(&clips).expect("plan");
            let mut b = SeamPlan::from_clips(&plain).expect("plan");
            let by_bytes = a.place(raw, 0, true, Some(s + 10));
            let by_marks = b.place(raw, 0, true, None);
            if by_bytes != by_marks {
                disagreements.push((i, raw, by_bytes, by_marks));
            }
        }
    }
    assert!(
        disagreements.is_empty(),
        "provenance and marks disagreed on unambiguous frames: {disagreements:?}"
    );
}

// Walk a whole title through the plan with provenance: output never moves backwards, and
// the total span matches the declared duration.
#[test]
fn a_full_pass_over_the_real_table_is_monotonic_and_totals_correctly() {
    let clips = clips_with_spans();
    let mut plan = SeamPlan::from_clips(&clips).expect("plan");
    let declared: i64 = clips
        .iter()
        .map(|c| mpls_ticks_to_ns(c.out_time) - mpls_ticks_to_ns(c.in_time))
        .sum();

    let mut last: Option<i64> = None;
    let mut first: Option<i64> = None;
    let mut placed = 0u64;
    for c in &clips {
        let (s, e) = c.feed_span.expect("span");
        let in_ns = mpls_ticks_to_ns(c.in_time);
        let out_ns = mpls_ticks_to_ns(c.out_time);
        // 40 frames per clip, evenly spaced, each stamped from its own span.
        for k in 0..40i64 {
            let raw = in_ns + (out_ns - in_ns) * k / 40;
            let byte = s + (e - s) * k as u64 / 40;
            if let Some(out) = plan.place(raw, 0, true, Some(byte)) {
                if let Some(l) = last {
                    assert!(
                        out >= l,
                        "output moved backwards: {l} -> {out} (clip {}, raw {raw})",
                        c.clip_id
                    );
                }
                first.get_or_insert(out);
                last = Some(out);
                placed += 1;
            }
        }
    }
    assert!(placed > 400, "most frames must be placed, got {placed}");
    let span = last.expect("last") - first.expect("first");
    // Within one clip's frame spacing of the declared duration.
    let slack = declared / 40;
    assert!(
        (span - declared).abs() <= slack,
        "output span {span} differs from declared {declared} by more than {slack}"
    );
}

/// A heavily branched title — the hoard has discs with 900 PlayItems —
/// must resolve every frame to the right clip, and must do it by binary
/// search rather than by scanning 900 entries per frame per track.
#[test]
fn a_nine_hundred_clip_title_resolves_every_frame_correctly() {
    const N: u32 = 900;
    const CLIP_TICKS: u32 = 10 * 45_000; // 10s each
    const CLIP_BYTES: u64 = 5_000_000;
    let clips: Vec<titles::Clip> = (0..N)
        .map(|i| titles::Clip {
            duration_secs: 10.0,
            feed_span: Some((i as u64 * CLIP_BYTES, (i as u64 + 1) * CLIP_BYTES)),
            ..test_util::clip(&format!("{i:05}"), i * CLIP_TICKS, (i + 1) * CLIP_TICKS)
        })
        .collect();
    let mut plan = SeamPlan::from_clips(&clips).expect("plan");
    assert!(
        plan.spans_trusted,
        "a contiguous 900-clip table must be trusted"
    );

    // Every clip, sampled at its middle, must place — and monotonically.
    let mut last: Option<i64> = None;
    for i in 0..N {
        let raw = mpls_ticks_to_ns(i * CLIP_TICKS + CLIP_TICKS / 2);
        let byte = i as u64 * CLIP_BYTES + CLIP_BYTES / 2;
        let out = plan
            .place(raw, 0, true, Some(byte))
            .unwrap_or_else(|| panic!("clip {i} did not place"));
        if let Some(l) = last {
            assert!(out >= l, "output moved backwards at clip {i}: {l} -> {out}");
        }
        last = Some(out);
    }

    // The lookup must find the right clip from an arbitrary byte, not just
    // in ascending order — a track can arrive out of step with another.
    for i in [0u32, 1, 449, 898, 899] {
        let byte = i as u64 * CLIP_BYTES + 7;
        assert_eq!(
            plan.clip_at_byte(byte),
            Some(i as usize),
            "byte {byte} must resolve to clip {i}"
        );
    }
    assert_eq!(
        plan.clip_at_byte(N as u64 * CLIP_BYTES + 1),
        None,
        "a byte past the last clip belongs to no clip"
    );
}

// A title whose PlayItems all reference ONE clip file: spans are TRUSTED but carry no info
// on which PlayItem a byte belongs to.
#[test]
fn one_clip_file_behind_every_play_item_is_not_distinguishable_by_byte() {
    const N: u32 = 8;
    const SPAN: (u64, u64) = (0, 40_000_000_000);
    const SEG: u32 = 600 * 45_000; // 10 min per sub-range
    let clips: Vec<titles::Clip> = (0..N)
        .map(|i| titles::Clip {
            marks_on_pes_clock: true,
            clip_id: "00001".into(), // the SAME file every time
            in_time: i * SEG,
            out_time: (i + 1) * SEG,
            duration_secs: 600.0,
            source_packets: 0,
            feed_span: Some(SPAN),
        })
        .collect();
    let mut plan = SeamPlan::from_clips(&clips).expect("plan");
    assert!(
        plan.spans_trusted,
        "identical spans pass the tiling check -- one file has one span"
    );
    // A byte offset alone cannot say which of the 8 ranges a frame belongs
    // to: every byte in the file resolves to the FIRST play item.
    for b in [0u64, 1_000_000, 20_000_000_000, 39_999_999_999] {
        assert_eq!(
            plan.clip_at_byte(b),
            Some(0),
            "byte {b} resolves to the first play item, always"
        );
    }

    // ...which is why placement must finish the job with the timestamp: this
    // used to drop 7/8 of the title (frames judged against the wrong range's marks).
    for i in 0..N {
        let mid = mpls_ticks_to_ns(i * SEG + SEG / 2);
        let placed = plan
            .place(mid, 0, false, Some(1_000_000))
            .unwrap_or_else(|| panic!("a frame in play item {i}'s marks must be kept"));
        assert!(placed >= 0, "play item {i} placed at {placed}");
    }
    assert_eq!(
        plan.dropped_total(),
        0,
        "no range of a legitimately split file may be dropped"
    );
}

// Marks that do not advance across the title are normal (each clip has its own STC) and are
// PLACED, since every track carries a byte offset.
#[test]
fn marks_that_do_not_advance_are_placed_by_provenance() {
    const N: u32 = 4;
    const SEG: u32 = 600 * 45_000;
    const CLIP_BYTES: u64 = 4_000_000_000;
    let clips: Vec<titles::Clip> = (0..N)
        .map(|i| titles::Clip {
            duration_secs: 600.0,
            feed_span: Some((i as u64 * CLIP_BYTES, (i as u64 + 1) * CLIP_BYTES)),
            ..test_util::clip(&format!("{i:05}"), 0, SEG)
        })
        .collect();
    let mut plan =
        SeamPlan::from_clips(&clips).expect("a non-advancing table is placeable by byte");

    // The SAME raw timestamp appears in every clip — unresolvable from
    // timestamps, exact from the byte offset.
    let seg_ns = mpls_ticks_to_ns(SEG);
    let raw = mpls_ticks_to_ns(SEG / 2);
    let mut last: Option<i64> = None;
    for i in 0..N {
        let byte = i as u64 * CLIP_BYTES + CLIP_BYTES / 2;
        let out = plan
            .place(raw, 0, true, Some(byte))
            .unwrap_or_else(|| panic!("clip {i} did not place"));
        assert_eq!(out, i as i64 * seg_ns + seg_ns / 2, "clip {i}");
        if let Some(l) = last {
            assert!(out > l, "output moved backwards at clip {i}");
        }
        last = Some(out);
    }
    assert_eq!(plan.total_ns(), N as i64 * seg_ns);
}

/// Without usable spans there is no byte offset to place by, so inference
/// is all that is left — and a table inference cannot read must still be
/// refused rather than silently truncating the title.
#[test]
fn marks_that_do_not_advance_are_still_refused_without_spans() {
    const N: u32 = 4;
    const SEG: u32 = 600 * 45_000;
    let clips: Vec<titles::Clip> = (0..N)
        .map(|i| titles::Clip {
            duration_secs: 600.0,
            ..test_util::clip(&format!("{i:05}"), 0, SEG)
        })
        .collect();
    assert!(SeamPlan::from_clips(&clips).is_none());
}

// A non-monotonic table whose spans cannot be trusted has neither a
// usable clock nor byte offset, so inference is the only safe path.
#[test]
fn a_restarting_clock_table_without_spans_is_still_refused() {
    const N: u32 = 6;
    const CLIP_TICKS: u32 = 600 * 45_000;
    let clips: Vec<titles::Clip> = (0..N)
        .map(|i| titles::Clip {
            duration_secs: 600.0,
            ..test_util::clip(&format!("{i:05}"), 0, CLIP_TICKS)
        })
        .collect();
    assert!(
        SeamPlan::from_clips(&clips).is_none(),
        "without spans a restarting-clock table must fall back to inference"
    );
}

/// Build a real seamless-branching clip table (`00801.mpls`, 11 PlayItems, marks
/// read off the disc) so the arithmetic is pinned to measured ground truth
/// rather than to invented numbers.
fn seamless_branching_clips() -> Vec<titles::Clip> {
    // (in_time, out_time) in 45kHz ticks, verbatim from the disc.
    const MARKS: [(u32, u32); 11] = [
        (188955000, 271486824),
        (271406250, 283868700),
        (283417500, 309378435),
        (309791250, 312660991),
        (312219375, 346451698),
        (346854375, 355985371),
        (353385000, 429270810),
        (431786250, 440217172),
        (437326875, 442467635),
        (445344375, 451271546),
        (447946875, 540576286),
    ];
    MARKS
        .iter()
        .enumerate()
        .map(|(i, &(in_time, out_time))| titles::Clip {
            duration_secs: (out_time - in_time) as f64 / 45_000.0,
            ..test_util::clip(&format!("{i:05}"), in_time, out_time)
        })
        .collect()
}

// The plan's total must equal the title's declared duration.
#[test]
fn seam_plan_total_matches_the_declared_duration() {
    let plan = SeamPlan::from_clips(&seamless_branching_clips()).expect("plan");
    let total = plan.total_ns();
    // 7893.3854s, the duration freemkv itself reports for this title.
    assert!(
        (total - 7_893_385_400_000).abs() < 1_000_000,
        "plan total {total} ns is not the declared 7893.3854 s"
    );
}

/// Clips are laid end to end: each starts exactly where the previous ended,
/// so a forward skip in the source clock never becomes dead timeline.
#[test]
fn seam_plan_lays_clips_end_to_end() {
    let clips = seamless_branching_clips();
    let mut plan = SeamPlan::from_clips(&clips).expect("plan");
    let mut expected_start = 0i64;
    for (i, c) in clips.iter().enumerate() {
        let in_ns = mpls_ticks_to_ns(c.in_time);
        let out_ns = mpls_ticks_to_ns(c.out_time);
        // First frame of the clip lands at the running total.
        let got = plan
            .place(in_ns, 0, true, None)
            .expect("clip start is inside its marks");
        assert_eq!(got, expected_start, "clip {i} start misplaced");
        // Last frame lands at the running total plus the clip's length.
        let end = plan
            .place(out_ns, 0, true, None)
            .expect("clip end is inside its marks");
        assert_eq!(
            end,
            expected_start + (out_ns - in_ns),
            "clip {i} end misplaced"
        );
        expected_start += out_ns - in_ns;
    }
    assert!(
        (expected_start - 7_893_385_400_000).abs() < 1_000_000,
        "clips do not sum to the declared duration"
    );
}

// The 9.174 s forward skip between clip 2 and clip 3 must vanish.
#[test]
fn seam_plan_closes_the_forward_skip() {
    let clips = seamless_branching_clips();
    let mut plan = SeamPlan::from_clips(&clips).expect("plan");
    let c2_out = mpls_ticks_to_ns(clips[2].out_time);
    let c3_in = mpls_ticks_to_ns(clips[3].in_time);
    assert!(
        c3_in - c2_out > 9_000_000_000,
        "fixture should contain the ~9.17s skip"
    );
    let end_of_2 = plan.place(c2_out, 0, true, None).expect("in clip 2");
    let start_of_3 = plan.place(c3_in, 0, true, None).expect("in clip 3");
    assert_eq!(
        start_of_3, end_of_2,
        "clip 3 must begin exactly where clip 2 ended — the skip is not content"
    );
}

// The 1.79 s overlap at seam 1 must JOIN cleanly, not rewind the timeline.
#[test]
fn seam_plan_joins_an_overlap_without_rewinding() {
    let clips = seamless_branching_clips();
    let mut plan = SeamPlan::from_clips(&clips).expect("plan");
    let c0_out = mpls_ticks_to_ns(clips[0].out_time);
    let c1_in = mpls_ticks_to_ns(clips[1].in_time);
    assert!(c1_in < c0_out, "fixture should contain the overlap");
    // Play clip 0 through to its OUT mark.
    let last_of_0 = plan
        .place(c0_out, 0, true, None)
        .expect("clip 0 OUT is inside clip 0");
    // Old inference saw this 1.79s backward step as below the reorder threshold,
    // missing the seam and emitting colliding duplicate content. With marks known,
    // clip 1 continues exactly where clip 0 ended: monotonic, no rewind or collision.
    let first_of_1 = plan.place(c1_in, 0, true, None).expect("clip 1 IN");
    assert_eq!(
        first_of_1, last_of_0,
        "clip 1 must continue from clip 0's end, not rewind by the overlap"
    );
    // And the timeline keeps moving forward from there.
    let into_1 = plan
        .place(c1_in + 1_000_000_000, 0, true, None)
        .expect("1s into clip 1");
    assert_eq!(
        into_1,
        first_of_1 + 1_000_000_000,
        "clip 1 advances normally"
    );
}

/// A lagging audio/subtitle frame from the clip that just ended is placed in
/// that clip, not dropped — the tracks do not switch on the same frame.
#[test]
fn seam_plan_places_a_lagging_passive_frame_in_the_previous_clip() {
    let clips = seamless_branching_clips();
    let mut plan = SeamPlan::from_clips(&clips).expect("plan");
    let c0_out = mpls_ticks_to_ns(clips[0].out_time);
    let c1_in = mpls_ticks_to_ns(clips[1].in_time);
    // Video crosses into clip 1.
    plan.place(c1_in + 500_000_000, 0, true, None)
        .expect("in clip 1");
    // A straggler from clip 0's tail arrives afterwards.
    let tail = c0_out - 50_000_000; // 50ms before clip 0's OUT
    let placed = plan
        .place(tail, 1, false, None)
        .expect("straggler must be placed");
    let expected = tail + (0i64 - mpls_ticks_to_ns(clips[0].in_time));
    assert_eq!(placed, expected, "straggler must ride clip 0's offset");
}

// `map()`'s seam-plan branch (the frontier/offset bookkeeping glue) was untested.
#[test]
fn map_under_a_seam_plan_tracks_offset_and_frontier() {
    let clips = seamless_branching_clips();
    let mut tc = TimelineContinuity::with_clips(&clips);
    assert!(tc.seams.is_some(), "a multi-clip title must get a plan");

    let c0_in = mpls_ticks_to_ns(clips[0].in_time);
    let c0_out = mpls_ticks_to_ns(clips[0].out_time);

    let first = tc.map(c0_in, true, 0, true, None).expect("first frame");
    assert_eq!(first, 0, "clip 0 starts the output timeline at zero");
    assert_eq!(
        tc.offset_ns, -c0_in,
        "offset is the correction actually applied"
    );
    assert_eq!(tc.high_ns, Some(0), "video advances the frontier");

    let later = tc
        .map(c0_in + 5_000_000_000, true, 0, true, None)
        .expect("later frame");
    assert_eq!(later, 5_000_000_000);
    assert_eq!(tc.high_ns, Some(5_000_000_000), "frontier follows video");

    // A passive track must NOT advance the frontier.
    let before = tc.high_ns;
    tc.map(c0_in + 1_000_000_000, false, 1, false, None)
        .expect("audio");
    assert_eq!(tc.high_ns, before, "passive tracks never move the frontier");

    // Across the join the frontier keeps rising, never rewinds.
    let across = tc.map(c0_out, true, 0, true, None).expect("clip 0 OUT");
    assert!(
        across >= 5_000_000_000,
        "timeline must not rewind at a join"
    );
}

/// A frame outside every clip's marks is dropped, and the drop is COUNTED.
/// Audit finding: an uncounted drop is the silent-wrong-output shape this
/// project has shipped before.
#[test]
fn frames_outside_the_marks_are_dropped_and_counted() {
    let clips = seamless_branching_clips();
    let mut plan = SeamPlan::from_clips(&clips).expect("plan");
    let c0_in = mpls_ticks_to_ns(clips[0].in_time);
    assert_eq!(
        plan.place(c0_in - 5_000_000_000, 0, true, None),
        None,
        "dropped"
    );
    assert_eq!(plan.dropped_for(0), 1, "and counted");
    assert_eq!(plan.dropped_for(1), 0, "counted per track, not globally");
    plan.place(c0_in, 0, true, None).expect("inside");
    assert_eq!(
        plan.dropped_for(0),
        1,
        "a placed frame must not count as dropped"
    );
}

// A SPARSE passive track crosses even when its first frame after the join lands well past
// the mark.
#[test]
fn a_sparse_passive_track_crosses_late() {
    let clips = seamless_branching_clips();
    let mut plan = SeamPlan::from_clips(&clips).expect("plan");
    let c0_in = mpls_ticks_to_ns(clips[0].in_time);
    let c0_out = mpls_ticks_to_ns(clips[0].out_time);
    let c1_in = mpls_ticks_to_ns(clips[1].in_time);

    // The track's last event in clip 0, near its OUT.
    let tail = c0_out - 100_000_000;
    let placed_tail = plan.place(tail, 1, false, None).expect("clip 0 tail");
    assert_eq!(placed_tail, tail - c0_in, "tail rides clip 0's offset");

    // First event in clip 1 steps back (overlap) but lands 400ms past IN (sparse
    // track). The old +/-250ms window missed this, mistiming it on clip 0.
    let late = c1_in + 400_000_000;
    assert!(late < tail, "fixture: this is a backward step");
    assert!(
        (late - c1_in) > CLIP_START_TOLERANCE_NS,
        "fixture: further past the mark than the video window allows"
    );
    let got = plan
        .place(late, 1, false, None)
        .expect("late event must be placed");

    let clip1_offset = (c0_out - c0_in) - c1_in;
    assert_eq!(
        got,
        late + clip1_offset,
        "sparse track must cross to clip 1"
    );
    assert!(got > placed_tail, "and must not rewind the timeline");
}

/// A video reorder dip inside the overlap window must NOT be read as a
/// crossing. This is the other side of the sparse-track fix: video keeps
/// the tight window precisely because its backward steps are also reorder.
#[test]
fn a_video_reorder_dip_in_the_overlap_is_not_a_crossing() {
    let clips = seamless_branching_clips();
    let mut plan = SeamPlan::from_clips(&clips).expect("plan");
    let c0_out = mpls_ticks_to_ns(clips[0].out_time);
    let c1_in = mpls_ticks_to_ns(clips[1].in_time);
    // Video near the end of clip 0 — inside the overlap, so these PTS are
    // also inside clip 1's range.
    let a = c0_out - 300_000_000;
    let base = plan.place(a, 0, true, None).expect("in clip 0");
    // A reorder dip of ~42ms: backward, and >= clip 1's IN.
    let dip = a - 42_000_000;
    assert!(
        dip >= c1_in,
        "fixture: the dip is inside clip 1's range too"
    );
    let got = plan.place(dip, 0, true, None).expect("dip placed");
    assert_eq!(
        got,
        base - 42_000_000,
        "a reorder dip must stay on clip 0, not jump to clip 1's offset"
    );
}

// Each track crosses a join on its OWN frame (regression for a shared cursor).
#[test]
fn each_track_crosses_a_join_on_its_own_frame() {
    let clips = seamless_branching_clips();
    let mut plan = SeamPlan::from_clips(&clips).expect("plan");
    let c0_in = mpls_ticks_to_ns(clips[0].in_time);
    let c0_out = mpls_ticks_to_ns(clips[0].out_time);
    let c1_in = mpls_ticks_to_ns(clips[1].in_time);

    // Audio (track 1) runs up to near clip 0's OUT.
    let tail = c0_out - 200_000_000;
    plan.place(c0_in, 1, false, None).expect("audio start");
    let a_tail = plan.place(tail, 1, false, None).expect("audio tail");

    // Video (track 0) crosses into clip 1 first.
    plan.place(c0_out, 0, true, None)
        .expect("video at clip 0 OUT");
    plan.place(c1_in, 0, true, None)
        .expect("video at clip 1 IN");

    // Audio's NEXT tail frame still belongs to clip 0 and must stay there —
    // contiguous with the previous one, not thrown forward by the overlap.
    let a_tail2 = plan
        .place(tail + 10_000_000, 1, false, None)
        .expect("audio tail continues");
    assert_eq!(
        a_tail2 - a_tail,
        10_000_000,
        "audio tail must stay on clip 0's offset while video is already in clip 1"
    );

    // When audio itself steps back to clip 1's IN, it crosses — and lands
    // after its own tail, with no rewind and no collision.
    let a_new = plan.place(c1_in, 1, false, None).expect("audio crosses");
    assert!(
        a_new > a_tail2,
        "audio must not rewind at the join (got {a_new} after {a_tail2})"
    );
}

// Only marks on the PES clock (Blu-ray's) get a mark-driven plan: HD-DVD/DVD marks are not.
#[test]
fn only_blu_ray_gets_a_mark_driven_plan() {
    let clips = seamless_branching_clips();
    let bd = TimelineContinuity::with_clips(&clips);
    assert!(bd.seams.is_some(), "Blu-ray marks are PES-clock positions");

    // The same table with its marks on another clock (DVD, HD-DVD).
    let off_clock: Vec<titles::Clip> = (clips.iter().cloned())
        .map(|c| titles::Clip {
            marks_on_pes_clock: false,
            ..c
        })
        .collect();
    let ps = TimelineContinuity::with_clips(&off_clock);
    assert!(
        ps.seams.is_none(),
        "DVD and HD-DVD must keep the inference path"
    );

    // And an HD-DVD-shaped table — contiguous, title-relative, strictly
    // increasing, so the shared-clock check alone would have accepted it.
    let hddvd: Vec<titles::Clip> = [(0u32, 132_690_000u32), (132_690_000, 288_489_000)]
        .iter()
        .enumerate()
        .map(|(i, &(in_time, out_time))| titles::Clip {
            marks_on_pes_clock: false,
            duration_secs: 0.0,
            ..test_util::clip(&format!("{i}"), in_time, out_time)
        })
        .collect();
    assert!(
        SeamPlan::from_clips(&hddvd).is_some(),
        "fixture: the shared-clock check does NOT reject this table"
    );
    assert!(
        TimelineContinuity::with_clips(&hddvd).seams.is_none(),
        "so the clock marker is what keeps HD-DVD off the plan"
    );
}

// A second VIDEO track (a Dolby Vision EL) must get the reorder-safe crossing window even
// though it does not drive epochs.
#[test]
fn a_second_video_track_keeps_the_reorder_safe_window() {
    let clips = seamless_branching_clips();
    let mut plan = SeamPlan::from_clips(&clips).expect("plan");
    let c0_out = mpls_ticks_to_ns(clips[0].out_time);
    let c1_in = mpls_ticks_to_ns(clips[1].in_time);

    // Track 2 is the enhancement layer: video, does not drive epochs.
    let a = c0_out - 300_000_000;
    let base = plan.place(a, 2, true, None).expect("EL in clip 0");
    let dip = a - 42_000_000;
    assert!(
        dip >= c1_in,
        "fixture: the dip lies inside clip 1's range too"
    );
    let got = plan.place(dip, 2, true, None).expect("dip placed");
    assert_eq!(
        got,
        base - 42_000_000,
        "an enhancement layer's reorder dip must not be read as a join"
    );
}

// A clip table that is not one advancing clock must fall back to inference rather than be
// placed (a missed crossing strands a track).
#[test]
fn a_restarting_clock_falls_back_to_inference() {
    let mk = |marks: &[(u32, u32)]| -> Vec<titles::Clip> {
        marks
            .iter()
            .enumerate()
            .map(|(i, &(in_time, out_time))| titles::Clip {
                duration_secs: 0.0,
                ..test_util::clip(&format!("{i}"), in_time, out_time)
            })
            .collect()
    };
    // Clip 1 restarts near zero instead of continuing clip 0's clock.
    let restarting = mk(&[(188_955_000, 271_486_824), (0, 12_462_450)]);
    assert!(
        SeamPlan::from_clips(&restarting).is_none(),
        "a restarting clock must not be placed from marks"
    );
    // Equal IN marks are just as unplaceable.
    let repeated = mk(&[(1_000, 2_000), (1_000, 3_000)]);
    assert!(
        SeamPlan::from_clips(&repeated).is_none(),
        "duplicate IN marks"
    );
    // The real advancing table still gets a plan.
    assert!(
        SeamPlan::from_clips(&seamless_branching_clips()).is_some(),
        "an advancing table must still be placed"
    );
}

// Clips whose marks chain contiguously must come out byte-identical to the old behaviour.
#[test]
fn contiguous_clips_produce_a_constant_offset() {
    // 0..2948.6667s, 2948.6667..6410.8667s, chained exactly.
    let marks = [(0u32, 132_690_000u32), (132_690_000, 288_489_000)];
    let clips: Vec<titles::Clip> = marks
        .iter()
        .enumerate()
        .map(|(i, &(in_time, out_time))| titles::Clip {
            duration_secs: (out_time - in_time) as f64 / 45_000.0,
            ..test_util::clip(&format!("{i}"), in_time, out_time)
        })
        .collect();
    let mut plan = SeamPlan::from_clips(&clips).expect("plan");
    // Every frame maps to itself: offset 0 throughout, no discontinuity.
    for &t in &[
        0i64,
        1_000_000_000,
        2_948_000_000_000,
        2_949_000_000_000,
        6_410_000_000_000,
    ] {
        assert_eq!(
            plan.place(t, 0, true, None),
            Some(t),
            "contiguous clips must not move a frame (t={t})"
        );
    }
}

/// No plan for sources that have no PlayItem marks — DVD, HD-DVD, and file
/// sources keep the inference path they have always used.
#[test]
fn no_seam_plan_without_usable_marks() {
    assert!(SeamPlan::from_clips(&[]).is_none(), "no clips");
    let mut bad = seamless_branching_clips();
    bad[3].out_time = bad[3].in_time; // zero-length span
    assert!(
        SeamPlan::from_clips(&bad).is_none(),
        "unusable marks must fall back to inference, not guess"
    );
}

// A SINGLE-clip title still gets a plan: trimming to `[in, out]` matters too.
#[test]
fn single_clip_trims_content_outside_its_marks() {
    let clips = seamless_branching_clips(); // clip 0: in 4199.0s, out 6033.04s
    let mut plan = SeamPlan::from_clips(&clips[..1]).expect("a single clip is planned");

    let in_ns = mpls_ticks_to_ns(clips[0].in_time);
    let out_ns = mpls_ticks_to_ns(clips[0].out_time);

    // In-mark frames are kept and rebased to 0 at IN — and drop nothing.
    assert_eq!(plan.place(in_ns, 0, true, None), Some(0), "IN rebases to 0");
    assert_eq!(
        plan.place(in_ns + 10 * S, 1, false, None),
        Some(10 * S),
        "a mid-clip audio frame keeps its offset from IN"
    );
    assert_eq!(
        plan.place(out_ns, 2, false, None),
        Some(out_ns - in_ns),
        "a frame AT the OUT mark is inside and kept"
    );
    assert_eq!(
        plan.dropped_total(),
        0,
        "no in-mark frame may be dropped (output is unchanged for a clean disc)"
    );

    // Trailing audio past OUT is dropped AND counted, so the finish() gates
    // in the sinks can see the volume.
    assert!(
        plan.place(out_ns + 30 * S, 1, false, None).is_none(),
        "trailing audio 30s past OUT must be dropped, not emitted past the end"
    );
    assert!(
        plan.dropped_for(1) >= 1,
        "the dropped tail frame must be counted"
    );
}

/// Without a plan, `map` is exactly the old `adjust` and never drops.
#[test]
fn map_without_a_plan_is_the_old_behaviour() {
    let mut tc = TimelineContinuity::new();
    assert_eq!(tc.map(0, true, 0, true, None), Some(0));
    assert_eq!(tc.map(5 * S, true, 0, true, None), Some(5 * S));
    assert_eq!(tc.map(25 * S, false, 1, false, None), Some(25 * S));
    assert_eq!(tc.offset_ns, 0);
}

// PRIMARY rc3 regression: a sparse, lagging NON-VIDEO track on a SINGLE-clip title must NOT
// inflate `offset_ns`.
#[test]
fn single_clip_late_subtitle_does_not_inflate_offset() {
    let mut tc = TimelineContinuity::new();
    // One continuous clip: video advances steadily 0..60s, interleaved with a
    // sparse subtitle track whose PTS swings many seconds against the frontier.
    let mut max_out = i64::MIN;
    for sec in 0..=60 {
        // Video frame every second.
        let v = adj_video(&mut tc, sec * S);
        max_out = max_out.max(v);
        // Every 7th second, a subtitle appears whose raw PTS lags the video
        // frontier by ~5s (a late display-set delivered by the interleaver)
        // — far more than the 3s discontinuity threshold.
        if sec % 7 == 0 && sec >= 7 {
            let sub_raw = (sec - 5) * S;
            let s = adj_other(&mut tc, sub_raw);
            // The subtitle maps under the current (zero) offset, near its
            // true time — it does NOT fling the timeline forward.
            assert_eq!(s, sub_raw, "subtitle rides the current offset");
        }
    }
    // The crux: a single-clip title must NEVER open an epoch. Offset stays 0
    // and the timeline never inflates.
    assert_eq!(
        tc.offset_ns, 0,
        "single-clip interleave must not ratchet offset (was {})",
        tc.offset_ns
    );
    // And the video frontier is exactly 60s — not billions.
    assert_eq!(tc.high_ns, Some(60 * S), "frontier tracks video only");
    assert!(max_out <= 60 * S, "no timeline inflation, max={max_out}");
}

// PRIMARY rc3 regression (Dolby Vision dual-layer): the EL must be a PASSIVE rider or every
// EL GOP false-triggers a clip-boundary reset.
#[test]
fn dv_enhancement_layer_does_not_drive_epochs() {
    let mut tc = TimelineContinuity::new();
    let mut max_out = i64::MIN;
    for sec in 0..=60 {
        // Base layer (track 0) drives the epoch.
        let bl = adj_video(&mut tc, sec * S);
        // EL (track 1) is a passive rider re-emitting the base layer's PTS but
        // 4 s late, past the discontinuity threshold.
        let el_raw = (sec - 4).max(0) * S;
        let el = adj_other(&mut tc, el_raw);
        assert_eq!(el, el_raw, "EL rides current offset, true PTS preserved");
        max_out = max_out.max(bl).max(el);
    }
    assert_eq!(
        tc.offset_ns, 0,
        "DV EL interleave must not ratchet offset (was {})",
        tc.offset_ns
    );
    assert_eq!(tc.high_ns, Some(60 * S), "frontier tracks base video only");
    assert!(max_out <= 60 * S, "no timeline inflation, max={max_out}");
}

// Companion: a non-video frame must never ADVANCE the frontier, even one far ABOVE it.
#[test]
fn non_video_never_advances_frontier() {
    let mut tc = TimelineContinuity::new();
    adj_video(&mut tc, 0);
    adj_video(&mut tc, 5 * S);
    let frontier = tc.high_ns.unwrap();
    // A subtitle leading the video by 20s.
    let s = adj_other(&mut tc, 25 * S);
    assert_eq!(s, 25 * S, "non-video maps under current offset");
    assert_eq!(
        tc.high_ns.unwrap(),
        frontier,
        "non-video must NOT advance the frontier"
    );
    // The next normal video frame (6s) is well below 25s but is NOT treated
    // as a boundary, because the frontier is still 5s (video-only).
    let v = adj_video(&mut tc, 6 * S);
    assert_eq!(v, 6 * S, "video continues normally, no false boundary");
    assert_eq!(
        tc.offset_ns, 0,
        "no rebase triggered by the leading subtitle"
    );
}

// Regression for the originally-reported band: a LARGE, real-magnitude clip-boundary
// back-jump on VIDEO must still rebase to one continuous timeline.
#[test]
fn continuity_large_clip_boundary_backjump_rebased() {
    let mut tc = TimelineContinuity::new();
    // Clip 1: 0 .. 780s (13 min) at 1s steps.
    let clip1: Vec<i64> = (0..=780).map(|i| i * S).collect();
    // Clip 2: resets to 0 .. 120s — the ~ -780s discontinuity.
    let clip2: Vec<i64> = (0..=120).map(|i| i * S).collect();
    let mut last = i64::MIN;
    let mut max = i64::MIN;
    for &p in clip1.iter().chain(clip2.iter()) {
        let a = adj_video(&mut tc, p);
        assert!(
            a >= last,
            "rebased timeline must be monotonic, got {a} < {last}"
        );
        last = a;
        max = max.max(a);
    }
    // Offset ≈ the whole of clip 1 (one boundary, no ratchet).
    assert_eq!(tc.offset_ns, 780 * S + DISCONTINUITY_GAP_NS);
    // Timeline spans clip1+clip2 (~900s), proving clip 2 is reachable past
    // the boundary — not capped at it, and not ratcheted far beyond.
    assert!(
        (900 * S..901 * S).contains(&max),
        "timeline must span ~900s (clip1+clip2), got {max}"
    );
}

// At a REAL video-driven boundary, a lagging NON-VIDEO tail frame must be REMAPPED to its
// true seam position with the PREVIOUS offset.
#[test]
fn non_video_straggler_remapped_to_seam_at_boundary() {
    let mut tc = TimelineContinuity::new();
    // Clip1 video rises to 600s.
    for i in 0..=600 {
        adj_video(&mut tc, i * S);
    }
    let frontier = tc.high_ns.unwrap();
    assert_eq!(frontier, 600 * S);
    // Clip2 video resets to 0 → boundary, offset bumps by ~600s.
    let c2 = adj_video(&mut tc, 0);
    assert_eq!(c2, 600 * S + DISCONTINUITY_GAP_NS);
    // Straggler: clip1's tail audio (raw 599.5s) arrives now. Under the new
    // offset it would map to ~1199.5s; it must instead remap with the
    // previous (zero) offset to its true seam position 599.5s.
    let straggler_raw = 599 * S + 500_000_000;
    let straggler = adj_other(&mut tc, straggler_raw);
    assert_eq!(
        straggler, straggler_raw,
        "straggler must remap to its seam position via the previous offset"
    );
    assert!(
        straggler <= frontier,
        "straggler must land at/below the frontier, got {straggler}"
    );
    // It must NOT have perturbed the offset or the frontier.
    assert_eq!(
        tc.high_ns.unwrap(),
        c2,
        "straggler must not move the frontier"
    );
    // A normal clip2 audio frame (raw ~1s) rides the new offset to ~601s, within
    // a backstep of the frontier, so it is not misclassified as a straggler.
    let normal = adj_other(&mut tc, S);
    assert_eq!(normal, S + 600 * S + DISCONTINUITY_GAP_NS);
}

// Regression for the over-eager straggler clamp: a NORMAL new-epoch non-video frame leading
// the frontier must ride the CURRENT offset, not be demoted.
#[test]
fn normal_new_epoch_frame_leading_frontier_is_not_clamped() {
    let mut tc = TimelineContinuity::new();
    // Clip1 video rises to 600s, then clip2 resets to 0 → boundary.
    for i in 0..=600 {
        adj_video(&mut tc, i * S);
    }
    let frontier = tc.high_ns.unwrap();
    assert_eq!(frontier, 600 * S);
    let c2 = adj_video(&mut tc, 0);
    assert_eq!(c2, 600 * S + DISCONTINUITY_GAP_NS);

    // Raw ~5s frame maps to ~605s, >backstep past the 600s frontier, but its
    // prev-offset mapping (~595s) is far outside the epoch's tail, so it's a
    // legitimate new-epoch frame, not a straggler, and must ride the current offset.
    let raw = 5 * S;
    let out = adj_other(&mut tc, raw);
    assert_eq!(
        out,
        raw + 600 * S + DISCONTINUITY_GAP_NS,
        "a normal new-epoch frame leading the frontier by >3s must ride the \
             current offset, not be clamped back into the previous clip"
    );
    // And it must NOT have been demoted near the previous clip's tail (~5s).
    assert!(
        out > frontier,
        "frame must stay in the new epoch (> frontier), got {out}"
    );
}

// MEASURED on a real DVD title: audio arriving before its cell's video must continue after
// the frontier, then rejoin the real offset.
#[test]
fn frames_arriving_before_their_epochs_video_ride_a_provisional_offset() {
    let mut tc = TimelineContinuity::new();
    for i in 0..=600 {
        adj_video(&mut tc, i * S);
    }
    let frontier = tc.high_ns.expect("frontier");
    adj_other(&mut tc, 599 * S);

    // The next cell's audio arrives first, raw restarted at 0.
    let step = 32_000_000; // 32 ms, the measured cadence
    let a0 = adj_other(&mut tc, 0);
    let a1 = adj_other(&mut tc, step);
    let a2 = adj_other(&mut tc, 2 * step);
    assert_eq!(
        a0,
        frontier + DISCONTINUITY_GAP_NS,
        "an early frame must continue after the frontier, not land an epoch \
             in the past where the monotonic nudge crushes it"
    );
    assert_eq!(a1 - a0, step, "the run keeps its cadence");
    assert_eq!(a2 - a1, step);

    // Critically: the video timeline must be untouched. Letting a passive
    // track open a real epoch inflated a 476.776 s title to 656.216 s.
    assert_eq!(tc.offset_ns, 0, "a provisional must not move the offset");
    assert_eq!(tc.high_ns, Some(frontier), "nor the frontier");
    assert!(tc.epoch_offsets.is_empty(), "nor retire an epoch");

    // Now the video for that cell arrives and opens the epoch for real.
    let v = adj_video(&mut tc, 0);
    assert_eq!(v, frontier + DISCONTINUITY_GAP_NS);
    assert_eq!(
        tc.epoch_offsets.len(),
        1,
        "exactly one epoch, opened by video"
    );

    // The next audio frame rejoins the real offset with no seam: both are
    // `frontier - mapping + gap`, so they agree.
    let a3 = adj_other(&mut tc, 3 * step);
    assert_eq!(a3 - a2, step, "the run continues across the handover");
}

/// A provisional must not outlive its epoch: once the video has retired an
/// epoch, later frames of that track take the real offset. Otherwise a track
/// would drift away from every other one for the rest of the title.
#[test]
fn a_provisional_is_dropped_once_the_epoch_is_real() {
    let mut tc = TimelineContinuity::new();
    for i in 0..=600 {
        adj_video(&mut tc, i * S);
    }
    adj_other(&mut tc, 599 * S);
    adj_other(&mut tc, 0); // takes a provisional
    assert!(tc.provisional[1].is_some());

    adj_video(&mut tc, 0); // video opens the epoch for real
    adj_other(&mut tc, S); // next frame of that track
    assert!(
        tc.provisional[1].is_none(),
        "the provisional must be dropped once the real epoch exists"
    );
    assert_eq!(
        adj_other(&mut tc, 2 * S),
        2 * S + tc.offset_ns,
        "the track now rides the real offset like every other"
    );
}

// A provisional must retire even PAST the epoch-history cap: the old identity
// `epoch_offsets.len()` pinned at MAX_EPOCHS once the ring filled, so a
// provisional compared equal forever; monotonic `epoch_seq` fixes that.
#[test]
fn a_provisional_retires_even_past_the_epoch_history_cap() {
    let mut tc = TimelineContinuity::new();
    // Open well more than MAX_EPOCHS epochs so the ring is full and its
    // length can no longer tell one epoch from the next.
    for _ in 0..(MAX_EPOCHS + 5) {
        for i in 0..=5 {
            adj_video(&mut tc, i * S);
        }
        adj_video(&mut tc, 0); // big backstep → open_epoch
    }
    assert_eq!(
        tc.epoch_offsets.len(),
        MAX_EPOCHS,
        "the epoch history ring is full and its length is pinned at the cap"
    );

    // A passive frame arrives before its epoch's video and takes a provisional.
    for i in 0..=5 {
        adj_video(&mut tc, i * S);
    }
    adj_other(&mut tc, 599 * S); // establish this track's prev raw
    adj_other(&mut tc, 0); // big backstep → provisional
    assert!(
        tc.provisional[1].is_some(),
        "an early frame past the cap still takes a provisional"
    );

    // The video opens the next epoch. epoch_offsets.len() does NOT change
    // here (remove+push at the cap), so only the monotonic counter marks the
    // transition — and the provisional must retire on it.
    adj_video(&mut tc, 0);
    adj_other(&mut tc, S);
    assert!(
        tc.provisional[1].is_none(),
        "the provisional must retire once the epoch is real, even past MAX_EPOCHS"
    );
}

// MEASURED on a real HD-DVD title: a straggler must be judged against its OWN epoch's end,
// not the current frontier.
#[test]
fn a_straggler_is_judged_against_its_own_epochs_end_not_the_frontier() {
    let mut tc = TimelineContinuity::new();
    for i in 0..=600 {
        adj_video(&mut tc, i * S);
    }
    adj_video(&mut tc, 0); // clip 2 opens; epoch 0 closed at 600 s
    for i in 0..=23 {
        adj_video(&mut tc, i * S);
    }
    let frontier = tc.high_ns.expect("frontier");

    // A clip-1 tail frame, 0.2 s before that clip ended, arriving late.
    let raw = 599 * S + 800_000_000;
    let out = adj_other(&mut tc, raw);
    assert_eq!(
        out, raw,
        "a tail straggler belongs to the epoch its raw PTS came from"
    );
    assert!(
        out < frontier,
        "it must never be flung past the frontier, got {out} vs {frontier}"
    );
}

/// Why the epoch HISTORY is needed and one previous offset is not enough:
/// with three epochs, a straggler from the FIRST cannot be named by the
/// immediately-previous offset at all.
#[test]
fn a_straggler_from_an_epoch_before_last_is_still_placed() {
    let mut tc = TimelineContinuity::new();
    for i in 0..=600 {
        adj_video(&mut tc, i * S);
    }
    adj_video(&mut tc, 0); // epoch 0 closes at 600 s
    for i in 0..=300 {
        adj_video(&mut tc, i * S);
    }
    adj_video(&mut tc, 0); // epoch 1 closes at ~900 s
    for i in 0..=50 {
        adj_video(&mut tc, i * S);
    }

    // Tail frame of epoch 0 — two epochs back.
    let raw = 599 * S + 500_000_000;
    assert_eq!(
        adj_other(&mut tc, raw),
        raw,
        "the straggler belongs to epoch 0, which one previous offset could not name"
    );
}

// A saturated frontier (`high_ns` at `i64::MAX`, from a hostile mkv:// timestamp) must not
// panic the muxer.
#[test]
fn saturated_frontier_does_not_overflow_on_passive_frame() {
    let mut tc = TimelineContinuity::new();
    // Video establishes the frontier at the saturation point.
    assert_eq!(adj_video(&mut tc, i64::MAX), i64::MAX);
    assert_eq!(tc.high_ns, Some(i64::MAX));
    // Passive frame: `high + BACKSTEP` overflowed here.
    let out = adj_other(&mut tc, 0);
    assert_eq!(out, 0, "a passive frame keeps its own mapping");
    // And a passive frame AT the frontier: `high - BACKSTEP` is the other
    // unchecked side of the straggler discriminator.
    assert_eq!(adj_other(&mut tc, i64::MAX), i64::MAX);
}

// The epoch-decision side of the same arithmetic: both untrusted ends (i64::MIN/MAX) are
// reachable from container data.
#[test]
fn extreme_video_pts_does_not_overflow_the_epoch_bump() {
    let mut tc = TimelineContinuity::new();
    assert_eq!(adj_video(&mut tc, i64::MAX), i64::MAX);
    // Hard backward jump to the negative extreme: `high - adj` overflowed.
    let out = adj_video(&mut tc, i64::MIN);
    // Saturated bump (`i64::MAX`) applied to `i64::MIN` → -1, and the
    // frontier never regresses.
    assert_eq!(out, -1);
    assert_eq!(tc.high_ns, Some(i64::MAX));
}

// `(in, out, feed span)`, marks in 45 kHz ticks.
type Marks = (u32, u32, Option<(u64, u64)>);

fn marked(list: &[Marks]) -> Vec<titles::Clip> {
    list.iter()
        .enumerate()
        .map(|(i, &(in_time, out_time, feed_span))| titles::Clip {
            feed_span,
            duration_secs: 0.0,
            ..test_util::clip(&format!("{i}"), in_time, out_time)
        })
        .collect()
}

// A forward step over 10 s is kept as a gap, and said once.
#[test]
fn a_long_forward_jump_is_reported() {
    let mut tc = TimelineContinuity::new();
    let raw = [0, S, 2000 * S, 2001 * S];
    let (out, ev) = crate::testlog::capture(|| {
        raw.iter()
            .map(|&p| adj_video(&mut tc, p))
            .collect::<Vec<i64>>()
    });
    assert_eq!(out, raw);
    let warns = ev
        .iter()
        .filter(|e| e.level == tracing::Level::WARN && e.message().contains("jump forward"))
        .count();
    assert_eq!(warns, 1, "{ev:?}");
}

#[test]
fn one_damaged_timestamp_does_not_shift_the_rest() {
    let mut tc = TimelineContinuity::new();
    let step = 42_000_000;
    let mut raw: Vec<i64> = (0..20).map(|i| i * step).collect();
    raw.push(600 * S);
    raw.extend((20..40).map(|i| i * step));
    let out: Vec<i64> = raw.iter().map(|&p| adj_video(&mut tc, p)).collect();
    assert_eq!(out, raw);
    assert_eq!(tc.offset_ns, 0);
}

#[test]
fn leading_b_pictures_of_a_new_epoch_land_after_the_last_one() {
    let t = 40_000_000;
    let mut tc = TimelineContinuity::new();
    let first: Vec<i64> = [0, 3 * t, t, 2 * t]
        .iter()
        .map(|&p| adj_video(&mut tc, 100 * S + p))
        .collect();
    let end = first.iter().copied().max().unwrap();
    for p in [2 * t, 0, t, 5 * t] {
        let out = adj_video(&mut tc, p);
        assert!(out > end, "raw {p} landed at {out}, not after {end}");
    }
}

// Contiguous marks: a B-picture just before the next IN belongs to the clip still playing.
#[test]
fn a_b_picture_before_a_contiguous_join_is_kept() {
    let clips = marked(&[(0, 4_500_000, None), (4_500_000, 9_000_000, None)]);
    let mut plan = SeamPlan::from_clips(&clips).expect("plan");
    let ms = |m: i64| m * 1_000_000;
    let out: Vec<i64> = [99_960, 99_880, 99_920, 100_040]
        .iter()
        .map(|&p| {
            plan.place(ms(p), 0, true, None)
                .unwrap_or_else(|| panic!("{p} ms dropped"))
        })
        .collect();
    assert!(
        out[1] < out[2] && out[2] < out[0] && out[0] < out[3],
        "{out:?}"
    );
}

#[test]
fn one_wild_timestamp_does_not_strand_a_track() {
    let list: Vec<Marks> = (0..10u32)
        .map(|i| (i * 4_500_000, (i + 1) * 4_500_000, None))
        .collect();
    let mut plan = SeamPlan::from_clips(&marked(&list)).expect("plan");
    assert_eq!(plan.place(50 * S, 1, false, None), Some(50 * S));
    assert_eq!(plan.place(5000 * S, 1, false, None), None);
    let next = 50 * S + 30_000_000;
    assert_eq!(plan.place(next, 1, false, None), Some(next));
}

// A, S, B, S, C: S is read once, at its first showing.
#[test]
fn a_clip_repeated_later_keeps_the_plan() {
    const M: u64 = 1_000_000;
    let shared = (45_000, 135_000, Some((M, 2 * M)));
    let clips = marked(&[
        (45_000, 495_000, Some((0, M))),
        shared,
        (45_000, 495_000, Some((2 * M, 3 * M))),
        shared,
        (45_000, 495_000, Some((3 * M, 4 * M))),
    ]);
    let mut plan = SeamPlan::from_clips(&clips).expect("the repeat keeps the plan");
    assert!(plan.spans_trusted);
    assert_eq!(plan.place(S, 0, true, Some(2 * M + M / 2)), Some(12 * S));
    assert_eq!(plan.place(S, 0, true, Some(3 * M + M / 2)), Some(24 * S));
}

// A leading B predicting from a leading reference that was trimmed goes with it.
#[test]
fn a_leading_picture_whose_leading_reference_was_trimmed_goes_too() {
    use CodingType::*;
    let (kept, _) = place_run(&[(S + 3 * F, true, I), (S - F, false, P), (S + F, false, B)]);
    assert_eq!(kept, [true, false, false]);
}

// Each clip has its own reorder depth: one stray dip widens one join only.
#[test]
fn a_stray_dip_widens_one_join_only() {
    let mut tc = TimelineContinuity::new();
    for p in [100 * S, 101 * S, 100 * S + S / 5, 102 * S] {
        adj_video(&mut tc, p);
    }
    for p in [50 * S, 51 * S, 52 * S] {
        adj_video(&mut tc, p);
    }
    let end = tc.high_ns.expect("frontier");
    assert_eq!(adj_video(&mut tc, 0), end + DISCONTINUITY_GAP_NS);
}

// A, B, A, B': B' shows B's file between other marks, which one read of it cannot give.
#[test]
fn a_repeat_with_other_marks_is_not_trusted() {
    const M: u64 = 1_000_000;
    let a = (0, 450_000, Some((0, M)));
    let b = (0, 450_000, Some((M, 2 * M)));
    let other = (450_000, 900_000, Some((M, 2 * M)));
    assert!(SeamPlan::from_clips(&marked(&[a, b, a, other])).is_none());
    let plan = SeamPlan::from_clips(&marked(&[a, b, a, b])).expect("equal marks");
    assert!(plan.spans_trusted);
}

// Unknown coding may be a reference, so trimming it breaks the chain up to a keyframe.
#[test]
fn a_trimmed_picture_of_unknown_coding_may_be_referenced() {
    const F: i64 = 41_708_333;
    let clips = vec![titles::Clip {
        feed_span: Some((0, 1_000_000)),
        ..test_util::clip("00001", 45_000, 450_000)
    }];
    let mut plan = SeamPlan::from_clips(&clips).expect("one clip");
    let unknown = SeamPic {
        keyframe: false,
        coding: None,
    };
    assert!(
        plan.place_picture(S - F, 0, true, Some(0), unknown)
            .is_none()
    );
    assert!(
        plan.place_picture(S + 2 * F, 0, true, Some(100), pic(false))
            .is_none()
    );
    assert!(
        plan.place_picture(S + 3 * F, 0, true, Some(200), pic(true))
            .is_some()
    );
}

const T: i64 = 40_000_000; // one 25 fps frame (ns)
const BASE: i64 = 3600 * S;

// An audio clock that comes back was damaged: the track keeps its place.
#[test]
fn one_audio_timestamp_far_back_does_not_shift_the_track() {
    let mut tc = TimelineContinuity::new();
    for i in 0..100 {
        adj_video(&mut tc, BASE + i * T);
        let raw = if i == 40 { 600 * S } else { BASE + i * T };
        let out = adj_other(&mut tc, raw);
        if i == 40 {
            assert!(out >= BASE + 39 * T, "the damaged frame went back to {out}");
        } else {
            assert_eq!(out, raw, "audio frame {i}");
        }
    }
}

#[test]
fn one_subtitle_timestamp_far_back_does_not_shift_the_track() {
    let mut tc = TimelineContinuity::new();
    let mut out = Vec::new();
    for i in 0..800 {
        adj_video(&mut tc, BASE + i * T);
        let sub = match i {
            39 => Some(BASE - 2 * S),
            69 => Some(600 * S),
            269 => Some(BASE + 268 * T),
            769 => Some(BASE + 770 * T),
            _ => None,
        };
        if let Some(raw) = sub {
            out.push((raw, adj_other(&mut tc, raw)));
        }
    }
    for &(raw, at) in &out[2..] {
        assert_eq!(at, raw, "{out:?}");
    }
}

// Pictures 40..55 stamped `damaged(i)`, each followed by its undamaged audio frame.
fn run_with_a_damaged_gop(tc: &mut TimelineContinuity, damaged: impl Fn(i64) -> i64) {
    let mut last = i64::MIN;
    for i in 0..100 {
        let hit = (40..55).contains(&i);
        let raw = if hit { damaged(i) } else { BASE + i * T };
        let video = adj_video(tc, raw);
        if !hit {
            assert_eq!(video, BASE + i * T, "video picture {i}");
        }
        assert!(video >= last, "picture {i} stepped back to {video}");
        last = video;
        assert_eq!(adj_other(tc, BASE + i * T), BASE + i * T, "audio frame {i}");
    }
}

#[test]
fn a_gop_stamped_far_back_does_not_shift_the_rest() {
    let mut tc = TimelineContinuity::new();
    run_with_a_damaged_gop(&mut tc, |i| 600 * S + (i - 40) * T);
    assert_eq!(tc.offset_ns, 0);
    assert!(tc.epoch_offsets.is_empty(), "{:?}", tc.epoch_offsets);
}

#[test]
fn a_gop_stamped_five_seconds_late_does_not_shift_the_rest() {
    let mut tc = TimelineContinuity::new();
    let mut last_audio = Vec::new();
    for i in 0..100 {
        let late = if (40..55).contains(&i) { 5 * S } else { 0 };
        let video = adj_video(&mut tc, BASE + i * T + late);
        assert_eq!(video, BASE + i * T + late, "video picture {i}");
        last_audio.push(adj_other(&mut tc, BASE + i * T));
    }
    let want: Vec<i64> = (0..100).map(|i| BASE + i * T).collect();
    assert_eq!(last_audio, want);
    assert_eq!(tc.offset_ns, 0);
    assert_eq!(tc.take_damaged_above(), Some(BASE + 39 * T));
}

#[test]
fn an_audio_tail_past_its_video_stays_in_its_clip() {
    let mut tc = TimelineContinuity::new();
    for i in 0..40 {
        adj_video(&mut tc, BASE + i * T);
        adj_other(&mut tc, BASE + i * T);
    }
    for k in 0..5 {
        adj_video(&mut tc, k * T);
        let raw = BASE + (40 + k) * T;
        assert_eq!(adj_other(&mut tc, raw), raw, "tail frame {k}");
    }
}

#[test]
fn b_pictures_across_the_pts_wrap_keep_their_place() {
    const W: i64 = (1i64 << 33) * 100_000 / 9;
    let mut tc = TimelineContinuity::new();
    let mut seq: Vec<(bool, i64)> = (0..17).map(|i| (true, W - 20 * T + i * T)).collect();
    seq.extend([
        (true, W + T),
        (false, W - 3 * T),
        (true, W - 2 * T),
        (true, W - T),
        (true, W),
        (false, W + T),
        (true, W + 5 * T),
        (true, W + 2 * T),
        (false, W - 2 * T),
    ]);
    for (n, &(video, t)) in seq.iter().enumerate() {
        let raw = if t < W { t } else { t - W };
        let out = if video {
            adj_video(&mut tc, raw)
        } else {
            adj_other(&mut tc, raw)
        };
        assert_eq!(out, t, "frame {n}");
    }
    assert!(tc.epoch_offsets.is_empty(), "{:?}", tc.epoch_offsets);
}

// The parser knows a closed GOP's leading pictures need nothing before it.
#[test]
fn a_closed_gop_after_a_trimmed_reference_keeps_its_leading_pictures() {
    use crate::codec::CodecParser;
    use crate::codec::mpeg2::Mpeg2Parser;

    let clips = marked(&[
        (0, 450_000, Some((0, 1000))),
        (4_500_000, 4_950_000, Some((1000, 2000))),
    ]);
    let mut plan = SeamPlan::from_clips(&clips).expect("plan");
    assert!(
        plan.place_picture(10 * S - F, 0, true, Some(10), pic(true))
            .is_some()
    );
    assert!(
        plan.place_picture(10 * S + F, 0, true, Some(20), pic(false))
            .is_none()
    );

    // A 29.97 sequence header, a closed GOP, then I tr2, B tr0, B tr1, P tr3.
    let mut es = vec![0x00, 0x00, 0x01, 0xB3, 0x2D, 0x01, 0xE0, 0x24];
    es.extend_from_slice(&[0xFF, 0xFF, 0xFF, 0x00]);
    es.extend_from_slice(&[0x00, 0x00, 0x01, 0xB8, 0x00, 0x00, 0x00, 0x40]);
    for (ct, tr) in [(1u8, 2u8), (3, 0), (3, 1), (2, 3)] {
        es.extend_from_slice(&[0x00, 0x00, 0x01, 0x00, 0x00, (tr << 6) | (ct << 3), 0, 0]);
        es.extend_from_slice(&[0x00, 0x00, 0x01, 0xB5, 0x80, 0x00, 0x03, 0x00, 0x80]);
        es.extend_from_slice(&[0xAA; 32]);
    }
    let mut parser = Mpeg2Parser::new();
    let mut frames = parser.parse(&pes_packet(0x1011, Some(9_000_000 + 2 * 3003), es));
    frames.extend(parser.flush());
    assert_eq!(frames.len(), 4);
    let kept: Vec<bool> = frames
        .iter()
        .map(|f| {
            let p = SeamPic {
                keyframe: f.keyframe,
                coding: f.coding,
            };
            plan.place_picture(f.pts_ns, 0, true, Some(1500), p)
                .is_some()
        })
        .collect();
    assert_eq!(kept, [true; 4]);
}

#[test]
fn a_picture_on_the_out_mark_does_not_share_the_next_clips_first_time() {
    let clips = marked(&[
        (0, 450_000, Some((0, 1000))),
        (4_500_000, 4_950_000, Some((1000, 2000))),
    ]);
    let mut plan = SeamPlan::from_clips(&clips).expect("plan");
    let out: Vec<i64> = [
        (10 * S - 3 * F, 1, true),
        (10 * S, 2, false),
        (10 * S - F, 3, false),
        (100 * S, 1001, true),
    ]
    .iter()
    .map(|&(raw, byte, key)| {
        plan.place_picture(raw, 0, true, Some(byte), pic(key))
            .expect("kept")
    })
    .collect();
    assert!(out[1] > out[2] && out[3] > out[1], "{out:?}");
}

#[test]
fn a_picture_on_an_out_mark_of_any_tick_is_kept() {
    for k in 0..9u32 {
        let clips = marked(&[(45_000, 450_000 + k, Some((0, 1_000_000)))]);
        let mut plan = SeamPlan::from_clips(&clips).expect("one clip");
        let end = crate::codec::pts_to_ns(2 * (450_000 + i64::from(k)));
        let b = SeamPic {
            keyframe: false,
            coding: Some(crate::codec::PictureInfo::coding_type_only(CodingType::B)),
        };
        for (raw, p) in [(end - 3 * F, pic(true)), (end, pic(false)), (end - F, b)] {
            assert!(
                plan.place_picture(raw, 0, true, Some(0), p).is_some(),
                "k = {k}, raw = {raw}"
            );
        }
    }
}

// Stills seconds apart reach the intro's end time too: that is no return from damage.
#[test]
fn stills_after_an_intro_are_not_damage() {
    for audio in [false, true] {
        let mut tc = TimelineContinuity::new();
        let mut last = i64::MIN;
        let intro = (0..500).map(|i| (i * T, 1));
        let stills = (0..40).map(|k| (k * 5 * S, 10));
        for (raw, sounds) in intro.chain(stills) {
            let video = adj_video(&mut tc, raw);
            assert!(
                video >= last,
                "audio {audio}: raw {raw} stepped back to {video}"
            );
            last = video;
            if audio {
                for j in 0..sounds {
                    adj_other(&mut tc, raw + j * S / 2);
                }
            }
        }
        assert_eq!(tc.offset_ns, 19_961_000_000, "audio {audio}");
    }
}

#[test]
fn a_clip_after_held_stills_does_not_land_on_them() {
    let mut tc = TimelineContinuity::new();
    for base in [0, 5 * S] {
        for i in 0..12 {
            adj_video(&mut tc, base + i * T);
        }
    }
    assert_eq!(adj_video(&mut tc, 0), 5_441_000_000);
}

// The old clip's audio tail after a join is no proof that the join was damage.
#[test]
fn an_audio_tail_before_silent_stills_is_no_witness() {
    let mut tc = TimelineContinuity::new();
    for i in 0..500 {
        adj_video(&mut tc, i * T);
        adj_other(&mut tc, i * T);
    }
    adj_video(&mut tc, 0);
    for i in 500..504 {
        adj_other(&mut tc, i * T);
    }
    for k in 1..20 {
        assert_eq!(adj_video(&mut tc, k * 5 * S), k * 5 * S + 19_961_000_000);
    }
}

#[test]
fn a_clip_after_a_silent_held_still_does_not_land_on_it() {
    let mut tc = TimelineContinuity::new();
    for i in 0..12 {
        adj_video(&mut tc, i * T);
    }
    adj_video(&mut tc, 5 * S);
    for i in 0..12 {
        adj_other(&mut tc, i * T);
    }
    assert_eq!(adj_video(&mut tc, 0), 5_001_000_000);
}

#[test]
fn a_clip_whose_clock_starts_later_is_not_a_return_from_a_long_step() {
    let mut tc = TimelineContinuity::new();
    for i in 0..12 {
        adj_video(&mut tc, i * T);
    }
    adj_video(&mut tc, 12 * S);
    assert_eq!(adj_video(&mut tc, 4 * S), 12_001_000_000);
}

#[test]
fn an_early_subtitle_of_the_next_clip_stays_in_it() {
    // After its clip's first picture, at the old clip's end time.
    let mut tc = TimelineContinuity::new();
    for i in 0..600 {
        adj_video(&mut tc, i * T);
    }
    adj_video(&mut tc, 0);
    assert_eq!(adj_other(&mut tc, 24 * S + S / 2), 48_461_000_000);

    // Before its clip's first picture, after a subtitle far ahead.
    let mut tc = TimelineContinuity::new();
    for i in 0..750 {
        adj_video(&mut tc, 600 * S + i * T);
        match i {
            20 => adj_other(&mut tc, 601 * S),
            40 => adj_other(&mut tc, 625 * S),
            _ => 0,
        };
    }
    assert_eq!(adj_other(&mut tc, 602 * S), 629_961_000_000);
}

#[test]
fn a_far_damaged_picture_after_a_short_real_step_is_taken_back() {
    let mut tc = TimelineContinuity::new();
    let mut raw: Vec<i64> = (0..100).map(|i| i * T).collect();
    raw.extend([8 * S, 8 * S + T, 3000 * S]);
    raw.extend((3..30).map(|i| 8 * S + i * T));
    let out: Vec<i64> = raw.iter().map(|&p| adj_video(&mut tc, p)).collect();
    assert_eq!(out, raw);
}

// Untrusted spans: the last picture of one clip and the first of the next can both sit on
// the shared mark.
#[test]
fn two_pictures_on_an_untrusted_contiguous_join_get_two_times() {
    let clips = marked(&[(0, 450_000, None), (450_000, 900_000, None)]);
    let mut plan = SeamPlan::from_clips(&clips).expect("plan");
    let out: Vec<i64> = [
        (10 * S - F, true),
        (10 * S, false),
        (10 * S, true),
        (10 * S + F, false),
    ]
    .into_iter()
    .map(|(raw, key)| {
        plan.place_picture(raw, 0, true, None, pic(key))
            .expect("kept")
    })
    .collect();
    assert!(out.windows(2).all(|w| w[0] < w[1]), "{out:?}");
}

// Marks in seconds of the clips of one shared-span run, placed against a plain scan.
#[test]
fn a_shared_span_run_resolves_like_a_scan() {
    let touching = [(0, 10), (10, 20), (20, 30), (30, 40), (40, 50)];
    let gaps = [(0, 10), (12, 20), (25, 30), (31, 40), (45, 50)];
    let overlapping = [(0, 10), (5, 15), (12, 30), (20, 25), (28, 50)];
    for run in [touching, gaps, overlapping] {
        let list: Vec<Marks> = run
            .iter()
            .map(|&(a, b)| (a * 45_000, b * 45_000, Some((0, 1_000_000))))
            .collect();
        let clips = marked(&list);
        let reference = SeamPlan::from_clips(&clips).expect("plan");
        assert!(reference.spans_trusted);
        for &(a, b) in &run {
            let (a, b) = (i64::from(a) * S, i64::from(b) * S);
            for mark in [a, (a + b) / 2, b] {
                for raw in [mark - 1, mark, mark + 1] {
                    let want = reference
                        .clips
                        .iter()
                        .find(|c| raw >= c.in_ns && raw <= c.out_ns)
                        .map(|c| raw + c.offset_ns);
                    let mut plan = SeamPlan::from_clips(&clips).expect("plan");
                    let got = plan.place(raw, 0, true, Some(1));
                    assert_eq!(got, want, "{run:?} at {raw}");
                }
            }
        }
    }
}

// Overlapping clips: a B-picture dipping near the next IN while the clip plays is no join.
#[test]
fn a_reorder_dip_near_the_next_in_is_not_a_join() {
    let clips = marked(&[
        (600 * 45_000, 700 * 45_000, None),
        (650 * 45_000, 750 * 45_000, None),
    ]);
    let mut plan = SeamPlan::from_clips(&clips).expect("plan");
    let ms = |m: i64| m * 1_000_000;
    let mut at = |m: i64| plan.place(ms(m), 0, true, None);
    at(649_870);
    at(649_790);
    assert_eq!(at(650_100), Some(ms(50_100)));
    at(700_000);
    assert_eq!(
        at(650_000),
        Some(ms(100_000)),
        "the real join still crosses"
    );
}

// A stream file with no data owns no bytes; it must not untrust the clips that have theirs.
#[test]
fn a_clip_without_bytes_leaves_the_others_placed() {
    let marks = (450_000, 27_450_000); // 10 s to 610 s
    let clips = marked(&[
        (marks.0, marks.1, Some((0, 1000))),
        (marks.0, marks.1, None),
        (marks.0, marks.1, Some((1000, 2000))),
    ]);
    let mut plan = SeamPlan::from_clips(&clips).expect("plan");
    assert!(plan.spans_trusted);
    assert_eq!(plan.place(20 * S, 0, true, Some(1500)), Some(1210 * S));
}

#[test]
fn an_empty_clip_takes_no_time() {
    let clips = marked(&[
        (450_000, 27_450_000, Some((0, 1000))),
        (450_000, 450_000, Some((1000, 2000))),
        (450_000, 27_450_000, Some((2000, 3000))),
    ]);
    let mut plan = SeamPlan::from_clips(&clips).expect("plan");
    assert_eq!(plan.place(10 * S, 0, true, Some(1500)), None);
    assert_eq!(plan.place(20 * S, 0, true, Some(2500)), Some(610 * S));
}

#[test]
fn an_empty_clip_inside_a_shared_span_is_stepped_over() {
    let span = Some((0, 1000));
    let clips = marked(&[
        (0, 450_000, span),
        (450_000, 450_000, span),
        (450_000, 900_000, span),
    ]);
    let mut plan = SeamPlan::from_clips(&clips).expect("plan");
    assert_eq!(plan.place(15 * S, 0, true, Some(500)), Some(15 * S));
}

#[test]
fn marks_that_place_nothing_give_no_plan() {
    let none = |list: &[Marks]| SeamPlan::from_clips(&marked(list)).is_none();
    let inverted = (900_000, 450_000, Some((0, 1000)));
    assert!(none(&[inverted]), "inverted");
    let empty = |span| (450_000, 450_000, span);
    assert!(
        none(&[empty(Some((0, 1000))), empty(Some((1000, 2000)))]),
        "all clips empty"
    );
    assert!(
        none(&[(0, 450_000, None), empty(None)]),
        "an empty clip without spans"
    );
}

// A leading reference whose time is damaged costs the leading pictures that follow it too.
#[test]
fn leading_pictures_lost_to_a_damaged_leading_reference_are_counted() {
    let marks = (1_350_000, 9_000_000, Some((0, 500_000))); // 30 s to 200 s
    let mut tc = TimelineContinuity::with_clips(&marked(&[marks]));
    for (i, ms) in [100_000i64, 0, 99_880, 99_960, 100_120]
        .into_iter()
        .enumerate()
    {
        let byte = Some(i as u64 * 100);
        tc.map_picture(ms * (S / 1000), true, 0, true, byte, Some(pic(i == 0)));
    }
    let cursors = &tc.seams.as_ref().expect("plan").cursors;
    assert_eq!(cursors.iter().map(|c| c.damaged).sum::<u64>(), 3);
}

// Marks that trim the file at both ends, the IN mid-GOP, count nothing as damage.
#[test]
fn a_trim_at_a_mark_is_never_damage() {
    let marks = (1_350_000, 2_700_000); // 30 s to 60 s of a file running 0 to 100 s
    for n in [1u64, 2] {
        let clips: Vec<Marks> = (0..n)
            .map(|i| (marks.0, marks.1, Some((i * 500_000, (i + 1) * 500_000))))
            .collect();
        let mut tc = TimelineContinuity::with_clips(&marked(&clips));
        for clip in 0..n {
            for i in 0..2500u64 {
                let pic = Some(pic(i % 12 == 0));
                let byte = Some(clip * 500_000 + i * 100);
                tc.map_picture(i as i64 * S / 25, true, 0, true, byte, pic);
            }
        }
        assert!(tc.dropped_total() > 0);
        let cursors = &tc.seams.as_ref().expect("plan").cursors;
        assert_eq!(cursors.iter().map(|c| c.damaged).sum::<u64>(), 0, "{n}");
    }
}

// A damaged time far below the IN names no side of the keyframe: the next picture does.
#[test]
fn a_damaged_time_below_the_in_mark_ends_the_gop() {
    let marks = (27_000_000, 54_000_000, Some((0, 500_000))); // 600 s to 1200 s
    let mut tc = TimelineContinuity::with_clips(&marked(&[marks]));
    let kept: Vec<bool> = [700_000i64, 5_000, 700_200, 700_300, 701_000]
        .into_iter()
        .enumerate()
        .map(|(i, ms)| {
            let byte = Some(i as u64 * 100);
            let key = i == 0 || i == 4;
            tc.map_picture(ms * (S / 1000), true, 0, true, byte, Some(pic(key)))
                .is_some()
        })
        .collect();
    assert_eq!(kept, [true, false, false, false, true]);
    let cursors = &tc.seams.as_ref().expect("plan").cursors;
    assert_eq!(cursors.iter().map(|c| c.damaged).sum::<u64>(), 3);
}

// The short way: a frame near the one before, with nothing open, is only shifted. Each test
// below leaves it for one reason and comes back to it. Frames are `(track, raw ms, output ms)`,
// where track 0 is the video.
fn placed(tc: &mut TimelineContinuity, frames: &[(usize, i64, i64)]) {
    const MS: i64 = 1_000_000;
    for (i, &(track, raw, want)) in frames.iter().enumerate() {
        let out = tc.adjust(raw * MS, track == 0, track);
        assert_eq!(out, want * MS, "frame {i}: track {track} at {raw} ms");
    }
}

// Eleven pictures and frames of two other tracks, 0 to 400 ms: enough to call the clock steady.
fn steady_start(tc: &mut TimelineContinuity) {
    for t in (0..=400).step_by(40) {
        placed(tc, &[(0, t, t), (1, t, t), (2, t, t)]);
    }
}

#[test]
fn short_way_first_frames() {
    let mut tc = TimelineContinuity::new();
    placed(
        &mut tc,
        &[
            (1, 90_000, 90_000), // no video yet: as it is, and no step either
            (1, 0, 0),
            (0, 50, 50),
            (1, 60, 60),
            (0, 90, 90),
        ],
    );
}

#[test]
fn short_way_new_clip() {
    let mut tc = TimelineContinuity::new();
    placed(
        &mut tc,
        &[
            (0, 10_000, 10_000),
            (0, 10_120, 10_120),
            (0, 10_040, 10_040), // B pictures, 80 ms below the highest
            (0, 10_080, 10_080),
            (1, 10_160, 10_160),
            (0, 10_240, 10_240),
            (0, 100, 10_321), // the clock restarts: 10,240 + 1 + 80 for the next B pictures
            (0, 140, 10_361),
            (1, 10_200, 10_200), // the old clip's last sound
            (1, 130, 10_351),
            (0, 180, 10_401),
            (1, 170, 10_391),
        ],
    );
}

#[test]
fn short_way_sound_of_the_new_clip_comes_first() {
    let mut tc = TimelineContinuity::new();
    placed(
        &mut tc,
        &[
            (0, 10_000, 10_000),
            (1, 10_000, 10_000),
            (1, 6_999, 10_001), // 3,001 ms back: after the video
            (1, 7_030, 10_032), // near the video as it is, but the track has its own offset
            (0, 6_999, 10_001),
            (1, 7_060, 10_062),
            (0, 7_039, 10_041),
        ],
    );
}

#[test]
fn short_way_limits_of_a_step_back() {
    // Up to 3 s back is kept, and up to 1 s of it is the depth of the B pictures, for which the
    // next clip leaves room.
    for (back, next_clip) in [(9_000, 11_001), (8_999, 10_001), (7_000, 10_001)] {
        let mut tc = TimelineContinuity::new();
        let frames = [(0, 10_000, 10_000), (0, back, back), (0, 0, next_clip)];
        placed(&mut tc, &frames);
    }
    let mut tc = TimelineContinuity::new();
    placed(&mut tc, &[(0, 10_000, 10_000), (0, 6_999, 10_001)]);
    // Another track: 3 s back is kept.
    let mut tc = TimelineContinuity::new();
    let frames = [(0, 10_000, 10_000), (1, 10_000, 10_000), (1, 7_000, 7_000)];
    placed(&mut tc, &frames);
}

#[test]
fn short_way_damaged_pictures() {
    let mut tc = TimelineContinuity::new();
    steady_start(&mut tc);
    placed(
        &mut tc,
        &[
            (0, 5_440, 5_440), // two pictures 5 s late
            (1, 440, 440),     // the sound goes on: it was damage
            (0, 5_480, 5_480),
            (0, 480, 480), // no new clip
            (1, 480, 480),
            (0, 520, 520),
        ],
    );
    assert_eq!(tc.take_damaged_above(), Some(400_000_000));
}

#[test]
fn short_way_real_gap() {
    let mut tc = TimelineContinuity::new();
    steady_start(&mut tc);
    placed(
        &mut tc,
        &[
            (0, 5_400, 5_400),
            (1, 5_400, 5_400), // the sound has the gap too: it is real
            (2, 440, 440),
            (0, 480, 5_401), // so this is a new clip, not a return
            (0, 520, 5_441),
        ],
    );
    assert_eq!(tc.take_damaged_above(), None);
}

#[test]
fn short_way_after_a_long_gap() {
    let mut tc = TimelineContinuity::new();
    steady_start(&mut tc);
    for t in (20_400..22_000).step_by(40) {
        placed(&mut tc, &[(0, t, t)]);
    }
    // Forty pictures later the gap is no damage any more: a new clip, after 21,960.
    placed(&mut tc, &[(0, 480, 21_961), (0, 520, 22_001)]);
}

#[test]
fn short_way_damaged_sound() {
    let mut tc = TimelineContinuity::new();
    placed(
        &mut tc,
        &[
            (0, 10_000, 10_000),
            (1, 10_000, 10_000),
            (1, 14_000, 14_000), // one frame 4 s late
            (1, 10_040, 10_040),
            (0, 12_500, 12_500),
            (0, 15_000, 15_000),
            (0, 17_500, 17_500),
            (0, 20_000, 20_000),
            (1, 20_000, 20_000),
            (1, 15_000, 20_001), // 5 s back: after the video
            (1, 18_500, 23_501), // not back at 20 s, so the offset stays
            (1, 19_500, 24_501),
            (1, 22_600, 22_600), // back: the offset of its own goes
            (1, 20_040, 20_040),
        ],
    );
}

#[test]
fn short_way_wrap_of_the_clock() {
    const MS: i64 = 1_000_000;
    const WRAP: i64 = 95_443_717_688_888; // 2^33 ticks of 90 kHz
    let mut tc = TimelineContinuity::new();
    for (i, (track, raw, want)) in [
        (0, WRAP - 80 * MS, 95_443_637_688_888),
        (0, WRAP - 40 * MS, 95_443_677_688_888),
        (1, 10 * MS, 95_443_727_688_888), // the sound wraps first
        (0, 0, 95_443_717_688_888),
        (0, 40 * MS, 95_443_757_688_888),
        (0, WRAP - 20 * MS, 95_443_697_688_888), // a B picture from before
        (1, WRAP - 30 * MS, 95_443_687_688_888),
        (1, 42 * MS, 95_443_759_688_888),
        (0, 80 * MS, 95_443_797_688_888),
    ]
    .into_iter()
    .enumerate()
    {
        assert_eq!(tc.adjust(raw, track == 0, track), want, "frame {i}");
    }
}
