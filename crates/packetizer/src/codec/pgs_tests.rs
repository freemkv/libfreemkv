//! Decoder-valid synthetic display sets: no disc data or external assets.

use super::*;
use crate::SourcePos;
use crate::test_util::pgs::*;

#[test]
fn forced_subtitles_clear_before_an_hour_long_gap() {
    let frames = sparse_sequence();
    assert_eq!(frames.len(), 4);
    assert_eq!(
        frames.iter().map(|f| f.pts_ns).collect::<Vec<_>>(),
        vec![
            180_000_000_000,
            183_000_000_000,
            3_780_000_000_000,
            3_783_000_000_000
        ]
    );
    for (index, frame) in frames.iter().enumerate() {
        assert_eq!(
            frame.data,
            if index % 2 == 0 {
                display(true, index as u16)
            } else {
                clear(index as u16)
            }
        );
        assert_eq!(
            frame.duration_ns,
            if index % 2 == 0 { None } else { Some(0) },
            "a display set is passed on before its end is known"
        );
    }
}

#[test]
fn each_set_emits_at_end_without_waiting_for_another_subtitle() {
    let mut parser = PgsParser::new();
    let visible = parser.parse(&packet(display(true, 0), Some(90_000)));
    assert_eq!(visible.len(), 1);
    assert_eq!(visible[0].data, display(true, 0));
    assert_eq!(visible[0].pts_ns, 1_000_000_000);
    assert_eq!(visible[0].duration_ns, None);
    assert!(
        parser
            .parse(&packet(pcs(0, false, 1), Some(360_000)))
            .is_empty()
    );
    assert!(parser.parse(&packet(window(), None)).is_empty());
    let wipe = parser.parse(&packet(end(), None));
    assert_eq!(wipe.len(), 1);
    assert_eq!(wipe[0].data, clear(1));
    assert_eq!(wipe[0].pts_ns, 4_000_000_000);
    assert!(parser.flush().is_empty());
}

#[test]
fn complete_clear_in_one_pes_emits_display_and_clear_separately() {
    let mut parser = PgsParser::new();
    let mut frames = parser.parse(&packet(display(false, 0), Some(90_000)));
    frames.extend(parser.parse(&packet(clear(1), Some(270_000))));
    assert_eq!(frames.len(), 2);
    assert_eq!(frames[0].data, display(false, 0));
    assert_eq!(frames[1].data, clear(1));
    assert_eq!(frames[1].pts_ns, 3_000_000_000);
}

#[test]
fn every_clear_continuation_split_preserves_bytes_and_opening_timestamp() {
    let tail = [window(), end()].concat();
    for split in 0..=tail.len() {
        let mut parser = PgsParser::new();
        let mut opening = packet(pcs(0, false, 7), Some(900_000));
        opening.source = Some(SourcePos::at_byte(777));
        let mut frames = parser.parse(&opening);
        frames.extend(parser.parse(&packet(tail[..split].to_vec(), None)));
        frames.extend(parser.parse(&packet(tail[split..].to_vec(), Some(999_000))));
        frames.extend(parser.flush());
        assert_eq!(frames.len(), 1, "split {split}");
        assert_eq!(frames[0].data, clear(7), "split {split}");
        assert_eq!(frames[0].pts_ns, 10_000_000_000, "split {split}");
        assert_eq!(frames[0].source.unwrap().byte, 777, "split {split}");
    }
}

#[test]
fn leading_and_consecutive_clears_are_preserved() {
    let mut parser = PgsParser::new();
    for number in 0..3 {
        let frames = parser.parse(&packet(clear(number), Some(i64::from(number) * 90_000)));
        assert_eq!(frames.len(), 1);
        assert_eq!(frames[0].data, clear(number));
        assert_eq!(frames[0].duration_ns, Some(0));
    }
    assert!(parser.flush().is_empty());
}

#[test]
fn incomplete_clear_is_flushed_once_at_eof() {
    let mut parser = PgsParser::new();
    parser.parse(&packet(pcs(0, false, 1), Some(90_000)));
    parser.parse(&packet(window(), None));
    let frames = parser.flush();
    assert_eq!(frames.len(), 1);
    assert_eq!(frames[0].data, [pcs(0, false, 1), window()].concat());
    assert_eq!(frames[0].duration_ns, Some(0));
    assert!(parser.flush().is_empty());
}

#[test]
fn incomplete_clear_does_not_absorb_the_next_display() {
    let mut parser = PgsParser::new();
    parser.parse(&packet(pcs(0, false, 0), Some(90_000)));
    let frames = parser.parse(&packet(display(true, 1), Some(180_000)));
    assert_eq!(frames.len(), 2);
    assert_eq!(frames[0].data, pcs(0, false, 0));
    assert_eq!(frames[0].duration_ns, Some(0));
    assert_eq!(frames[1].data, display(true, 1));
}

#[test]
fn end_marker_inside_segment_payload_does_not_complete_clear() {
    let mut parser = PgsParser::new();
    let data = [pcs(0, false, 0), segment(0x17, &[0x80, 0, 0])].concat();
    assert!(parser.parse(&packet(data.clone(), Some(90_000))).is_empty());
    let frames = parser.parse(&packet(end(), None));
    assert_eq!(frames.len(), 1);
    assert_eq!(frames[0].data, [data, end()].concat());
}

#[test]
fn truncated_segment_length_cannot_fabricate_a_complete_clear() {
    let mut parser = PgsParser::new();
    let bad = [pcs(0, false, 0), vec![0x17, 0xff, 0xff], end()].concat();
    assert!(parser.parse(&packet(bad, Some(90_000))).is_empty());
    // Resync at the next PCS and preserve the new valid clear.
    let frames = parser.parse(&packet(clear(1), Some(180_000)));
    assert_eq!(frames.len(), 2);
    assert_eq!(frames[1].data, clear(1));
}

#[test]
fn clear_without_pts_never_uses_zero_as_its_timestamp() {
    let mut parser = PgsParser::new();
    let frames = parser.parse(&packet(display(true, 0), Some(90_000)));
    assert_eq!(frames.len(), 1);
    assert!(parser.parse(&packet(clear(1), None)).is_empty());
    assert!(parser.flush().is_empty());
}

#[test]
fn clear_timestamp_and_source_come_from_clear_not_display() {
    let mut parser = PgsParser::new();
    let mut visible = packet(display(true, 0), Some(90_000));
    visible.source = Some(SourcePos::at_byte(111));
    let mut frames = parser.parse(&visible);
    let mut wipe = packet(clear(1), Some(270_000));
    wipe.source = Some(SourcePos::at_byte(222));
    frames.extend(parser.parse(&wipe));
    assert_eq!(frames.len(), 2);
    assert_eq!(frames[0].source.unwrap().byte, 111);
    assert_eq!(frames[1].source.unwrap().byte, 222);
    assert_eq!(frames[1].pts_ns, 3_000_000_000);
}

#[test]
fn clear_sets_do_not_demote_a_forced_track() {
    let mut tracker = ForcedTracker::new();
    for frame in sparse_sequence() {
        tracker.observe(&frame.data);
    }
    assert!(tracker.is_forced());
    assert_eq!(
        tracker.facts(),
        ForcedFacts {
            displays: 2,
            forced_displays: 2
        }
    );
}

#[test]
fn clear_only_track_is_not_mistaken_for_a_forced_track() {
    let mut tracker = ForcedTracker::new();
    for number in 0..10 {
        tracker.observe(&clear(number));
    }
    assert!(!tracker.observed());
    assert!(!tracker.is_forced());
    assert_eq!(tracker.facts(), ForcedFacts::default());
}

#[test]
fn ordinary_and_forced_subtitles_share_the_same_clear_lifecycle() {
    for forced in [false, true] {
        let mut parser = PgsParser::new();
        let mut frames = parser.parse(&packet(display(forced, 0), Some(90_000)));
        frames.extend(parser.parse(&packet(clear(1), Some(270_000))));
        assert_eq!(frames.len(), 2);
        assert_eq!(display_set_is_forced(&frames[0].data), Some(forced));
        assert_eq!(display_set_is_forced(&frames[1].data), None);
        assert_eq!(frames[0].duration_ns, None);
    }
}

#[test]
fn display_segment_pes_boundaries_do_not_change_the_bitmap_or_duration() {
    let data = display(true, 0);
    let mut parser = PgsParser::new();
    let mut pos = 0;
    while pos < data.len() {
        let size = 3 + usize::from(u16::from_be_bytes([data[pos + 1], data[pos + 2]]));
        let pts = if pos == 0 { Some(90_000) } else { None };
        let frames = parser.parse(&packet(data[pos..pos + size].to_vec(), pts));
        pos += size;
        if pos < data.len() {
            assert!(frames.is_empty());
        } else {
            assert_eq!(frames.len(), 1, "complete with its END segment");
            assert_eq!(frames[0].data, data);
            assert_eq!(frames[0].pts_ns, 1_000_000_000);
        }
    }
    assert!(parser.flush().is_empty());
}

#[test]
fn empty_pes_does_not_flush_or_retime_a_pending_clear() {
    let mut parser = PgsParser::new();
    parser.parse(&packet(pcs(0, false, 0), Some(90_000)));
    assert!(
        parser
            .parse(&packet(Vec::new(), Some(9_000_000)))
            .is_empty()
    );
    let frames = parser.parse(&packet(end(), None));
    assert_eq!(frames.len(), 1);
    assert_eq!(frames[0].pts_ns, 1_000_000_000);
}

#[test]
fn malformed_next_pcs_does_not_give_an_incomplete_clear_a_visible_duration() {
    for bad in [
        packet(vec![0x16, 0], Some(180_000)),
        packet(display(true, 1), None),
    ] {
        let mut parser = PgsParser::new();
        parser.parse(&packet(pcs(0, false, 0), Some(90_000)));
        let frames = parser.parse(&bad);
        assert_eq!(frames.len(), 1);
        assert_eq!(frames[0].data, pcs(0, false, 0));
        assert_eq!(frames[0].duration_ns, Some(0));
        assert!(parser.flush().is_empty());
    }
}

#[test]
fn pending_clear_memory_is_bounded_and_next_pcs_resynchronizes() {
    let mut parser = PgsParser::new();
    parser.parse(&packet(pcs(0, false, 0), Some(90_000)));
    // A corrupt clear that keeps appending WDS-like bytes is left out at the cap.
    for _ in 0..20 {
        parser.parse(&packet(vec![0x17; 256 * 1024], None));
    }
    assert!(parser.pending.is_none());
    assert_eq!(parser.dropped, 1);
    let frames = parser.parse(&packet(clear(1), Some(180_000)));
    assert_eq!(frames.len(), 1);
    assert_eq!(frames[0].data, clear(1));
    assert!(parser.pending.is_none());
}

#[test]
fn duration_cap_does_not_move_the_original_clear_timestamp() {
    // A 40s span (> the 30s cap) of a set without its END clamps to the cap, not the
    // 5s fallback (L053); the clear's own timestamp is untouched either way.
    let mut parser = PgsParser::new();
    parser.parse(&packet(pcs(1, true, 0), Some(90_000)));
    let frames = parser.parse(&packet(clear(1), Some(41 * 90_000)));
    assert_eq!(frames.len(), 2);
    assert_eq!(frames[0].duration_ns, Some(MAX_PGS_DURATION_NS));
    assert_eq!(frames[1].pts_ns, 41_000_000_000);
    assert_eq!(frames[1].data, clear(1));
}

#[test]
fn negative_source_origin_keeps_relative_subtitle_timing() {
    let mut parser = PgsParser::new();
    parser.parse(&packet(pcs(1, true, 0), Some(-90_000)));
    let frames = parser.parse(&packet(clear(1), Some(180_000)));
    // pts_to_ns has sub-tick integer rounding for negative source timestamps.
    assert_eq!(frames[0].pts_ns, pts_to_ns(-90_000));
    assert_eq!(
        frames[0].duration_ns,
        Some((2_000_000_000 - pts_to_ns(-90_000)) as u64)
    );
    assert_eq!(frames[1].pts_ns, 2_000_000_000);
}

#[test]
fn dense_dialogue_keeps_every_clear_and_does_not_accumulate_between_cues() {
    let mut parser = PgsParser::new();
    let mut tracker = ForcedTracker::new();
    for cue in 0..100u16 {
        let mut frames = parser.parse(&packet(
            display(false, cue * 2),
            Some(i64::from(cue) * 270_000),
        ));
        assert_eq!(frames.len(), 1);
        frames.extend(parser.parse(&packet(
            clear(cue * 2 + 1),
            Some(i64::from(cue) * 270_000 + 180_000),
        )));
        assert_eq!(frames.len(), 2);
        assert_eq!(frames[1].data, clear(cue * 2 + 1));
        assert!(parser.pending.is_none());
        for frame in frames {
            tracker.observe(&frame.data);
        }
    }
    assert_eq!(
        tracker.facts(),
        ForcedFacts {
            displays: 100,
            forced_displays: 0
        }
    );
    assert!(!tracker.is_forced());
}
