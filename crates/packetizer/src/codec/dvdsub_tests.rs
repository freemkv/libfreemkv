use super::*;
use crate::test_util::pgs::packet as make_pes;

#[test]
fn post_gap_continuation_is_not_spliced_onto_pending_spu() {
    let mut parser = DvdSubParser::new(None);
    let head = vec![0x00, 0x08, 0xDE, 0xAD];
    assert!(parser.parse(&make_pes(head, Some(90000))).is_empty());
    let mut cont = make_pes(vec![1, 2, 3, 4], None);
    cont.discontinuity = true;
    assert!(parser.parse(&cont).is_empty(), "no spliced SPU emitted");
    assert!(parser.flush().is_empty());
}

#[test]
fn codec_private_none_by_default() {
    let parser = DvdSubParser::new(None);
    assert!(parser.codec_private().is_none());
}

#[test]
fn codec_private_returns_palette_when_set() {
    let palette_data = b"palette: 000000, ffffff\n".to_vec();
    let parser = DvdSubParser::new(Some(palette_data.clone()));
    let cp = parser.codec_private();
    assert!(cp.is_some());
    assert_eq!(cp.unwrap(), palette_data);
}

// An orphan (no pending unit, no PTS) has no start time: it is dropped, never emitted or held
// at pts 0, whether it is complete, too short for a size, or sized and unfinished.
#[test]
fn no_pts_orphan_with_no_pending_is_dropped() {
    let orphans: [&[u8]; 3] = [&[0x00, 0x02], &[0xAA], &[0x00, 0x10, 0xAA]];
    for data in orphans {
        let mut parser = DvdSubParser::new(None);
        let frames = parser.parse(&make_pes(data.to_vec(), None));
        assert!(frames.is_empty(), "{data:02x?} is dropped");
        assert!(parser.pending.is_none(), "{data:02x?} starts no unit");
    }
}

#[test]
fn multi_pes_spu_reassembled() {
    let mut parser = DvdSubParser::new(None);
    // Declared SPU_size = 12 bytes total. First PES carries the 2 size
    // bytes + 4 payload bytes and the only PTS; the next two PESs are
    // continuations with PTS=0.
    let head = vec![0x00, 0x0C, 0xAA, 0xBB, 0xCC, 0xDD];
    let cont1 = vec![0x11, 0x22, 0x33];
    let cont2 = vec![0x44, 0x55, 0x66];

    let f = parser.parse(&make_pes(head.clone(), Some(90000)));
    assert!(f.is_empty(), "incomplete SPU should not emit yet");
    // Continuations carry NO PTS (None), per the PS demuxer.
    let f = parser.parse(&make_pes(cont1.clone(), None));
    assert!(f.is_empty(), "still incomplete");
    let frames = parser.parse(&make_pes(cont2.clone(), None));
    assert_eq!(frames.len(), 1, "completed SPU emits exactly one frame");

    // Reassembled bytes = head + cont1 + cont2, in order.
    let mut expected = head;
    expected.extend_from_slice(&cont1);
    expected.extend_from_slice(&cont2);
    assert_eq!(frames[0].data, expected);
    // PTS inherited from the head PES (1s = 1e9 ns), not the PTS=0 tails.
    assert_eq!(frames[0].pts_ns, 1_000_000_000);
    assert!(frames[0].keyframe);
}

#[test]
fn corrupt_oversized_size_recovers_on_next_real_pts() {
    // A corrupt SPU_size that real data never reaches must not swallow every
    // later subtitle. The next real-PTS PES resets pending and recovers the
    // track.
    let mut parser = DvdSubParser::new(None);

    // Declares 0xFFFF but only a few bytes ever arrive (corrupt size).
    let bad = vec![0xFF, 0xFF, 0x01, 0x02, 0x03];
    assert!(parser.parse(&make_pes(bad.clone(), Some(90000))).is_empty());
    // A no-PTS stray continuation appends (still stuck under the bad size).
    assert!(parser.parse(&make_pes(vec![0x04, 0x05], None)).is_empty());

    // Next real subtitle (PTS present) recovers: stale dropped + new SPU.
    let good = vec![0x00, 0x04, 0xAA, 0xBB];
    let frames = parser.parse(&make_pes(good.clone(), Some(270000)));
    assert_eq!(frames.len(), 1, "track recovers, not swallowed to EOF");
    assert_eq!(frames[0].data, good);
    assert_eq!(frames[0].pts_ns, 3_000_000_000);
}

// A head too short to carry its size (one byte, or an HD DVD unit's 32 bits cut short) waits,
// and at the end of the stream is neither a frame nor a loss.
#[test]
fn a_head_with_an_unfinished_size_waits_for_it() {
    let heads: [&[u8]; 2] = [&[0xAB], &[0x00, 0x00, 0xAB, 0xCD]];
    for head in heads {
        let mut parser = DvdSubParser::new(None);
        let f = parser.parse(&make_pes(head.to_vec(), Some(90000)));
        assert!(f.is_empty(), "{head:02x?}");
        assert!(parser.pending.is_some(), "{head:02x?} is held");
        assert!(parser.flush().is_empty(), "{head:02x?}");
        assert_eq!(parser.lost_units(), 0, "{head:02x?}");
    }
}

// ── YCbCr → RGB conversion tests ──────────────────────────────────────

// ── Palette formatting tests ──────────────────────────────────────────

// --- SPU_size boundary: completes exactly at declared size ---

#[test]
fn spu_completes_exactly_at_declared_size() {
    // SPU_size is the total byte length including the 2-byte header. When the
    // accumulated bytes reach exactly the declared size, the unit emits.
    // Declared = 6, head carries all 6 → emits immediately on the head PES.
    let mut parser = DvdSubParser::new(None);
    let head = vec![0x00, 0x06, 0xAA, 0xBB, 0xCC, 0xDD]; // 6 bytes, declared 6
    let f = parser.parse(&make_pes(head.clone(), Some(90000)));
    assert_eq!(f.len(), 1, "complete-on-arrival SPU emits at once");
    assert_eq!(f[0].data, head);
    assert!(parser.pending.is_none(), "nothing left pending");
}

#[test]
fn spu_one_byte_short_waits_then_completes() {
    // Declared 7 but head has 6 → held; a 1-byte continuation completes it.
    let mut parser = DvdSubParser::new(None);
    let head = vec![0x00, 0x07, 0xAA, 0xBB, 0xCC, 0xDD]; // 6 of 7
    assert!(
        parser
            .parse(&make_pes(head.clone(), Some(90000)))
            .is_empty()
    );
    let f = parser.parse(&make_pes(vec![0xEE], None)); // continuation
    assert_eq!(f.len(), 1);
    let mut expect = head;
    expect.push(0xEE);
    assert_eq!(
        f[0].data, expect,
        "reassembled to exactly the declared size"
    );
}

#[test]
fn spu_overshoot_emits_all_buffered_bytes() {
    // If a continuation pushes the buffer PAST the declared size, the unit
    // still emits with all buffered bytes (>= size triggers emit). Declared
    // 5, head 4, continuation 4 → 8 buffered, emits all 8 and warns once.
    let (f, events) = crate::testlog::capture(|| {
        let mut parser = DvdSubParser::new(None);
        let head = vec![0x00, 0x05, 0x00, 0x04]; // 4 of 5
        assert!(parser.parse(&make_pes(head, Some(90000))).is_empty());
        let f = parser.parse(&make_pes(vec![0xCC, 0xDD, 0xEE, 0xFF], None));
        parser.flush();
        f
    });
    let warns = events
        .iter()
        .filter(|e| e.level == tracing::Level::WARN && e.target == "packetizer")
        .count();
    assert_eq!(warns, 1, "{events:?}");
    assert_eq!(f.len(), 1);
    assert_eq!(
        f[0].data,
        vec![0x00, 0x05, 0x00, 0x04, 0xCC, 0xDD, 0xEE, 0xFF],
        "all buffered bytes emitted, not truncated to declared size"
    );
}

// --- MAX_SPU_BYTES bound ---

#[test]
fn head_pes_larger_than_max_spu_is_truncated() {
    // A head PES larger than MAX_SPU_BYTES (0xFFFF) is truncated to the cap
    // when buffered. Declared size in the first 2 bytes = 0xFFFF.
    let mut parser = DvdSubParser::new(None);
    let mut head = vec![0xFF, 0xFF]; // declared 0xFFFF
    head.extend(std::iter::repeat_n(0xAB, MAX_SPU_BYTES + 100));
    // The declared size 0xFFFF == buffered cap, so it completes at the cap.
    let f = parser.parse(&make_pes(head, Some(90000)));
    assert_eq!(f.len(), 1);
    assert_eq!(
        f[0].data.len(),
        MAX_SPU_BYTES,
        "head buffer truncated to MAX_SPU_BYTES"
    );
}

#[test]
fn continuation_appends_bounded_by_max_spu() {
    // Declared the largest size (0xFFFF), so the SPU completes exactly when the clamp
    // fills the buffer: an unclamped append would emit a longer frame.
    let mut parser = DvdSubParser::new(None);
    let mut head = vec![0xFF, 0xFF];
    head.extend(std::iter::repeat_n(0x11, 1000));
    assert!(parser.parse(&make_pes(head, Some(90000))).is_empty());
    let mut frames = Vec::new();
    for _ in 0..100 {
        frames.extend(parser.parse(&make_pes(vec![0x22u8; 2000], None)));
    }
    assert_eq!(frames.len(), 1, "the SPU completes once");
    assert_eq!(frames[0].data.len(), MAX_SPU_BYTES, "clamped to the cap");
}

// Text guard in codec/mod.rs can't see `source: facts.source` with no
// offset; only a runtime check proves the frame carries its real byte.
#[test]
fn an_emitted_frame_carries_the_packets_source_offset() {
    let mut parser = DvdSubParser::new(None);
    let mut pes = make_pes(
        vec![0x00, 0x0A, 0x00, 0x08, 0x01, 0xFF, 0x02, 0x03, 0x04, 0x05],
        Some(90_000),
    );
    pes.source = Some(crate::SourcePos::at_byte(7_777));
    let frames = parser.parse(&pes);
    assert!(!frames.is_empty(), "the segment is emitted");
    assert_eq!(frames[0].source.map(|s| s.byte), Some(7_777));
}

#[test]
fn an_hd_dvd_unit_with_a_32_bit_size_is_reassembled() {
    let mut parser = DvdSubParser::new(None);
    let head = vec![0, 0, 0, 0, 0, 12, 1, 2];
    assert!(parser.parse(&make_pes(head, Some(90_000))).is_empty());
    let f = parser.parse(&make_pes(vec![3, 4, 5, 6], None));
    assert_eq!(f.len(), 1);
    assert_eq!(f[0].data.len(), 12);
}

#[test]
fn truncated_units_warn_once_and_are_counted() {
    let (_, events) = crate::testlog::capture(|| {
        let mut parser = DvdSubParser::new(None);
        for i in 0..50 {
            parser.parse(&make_pes(vec![0, 9, 1], Some(i * 90_000)));
        }
        parser.flush();
    });
    let warns: Vec<_> = events
        .iter()
        .filter(|e| e.level == tracing::Level::WARN && e.target == "packetizer")
        .collect();
    assert_eq!(warns.len(), 2, "{warns:?}");
    assert_eq!(warns[1].field("units"), Some("50"));
}

#[test]
fn damaged_units_are_dropped_and_counted_once() {
    // (data, has a PTS, follows a gap), then the frames written and the units counted.
    type Packet = (&'static [u8], bool, bool);
    let cut: Packet = (&[0, 9, 1], true, false);
    let whole: Packet = (&[0, 4, 1, 2], true, false);
    let cases: &[(&[Packet], usize, u64)] = &[
        (&[cut, whole], 1, 1),
        (&[(&[0, 1, 2, 3, 4, 5], true, false)], 0, 1),
        (&[cut], 0, 0),
        (&[cut, (&[0, 4, 1, 2], true, true)], 1, 0),
        (&[cut, (&[4, 5], false, true)], 0, 0),
        // A join on an empty packet: nothing is spliced onto the unit it ended.
        (
            &[cut, (&[], false, true), (&[3, 4, 5, 6, 7, 8], false, false)],
            0,
            0,
        ),
        // Short, but its control sequence is there: written.
        (
            &[(&[0, 20, 0, 4, 0, 0, 0, 4, 1, 0xFF], true, false), whole],
            2,
            0,
        ),
        (
            &[
                (&[0, 9, 1], true, false),
                (&[2, 3, 4], false, false),
                (&[5, 6, 7], false, false),
            ],
            1,
            0,
        ),
        (
            &[
                (&[0, 5, 0, 20, 9, 9, 9, 9, 9], true, false),
                (&[7; 15], false, false),
                whole,
            ],
            1,
            1,
        ),
        (&[(&[0, 3, 0, 20, 9, 9], true, false), whole], 1, 1),
        (&[(&[0], true, false), whole], 1, 1),
    ];
    for (i, (packets, frames, lost)) in cases.iter().enumerate() {
        let mut parser = DvdSubParser::new(None);
        let mut out = Vec::new();
        for (n, &(data, timed, gap)) in packets.iter().enumerate() {
            let mut pes = make_pes(data.to_vec(), timed.then(|| 90_000 * (n as i64 + 1)));
            pes.discontinuity = gap;
            out.extend(parser.parse(&pes));
        }
        out.extend(parser.flush());
        assert_eq!(
            (out.len(), parser.lost_units()),
            (*frames, *lost),
            "case {i}"
        );
    }
}

#[test]
fn a_unit_whose_size_is_split_across_packets_is_reassembled() {
    let cases: [(&[u8], &[u8]); 2] = [
        (&[0, 0, 0, 0], &[0, 12, 0, 0, 0, 2, 0, 0]),
        (&[0], &[8, 0, 4, 0, 0, 0, 4]),
    ];
    for (head, rest) in cases {
        let mut parser = DvdSubParser::new(None);
        assert!(
            parser
                .parse(&make_pes(head.to_vec(), Some(90_000)))
                .is_empty()
        );
        let f = parser.parse(&make_pes(rest.to_vec(), None));
        assert_eq!(f.len(), 1);
        assert_eq!(f[0].data, [head, rest].concat());
        assert_eq!(f[0].pts_ns, 1_000_000_000);
        assert_eq!(parser.lost_units(), 0);
    }
}

#[test]
fn a_unit_without_a_timestamp_is_counted_once() {
    // (data, has a PTS, follows a gap), then the frames written and the units counted.
    type Packet = (&'static [u8], bool, bool);
    let whole: Packet = (&[0, 4, 1, 2], true, false);
    let orphan: Packet = (&[0, 9, 1], false, false);
    let cases: &[(&[Packet], usize, u64)] = &[
        (&[whole, orphan, orphan, whole], 2, 1),
        (&[whole, orphan, whole, orphan, orphan], 2, 2),
        // The rest of a unit cut by the title start, by a join, or given up already.
        (&[orphan, orphan, whole], 1, 0),
        (&[whole, (&[0, 9, 1], false, true), orphan], 1, 0),
        (&[whole, (&[], false, true), orphan], 1, 0),
        (&[whole, (&[0, 1, 2, 3], true, false), orphan], 1, 1),
    ];
    for (i, (packets, frames, lost)) in cases.iter().enumerate() {
        let ((written, counted), events) = crate::testlog::capture(|| {
            let mut parser = DvdSubParser::new(None);
            let mut written = 0;
            for &(data, timed, gap) in *packets {
                let mut pes = make_pes(data.to_vec(), timed.then_some(90_000));
                pes.discontinuity = gap;
                written += parser.parse(&pes).len();
            }
            written += parser.flush().len();
            (written, parser.lost_units())
        });
        assert_eq!((written, counted), (*frames, *lost), "case {i}");
        let warns = events
            .iter()
            .filter(|e| e.level == tracing::Level::WARN)
            .count();
        assert_eq!(warns, usize::from(*lost > 0), "case {i}: {events:?}");
    }
}
