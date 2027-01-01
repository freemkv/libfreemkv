use super::*;

// The PSI scanner walks a buffer one byte at a time until it finds a packet
// boundary, so `is_resync_point` is all that stops it latching onto a stray
// 0x47 and decoding every later field 1..191 bytes out of phase.
#[test]
fn resync_requires_a_corroborating_follower_not_just_one_sync_byte() {
    const P: usize = BD_SOURCE_PACKET_BYTES;

    // Two well-formed source packets: sync at +4 of each.
    let mut two = vec![0u8; 2 * P];
    two[4] = SYNC_BYTE;
    two[P + 4] = SYNC_BYTE;
    assert!(
        is_resync_point(&two, 0),
        "a real boundary: sync here and 192 bytes on"
    );

    // No sync byte at all → never a boundary.
    two[4] = 0x00;
    assert!(!is_resync_point(&two, 0));
    two[4] = SYNC_BYTE;

    // Sync here, but the next 192-spaced position is not a sync byte: this is
    // a 0x47 that happens to sit inside a header or payload, not a boundary.
    two[P + 4] = 0x00;
    assert!(
        !is_resync_point(&two, 0),
        "an uncorroborated 0x47 must be rejected"
    );
    two[P + 4] = SYNC_BYTE;

    // The concrete desync the corroboration prevents: a 0x47 byte sitting in
    // the payload of the first packet. Its own "sync" test passes, and the
    // scanner must still refuse the offset.
    let stray = 60usize;
    two[stray + 4] = SYNC_BYTE;
    assert!(
        !is_resync_point(&two, stray),
        "a stray 0x47 inside a payload is not a packet boundary"
    );
    // ...while the genuine boundaries either side still are.
    assert!(is_resync_point(&two, 0));

    // A lone trailing packet has no follower to corroborate, so it is accepted
    // on its own sync byte — otherwise the last packet of every buffer would
    // be unreachable.
    let mut one = vec![0u8; P];
    one[4] = SYNC_BYTE;
    assert!(is_resync_point(&one, 0), "last packet in the buffer");
    one[4] = 0x00;
    assert!(
        !is_resync_point(&one, 0),
        "...but it still needs its own sync byte"
    );
}

#[test]
fn test_parse_timestamp() {
    // Example: PTS = 0 → encoded as 21 00 01 00 01
    let data = [0x21, 0x00, 0x01, 0x00, 0x01];
    assert_eq!(parse_timestamp(&data), Some(0));

    // Example: PTS = 90000 (1 second at 90kHz)
    // Manual encoding: 33 bits = 0x00015F90
    // This is just a sanity check that the parser doesn't crash
    let data2 = [0x21, 0x00, 0x07, 0xE9, 0x01]; // approximate
    let pts = parse_timestamp(&data2);
    assert!(pts.is_some() && pts.unwrap() >= 0);

    // Invalid marker bits → returns None
    let bad = [0x00, 0x00, 0x00, 0x00, 0x00]; // marker bits wrong
    assert_eq!(parse_timestamp(&bad), None);
}

/// Build a 192-byte BD-TS payload packet for `pid` with explicit PUSI and
/// continuity_counter, carrying `payload` (truncated/padded to 184 bytes,
/// payload-only adaptation).
fn ts_payload_packet(pid: u16, pusi: bool, cc: u8, payload: &[u8]) -> Vec<u8> {
    let mut pkt = vec![0u8; BD_SOURCE_PACKET_BYTES];
    pkt[4] = SYNC_BYTE;
    pkt[5] = ((pid >> 8) as u8) & 0x1F;
    if pusi {
        pkt[5] |= 0x40;
    }
    pkt[6] = (pid & 0xFF) as u8;
    pkt[7] = 0x10 | (cc & 0x0f); // payload-only adaptation + CC
    let n = payload.len().min(184);
    pkt[8..8 + n].copy_from_slice(&payload[..n]);
    pkt
}

/// A minimal valid PES start for a video stream id, with no PTS/DTS flags,
/// followed by `es` elementary-stream bytes. header_len = 9.
fn pes_start(es: &[u8]) -> Vec<u8> {
    let mut v = vec![0x00, 0x00, 0x01, 0xE0, 0x00, 0x00, 0x80, 0x00, 0x00];
    v.extend_from_slice(es);
    v
}

// A duplicate packet (same CC, h222 2.4.3.3) carries no new data: neither a repeated
// continuation nor a repeated PUSI may change the PES.
#[test]
fn duplicate_packets_are_ignored() {
    let pid = 0x1011;
    let mut demux = TsDemuxer::new(&[pid]);
    let start = ts_payload_packet(pid, true, 0, &pes_start(&[b'A'; 175]));
    let cont = ts_payload_packet(pid, false, 1, &[b'B'; 184]);
    let mut out = Vec::new();
    for p in [&start, &start, &cont, &cont] {
        out.extend(demux.feed(p));
    }
    out.extend(demux.flush());
    assert_eq!(out.len(), 1, "one PES");
    let mut want = vec![b'A'; 175];
    want.extend_from_slice(&[b'B'; 184]);
    assert_eq!(out[0].data, want);
    assert!(!out[0].discontinuity);
}

// The previous payload is referenced in the feed buffer, copied out at feed end, or built
// from the boundary packet: duplicates are caught in one feed, across feeds and at a split.
#[test]
fn duplicate_packets_are_ignored_within_across_and_at_feed_boundaries() {
    let pid = 0x1011;
    let start = ts_payload_packet(pid, true, 0, &pes_start(&[b'A'; 175]));
    let cont = ts_payload_packet(pid, false, 1, &[b'B'; 184]);
    let mut stream = Vec::new();
    for p in [&start, &start, &cont, &cont] {
        stream.extend_from_slice(p);
    }
    let mut want = vec![b'A'; 175];
    want.extend_from_slice(&[b'B'; 184]);
    for split in [0, 1, 100, 192, 200, 384, 500, 576, 700, stream.len()] {
        let mut demux = TsDemuxer::new(&[pid]);
        let mut out = demux.feed(&stream[..split]);
        out.extend(demux.feed(&stream[split..]));
        out.extend(demux.flush());
        assert_eq!(out.len(), 1, "split {split}");
        assert_eq!(out[0].data, want, "split {split}");
        assert!(!out[0].discontinuity, "split {split}");
    }
    // A same-CC packet with different data after a split is still a gap, not a duplicate.
    let other = ts_payload_packet(pid, false, 1, &[b'C'; 184]);
    let mut demux = TsDemuxer::new(&[pid]);
    let mut first = start;
    first.extend_from_slice(&cont);
    let mut second = other;
    second.extend(ts_payload_packet(pid, true, 2, &pes_start(b"DDDD")));
    let mut out = demux.feed(&first);
    out.extend(demux.feed(&second));
    out.extend(demux.flush());
    assert_eq!(out.len(), 1, "A+B is dropped at the gap: {out:?}");
    assert!(out[0].data.starts_with(b"DDDD") && out[0].discontinuity);
}

// h222 lets a PES header span packets: a PUSI payload too short for the fixed header or
// its PTS/DTS is completed by the continuation, and the timestamps are kept.
#[test]
fn pes_header_split_across_packets_keeps_its_timestamps() {
    let pid = 0x1011;
    // PTS 0x1_2345_6789 and DTS 0x1_2345_0000 ('11' flags, header_data_length 10).
    let mut hdr = vec![0x00, 0x00, 0x01, 0xE0, 0x00, 0x00, 0x80, 0xC0, 0x0A];
    hdr.extend_from_slice(&[0x39, 0x8D, 0x15, 0xCF, 0x13]);
    hdr.extend_from_slice(&[0x19, 0x8D, 0x15, 0x00, 0x01]);
    for split in [4, 11, 16] {
        let mut demux = TsDemuxer::new(&[pid]);
        let mut rest = hdr[split..].to_vec();
        rest.extend_from_slice(b"ES");
        let mut out = demux.feed(&es_packet_exact(pid, true, &hdr[..split]));
        out.extend(demux.feed(&es_packet_exact(pid, false, &rest)));
        out.extend(demux.flush());
        assert_eq!(out.len(), 1, "split {split}");
        assert_eq!(out[0].data, b"ES", "split {split}");
        assert_eq!(out[0].pts, Some(0x1_2345_6789), "split {split}");
        assert_eq!(out[0].dts, Some(0x1_2345_0000), "split {split}");
    }
}

// A byte slip mid-stream loses only the packets it hits: the demuxer resyncs.
#[test]
fn byte_slip_resyncs_to_the_next_packet_boundary() {
    let pid = 0x1011;
    let mut demux = TsDemuxer::new(&[pid]);
    let mut data = ts_payload_packet(pid, true, 0, &pes_start(b"AAAA"));
    data.push(0x00);
    data.extend(ts_payload_packet(pid, false, 1, b"BBBB"));
    data.extend(ts_payload_packet(pid, true, 2, &pes_start(b"CCCC")));
    let mut out = demux.feed(&data);
    out.extend(demux.flush());
    assert_eq!(out.len(), 2, "{out:?}");
    assert!(out[0].data.starts_with(b"AAAA"));
    assert!(out[0].data[175..].starts_with(b"BBBB"), "continuation kept");
    assert!(out[1].data.starts_with(b"CCCC"));
}

// A lone damaged sync byte keeps the grid even when stray 0x47 bytes 192 apart would
// pass for an off-grid packet boundary.
#[test]
fn resync_prefers_the_next_grid_slot_over_an_off_grid_pair() {
    let pid = 0x1011;
    let mut demux = TsDemuxer::new(&[pid]);
    let mut bad = ts_payload_packet(pid, false, 1, &[0xAA; 184]);
    bad[4] = 0x00;
    bad[50] = SYNC_BYTE;
    let mut b = ts_payload_packet(pid, true, 2, &pes_start(&[0xBB; 60]));
    b[50] = SYNC_BYTE;
    let mut data = ts_payload_packet(pid, true, 0, &pes_start(b"AAAA"));
    data.extend(bad);
    data.extend(b);
    let mut out = demux.feed(&data);
    out.extend(demux.flush());
    // The first PES lost the damaged packet, its tail, and is dropped.
    assert_eq!(out.len(), 1, "{out:?}");
    assert!(out[0].data.starts_with(&[0xBB; 30]));
}

// Zero-filled gaps (unreadable sectors) keep the packet grid: a lone packet after one
// is still read, without a second packet to corroborate it.
#[test]
fn lone_packets_between_zero_filled_gaps_are_kept() {
    let pid = 0x1011;
    let mut demux = TsDemuxer::new(&[pid]);
    let mut data = vec![0u8; 5 * BD_SOURCE_PACKET_BYTES];
    data.extend(ts_payload_packet(pid, true, 0, &pes_start(b"AAAA")));
    data.extend(vec![0u8; 3 * BD_SOURCE_PACKET_BYTES]);
    let mut b = es_packet_exact(pid, true, &pes_start(b"BBBB"));
    b[7] = (b[7] & 0xF0) | 1;
    data.extend(b);
    data.extend(vec![0u8; 2 * BD_SOURCE_PACKET_BYTES]);
    let mut out = demux.feed(&data);
    out.extend(demux.flush());
    assert_eq!(out.len(), 2, "{out:?}");
    assert!(out[1].data.starts_with(b"BBBB"));
}

// A packet flagged transport_error_indicator is damaged: its PES is dropped, not
// spliced, and the next PES is flagged.
#[test]
fn transport_error_packet_drops_its_pes() {
    let pid = 0x1011;
    let mut demux = TsDemuxer::new(&[pid]);
    let mut bad = ts_payload_packet(pid, false, 1, b"XXXX");
    bad[5] |= 0x80;
    let mut out = demux.feed(&ts_payload_packet(pid, true, 0, &pes_start(b"AAAA")));
    out.extend(demux.feed(&bad));
    out.extend(demux.feed(&ts_payload_packet(pid, true, 2, &pes_start(b"CCCC"))));
    out.extend(demux.flush());
    assert_eq!(out.len(), 1, "A is dropped: {out:?}");
    assert!(out[0].data.starts_with(b"CCCC"));
    assert!(out[0].discontinuity);
}

// Clips joined through one demuxer restart the CC arbitrarily: a new clip's PUSI with
// the previous packet's CC is new data, not a duplicate, and must start its own PES.
#[test]
fn same_cc_packet_with_new_data_is_not_a_duplicate() {
    let pid = 0x1011;
    let mut demux = TsDemuxer::new(&[pid]);
    let mut out = Vec::new();
    for p in [
        ts_payload_packet(pid, true, 0, &pes_start(b"AAAA")),
        ts_payload_packet(pid, false, 1, &[b'a'; 184]),
        ts_payload_packet(pid, true, 1, &pes_start(b"BBBB")),
        ts_payload_packet(pid, false, 2, &[b'b'; 184]),
    ] {
        out.extend(demux.feed(&p));
    }
    out.extend(demux.flush());
    assert_eq!(out.len(), 2, "{out:?}");
    assert!(out[0].data.starts_with(b"AAAA") && out[0].data.ends_with(&[b'a'; 184]));
    assert!(out[1].data.starts_with(b"BBBB") && out[1].data.ends_with(&[b'b'; 184]));
}

// A packet repeating the previous CC with other data means a whole CC cycle (16
// packets) was lost: a continuation drops the open PES, a PUSI flags the new one.
#[test]
fn same_cc_with_other_data_is_a_gap() {
    let pid = 0x1011;
    let mut demux = TsDemuxer::new(&[pid]);
    let mut out = demux.feed(&ts_payload_packet(pid, true, 0, &pes_start(b"AAAA")));
    out.extend(demux.feed(&ts_payload_packet(pid, false, 0, b"XXXX")));
    out.extend(demux.feed(&ts_payload_packet(pid, true, 1, &pes_start(b"CCCC"))));
    out.extend(demux.flush());
    assert_eq!(out.len(), 1, "A is dropped, not spliced with X: {out:?}");
    assert!(out[0].data.starts_with(b"CCCC") && out[0].discontinuity);

    let mut demux = TsDemuxer::new(&[pid]);
    let mut out = demux.feed(&ts_payload_packet(pid, true, 3, &pes_start(b"AAAA")));
    out.extend(demux.feed(&ts_payload_packet(pid, true, 3, &pes_start(b"BBBB"))));
    out.extend(demux.flush());
    assert_eq!(out.len(), 2, "{out:?}");
    assert!(!out[0].discontinuity);
    assert!(out[1].discontinuity, "the lost cycle flags the new PES");
}

// A header-only PES holds no ES bytes: no empty packet reaches the codec parsers.
#[test]
fn a_header_only_pes_is_not_emitted() {
    let pid = 0x1011;
    let exact = |pusi: bool, cc: u8, es: &[u8]| {
        let mut p = es_packet_exact(pid, pusi, &pes_start(es));
        p[7] |= cc;
        p
    };
    let mut demux = TsDemuxer::new(&[pid]);
    let mut out = demux.feed(&exact(true, 0, &[]));
    out.extend(demux.feed(&exact(true, 1, b"BBBB")));
    out.extend(demux.flush());
    assert_eq!(out.len(), 1, "{out:?}");
    assert_eq!(out[0].data, b"BBBB");
    let mut demux = TsDemuxer::new(&[pid]);
    let mut out = demux.feed(&exact(true, 0, &[]));
    out.extend(demux.flush());
    assert!(out.is_empty(), "{out:?}");
}

// A zero-filled gap that ends mid-packet leaves its partial tail in the remainder, so the
// next feed completes it and the packet after the gap stays on the grid.
#[test]
fn a_gap_ending_mid_packet_keeps_the_next_feed_aligned() {
    let pid = 0x1011;
    let mut demux = TsDemuxer::new(&[pid]);
    let mut first = ts_payload_packet(pid, true, 0, &pes_start(b"AAAA"));
    first.extend(vec![0u8; 3 * BD_SOURCE_PACKET_BYTES + 50]);
    let mut second = vec![0u8; BD_SOURCE_PACKET_BYTES - 50];
    second.extend(ts_payload_packet(pid, true, 1, &pes_start(b"BBBB")));
    let mut out = demux.feed(&first);
    out.extend(demux.feed(&second));
    out.extend(demux.flush());
    assert_eq!(out.len(), 2, "{out:?}");
    assert!(out[1].data.starts_with(b"BBBB"));
}

// A PUSI whose payload is not a PES start leaves no PES open: the continuations after it
// are not emitted as a headless frame, and the next PES is flagged.
#[test]
fn pusi_without_a_pes_header_opens_no_pes() {
    let pid = 0x1011;
    let mut demux = TsDemuxer::new(&[pid]);
    let mut out = demux.feed(&ts_payload_packet(pid, true, 0, &[0xAB; 184]));
    out.extend(demux.feed(&ts_payload_packet(pid, false, 1, &[0xCD; 184])));
    out.extend(demux.feed(&ts_payload_packet(pid, true, 2, &pes_start(b"NEXT"))));
    out.extend(demux.flush());
    assert_eq!(out.len(), 1, "only the valid PES: {out:?}");
    assert!(out[0].data.starts_with(b"NEXT"));
    assert!(out[0].discontinuity, "the dropped unit is a gap");
}

// Regression: a non-PUSI continuation with a CC gap means packets were
// dropped — the partial PES must be discarded, not spliced onto. A clean
// follow-on PUSI then produces exactly the next PES, not a corrupt splice.
#[test]
fn continuity_gap_drops_partial_pes() {
    let pid = 0x1011;
    let mut demux = TsDemuxer::new(&[pid]);

    // Start a PES (cc=0) carrying "AAAA".
    let mut out = demux.feed(&ts_payload_packet(pid, true, 0, &pes_start(b"AAAA")));
    assert!(
        out.is_empty(),
        "first PES still open, nothing completed yet"
    );

    // Discontinuous continuation (cc jumps 0 -> 5) carrying "BBBB". The gap
    // must drop the partial PES rather than append "BBBB".
    out = demux.feed(&ts_payload_packet(pid, false, 5, b"BBBB"));
    assert!(out.is_empty(), "dropped partial PES is not emitted here");

    // A fresh PUSI (cc=6) starts the next PES "CCCC"; starting it would
    // normally flush the previous one — but it was dropped, so nothing is
    // flushed yet.
    out = demux.feed(&ts_payload_packet(pid, true, 6, &pes_start(b"CCCC")));
    assert!(
        out.is_empty(),
        "the dropped partial must NOT be flushed by the next PUSI"
    );

    // Flush: only the clean "CCCC" PES comes out — it must NOT begin with
    // the dropped "AAAA" payload. (Payload-only packets pad to 184 bytes,
    // so compare the leading ES bytes, not the whole padded buffer.)
    let final_out = demux.flush();
    assert_eq!(final_out.len(), 1, "exactly one clean PES");
    assert_eq!(
        &final_out[0].data[..4],
        b"CCCC",
        "surviving PES is the clean one, not the dropped partial"
    );
    // The dropped "BBBB" continuation must not have been spliced anywhere.
    assert!(
        !final_out[0].data.windows(4).any(|w| w == b"BBBB"),
        "dropped continuation must not appear in any emitted PES"
    );
}

// B1 plumbing: a gap on a PUSI must stamp `discontinuity` on the PES
// STARTING after the gap, not the one flushed at the boundary — that PES
// is the one whose data actually references the lost packets.
#[test]
fn continuity_gap_stamps_discontinuity_on_next_pes() {
    let pid = 0x1011;
    let mut demux = TsDemuxer::new(&[pid]);

    // Open A (cc=0): nothing completed yet.
    let out = demux.feed(&ts_payload_packet(pid, true, 0, &pes_start(b"AAAA")));
    assert!(out.is_empty());

    // B's PUSI (cc=1, in sequence) flushes A. A saw no gap → clean.
    let out = demux.feed(&ts_payload_packet(pid, true, 1, &pes_start(b"BBBB")));
    assert_eq!(out.len(), 1, "A completes");
    assert_eq!(&out[0].data[..4], b"AAAA");
    assert!(
        !out[0].discontinuity,
        "in-sequence PES is not a discontinuity"
    );

    // C's PUSI jumps cc 1 -> 5: packets were lost between B and C. B (flushed
    // here) is PRE-gap and stays clean — the gap belongs to C, which starts
    // after the lost packets.
    let out = demux.feed(&ts_payload_packet(pid, true, 5, &pes_start(b"CCCC")));
    assert_eq!(out.len(), 1, "B completes");
    assert_eq!(&out[0].data[..4], b"BBBB");
    assert!(
        !out[0].discontinuity,
        "the pre-gap PES flushed at the boundary must NOT be flagged"
    );

    // C carries the discontinuity — it is the first post-gap PES.
    let out = demux.flush();
    assert_eq!(out.len(), 1);
    assert_eq!(&out[0].data[..4], b"CCCC");
    assert!(
        out[0].discontinuity,
        "the post-gap PES must be flagged so B1 resyncs at/after it"
    );
}

/// One 192-byte BD source packet that is a B1 concealment marker: a PID-0x1FFF
/// null packet carrying the adaptation-field discontinuity_indicator (the byte
/// shape of a concealed-unit packet).
fn null_marker_packet() -> Vec<u8> {
    let mut pkt = vec![0u8; BD_SOURCE_PACKET_BYTES];
    pkt[4] = SYNC_BYTE; // 0x47
    pkt[5] = 0x1F; // PID 0x1FFF
    pkt[6] = 0xFF;
    pkt[7] = 0x20; // adaptation-field only
    pkt[8] = 0xB7; // af_len 183
    pkt[9] = 0x80; // discontinuity_indicator
    for b in &mut pkt[10..] {
        *b = 0xFF;
    }
    pkt
}

// 16-multiple CC blind spot: dropping an exact multiple of 16 packets leaves
// the 4-bit CC looking in-sequence, so the CC-independent marker must flag
// the loss anyway, drop the (potentially truncated) open PES, and stamp next.
#[test]
fn conceal_marker_forces_discontinuity_with_in_sequence_cc() {
    let pid = 0x1011;
    let mut demux = TsDemuxer::new(&[pid]);
    // A (cc=0) opens; B's PUSI (cc=1) flushes A clean.
    demux.feed(&ts_payload_packet(pid, true, 0, &pes_start(b"AAAA")));
    let out = demux.feed(&ts_payload_packet(pid, true, 1, &pes_start(b"BBBB")));
    assert_eq!(&out[0].data[..4], b"AAAA");
    assert!(!out[0].discontinuity);

    // Concealment marker: a unit was dropped. B is open → potentially truncated
    // → dropped. CC is NOT consulted.
    assert!(
        demux.feed(&null_marker_packet()).is_empty(),
        "marker emits nothing itself"
    );

    // C (cc=2) is EXACTLY in-sequence after B's cc=1 — as if a multiple of 16
    // packets were lost, so `cc_gap` is false. The marker is the only signal.
    let out = demux.feed(&ts_payload_packet(pid, true, 2, &pes_start(b"CCCC")));
    assert!(
        out.is_empty(),
        "the truncated open PES (B) is dropped, not emitted"
    );
    let out = demux.flush();
    assert_eq!(out.len(), 1);
    assert_eq!(&out[0].data[..4], b"CCCC");
    assert!(
        out[0].discontinuity,
        "marker flags the post-gap PES despite in-sequence CC (16-aligned blind spot)"
    );
}

/// HOLE 4 (leading loss). If the disc's very first unit is undecryptable the
/// first surviving packet has no predecessor CC (`last_cc == None`), so CC
/// detection is blind. The marker still flags the first PES.
#[test]
fn conceal_marker_at_stream_start_flags_first_pes() {
    let pid = 0x1011;
    let mut demux = TsDemuxer::new(&[pid]);
    // Marker FIRST — no prior CC exists for this PID.
    assert!(demux.feed(&null_marker_packet()).is_empty());
    // The first real PES of the PID.
    let out = demux.feed(&ts_payload_packet(pid, true, 0, &pes_start(b"AAAA")));
    assert!(out.is_empty());
    let out = demux.flush();
    assert_eq!(out.len(), 1);
    assert_eq!(&out[0].data[..4], b"AAAA");
    assert!(
        out[0].discontinuity,
        "leading concealed loss flags the first PES (last_cc == None case)"
    );
}

/// In-sequence continuation (cc 0 -> 1) must still splice normally — the
/// continuity check must not break the happy path.
#[test]
fn continuity_in_sequence_splices() {
    let pid = 0x1011;
    let mut demux = TsDemuxer::new(&[pid]);
    demux.feed(&ts_payload_packet(pid, true, 0, &pes_start(b"AAAA")));
    demux.feed(&ts_payload_packet(pid, false, 1, b"BBBB"));
    let out = demux.flush();
    assert_eq!(out.len(), 1);
    // First payload's ES leads, and the in-sequence continuation's "BBBB"
    // is present (spliced) — the padding zeros sit between them.
    assert_eq!(&out[0].data[..4], b"AAAA", "first PES ES leads");
    assert!(
        out[0].data.windows(4).any(|w| w == b"BBBB"),
        "in-sequence continuation must be spliced in"
    );
}

#[test]
fn test_demuxer_empty() {
    let mut demux = TsDemuxer::new(&[0x1011]);
    let result = demux.feed(&[]);
    assert!(result.is_empty());
}

// A boundary packet (split across two feeds) must be stamped with the source
// offset of its FIRST byte, `remainder.len()` bytes before the current feed's
// base — not at `feed_base - 1`.
#[test]
fn boundary_packet_source_is_first_byte_not_base_minus_one() {
    let pid = 0x1011;
    let base: u64 = 20480; // sector-aligned (10 × 2048)
    let mut demux = TsDemuxer::new(&[pid]);

    let pkt0 = ts_payload_packet(pid, true, 0, &pes_start(b"AAAA"));
    let pkt1 = ts_payload_packet(pid, true, 1, &pes_start(b"BBBB"));
    let mut full = pkt0;
    full.extend_from_slice(&pkt1);

    // Split mid-pkt1 → pkt1 is reassembled from a 100-byte remainder + the
    // next feed's head. pkt1's first byte is at absolute offset base + 192.
    let split = BD_SOURCE_PACKET_BYTES + 100;
    let out1 = demux.feed_at(base, &full[..split]);
    assert!(out1.is_empty(), "pkt0's PES is still open");

    // Second feed carries the rest; data[0] is at absolute base + split.
    let out2 = demux.feed_at(base + split as u64, &full[split..]);
    // pkt1 (PUSI) flushes pkt0's "AAAA" PES, stamped at pkt0's first byte.
    assert_eq!(out2.len(), 1, "pkt0's PES completes when pkt1 starts");
    assert_eq!(
        out2[0].source.map(|s| s.byte),
        Some(base),
        "AAAA PES provenance is pkt0's first byte"
    );

    // Flush emits pkt1's "BBBB" PES — its source is the boundary stamp.
    let out3 = demux.flush();
    assert_eq!(out3.len(), 1, "pkt1's PES flushes out");
    assert_eq!(
        out3[0].source.map(|s| s.byte),
        Some(base + BD_SOURCE_PACKET_BYTES as u64),
        "boundary packet provenance must be its first byte (base + 192), \
             not feed_base - 1"
    );
}

// A plain `feed()` must reset/ignore any base a prior `feed_at()` left
// behind: after `feed_at` primes a base, the next `feed` stamps `None`.
#[test]
fn plain_feed_resets_prior_feed_at_base() {
    let pid = 0x1011;
    let mut demux = TsDemuxer::new(&[pid]);

    // Prime a base via feed_at; pkt0's PES stays open.
    let out1 = demux.feed_at(20480, &ts_payload_packet(pid, true, 0, &pes_start(b"AAAA")));
    assert!(out1.is_empty());

    // Plain feed must clear the base. pkt1 (PUSI) flushes "AAAA" (which was
    // stamped during feed_at) and starts "BBBB" with NO provenance.
    let out2 = demux.feed(&ts_payload_packet(pid, true, 1, &pes_start(b"BBBB")));
    assert_eq!(out2.len(), 1, "AAAA completes");

    let out3 = demux.flush();
    assert_eq!(out3.len(), 1, "BBBB flushes");
    assert_eq!(
        out3[0].source, None,
        "PES begun by a plain feed must carry no source after a prior feed_at"
    );
}

// ── scan_streams PMT parsing ──────────────────────────────────────────

// Next continuity_counter for `pid` in this test thread, so fixture packets form a
// well-formed per-PID sequence (a repeated CC is a duplicate packet).
fn next_cc(pid: u16) -> u8 {
    thread_local!(static CC: std::cell::RefCell<std::collections::HashMap<u16, u8>> =
            Default::default());
    CC.with(|m| {
        let mut m = m.borrow_mut();
        let c = m.entry(pid).or_insert(0x0F);
        *c = (*c + 1) & 0x0F;
        *c
    })
}

/// Wrap a 188-byte TS packet body in a 192-byte BD-TS packet
/// (4-byte timecode prefix the scanner skips).
fn bdts_packet(body: [u8; 184], pid: u16, pusi: bool) -> Vec<u8> {
    let mut pkt = vec![0u8; BD_SOURCE_PACKET_BYTES];
    // 4-byte timecode prefix is ignored; leave zero.
    pkt[4] = SYNC_BYTE;
    pkt[5] = ((pid >> 8) as u8) & 0x1F;
    if pusi {
        pkt[5] |= 0x40;
    }
    pkt[6] = (pid & 0xFF) as u8;
    pkt[7] = 0x10 | next_cc(pid); // payload only, no adaptation field
    pkt[8..8 + 184].copy_from_slice(&body);
    pkt
}

/// Build a PAT TS packet pointing program 1 at `pmt_pid`.
fn pat_packet(pmt_pid: u16) -> Vec<u8> {
    let mut body = [0xFFu8; 184];
    let mut i = 0;
    body[i] = 0x00; // pointer_field
    i += 1;
    body[i] = 0x00; // table_id = PAT
    // section_length counts bytes after the length field: tsid(2) +
    // version/current_next(1) + section_number(1) + last_section(1) +
    // one 4-byte program entry + 4-byte CRC = 13.
    body[i + 1] = 0xB0; // section_syntax + reserved + len high nibble
    body[i + 2] = 0x0D; // section_length low byte = 13
    body[i + 3] = 0x00; // tsid hi
    body[i + 4] = 0x01; // tsid lo
    body[i + 5] = 0xC1; // version/current_next
    body[i + 6] = 0x00; // section_number
    body[i + 7] = 0x00; // last_section_number
    // program entry: program_number=1 → pmt_pid
    body[i + 8] = 0x00;
    body[i + 9] = 0x01;
    body[i + 10] = 0xE0 | (((pmt_pid >> 8) as u8) & 0x1F);
    body[i + 11] = (pmt_pid & 0xFF) as u8;
    // (CRC left as 0xFF: with no valid copy the scanner uses the first one)
    let _ = &mut i;
    bdts_packet(body, 0, true)
}

/// Build a PMT TS packet listing the given `(stream_type, es_pid)` entries.
fn pmt_packet(pmt_pid: u16, entries: &[(u8, u16)]) -> Vec<u8> {
    let mut body = [0xFFu8; 184];
    body[0] = 0x00; // pointer_field
    let s = 1; // table start
    body[s] = 0x02; // table_id = PMT
    // Fixed PMT fields after section_length: 2(prog) +1 +2 +2(pcr)
    // +2(prog_info_len=0) = 9, then per-entry 5 bytes, then 4 CRC.
    let entries_len = entries.len() * 5;
    let section_length = 9 + entries_len + 4;
    body[s + 1] = 0xB0 | (((section_length >> 8) as u8) & 0x0F);
    body[s + 2] = (section_length & 0xFF) as u8;
    body[s + 3] = 0x00; // program_number hi
    body[s + 4] = 0x01; // program_number lo
    body[s + 5] = 0xC1; // version/current_next
    body[s + 6] = 0x00; // section_number
    body[s + 7] = 0x00; // last_section_number
    body[s + 8] = 0xE0; // PCR PID hi (reserved bits)
    body[s + 9] = 0x00; // PCR PID lo
    body[s + 10] = 0xF0; // program_info_length hi (=0)
    body[s + 11] = 0x00; // program_info_length lo
    let mut p = s + 12;
    for &(stype, es_pid) in entries {
        body[p] = stype;
        body[p + 1] = 0xE0 | (((es_pid >> 8) as u8) & 0x1F);
        body[p + 2] = (es_pid & 0xFF) as u8;
        body[p + 3] = 0xF0; // ES_info_length hi (=0)
        body[p + 4] = 0x00; // ES_info_length lo
        p += 5;
    }
    bdts_packet(body, pmt_pid, true)
}

/// Build a 192-byte BD-TS data packet on `pid` carrying `payload`
/// (payload-only adaptation, truncated/padded to fit one packet).
fn data_packet(pid: u16, pusi: bool, payload: &[u8]) -> Vec<u8> {
    let mut pkt = vec![0u8; BD_SOURCE_PACKET_BYTES];
    pkt[4] = SYNC_BYTE;
    pkt[5] = ((pid >> 8) as u8) & 0x1F;
    if pusi {
        pkt[5] |= 0x40;
    }
    pkt[6] = (pid & 0xFF) as u8;
    pkt[7] = 0x10 | next_cc(pid); // payload only, no adaptation field
    let room = TS_PACKET_BYTES - 4; // 184 ES bytes after the 4-byte TS header
    let n = payload.len().min(room);
    pkt[8..8 + n].copy_from_slice(&payload[..n]);
    pkt
}

/// Like `pmt_packet` but with a 2-byte adaptation field (AFC=0b11) of
/// stuffing before the payload, to exercise the adaptation-field-aware
/// payload base computation in scan_streams.
fn pmt_packet_with_af(pmt_pid: u16, entries: &[(u8, u16)]) -> Vec<u8> {
    let af_len: u8 = 2; // 1 flags byte + 1 stuffing byte
    let mut pkt = vec![0u8; BD_SOURCE_PACKET_BYTES];
    pkt[4] = SYNC_BYTE;
    pkt[5] = (((pmt_pid >> 8) as u8) & 0x1F) | 0x40; // PUSI set
    pkt[6] = (pmt_pid & 0xFF) as u8;
    pkt[7] = 0x30; // AFC = 0b11 (adaptation + payload)
    pkt[8] = af_len; // adaptation_field_length
    pkt[9] = 0x00; // AF flags
    pkt[10] = 0xFF; // stuffing
    // Payload (PSI) begins at 4 + 4 + 1 + af_len = 11.
    let payload_off = 4 + 4 + 1 + af_len as usize;
    let mut body = vec![0xFFu8; BD_SOURCE_PACKET_BYTES - payload_off];
    body[0] = 0x00; // pointer_field
    let s = 1;
    body[s] = 0x02; // table_id = PMT
    let entries_len = entries.len() * 5;
    let section_length = 9 + entries_len + 4;
    body[s + 1] = 0xB0 | (((section_length >> 8) as u8) & 0x0F);
    body[s + 2] = (section_length & 0xFF) as u8;
    body[s + 3] = 0x00;
    body[s + 4] = 0x01;
    body[s + 5] = 0xC1;
    body[s + 6] = 0x00;
    body[s + 7] = 0x00;
    body[s + 8] = 0xE0;
    body[s + 9] = 0x00;
    body[s + 10] = 0xF0;
    body[s + 11] = 0x00;
    let mut p = s + 12;
    for &(stype, es_pid) in entries {
        body[p] = stype;
        body[p + 1] = 0xE0 | (((es_pid >> 8) as u8) & 0x1F);
        body[p + 2] = (es_pid & 0xFF) as u8;
        body[p + 3] = 0xF0;
        body[p + 4] = 0x00;
        p += 5;
    }
    pkt[payload_off..].copy_from_slice(&body);
    pkt
}

#[test]
fn short_pes_payload_injects_no_header_bytes() {
    // A PUSI packet with no valid PES start must contribute zero bytes, or a
    // stray 00 00 01 in the garbage masquerades as an Annex-B/PES start code.
    let pid = 0x1011;
    let mut demux = TsDemuxer::new(&[pid]);

    // Garbage PUSI payload with no leading 00 00 01: must parse as malformed
    // (header_len 0). Includes a 00 00 01 03 sequence mid-payload to catch leaks.
    let mut garbage = vec![0xAAu8; 32];
    garbage[8] = 0x00;
    garbage[9] = 0x00;
    garbage[10] = 0x01;
    garbage[11] = 0x03;
    let mut stream = demux.feed(&data_packet(pid, true, &garbage));
    assert!(
        stream.is_empty(),
        "garbage PUSI packet must not complete a PES on its own"
    );

    // A continuation after it belongs to no PES (headless): nothing is emitted, so
    // none of the garbage (0xAA, the embedded 00 00 01) can reach the ES.
    stream.extend(demux.feed(&data_packet(pid, false, &[0xDE, 0xAD, 0xBE, 0xEF])));
    stream.extend(demux.flush());
    assert!(stream.is_empty(), "no PES without a PES header: {stream:?}");
}

#[test]
fn scan_streams_handles_adaptation_field_in_pmt() {
    use crate::disc::{Codec, Stream};
    let pmt_pid = 0x0100;
    let mut data = pat_packet(pmt_pid);
    // PMT carried in a packet with an adaptation field — payload base must
    // account for af_len, not assume offset+8.
    data.extend(pmt_packet_with_af(pmt_pid, &[(0x1B, 0x1011)]));
    // Follower sync byte so is_resync_point corroborates the PMT packet.
    data.extend(pat_packet(pmt_pid));

    let streams = scan_streams(&data).expect("PMT with AF should parse");
    assert!(
        streams
            .iter()
            .any(|s| matches!(s, Stream::Video(v) if v.codec == Codec::H264)),
        "H.264 video must be found past the adaptation field"
    );
}

// Many MPEG-audio PMT entries over a sync-free head: one walk, each PID keeps its layer.
#[test]
fn scan_streams_labels_many_mpeg_audio_pids_in_one_walk() {
    use crate::disc::{Codec, Stream};
    let mut entries = vec![(0x1b, 0x1011)];
    entries.extend((0..60u16).map(|i| (0x03, 0x1100 + i)));
    let mut data = pat_packet(0x100);
    data.extend(pmt_two_packets(0x100, &entries));
    for (pid, b1) in [(0x1100, 0xFB), (0x1101, 0xFD)] {
        let mut pes = vec![0x00, 0x00, 0x01, 0xC0, 0x00, 0x00, 0x80, 0x00, 0x00];
        pes.extend_from_slice(&[0xFF, b1, 0x90, 0x64]);
        data.extend(es_packet_exact(pid, true, &pes));
    }
    data.resize(data.len() + (1 << 20), 0);
    let streams = scan_streams(&data).unwrap();
    assert!(matches!(&streams[1], Stream::Audio(a) if a.codec == Codec::Mp3));
    assert!(matches!(&streams[2], Stream::Audio(a) if a.codec == Codec::Mp2));
}

// Give a single-packet PSI fixture (pointer_field 0) its real CRC_32.
fn with_psi_crc(mut pkt: Vec<u8>) -> Vec<u8> {
    let total = 3 + ((((pkt[10] & 0x0F) as usize) << 8) | pkt[11] as usize);
    let crc = crate::mux::mpg::pack::crc32(&pkt[9..9 + total - 4]);
    pkt[9 + total - 4..9 + total].copy_from_slice(&crc.to_be_bytes());
    pkt
}

// A PMT copy failing its CRC_32 (or not current) is skipped for a later valid copy.
#[test]
fn scan_streams_prefers_a_crc_valid_current_pmt() {
    use crate::disc::{Codec, Stream};
    let good = [(0x1b, 0x1011), (0x81, 0x1100)];
    let mut flipped = with_psi_crc(pmt_packet(0x100, &good));
    flipped[9 + 12 + 5] = 0x87; // second entry's stream_type, after the CRC was set
    let mut next = with_psi_crc(pmt_packet(0x100, &[(0x1b, 0x1011), (0x87, 0x1100)]));
    next[9 + 5] &= !0x01; // current_next_indicator 0: not yet applicable
    let next = with_psi_crc(next);
    let mut data = with_psi_crc(pat_packet(0x100));
    for p in [flipped, next, with_psi_crc(pmt_packet(0x100, &good))] {
        data.extend(p);
    }
    let streams = scan_streams(&data).unwrap();
    assert!(matches!(&streams[1], Stream::Audio(a) if a.codec == Codec::Ac3));
}

#[test]
fn scan_streams_maps_standard_transport_audio_types() {
    use crate::disc::{Codec, Stream};
    for (kind, expected) in [
        (0x03, Codec::Mp2),
        (0x04, Codec::Mp2),
        (0x0f, Codec::Aac),
        (0x87, Codec::Ac3Plus),
    ] {
        let mut data = pat_packet(0x100);
        data.extend(pmt_packet(0x100, &[(0x1b, 0x1011), (kind, 0x1100)]));
        let streams = scan_streams(&data).unwrap();
        assert!(matches!(&streams[1], Stream::Audio(a) if a.codec == expected));
    }
}

// stream_type 0x03/0x04 covers Layers I-III; the layer comes from the ES.
#[test]
fn scan_streams_labels_mpeg_audio_by_the_es_layer() {
    use crate::disc::{Codec, Stream};
    for (header, expected) in [([0xFF, 0xFB], Codec::Mp3), ([0xFF, 0xFD], Codec::Mp2)] {
        let mut pes = vec![0x00, 0x00, 0x01, 0xC0, 0x00, 0x00, 0x80, 0x00, 0x00];
        pes.extend_from_slice(&header);
        pes.extend_from_slice(&[0x90, 0x64]);
        let mut data = pat_packet(0x100);
        data.extend(pmt_packet(0x100, &[(0x1b, 0x1011), (0x03, 0x1100)]));
        data.extend(es_packet_exact(0x1100, true, &pes));
        data.extend(pat_packet(0x100));
        let streams = scan_streams(&data).unwrap();
        assert!(
            matches!(&streams[1], Stream::Audio(a) if a.codec == expected),
            "{expected:?}"
        );
    }
}

// Other m2ts muxers declare AAC/MP2/MP3 as PES private data (0x06); the
// MPEG-audio stream_id and the ES sync name the codec.
#[test]
fn scan_streams_types_private_data_audio_from_its_es() {
    use crate::disc::{Codec, Stream};
    for (id, header, expected) in [
        (0xC0, [0xFF, 0xF1], Some(Codec::Aac)),
        (0xC1, [0xFF, 0xFB], Some(Codec::Mp3)),
        (0xC2, [0xFF, 0xFD], Some(Codec::Mp2)),
        (0xBD, [0xFF, 0xFD], None),
    ] {
        let mut pes = vec![0x00, 0x00, 0x01, id, 0x00, 0x00, 0x80, 0x00, 0x00];
        pes.extend_from_slice(&header);
        pes.extend_from_slice(&[0x50, 0x80]);
        let mut data = pat_packet(0x100);
        data.extend(pmt_packet(0x100, &[(0x1b, 0x1011), (0x06, 0x1100)]));
        data.extend(es_packet_exact(0x1100, true, &pes));
        let streams = scan_streams(&data).unwrap();
        let got = streams.iter().find_map(|s| match s {
            Stream::Audio(a) => Some(a.codec),
            _ => None,
        });
        assert_eq!(got, expected, "stream_id {id:#x}");
    }
}

#[test]
fn scan_streams_maps_lpcm_via_from_coding_type() {
    use crate::disc::{Codec, Stream};
    let pmt_pid = 0x0100;
    let mut data = pat_packet(pmt_pid);
    // 0x80 = LPCM (present in from_coding_type, was MISSING from the
    // old duplicate table in scan_streams). 0x1B = H.264 video.
    data.extend(pmt_packet(pmt_pid, &[(0x1B, 0x1011), (0x80, 0x1100)]));

    let streams = scan_streams(&data).expect("PMT should parse");
    assert_eq!(streams.len(), 2, "video + LPCM audio");

    let lpcm = streams
        .iter()
        .find(|s| matches!(s, Stream::Audio(a) if a.pid == 0x1100))
        .expect("LPCM audio stream present");
    if let Stream::Audio(a) = lpcm {
        assert_eq!(a.codec, Codec::Lpcm, "0x80 must map to LPCM");
    }

    assert!(
        streams
            .iter()
            .any(|s| matches!(s, Stream::Video(v) if v.codec == Codec::H264)),
        "H.264 video present"
    );
}

// Build a PMT section spanning MORE than one 184-byte TS payload, as two
// BD-TS packets (PUSI head + no-PUSI tail); a flat-slice parser would read
// the continuation's TS header as table content and mis-type/drop entries.
fn pmt_two_packets(pmt_pid: u16, entries: &[(u8, u16)]) -> Vec<u8> {
    // Assemble the raw PSI section (table_id + length + body + CRC).
    let entries_len = entries.len() * 5;
    let section_length = 9 + entries_len + 4; // fixed PMT fields + entries + CRC
    let mut section = Vec::new();
    section.push(0x02); // table_id
    section.push(0xB0 | (((section_length >> 8) as u8) & 0x0F));
    section.push((section_length & 0xFF) as u8);
    section.extend_from_slice(&[0x00, 0x01]); // program_number
    section.push(0xC1); // version/current_next
    section.push(0x00); // section_number
    section.push(0x00); // last_section_number
    section.extend_from_slice(&[0xE0, 0x00]); // PCR PID
    section.extend_from_slice(&[0xF0, 0x00]); // program_info_length = 0
    for &(stype, es_pid) in entries {
        section.push(stype);
        section.push(0xE0 | (((es_pid >> 8) as u8) & 0x1F));
        section.push((es_pid & 0xFF) as u8);
        section.extend_from_slice(&[0xF0, 0x00]); // ES_info_length = 0
    }
    section.extend_from_slice(&[0xFF, 0xFF, 0xFF, 0xFF]); // CRC (unchecked)

    // First packet payload: pointer_field(0) + as much section as fits.
    let first_cap = 184 - 1; // minus pointer_field
    let head_len = first_cap.min(section.len());
    let mut p0 = [0xFFu8; 184];
    p0[0] = 0x00; // pointer_field
    p0[1..1 + head_len].copy_from_slice(&section[..head_len]);
    let pkt0 = bdts_packet(p0, pmt_pid, true);

    // Continuation packet (no PUSI) carries the rest.
    let mut p1 = [0xFFu8; 184];
    let tail = &section[head_len..];
    assert!(!tail.is_empty(), "test must actually span two packets");
    p1[..tail.len()].copy_from_slice(tail);
    let mut pkt1 = bdts_packet(p1, pmt_pid, false);
    // CC must increment from PUSI (CC=0) to continuation (CC=1), or
    // `collect_psi_section` rejects it as a desync.
    pkt1[7] = (pkt1[7] & 0xF0) | 0x01;

    let mut out = pkt0;
    out.extend(pkt1);
    out
}

#[test]
fn scan_streams_reassembles_pmt_across_packets() {
    use crate::disc::{Codec, Stream};
    let pmt_pid = 0x0100;
    // Enough entries that the section exceeds one 183-byte payload:
    // 12 fixed + 4*N*... at 5 bytes/entry; 40 entries = 200 bytes of
    // entries alone, forcing a continuation packet.
    let mut entries: Vec<(u8, u16)> = Vec::new();
    entries.push((0x1B, 0x1011)); // H.264 video
    for i in 0..40u16 {
        entries.push((0x80, 0x1100 + i)); // LPCM audio tracks
    }
    let mut data = pat_packet(pmt_pid);
    data.extend(pmt_two_packets(pmt_pid, &entries));

    let streams = scan_streams(&data).expect("multi-packet PMT should parse");
    // All entries must survive reassembly (video + 40 audio).
    assert_eq!(streams.len(), entries.len(), "every PMT entry reassembled");
    assert!(
        streams
            .iter()
            .any(|s| matches!(s, Stream::Video(v) if v.codec == Codec::H264)),
        "video survives the split"
    );
    // The LAST audio entry lives in the continuation packet — proves
    // the tail was stitched in, not read from a TS header.
    assert!(
        streams.iter().any(
            |s| matches!(s, Stream::Audio(a) if a.pid == 0x1100 + 39 && a.codec == Codec::Lpcm)
        ),
        "trailing audio entry from the continuation packet survives"
    );
}

/// Raw PMT PSI section (table_id .. CRC) for `entries`.
fn pmt_section(entries: &[(u8, u16)]) -> Vec<u8> {
    let section_length = 9 + entries.len() * 5 + 4;
    let mut section = Vec::new();
    section.push(0x02); // table_id
    section.push(0xB0 | (((section_length >> 8) as u8) & 0x0F));
    section.push((section_length & 0xFF) as u8);
    section.extend_from_slice(&[0x00, 0x01]); // program_number
    section.push(0xC1); // version/current_next
    section.push(0x00); // section_number
    section.push(0x00); // last_section_number
    section.extend_from_slice(&[0xE0, 0x00]); // PCR PID
    section.extend_from_slice(&[0xF0, 0x00]); // program_info_length = 0
    for &(stype, es_pid) in entries {
        section.push(stype);
        section.push(0xE0 | (((es_pid >> 8) as u8) & 0x1F));
        section.push((es_pid & 0xFF) as u8);
        section.extend_from_slice(&[0xF0, 0x00]); // ES_info_length = 0
    }
    section.extend_from_slice(&[0xFF, 0xFF, 0xFF, 0xFF]); // CRC (unchecked)
    section
}

/// Split a PSI section into BD-TS packets on `pid`: a PUSI packet carrying
/// the pointer_field + head, then continuation packets, each with the
/// continuity counter incremented by one (every packet here carries payload).
fn psi_packets(pid: u16, section: &[u8]) -> Vec<Vec<u8>> {
    let mut pkts = Vec::new();
    let head_len = (184 - 1).min(section.len());
    let mut p0 = [0xFFu8; 184];
    p0[0] = 0x00; // pointer_field
    p0[1..1 + head_len].copy_from_slice(&section[..head_len]);
    pkts.push(bdts_packet(p0, pid, true));
    let mut pos = head_len;
    let mut cc = 0u8;
    while pos < section.len() {
        let n = 184.min(section.len() - pos);
        let mut p = [0xFFu8; 184];
        p[..n].copy_from_slice(&section[pos..pos + n]);
        let mut pkt = bdts_packet(p, pid, false);
        cc = (cc + 1) & 0x0F;
        pkt[7] = (pkt[7] & 0xF0) | cc;
        pkts.push(pkt);
        pos += n;
    }
    pkts
}

/// An adaptation-field-ONLY BD-TS packet (AFC = 0b10, no payload) on `pid`.
/// ISO/IEC 13818-1 §2.4.3.3: such a packet does NOT increment the
/// continuity_counter, so it repeats the previous packet's value.
fn af_only_packet(pid: u16, cc: u8) -> Vec<u8> {
    let mut pkt = vec![0xFFu8; BD_SOURCE_PACKET_BYTES];
    pkt[..4].fill(0); // TP_extra_header
    pkt[4] = SYNC_BYTE;
    pkt[5] = ((pid >> 8) as u8) & 0x1F; // no PUSI
    pkt[6] = (pid & 0xFF) as u8;
    pkt[7] = 0x20 | (cc & 0x0F); // AFC = 0b10 (adaptation field only)
    pkt[8] = 183; // adaptation_field_length fills the packet
    pkt[9] = 0x00; // AF flags (no discontinuity_indicator)
    pkt
}

// A spec-legal AF-only packet interleaved between PMT continuations must
// not be mistaken for a desync: it doesn't increment the CC. Misdiagnosing
// it abandoned the PMT, returning an empty stream list for a valid title.
#[test]
fn scan_streams_tolerates_af_only_packet_between_pmt_continuations() {
    let pmt_pid = 0x0100;
    let mut entries: Vec<(u8, u16)> = vec![(0x1B, 0x1011)];
    for i in 0..40u16 {
        entries.push((0x80, 0x1100 + i));
    }
    let pkts = psi_packets(pmt_pid, &pmt_section(&entries));
    assert!(pkts.len() >= 2, "section must span a continuation");

    let mut data = pat_packet(pmt_pid);
    data.extend(pkts[0].clone());
    // AF-only packet after the PUSI packet (CC = 0, unchanged).
    data.extend(af_only_packet(pmt_pid, 0));
    for p in &pkts[1..] {
        data.extend(p.clone());
    }

    let streams =
        scan_streams(&data).expect("an adaptation-field-only packet must not abort PMT assembly");
    assert_eq!(streams.len(), entries.len(), "every PMT entry reassembled");
}

// A duplicate TS packet (same CC, identical payload) is explicitly legal;
// `process_packet` skips it. The PSI reassembler must too:
// treat it as a duplicate (not appended twice), not as a desync.
#[test]
fn scan_streams_tolerates_duplicate_pmt_continuation_packet() {
    use crate::disc::{Codec, Stream};
    let pmt_pid = 0x0100;
    // Enough entries that the section spans three packets, so the duplicate
    // lands mid-assembly rather than after the section has completed.
    let mut entries: Vec<(u8, u16)> = vec![(0x1B, 0x1011)];
    for i in 0..90u16 {
        entries.push((0x80, 0x1100 + i));
    }
    let pkts = psi_packets(pmt_pid, &pmt_section(&entries));
    assert!(
        pkts.len() >= 3,
        "section must span at least two continuations, got {}",
        pkts.len()
    );

    let mut data = pat_packet(pmt_pid);
    data.extend(pkts[0].clone());
    data.extend(pkts[1].clone());
    data.extend(pkts[1].clone()); // legal duplicate of the first continuation
    for p in &pkts[2..] {
        data.extend(p.clone());
    }

    let streams = scan_streams(&data).expect("a duplicate PSI packet must not abort PMT assembly");
    assert_eq!(streams.len(), entries.len(), "every PMT entry reassembled");
    assert!(
        streams.iter().any(
            |s| matches!(s, Stream::Audio(a) if a.pid == 0x1100 + 89 && a.codec == Codec::Lpcm)
        ),
        "the trailing entry survives (duplicate payload was not spliced in twice)"
    );
}

// A continuation packet whose CC does not increment from the PUSI is a
// desync; `collect_psi_section` must abandon assembly rather than splice
// misordered payload — no streams should be found here.
#[test]
fn scan_streams_rejects_pmt_with_cc_desync() {
    let pmt_pid = 0x0100;
    let mut entries: Vec<(u8, u16)> = Vec::new();
    entries.push((0x1B, 0x1011));
    for i in 0..40u16 {
        entries.push((0x80, 0x1100 + i));
    }
    let mut pmt = pmt_two_packets(pmt_pid, &entries);
    // Corrupt the continuation packet's CC. pmt is exactly two BD-TS
    // packets; the second starts at BD_SOURCE_PACKET_BYTES. Its CC (low nibble
    // of offset+7) was set to 1 by pmt_two_packets; flip it to a gap (5).
    let cc_off = BD_SOURCE_PACKET_BYTES + 7;
    pmt[cc_off] = (pmt[cc_off] & 0xF0) | 0x05;

    let mut data = pat_packet(pmt_pid);
    data.extend(pmt);
    // The PMT section can't be reassembled (CC gap) → no program found.
    assert!(
        scan_streams(&data).is_none(),
        "a CC-desynced PMT continuation must not yield streams"
    );
}

// Added hardening tests. Build a 192-byte BD-TS packet whose TS payload
// is EXACTLY `payload` (no trailing zero padding) via a stuffing
// adaptation field, so a test can assert exact ES bytes, not padding.
fn es_packet_exact(pid: u16, pusi: bool, payload: &[u8]) -> Vec<u8> {
    use crate::consts::TS_PAYLOAD_BYTES;
    assert!(payload.len() <= TS_PAYLOAD_BYTES);
    let mut pkt = vec![0u8; BD_SOURCE_PACKET_BYTES];
    pkt[4] = SYNC_BYTE;
    pkt[5] = ((pid >> 8) as u8) & 0x1F;
    if pusi {
        pkt[5] |= 0x40;
    }
    pkt[6] = (pid & 0xFF) as u8;
    let pad = TS_PAYLOAD_BYTES - payload.len();
    if pad == 0 {
        pkt[7] = 0x10; // payload only
        pkt[8..8 + payload.len()].copy_from_slice(payload);
    } else {
        pkt[7] = 0x30; // AFC 0b11: adaptation + payload
        // adaptation_field consumes `pad` bytes total: 1 length byte +
        // (pad-1) of [flags + stuffing]. payload starts at 8 + pad.
        let af_field_len = pad - 1; // bytes after the length byte
        pkt[8] = af_field_len as u8;
        if af_field_len >= 1 {
            pkt[9] = 0x00; // AF flags (all zero)
            for b in pkt.iter_mut().skip(10).take(af_field_len - 1) {
                *b = 0xFF; // stuffing
            }
        }
        let payload_off = 8 + pad;
        pkt[payload_off..payload_off + payload.len()].copy_from_slice(payload);
    }
    pkt[7] |= next_cc(pid);
    pkt
}

// ── parse_timestamp: marker bits + 33-bit field (ISO 13818-1 Tbl 2-17) ─

/// Encode a 33-bit PTS/DTS value into the 5-byte field with the
/// standard 4-bit prefix and all three marker bits (LSB of bytes
/// 0, 2, 4) set to 1, per ISO/IEC 13818-1 Table 2-17.
fn encode_pts_i64(pts: i64, prefix: u8) -> [u8; 5] {
    let p = pts as u64;
    [
        prefix | (((p >> 30) as u8) & 0x07) << 1 | 1,
        ((p >> 22) & 0xFF) as u8,
        (((p >> 15) & 0x7F) as u8) << 1 | 1,
        ((p >> 7) & 0xFF) as u8,
        (((p) & 0x7F) as u8) << 1 | 1,
    ]
}

#[test]
fn parse_timestamp_decodes_known_value_90000() {
    // 1 second @ 90 kHz = 90000 ticks. Round-trip through the canonical
    // encoder (markers set) so the bit layout is grounded in the spec,
    // not in whatever the parser happens to emit.
    let enc = encode_pts_i64(90_000, 0x20);
    assert_eq!(parse_timestamp(&enc), Some(90_000));
}

#[test]
fn parse_timestamp_max_33bit_value() {
    // 33-bit max is 2^33-1 = 8_589_934_591. The field carries exactly
    // 33 bits, so the maximum representable PTS must round-trip.
    let max = (1i64 << 33) - 1;
    let enc = encode_pts_i64(max, 0x20);
    assert_eq!(parse_timestamp(&enc), Some(max));
}

#[test]
fn parse_timestamp_rejects_each_missing_marker_bit() {
    // ISO 13818-1 Table 2-17: marker bit (LSB) of bytes 0, 2 and 4 must
    // each be 1. A zero in ANY of the three is an invalid encoding and
    // must yield None — not a misparsed timestamp.
    let good = encode_pts_i64(12_345, 0x20);
    for &byte_idx in &[0usize, 2, 4] {
        let mut bad = good;
        bad[byte_idx] &= 0xFE; // clear the marker bit
        assert_eq!(
            parse_timestamp(&bad),
            None,
            "marker bit cleared in byte {byte_idx} must reject"
        );
    }
    // Bytes 1 and 3 have NO marker bit — clearing their LSB is legal and
    // must still parse.
    for &byte_idx in &[1usize, 3] {
        let mut still_ok = good;
        still_ok[byte_idx] &= 0xFE;
        assert!(
            parse_timestamp(&still_ok).is_some(),
            "byte {byte_idx} has no marker bit; clearing LSB must still parse"
        );
    }
}

#[test]
fn parse_timestamp_too_short_returns_none() {
    // The PTS/DTS field is fixed 5 bytes; fewer than 5 cannot be parsed.
    assert_eq!(parse_timestamp(&[0x21, 0x00, 0x01, 0x00]), None);
    assert_eq!(parse_timestamp(&[]), None);
}

// ── parse_pes_header: stream-id classes, flags, lengths ───────────────

#[test]
fn parse_pes_header_rejects_bad_start_code() {
    // Per ISO 13818-1 the PES start prefix is exactly 00 00 01. Any
    // other leading bytes → header_len 0 (not a PES start). A wrong
    // first byte must be rejected so garbage isn't injected as ES.
    let mut buf = vec![0x00, 0x00, 0x01, 0xE0, 0x00, 0x00, 0x80, 0x80, 0x05];
    buf.extend_from_slice(&encode_pts_i64(0, 0x20));
    let (pts, dts, hl) = parse_pes_header(&buf);
    assert!(pts.is_some() && dts.is_none() && hl == 14);
    // Corrupt the prefix.
    buf[2] = 0x02;
    assert_eq!(parse_pes_header(&buf), (None, None, 0));
}

#[test]
fn parse_pes_header_too_short_is_malformed() {
    // < 9 bytes cannot hold the fixed PES header — must report
    // header_len 0 rather than reading past the slice.
    let short = [0x00, 0x00, 0x01, 0xE0, 0x00, 0x00, 0x80, 0x80];
    assert_eq!(parse_pes_header(&short), (None, None, 0));
}

#[test]
fn parse_pes_header_extension_less_stream_ids_report_len_6() {
    // ISO 13818-1 Table 2-22: these stream IDs carry no PES header
    // extension → header_len 6, no PTS/DTS.
    for sid in [0xBCu8, 0xBE, 0xBF, 0xF0, 0xF1, 0xF2, 0xF8, 0xFF] {
        let buf = [0x00, 0x00, 0x01, sid, 0x00, 0x00, 0x80, 0xC0, 0x0A];
        let (pts, dts, hl) = parse_pes_header(&buf);
        assert_eq!(
            (pts, dts, hl),
            (None, None, 6),
            "stream_id {sid:#04x} must be extension-less (len 6, no timestamps)"
        );
    }
}

#[test]
fn parse_pes_header_pts_only_vs_pts_dts() {
    // pts_dts_flags (bits 7:6 of flags2 / data[7]): 0b10 = PTS only,
    // 0b11 = PTS+DTS. header_data_length must cover the fields (>=5 PTS,
    // >=10 PTS+DTS) per Table 2-21.
    let mut pts_only = vec![0x00, 0x00, 0x01, 0xE0, 0x00, 0x00, 0x80, 0x80, 0x05];
    pts_only.extend_from_slice(&encode_pts_i64(90_000, 0x20));
    let (p, d, hl) = parse_pes_header(&pts_only);
    assert_eq!((p, d, hl), (Some(90_000), None, 14));

    let mut both = vec![0x00, 0x00, 0x01, 0xE0, 0x00, 0x00, 0x80, 0xC0, 0x0A];
    both.extend_from_slice(&encode_pts_i64(180_000, 0x30));
    both.extend_from_slice(&encode_pts_i64(90_000, 0x10));
    let (p, d, hl) = parse_pes_header(&both);
    assert_eq!((p, d, hl), (Some(180_000), Some(90_000), 19));
}

#[test]
fn parse_pes_header_dts_flag_without_room_skips_dts() {
    // pts_dts_flags == 0b11 but header_data_length only 5 (< 10) — the
    // declared header cannot hold the DTS field, so DTS must be dropped
    // (reading data[14..19] would consume payload as a bogus timestamp).
    let mut buf = vec![0x00, 0x00, 0x01, 0xE0, 0x00, 0x00, 0x80, 0xC0, 0x05];
    buf.extend_from_slice(&encode_pts_i64(90_000, 0x30));
    // pad so data.len() >= 19 to prove the gate is on header_data_len,
    // not on slice length.
    buf.extend_from_slice(&[0xAA; 10]);
    let (p, d, hl) = parse_pes_header(&buf);
    assert_eq!(p, Some(90_000), "PTS present");
    assert_eq!(d, None, "DTS dropped: header_data_length too short for it");
    assert_eq!(hl, 14, "header_len = 9 + header_data_length(5)");
}

#[test]
fn parse_pes_header_len_is_uncapped() {
    // header_len must be the full 9 + header_data_length even past the slice,
    // so the caller can skip header bytes spilling into continuation packets.
    let buf = vec![0x00, 0x00, 0x01, 0xE0, 0x00, 0x00, 0x80, 0x80, 200];
    let (_, _, hl) = parse_pes_header(&buf);
    assert_eq!(
        hl,
        9 + 200,
        "header_len uncapped at 209 even though slice is 9"
    );
}

// ── process_packet routing: sync, PID, AFC, PUSI ──────────────────────

#[test]
fn untracked_pid_produces_nothing() {
    // A demuxer tracking only PID 0x1011 must ignore packets on any
    // other PID — they belong to other elementary streams.
    let mut demux = TsDemuxer::new(&[0x1011]);
    let mut pes = vec![0x00, 0x00, 0x01, 0xE0, 0x00, 0x00, 0x80, 0x00, 0x00];
    pes.extend_from_slice(&[0xDE, 0xAD]);
    let out = demux.feed(&data_packet(0x1012, true, &pes)); // wrong PID
    assert!(out.is_empty());
    assert!(demux.flush().is_empty());
}

#[test]
fn bad_sync_byte_skips_packet() {
    // TS sync byte (ISO 13818-1) is 0x47 at TS offset 0 (= BD offset 4).
    // A packet with the wrong sync byte must be discarded, not parsed.
    let pid = 0x1011;
    let mut demux = TsDemuxer::new(&[pid]);
    let mut pkt = data_packet(pid, true, &{
        let mut v = vec![0x00, 0x00, 0x01, 0xE0, 0x00, 0x00, 0x80, 0x00, 0x00];
        v.extend_from_slice(&[0x11, 0x22, 0x33]);
        v
    });
    pkt[4] = 0x46; // corrupt sync byte
    let out = demux.feed(&pkt);
    assert!(
        out.is_empty(),
        "bad sync byte must drop the packet entirely"
    );
    assert!(demux.flush().is_empty());
}

#[test]
fn afc_reserved_zero_drops_payload() {
    // adaptation_field_control == 0b00 is reserved (ISO 13818-1
    // Table 2-5) and carries no payload — its 184 bytes must NOT be
    // injected into the assembler.
    let pid = 0x1011;
    let mut demux = TsDemuxer::new(&[pid]);
    let mut pkt = data_packet(pid, true, &{
        let mut v = vec![0x00, 0x00, 0x01, 0xE0, 0x00, 0x00, 0x80, 0x00, 0x00];
        v.extend_from_slice(&[0xCA, 0xFE]);
        v
    });
    // Force AFC = 0b00 while keeping PUSI: byte 5 (TS byte1) holds PUSI;
    // byte 7 (TS byte3) holds scrambling(2) AFC(2) CC(4).
    pkt[7] = 0x00; // AFC 0b00, CC 0
    let out = demux.feed(&pkt);
    assert!(out.is_empty());
    assert!(demux.flush().is_empty(), "reserved AFC contributes no ES");
}

#[test]
fn afc_adaptation_only_carries_no_payload() {
    // AFC == 0b10 = adaptation field only, no payload (ISO 13818-1).
    // Even with a valid AF length, no ES bytes may be produced.
    let pid = 0x1011;
    let mut demux = TsDemuxer::new(&[pid]);
    // Build a PUSI packet that starts a PES…
    let mut start = vec![0x00, 0x00, 0x01, 0xE0, 0x00, 0x00, 0x80, 0x00, 0x00];
    start.extend_from_slice(&[0x01, 0x02, 0x03, 0x04]);
    demux.feed(&es_packet_exact(pid, true, &start));
    // …then an AF-only continuation packet whose "payload" bytes must
    // be discarded.
    let mut afonly = vec![0u8; BD_SOURCE_PACKET_BYTES];
    afonly[4] = SYNC_BYTE;
    afonly[5] = ((pid >> 8) as u8) & 0x1F; // no PUSI
    afonly[6] = (pid & 0xFF) as u8;
    afonly[7] = 0x20; // AFC = 0b10 (AF only)
    afonly[8] = 5; // adaptation_field_length
    for b in afonly.iter_mut().skip(9).take(183) {
        *b = 0xEE; // would be ES if (wrongly) treated as payload
    }
    demux.feed(&afonly);
    let out = demux.flush();
    assert_eq!(out.len(), 1);
    // None of the 0xEE AF-only bytes may appear.
    assert!(
        !out[0].data.contains(&0xEE),
        "AF-only packet bytes must never be appended as ES"
    );
    assert_eq!(out[0].data, vec![0x01, 0x02, 0x03, 0x04]);
}

#[test]
fn adaptation_field_len_skipped_before_payload() {
    // AFC == 0b11: payload starts at 5 + adaptation_field_length within
    // the TS packet. The AF bytes must NOT appear in the ES.
    let pid = 0x1011;
    let mut demux = TsDemuxer::new(&[pid]);
    let mut pkt = vec![0u8; BD_SOURCE_PACKET_BYTES];
    pkt[4] = SYNC_BYTE;
    pkt[5] = (((pid >> 8) as u8) & 0x1F) | 0x40; // PUSI
    pkt[6] = (pid & 0xFF) as u8;
    pkt[7] = 0x30; // AFC = 0b11
    let pes = [
        0x00, 0x00, 0x01, 0xE0, 0x00, 0x00, 0x80, 0x00, 0x00, // PES header (hdr_len 0)
        0x77, 0x88,
    ];
    // Size the AF to consume exactly everything except the PES (no zero padding
    // for the length-0 video PES to absorb). AF stuffing = 0xBB to catch leaks.
    let payload_area = 184usize;
    let af_total = payload_area - pes.len(); // bytes incl. length byte
    let af_field_len = af_total - 1; // bytes after the length byte
    pkt[8] = af_field_len as u8;
    pkt[9] = 0x00; // AF flags
    for b in pkt.iter_mut().skip(10).take(af_field_len - 1) {
        *b = 0xBB; // AF stuffing (must not leak)
    }
    // Payload (PES) begins at 4 + 4 + af_total.
    let payload_off = 4 + 4 + af_total;
    pkt[payload_off..payload_off + pes.len()].copy_from_slice(&pes);
    demux.feed(&pkt);
    let out = demux.flush();
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].data, vec![0x77, 0x88]);
    assert!(
        !out[0].data.contains(&0xBB),
        "adaptation-field stuffing must not appear in the ES"
    );
}

#[test]
fn malformed_af_length_over_183_drops_packet() {
    // adaptation_field_length can be at most 183 (the TS payload area).
    // A larger value runs past the packet and must be discarded.
    let pid = 0x1011;
    let mut demux = TsDemuxer::new(&[pid]);
    let mut pkt = vec![0u8; BD_SOURCE_PACKET_BYTES];
    pkt[4] = SYNC_BYTE;
    pkt[5] = (((pid >> 8) as u8) & 0x1F) | 0x40;
    pkt[6] = (pid & 0xFF) as u8;
    pkt[7] = 0x30; // AFC 0b11
    pkt[8] = 184; // > 183 — malformed
    let out = demux.feed(&pkt);
    assert!(out.is_empty());
    assert!(demux.flush().is_empty());
}

// ── PES reassembly across packets ─────────────────────────────────────

#[test]
fn pes_reassembled_from_continuation_packets() {
    // A PES spanning multiple TS packets: PUSI starts it, subsequent
    // no-PUSI packets append payload, and the NEXT PUSI completes the
    // previous PES (ISO 13818-1 §2.4.3.6 PUSI semantics).
    let pid = 0x1011;
    let mut demux = TsDemuxer::new(&[pid]);
    let mut start = vec![0x00, 0x00, 0x01, 0xE0, 0x00, 0x00, 0x80, 0x00, 0x00];
    start.extend_from_slice(&[0xA1, 0xA2]);
    let mut out = demux.feed(&es_packet_exact(pid, true, &start));
    assert!(out.is_empty(), "first PES not yet completed");
    out.extend(demux.feed(&es_packet_exact(pid, false, &[0xB1, 0xB2])));
    out.extend(demux.feed(&es_packet_exact(pid, false, &[0xC1, 0xC2])));
    // New PUSI completes the previous PES.
    let mut start2 = vec![0x00, 0x00, 0x01, 0xE0, 0x00, 0x00, 0x80, 0x00, 0x00];
    start2.extend_from_slice(&[0xD1]);
    out.extend(demux.feed(&es_packet_exact(pid, true, &start2)));
    assert_eq!(out.len(), 1, "previous PES completed by new PUSI");
    assert_eq!(out[0].data, vec![0xA1, 0xA2, 0xB1, 0xB2, 0xC1, 0xC2]);
    out.extend(demux.flush());
    assert_eq!(out.last().unwrap().data, vec![0xD1]);
}

#[test]
fn pes_header_spanning_two_packets_is_fully_skipped() {
    // A PES header can exceed one TS packet's payload; spillover header bytes on
    // the continuation packet must be skipped, not appended, or the ES corrupts.
    let pid = 0x1011;
    let mut demux = TsDemuxer::new(&[pid]);
    // header_data_length = 184 → header_len = 193 > 184 payload.
    // Fill the declared header area with 0xAA filler.
    let mut start = vec![0x00, 0x00, 0x01, 0xE0, 0x00, 0x00, 0x80, 0x00, 184];
    start.extend(std::iter::repeat_n(0xAAu8, 175)); // 9 + 175 = 184 bytes in pkt
    demux.feed(&es_packet_exact(pid, true, &start));
    // header_remaining = 193 - 184 = 9 bytes spill into the next packet.
    // Continuation: 9 header-spill bytes (0xAA) then real ES.
    let mut cont = vec![0xAAu8; 9]; // remaining header bytes
    cont.extend_from_slice(&[0xEF, 0xBE]); // real ES
    demux.feed(&es_packet_exact(pid, false, &cont));
    let out = demux.flush();
    assert_eq!(out.len(), 1);
    assert_eq!(
        out[0].data,
        vec![0xEF, 0xBE],
        "only post-header ES survives; spillover header bytes skipped"
    );
}

#[test]
fn unaligned_feed_reassembles_across_call_boundary() {
    // A feed need not end on a 192-byte packet boundary, so a packet may straddle two
    // feed() calls. The remainder buffer must splice it without losing data.
    let pid = 0x1011;
    let mut full = es_packet_exact(pid, true, &{
        let mut v = vec![0x00, 0x00, 0x01, 0xE0, 0x00, 0x00, 0x80, 0x00, 0x00];
        v.extend_from_slice(&[0x10, 0x20, 0x30, 0x40]);
        v
    });
    full.extend(es_packet_exact(pid, false, &[0x50, 0x60]));
    // Split mid-first-packet (not on a 192 boundary).
    let mut demux = TsDemuxer::new(&[pid]);
    let cut = 100;
    let mut out = demux.feed(&full[..cut]);
    out.extend(demux.feed(&full[cut..]));
    out.extend(demux.flush());
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].data, vec![0x10, 0x20, 0x30, 0x40, 0x50, 0x60]);
}

#[test]
fn feed_holds_sub_packet_remainder_without_emitting() {
    // A feed() shorter than one full boundary packet must buffer and
    // emit nothing until the rest arrives — never emit a truncated PES.
    let pid = 0x1011;
    let mut demux = TsDemuxer::new(&[pid]);
    // Seed a remainder by feeding most of a packet, then feed < need.
    let pkt = es_packet_exact(pid, true, &{
        let mut v = vec![0x00, 0x00, 0x01, 0xE0, 0x00, 0x00, 0x80, 0x00, 0x00];
        v.extend_from_slice(&[0xAB, 0xCD]);
        v
    });
    let out1 = demux.feed(&pkt[..50]); // partial: 50 < 192
    assert!(out1.is_empty());
    let out2 = demux.feed(&pkt[50..100]); // still partial: 100 < 192
    assert!(out2.is_empty(), "sub-packet remainder must not emit");
    let mut out = demux.feed(&pkt[100..]);
    out.extend(demux.flush());
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].data, vec![0xAB, 0xCD]);
}

#[test]
fn two_pids_route_independently_no_collision() {
    // Distinct PIDs route to distinct assemblers; interleaved packets on
    // two PIDs must not cross-contaminate (ISO 13818-1 PID demux).
    let (v, a) = (0x1011u16, 0x1100u16);
    let mut demux = TsDemuxer::new(&[v, a]);
    let mut vstart = vec![0x00, 0x00, 0x01, 0xE0, 0x00, 0x00, 0x80, 0x00, 0x00];
    vstart.extend_from_slice(&[0x11, 0x11]);
    let mut astart = vec![0x00, 0x00, 0x01, 0xBD, 0x00, 0x00, 0x80, 0x00, 0x00];
    astart.extend_from_slice(&[0x22, 0x22]);
    let mut out = Vec::new();
    out.extend(demux.feed(&es_packet_exact(v, true, &vstart)));
    out.extend(demux.feed(&es_packet_exact(a, true, &astart)));
    out.extend(demux.feed(&es_packet_exact(v, false, &[0x33])));
    out.extend(demux.feed(&es_packet_exact(a, false, &[0x44])));
    out.extend(demux.flush());
    let vpes = out.iter().find(|p| p.pid == v).unwrap();
    let apes = out.iter().find(|p| p.pid == a).unwrap();
    assert_eq!(
        vpes.data,
        vec![0x11, 0x11, 0x33],
        "video ES not contaminated"
    );
    assert_eq!(
        apes.data,
        vec![0x22, 0x22, 0x44],
        "audio ES not contaminated"
    );
}

#[test]
fn pusi_with_pts_is_extracted() {
    // A PUSI PES carrying a PTS must surface that PTS on the completed
    // packet (ISO 13818-1 §2.4.3.7). Grounds the PTS path in process_packet.
    let pid = 0x1011;
    let mut demux = TsDemuxer::new(&[pid]);
    let mut pes = vec![0x00, 0x00, 0x01, 0xE0, 0x00, 0x00, 0x80, 0x80, 0x05];
    pes.extend_from_slice(&encode_pts_i64(90_000, 0x20));
    pes.extend_from_slice(&[0xFE, 0xED]);
    demux.feed(&es_packet_exact(pid, true, &pes));
    let out = demux.flush();
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].pts, Some(90_000));
    assert_eq!(out[0].data, vec![0xFE, 0xED]);
}

#[test]
fn flush_on_empty_assembler_yields_nothing() {
    // Flushing a demuxer that never saw a started PES must yield no
    // packets — never a spurious empty PES.
    let mut demux = TsDemuxer::new(&[0x1011]);
    assert!(demux.flush().is_empty());
}

#[test]
fn new_with_empty_pids_tracks_nothing() {
    // Empty PID list → max_pid 0, table floored to 8192, all untracked.
    // Feeding well-formed packets must produce nothing and not panic.
    let mut demux = TsDemuxer::new(&[]);
    let mut pes = vec![0x00, 0x00, 0x01, 0xE0, 0x00, 0x00, 0x80, 0x00, 0x00];
    pes.extend_from_slice(&[0xAA]);
    assert!(demux.feed(&data_packet(0x1011, true, &pes)).is_empty());
    assert!(demux.flush().is_empty());
}

#[test]
fn high_pid_above_table_floor_is_tracked() {
    // The flat PID table is sized to max(8192, max_pid+1). A PID at the
    // top of the 13-bit BD-TS space (0x1FFF) must still route correctly.
    let pid = 0x1FFFu16; // 13-bit max
    let mut demux = TsDemuxer::new(&[pid]);
    let mut pes = vec![0x00, 0x00, 0x01, 0xE0, 0x00, 0x00, 0x80, 0x00, 0x00];
    pes.extend_from_slice(&[0x5A, 0xA5]);
    demux.feed(&es_packet_exact(pid, true, &pes));
    let out = demux.flush();
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].pid, pid);
    assert_eq!(out[0].data, vec![0x5A, 0xA5]);
}

// ── scan_streams error / boundary paths ───────────────────────────────

#[test]
fn scan_streams_no_pat_returns_none() {
    // Without a PAT (table_id 0x00 on PID 0) there is no program to find.
    let data = vec![0u8; BD_SOURCE_PACKET_BYTES * 2]; // all zero, no sync bytes
    assert!(scan_streams(&data).is_none());
}

#[test]
fn scan_streams_pat_but_no_pmt_returns_none() {
    // PAT points at a PMT PID, but no PMT section is present in the
    // stream → scan must return None, not a partial/garbage stream list.
    let pmt_pid = 0x0100;
    let mut data = pat_packet(pmt_pid);
    data.extend(pat_packet(pmt_pid)); // follower sync corroboration
    assert!(scan_streams(&data).is_none());
}

#[test]
fn scan_streams_drops_unknown_stream_type() {
    // A PMT entry with an unknown stream_type maps to Codec::Unknown
    // (CodecKind::Unknown) and must be dropped, not emitted as a stream.
    use crate::disc::Stream;
    let pmt_pid = 0x0100;
    let mut data = pat_packet(pmt_pid);
    // 0x1B = H.264 (kept), 0x7F = unassigned/unknown (dropped).
    data.extend(pmt_packet(pmt_pid, &[(0x1B, 0x1011), (0x7F, 0x1500)]));
    data.extend(pat_packet(pmt_pid)); // follower
    let streams = scan_streams(&data).expect("known stream survives");
    assert_eq!(streams.len(), 1, "unknown stream_type entry dropped");
    assert!(matches!(streams[0], Stream::Video(_)));
}

#[test]
fn scan_streams_hevc_defaults_to_uhd_resolution() {
    // scan_streams seeds a default resolution by codec generation:
    // HEVC → R2160p (UHD). Grounded in the resolution-seed branch.
    use crate::disc::{Resolution, Stream};
    let pmt_pid = 0x0100;
    let mut data = pat_packet(pmt_pid);
    data.extend(pmt_packet(pmt_pid, &[(0x24, 0x1011)])); // 0x24 = HEVC
    data.extend(pat_packet(pmt_pid));
    let streams = scan_streams(&data).expect("HEVC video parses");
    let v = streams
        .iter()
        .find_map(|s| match s {
            Stream::Video(v) => Some(v),
            _ => None,
        })
        .expect("video present");
    assert_eq!(v.resolution, Resolution::R2160p, "HEVC defaults to UHD");
}

#[test]
fn scan_streams_mpeg2_defaults_to_1080i() {
    // MPEG-2 video (stream_type 0x02) defaults to R1080i in scan_streams.
    use crate::disc::{Resolution, Stream};
    let pmt_pid = 0x0100;
    let mut data = pat_packet(pmt_pid);
    data.extend(pmt_packet(pmt_pid, &[(0x02, 0x1011)])); // 0x02 = MPEG-2
    data.extend(pat_packet(pmt_pid));
    let streams = scan_streams(&data).expect("MPEG-2 video parses");
    let v = streams
        .iter()
        .find_map(|s| match s {
            Stream::Video(v) => Some(v),
            _ => None,
        })
        .expect("video present");
    assert_eq!(v.resolution, Resolution::R1080i, "MPEG-2 defaults to 1080i");
}

// Program-level descriptors (a non-zero program_info_length) are skipped, not read as ES
// entries.
#[test]
fn scan_streams_skips_program_descriptors() {
    let pmt_pid = 0x0100u16;
    let mut data = pat_packet(pmt_pid);
    let mut body = [0xFFu8; 184];
    body[0] = 0x00;
    let s = 1;
    body[s] = 0x02;
    // 9 fixed + 6 descriptor + 5 ES entry + 4 CRC.
    let section_length: usize = 9 + 6 + 5 + 4;
    body[s + 1] = 0xB0;
    body[s + 2] = section_length as u8;
    body[s + 3..s + 12].copy_from_slice(&[0, 1, 0xC1, 0, 0, 0xE0, 0, 0xF0, 6]);
    // HDMV registration descriptor.
    body[s + 12..s + 18].copy_from_slice(&[0x05, 0x04, b'H', b'D', b'M', b'V']);
    let p = s + 18;
    body[p..p + 5].copy_from_slice(&[0x1B, 0xE0 | 0x10, 0x11, 0xF0, 0x00]);
    data.extend(bdts_packet(body, pmt_pid, true));
    data.extend(pat_packet(pmt_pid));
    let streams = scan_streams(&data).expect("the PMT parses");
    assert!(
        matches!(&streams[..], [crate::disc::Stream::Video(v)] if v.pid == 0x1011 && v.codec == crate::disc::Codec::H264),
        "{streams:?}"
    );
}

#[test]
fn scan_streams_oversized_prog_info_len_does_not_panic() {
    // Regression: a PMT with prog_info_len larger than the section body must
    // not panic or index OOB; the parser must clamp it and return None.
    let pmt_pid = 0x0100u16;

    // Build a minimal PAT pointing at pmt_pid.
    let mut data = pat_packet(pmt_pid);

    // Craft a raw PMT with prog_info_len = 0x0FFF (4095), far larger than the
    // actual section (a single 5-byte H.264 ES entry; real prog_info_len is 0).
    let mut body = [0xFFu8; 184];
    body[0] = 0x00; // pointer_field
    let s = 1;
    body[s] = 0x02; // table_id = PMT
    // section_length = 9 (fixed fields) + 5 (one ES entry) + 4 (CRC) = 18
    let section_length: usize = 9 + 5 + 4;
    body[s + 1] = 0xB0 | (((section_length >> 8) as u8) & 0x0F);
    body[s + 2] = (section_length & 0xFF) as u8;
    body[s + 3] = 0x00; // program_number hi
    body[s + 4] = 0x01; // program_number lo
    body[s + 5] = 0xC1; // version/current_next
    body[s + 6] = 0x00; // section_number
    body[s + 7] = 0x00; // last_section_number
    body[s + 8] = 0xE0; // PCR PID hi
    body[s + 9] = 0x00; // PCR PID lo
    // prog_info_len = 0x0FFF — crafted oversized value
    body[s + 10] = 0xFF; // 0xF0 reserved | 0x0F high nibble of 0xFFF
    body[s + 11] = 0xFF; // low byte of 0xFFF
    // ES entry: H.264 (0x1B) on PID 0x1011, es_info_len=0
    let p = s + 12;
    body[p] = 0x1B;
    body[p + 1] = 0xE0 | ((0x1011u16 >> 8) as u8 & 0x1F);
    body[p + 2] = (0x1011u16 & 0xFF) as u8;
    body[p + 3] = 0xF0; // es_info_len hi = 0
    body[p + 4] = 0x00; // es_info_len lo = 0
    data.extend(bdts_packet(body, pmt_pid, true));
    data.extend(pat_packet(pmt_pid)); // corroboration packet

    // The oversized prog_info_len is clamped past every ES entry: no streams.
    assert!(scan_streams(&data).is_none());
}

// PES reassembly buffer cap (DoS hardening): must be a SHARE of the aggregate ceiling, not
// a flat 64 MiB/PID. With 64 tracked PIDs, each share is 8 MiB.
#[test]
fn per_pid_pes_cap_is_a_share_of_an_aggregate_ceiling() {
    let pids: Vec<u16> = (0x1000..0x1040).collect(); // 64 PIDs
    assert_eq!(pids.len(), 64);
    let mut demux = TsDemuxer::new(&pids);

    let expected_share = MAX_PES_BUFFER_TOTAL / 64;
    assert!(
        expected_share < MAX_PES_BUFFER,
        "the test is only meaningful when the share is below the per-PID cap"
    );
    // The caps must sum to the aggregate ceiling, never to 64 x 64 MiB.
    let total: usize = demux.assemblers.iter().map(|a| a.cap).sum();
    assert!(
        total <= MAX_PES_BUFFER_TOTAL,
        "per-PID caps must sum within the aggregate ceiling: {total} > {MAX_PES_BUFFER_TOTAL}"
    );

    // Behavioural: flood ONE PID with continuation packets and confirm the
    // partial PES is dropped at its share, not at MAX_PES_BUFFER.
    let pid = pids[0];
    let mut pes_start = vec![0x00, 0x00, 0x01, 0xE0, 0x00, 0x00, 0x80, 0x00, 0x00];
    pes_start.extend_from_slice(&[0xAB; 10]);
    demux.feed(&es_packet_exact(pid, true, &pes_start));
    let payload = [0xCCu8; 184];
    let mut high_water = 0usize;
    for _ in 0..(expected_share / 184 + 64) {
        demux.feed(&data_packet(pid, false, &payload));
        let idx = demux.pid_index[pid as usize] as usize;
        high_water = high_water.max(demux.assemblers[idx].buffer.len());
    }
    assert!(
        high_water <= expected_share,
        "a flooded PID must be capped at its share ({expected_share}), \
             not at the flat per-PID cap; high water was {high_water}"
    );
    assert!(
        high_water > expected_share / 2,
        "sanity: the flood must actually have filled the share, got {high_water}"
    );

    demux.feed(&es_packet_exact(pid, true, &self::pes_start(b"CCCC")));
    let out = demux.flush();
    assert!(out[0].discontinuity, "the overflow is reported");
}

// The buffer's allocation, not just its length, stays within the PID's share: doubling
// past a non-power-of-two cap would overshoot the aggregate ceiling.
#[test]
fn pes_buffer_capacity_stays_within_the_pid_share() {
    let pids: Vec<u16> = (0..48).map(|i| 0x1100 + i).collect();
    let mut demux = TsDemuxer::new(&pids);
    let pid = pids[0];
    let cap = demux.assemblers[0].cap;
    assert!(!cap.is_power_of_two());
    demux.feed(&es_packet_exact(pid, true, &pes_start(&[])));
    for _ in 0..cap / 184 {
        demux.feed(&data_packet(pid, false, &[0xCC; 184]));
        let a = &demux.assemblers[0];
        assert!(
            a.buffer.capacity() <= cap,
            "{} > {cap}",
            a.buffer.capacity()
        );
    }
}

#[test]
fn pes_buffer_cap_resets_on_overflow_and_recovers_on_next_pusi() {
    // Feed continuation-only packets past MAX_PES_BUFFER, then verify the buffer
    // never exceeds the cap and a later PUSI + continuation still produces a
    // correct PES. (MAX_PES_BUFFER / 184) + 2 packets guarantees a cap-trigger.
    let pid = 0x1011u16;
    let mut demux = TsDemuxer::new(&[pid]);

    // Start a PES so the assembler is `active` before we hammer it.
    let mut pes_start = vec![0x00, 0x00, 0x01, 0xE0, 0x00, 0x00, 0x80, 0x00, 0x00];
    pes_start.extend_from_slice(&[0xAB; 10]);
    demux.feed(&es_packet_exact(pid, true, &pes_start));

    // Continuation packets with 184-byte payloads, no PUSI.  Each call to
    // feed() processes one 192-byte BD-TS packet.
    let payload = [0xCCu8; 184];
    let packets_needed = MAX_PES_BUFFER / 184 + 2;
    let mut mid_out: Vec<PesPacket> = Vec::new();
    for _ in 0..packets_needed {
        mid_out.extend(demux.feed(&data_packet(pid, false, &payload)));
        // Verify the internal buffer is bounded: no assembler may hold
        // more than MAX_PES_BUFFER bytes at any point.
        for asm in &demux.assemblers {
            assert!(
                asm.buffer.len() <= MAX_PES_BUFFER,
                "assembler buffer exceeded cap: {} > {MAX_PES_BUFFER}",
                asm.buffer.len()
            );
        }
    }
    // The demuxer must not have completed any PES during the flood
    // (the cap resets the partial PES rather than emitting garbage).
    assert!(
        mid_out.is_empty(),
        "no PES must be emitted during a cap-overflow continuation flood"
    );

    // Recovery: a new valid PUSI followed by a continuation packet must
    // produce exactly one well-formed PES with the correct ES bytes.
    let mut good_start = vec![0x00, 0x00, 0x01, 0xE0, 0x00, 0x00, 0x80, 0x00, 0x00];
    good_start.extend_from_slice(&[0x11u8, 0x22]);
    let mut out = demux.feed(&es_packet_exact(pid, true, &good_start));
    out.extend(demux.feed(&es_packet_exact(pid, false, &[0x33u8, 0x44])));
    // Flush to complete the in-progress PES.
    out.extend(demux.flush());
    assert_eq!(out.len(), 1, "exactly one PES after recovery");
    assert_eq!(
        out[0].data,
        vec![0x11, 0x22, 0x33, 0x44],
        "recovered PES carries only the post-reset ES bytes"
    );
    assert!(out[0].discontinuity, "the overflow is reported");
}

// ── PAT / PMT section-walk boundaries (ISO/IEC 13818-1 §2.4.4.3, §2.4.4.8) ──

/// A PAT TS packet with an arbitrary program loop and arbitrary CRC bytes.
/// `entries` is `(program_number, pid)`; `crc` is the 4 bytes that follow the
/// loop, which the scanner never validates and must never PARSE either.
fn pat_packet_entries(entries: &[(u16, u16)], crc: [u8; 4]) -> Vec<u8> {
    let mut body = [0xFFu8; 184];
    body[0] = 0x00; // pointer_field
    let s = 1;
    body[s] = 0x00; // table_id = PAT
    // tsid(2) + version(1) + section_number(1) + last_section(1)
    // + 4 per program entry + 4-byte CRC.
    let section_length = 5 + entries.len() * 4 + 4;
    body[s + 1] = 0xB0 | (((section_length >> 8) as u8) & 0x0F);
    body[s + 2] = (section_length & 0xFF) as u8;
    body[s + 3] = 0x00; // tsid hi
    body[s + 4] = 0x01; // tsid lo
    body[s + 5] = 0xC1; // version / current_next
    body[s + 6] = 0x00; // section_number
    body[s + 7] = 0x00; // last_section_number
    let mut p = s + 8;
    for &(prog, pid) in entries {
        body[p] = (prog >> 8) as u8;
        body[p + 1] = (prog & 0xFF) as u8;
        body[p + 2] = 0xE0 | (((pid >> 8) as u8) & 0x1F);
        body[p + 3] = (pid & 0xFF) as u8;
        p += 4;
    }
    body[p..p + 4].copy_from_slice(&crc);
    bdts_packet(body, 0, true)
}

/// A PMT TS packet whose ES entries may carry descriptors, and whose section
/// may declare `stuffing` extra bytes between the last entry and the CRC.
/// `entries` is `(stream_type, es_pid, es_info bytes)`.
fn pmt_packet_desc(
    pmt_pid: u16,
    entries: &[(u8, u16, Vec<u8>)],
    stuffing: &[u8],
    crc: [u8; 4],
) -> Vec<u8> {
    let mut body = [0xFFu8; 184];
    body[0] = 0x00; // pointer_field
    let s = 1;
    body[s] = 0x02; // table_id = PMT
    let entries_len: usize = entries.iter().map(|(_, _, d)| 5 + d.len()).sum();
    let section_length = 9 + entries_len + stuffing.len() + 4;
    body[s + 1] = 0xB0 | (((section_length >> 8) as u8) & 0x0F);
    body[s + 2] = (section_length & 0xFF) as u8;
    body[s + 3] = 0x00; // program_number hi
    body[s + 4] = 0x01; // program_number lo
    body[s + 5] = 0xC1;
    body[s + 6] = 0x00;
    body[s + 7] = 0x00;
    body[s + 8] = 0xE0; // PCR PID
    body[s + 9] = 0x00;
    body[s + 10] = 0xF0; // program_info_length = 0
    body[s + 11] = 0x00;
    let mut p = s + 12;
    for (stype, es_pid, desc) in entries {
        body[p] = *stype;
        body[p + 1] = 0xE0 | (((es_pid >> 8) as u8) & 0x1F);
        body[p + 2] = (es_pid & 0xFF) as u8;
        body[p + 3] = 0xF0 | (((desc.len() >> 8) as u8) & 0x0F);
        body[p + 4] = (desc.len() & 0xFF) as u8;
        body[p + 5..p + 5 + desc.len()].copy_from_slice(desc);
        p += 5 + desc.len();
    }
    body[p..p + stuffing.len()].copy_from_slice(stuffing);
    p += stuffing.len();
    body[p..p + 4].copy_from_slice(&crc);
    bdts_packet(body, pmt_pid, true)
}

fn stream_pids(streams: &[crate::disc::Stream]) -> Vec<u16> {
    use crate::disc::Stream;
    streams
        .iter()
        .map(|s| match s {
            Stream::Video(v) => v.pid,
            Stream::Audio(a) => a.pid,
            Stream::Subtitle(t) => t.pid,
        })
        .collect()
}

// A PAT entry with program_number == 0 carries the network PID, not a PMT
// PID; taking it finds no table_id 0x02 and the stream list comes back
// empty. Two distinct-PID entries, NIT first, also pin the 4-byte stride.
#[test]
fn scan_streams_skips_the_pat_network_entry_and_takes_the_real_program() {
    let pmt_pid = 0x0100u16;
    let nit_pid = 0x0010u16; // the customary network PID
    let pat = pat_packet_entries(&[(0, nit_pid), (1, pmt_pid)], [0xFF; 4]);
    let mut data = pat.clone();
    data.extend(pmt_packet(pmt_pid, &[(0x1B, 0x1011)]));
    data.extend(pat); // follower, for the resync corroboration
    let streams = scan_streams(&data).expect("the program-1 entry must be the one that is used");
    assert_eq!(
        stream_pids(&streams),
        vec![0x1011],
        "the PMT found through program 1's PID"
    );

    // And a PAT that carries ONLY a network entry declares no program at all.
    let nit_only = pat_packet_entries(&[(0, nit_pid)], [0xFF; 4]);
    let mut data = nit_only.clone();
    data.extend(pmt_packet(pmt_pid, &[(0x1B, 0x1011)]));
    data.extend(nit_only);
    assert!(
        scan_streams(&data).is_none(),
        "a network entry is not a program — there is nothing to scan"
    );
}

// The PAT program loop stops before the 4-byte CRC_32; here the CRC bytes
// spell a valid-looking program entry. Reading them as one is a wrong
// answer that looks right, so the assertion is that no streams are found.
#[test]
fn scan_streams_does_not_read_the_pat_crc_as_a_program_entry() {
    let pmt_pid = 0x0100u16;
    // A CRC whose bytes spell "program 1 → 0x0100".
    let crc = [
        0x00,
        0x01,
        0xE0 | ((pmt_pid >> 8) as u8 & 0x1F),
        pmt_pid as u8,
    ];
    let pat = pat_packet_entries(&[(0, 0x0010)], crc);
    let mut data = pat.clone();
    data.extend(pmt_packet(pmt_pid, &[(0x1B, 0x1011)]));
    data.extend(pat);
    assert!(
        scan_streams(&data).is_none(),
        "the CRC_32 is not a program entry, however much it looks like one"
    );
}

// Each ES entry is followed by ES_info_length descriptor bytes; failing to
// skip them decodes the descriptor as an ES entry, reporting a stream on a
// PID that carries nothing and losing the entries that follow.
#[test]
fn scan_streams_steps_over_es_descriptors_to_reach_the_next_entry() {
    let pmt_pid = 0x0100u16;
    let hdmv = vec![0x05, 0x04, b'H', b'D', b'M', b'V'];
    let pmt = pmt_packet_desc(
        pmt_pid,
        &[
            (0x1B, 0x1011, hdmv),       // H.264 video, with a descriptor
            (0x81, 0x1100, Vec::new()), // AC-3 audio, without
        ],
        &[],
        [0xFF; 4],
    );
    let mut data = pat_packet(pmt_pid);
    data.extend(pmt);
    data.extend(pat_packet(pmt_pid));
    let streams = scan_streams(&data).expect("both entries parse");
    assert_eq!(
        stream_pids(&streams),
        vec![0x1011, 0x1100],
        "the descriptor bytes are skipped, not decoded as an entry, and the \
             entry after them is still reached"
    );
    assert!(
        matches!(streams[0], crate::disc::Stream::Video(_)),
        "0x1B is video"
    );
    assert!(
        matches!(streams[1], crate::disc::Stream::Audio(_)),
        "0x81 is audio"
    );
}

// The PMT ES loop must stop before the CRC_32, same as the PAT loop; a
// padded PMT with stuffing bytes before the CRC would otherwise invent a
// second stream on a PID assembled from CRC bytes.
#[test]
fn scan_streams_does_not_read_the_pmt_crc_as_an_es_entry() {
    let pmt_pid = 0x0100u16;
    let pmt = pmt_packet_desc(
        pmt_pid,
        &[(0x1B, 0x1011, Vec::new())],
        &[0x1B, 0xE2], // padding: a stream_type byte and a PID high byte
        [0x22, 0xF0, 0x00, 0x99],
    );
    let mut data = pat_packet(pmt_pid);
    data.extend(pmt);
    data.extend(pat_packet(pmt_pid));
    let streams = scan_streams(&data).expect("the real entry parses");
    assert_eq!(
        stream_pids(&streams),
        vec![0x1011],
        "only the declared ES entry — the CRC_32 is not an entry"
    );
}

// The loop end is `3 + section_length - 4`; a section declaring less than
// 4 would underflow that subtraction (debug panic / release wraparound).
// The guard must turn a malformed PAT into an ordinary "no program" instead.
#[test]
fn scan_streams_pat_section_length_below_the_crc_size_is_rejected_not_underflowed() {
    let mut body = [0xFFu8; 184];
    body[0] = 0x00; // pointer_field
    body[1] = 0x00; // table_id = PAT
    body[2] = 0xB0; // section_syntax + reserved, length high nibble = 0
    body[3] = 0x00; // section_length = 0 — shorter than its own CRC
    let pat = bdts_packet(body, 0, true);
    let mut data = pat.clone();
    data.extend(pmt_packet(0x0100, &[(0x1B, 0x1011)]));
    data.extend(pat);
    assert!(
        scan_streams(&data).is_none(),
        "an undersized PAT section declares no program"
    );
}

// Mutation-gap hardening (mux-ts pass): buffer-cap constants are read by
// tests only through their own symbol, so a mutated arithmetic
// expression would still pass. Pin them against a literal instead.
#[test]
fn buffer_cap_constants_have_the_documented_values() {
    assert_eq!(PES_BUFFER_INIT_CAP, 16 * 1024);
    assert_eq!(MAX_PES_BUFFER, 64 * 1024 * 1024);
    assert_eq!(MAX_PES_BUFFER_TOTAL, 512 * 1024 * 1024);
}

// `ts_payload_base` must reject an AF that consumes the whole 184-byte
// payload (af_len == 183, base == 192), leaving no pointer_field byte —
// admitting it would index-panic the next line on disc-derived data.
#[test]
fn ts_payload_base_rejects_af_that_consumes_the_whole_payload() {
    let mut pkt = vec![0u8; BD_SOURCE_PACKET_BYTES];
    pkt[7] = 0x30; // AFC 0b11 in the TS-header byte at pkt[7] (4+3)
    pkt[8] = 183; // af_len: base = 9 + 183 = 192, exactly BD_SOURCE_PACKET_BYTES
    assert_eq!(
        ts_payload_base(&pkt),
        None,
        "an AF that fills the whole payload area leaves no pointer_field byte"
    );
    // One less: base = 191, still inside the packet — must be accepted.
    pkt[8] = 182;
    assert_eq!(ts_payload_base(&pkt), Some(191));
}

// The NULL_PID concealment marker requires a non-zero af_len before reading
// ts[5] as the discontinuity_indicator byte: at af_len == 0 there is no AF
// flags byte, so a crafted high-bit payload byte there must not trip it.
#[test]
fn null_pid_marker_requires_nonzero_af_len_to_read_discontinuity_byte() {
    let pid = 0x1011;
    let mut demux = TsDemuxer::new(&[pid]);

    let mut start = vec![0x00, 0x00, 0x01, 0xE0, 0x00, 0x00, 0x80, 0x00, 0x00];
    start.extend_from_slice(b"AAAA");
    demux.feed(&ts_payload_packet(pid, true, 0, &start));

    // NULL_PID (0x1FFF), AFC = 0b11, af_len = 0: ts[5] (packet index 9)
    // is ordinary payload, crafted here to look like a set
    // discontinuity_indicator bit.
    let mut null_pkt = vec![0u8; BD_SOURCE_PACKET_BYTES];
    null_pkt[4] = SYNC_BYTE;
    null_pkt[5] = 0x1F;
    null_pkt[6] = 0xFF;
    null_pkt[7] = 0x30;
    null_pkt[8] = 0; // af_len = 0 — no flags byte exists
    null_pkt[9] = 0x80; // this is payload, not a discontinuity flag
    demux.feed(&null_pkt);

    demux.feed(&ts_payload_packet(pid, false, 1, b"BBBB"));
    let out = demux.flush();
    assert_eq!(
        out.len(),
        1,
        "the open PES must survive an af_len==0 NULL-TS packet unharmed"
    );
    assert_eq!(&out[0].data[..4], b"AAAA");
    assert!(
        !out[0].discontinuity,
        "af_len==0 must not be read as a discontinuity_indicator"
    );
}

// Build a raw BD-TS packet with AFC = 0b11. `af_flags` is `None` for
// af_len == 0 (payload starts right after the length byte) or `Some(byte)`
// for af_len == 1 (that byte is the AF flags byte, payload follows).
fn ts_af_packet(pid: u16, pusi: bool, cc: u8, af_flags: Option<u8>, payload: &[u8]) -> Vec<u8> {
    let mut pkt = vec![0u8; BD_SOURCE_PACKET_BYTES];
    pkt[4] = SYNC_BYTE;
    pkt[5] = ((pid >> 8) as u8) & 0x1F;
    if pusi {
        pkt[5] |= 0x40;
    }
    pkt[6] = (pid & 0xFF) as u8;
    pkt[7] = 0x30 | (cc & 0x0F);
    match af_flags {
        None => {
            pkt[8] = 0;
            let n = payload.len().min(183);
            pkt[9..9 + n].copy_from_slice(&payload[..n]);
        }
        Some(flags) => {
            pkt[8] = 1;
            pkt[9] = flags;
            let n = payload.len().min(182);
            pkt[10..10 + n].copy_from_slice(&payload[..n]);
        }
    }
    pkt
}

// Same guard as the NULL_PID marker applies to the per-PID
// `discontinuity_flag`: af_len == 0 must never be read as a set
// discontinuity_indicator even when the payload byte has the high bit set.
#[test]
fn discontinuity_flag_requires_nonzero_af_len() {
    let pid = 0x1011;
    let mut demux = TsDemuxer::new(&[pid]);

    let mut start = vec![0x00, 0x00, 0x01, 0xE0, 0x00, 0x00, 0x80, 0x00, 0x00];
    start.extend_from_slice(b"AAAA");
    demux.feed(&ts_payload_packet(pid, true, 0, &start));

    // Continuation: AFC 0b11, af_len == 0, cc sequential (no CC gap).
    // The payload's first byte (0x80) must NOT be read as a
    // discontinuity_indicator.
    demux.feed(&ts_af_packet(pid, false, 1, None, &[0x80, 0x11, 0x22]));
    let out = demux.flush();
    assert_eq!(
        out.len(),
        1,
        "af_len==0 must not falsely trigger a continuity break"
    );
    assert_eq!(&out[0].data[..4], b"AAAA");
    assert!(!out[0].discontinuity);
}

// The discontinuity_indicator alone announces a new time base (H.222.0 2.4.3.5): with the
// counter in step nothing was lost. With a counter jump it is still a gap.
#[test]
fn discontinuity_flag_honours_a_real_af_indicator() {
    let pid = 0x1011;
    for (cc, lost) in [(1u8, false), (7, true)] {
        let mut demux = TsDemuxer::new(&[pid]);
        let mut out = demux.feed(&ts_payload_packet(pid, true, 0, &pes_start(b"AAAA")));
        out.extend(demux.feed(&ts_af_packet(pid, false, cc, Some(0x80), b"XXXX")));
        out.extend(demux.feed(&ts_payload_packet(pid, true, cc + 1, &pes_start(b"CCCC"))));
        out.extend(demux.flush());
        if lost {
            assert_eq!(out.len(), 1, "the partial is dropped");
            assert_eq!(&out[0].data[..4], b"CCCC");
            assert!(out[0].discontinuity);
        } else {
            assert_eq!(out.len(), 2, "both PES come out");
            assert_eq!(&out[0].data[..4], b"AAAA");
            assert!(out[0].data.windows(4).any(|w| w == b"XXXX"));
            assert!(!out[0].discontinuity && !out[1].discontinuity);
        }
    }
}

// A PES header can spill across MORE THAN ONE continuation packet (up to
// 264 bytes). `header_remaining` must decrement by exactly the bytes
// consumed on EACH continuation, or real ES bytes get misattributed.
#[test]
fn header_remaining_decrements_correctly_across_two_continuations() {
    let pid = 0x1011;
    let mut demux = TsDemuxer::new(&[pid]);

    // header_data_length = 255 -> header_len = 9 + 255 = 264.
    // First (PUSI) packet's payload is entirely header: 184 bytes of it.
    // header_remaining after packet 1 = 264 - 184 = 80.
    let mut start = vec![0x00, 0x00, 0x01, 0xE0, 0x00, 0x00, 0x80, 0x00, 255];
    start.extend(std::iter::repeat_n(0xAAu8, 175)); // 9 + 175 = 184
    demux.feed(&ts_payload_packet(pid, true, 0, &start));

    // Continuation 1: 80 more header-spillover bytes, then 104 bytes of
    // real ES. header_remaining must land at exactly 0 afterwards.
    let mut cont1 = vec![0xAAu8; 80];
    let es1: Vec<u8> = (0u8..104).collect();
    cont1.extend_from_slice(&es1);
    demux.feed(&ts_payload_packet(pid, false, 1, &cont1));

    // Continuation 2: header_remaining is (correctly) already 0, so this
    // ENTIRE 184-byte payload must be real ES — none of it skipped as
    // leftover header.
    let es2: Vec<u8> = (0u8..184).collect();
    demux.feed(&ts_payload_packet(pid, false, 2, &es2));

    let out = demux.flush();
    assert_eq!(out.len(), 1);
    let mut expected = es1.clone();
    expected.extend_from_slice(&es2);
    assert_eq!(
        out[0].data, expected,
        "every post-header byte from both continuations must survive, \
             in order, with none mistaken for header spillover"
    );
}

// ES_info_length is 12 bits: a high nibble of 1 skips 256 descriptor bytes, so an entry-shaped
// run inside them is descriptor data, not a stream.
#[test]
fn scan_streams_honours_the_high_nibble_of_es_info_length() {
    use crate::disc::Stream;
    let pmt_pid = 0x0100;
    let mut pmt = pmt_packet(pmt_pid, &[(0x1B, 0x1011), (0x81, 0x1100)]);
    // Packet = 4-byte timecode + 4-byte TS header + pointer_field + table: the first entry
    // starts 12 bytes into the table, its ES_info_length 3 bytes after that.
    let first = 8 + 1 + 12;
    pmt[first + 3] = 0xF1;
    let mut data = pat_packet(pmt_pid);
    data.extend(pmt);
    data.extend(pat_packet(pmt_pid));
    let streams = scan_streams(&data).expect("PMT should parse");
    assert!(
        streams
            .iter()
            .any(|s| matches!(s, Stream::Video(v) if v.pid == 0x1011))
    );
    assert!(
        !streams
            .iter()
            .any(|s| matches!(s, Stream::Audio(a) if a.pid == 0x1100)),
        "the second entry sits inside the first's descriptors"
    );
}

// A PID's next PES buffer is sized from its recent PES (no doubling copies for a video AU,
// no 16 KiB per small audio PES), decays after a large one, and never passes the cap.
#[test]
fn pes_buffer_capacity_follows_the_pid_s_recent_pes_sizes() {
    let mut a = PesAssembler::new(0x1011, 64 * 1024 * 1024);
    assert_eq!(a.next_capacity(100_000), 125_000);
    assert!(
        a.next_capacity(1_000) >= 100_000,
        "a small PES keeps most of the peak"
    );
    for _ in 0..80 {
        a.next_capacity(2_000);
    }
    assert_eq!(
        a.next_capacity(2_000),
        2_500,
        "the peak decays to the PID's own size"
    );
    assert_eq!(a.next_capacity(10), 1_750 + 1_750 / 4);
    assert!(PesAssembler::new(1, 1 << 20).next_capacity(10) == PES_BUFFER_MIN_CAP);
    assert_eq!(a.next_capacity(50_000_000), PES_BUFFER_HINT_MAX);
    let mut small = PesAssembler::new(0x1100, 4096);
    assert_eq!(
        small.next_capacity(1_000_000),
        4096,
        "bounded by the PID's cap"
    );

    // Through the demuxer: the buffer after a completed PES already holds the next AU.
    let pid = 0x1011;
    let mut demux = TsDemuxer::new(&[pid]);
    let mut data = Vec::new();
    for es_len in [60_000usize, 60_000] {
        let mut pes = pes_start(&[]);
        pes.extend((0..es_len).map(|i| i as u8));
        for (i, chunk) in pes.chunks(184).enumerate() {
            data.extend(es_packet_exact(pid, i == 0, chunk));
        }
    }
    // Up to the second PES's first packet: its buffer is allocated and all but empty.
    let second = data.len() / 2 + BD_SOURCE_PACKET_BYTES;
    let out = demux.feed(&data[..second]);
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].data.len(), 60_000);
    let next = &demux.assemblers[0].buffer;
    assert!(next.len() < 200, "{} bytes of the second PES", next.len());
    assert!(next.capacity() >= 60_000, "{}", next.capacity());
    assert!(demux.feed(&data[second..]).is_empty());
    assert_eq!(demux.flush()[0].data, out[0].data);
}

// A blanked stretch of 32 packets is two whole counter cycles: the next packet is in step,
// yet the open picture lost its middle.
#[test]
fn a_hole_of_a_whole_counter_cycle_drops_the_open_frame() {
    let pid = 0x1011;
    let mut demux = TsDemuxer::new(&[pid]);
    let mut data = ts_payload_packet(pid, true, 0, &pes_start(&[b'A'; 175]));
    data.extend(vec![0u8; 32 * BD_SOURCE_PACKET_BYTES]);
    data.extend(ts_payload_packet(pid, false, 1, &[b'B'; 184]));
    data.extend(ts_payload_packet(pid, true, 2, &pes_start(b"CCCC")));
    let mut out = demux.feed(&data);
    out.extend(demux.flush());
    assert_eq!(out.len(), 1, "the holed picture is not emitted");
    assert_eq!(&out[0].data[..4], b"CCCC");
    assert!(out[0].discontinuity);
}

// The tail of a picture is lost: the gap only shows on the next PUSI.
#[test]
fn a_pes_short_of_its_length_before_a_gap_is_dropped() {
    let pid = 0x1011;
    let mut demux = TsDemuxer::new(&[pid]);
    let mut start = vec![0x00, 0x00, 0x01, 0xE0, 0x03, 0xE8, 0x80, 0x00, 0x00];
    start.extend_from_slice(b"AAAA");
    let mut out = demux.feed(&ts_payload_packet(pid, true, 0, &start));
    out.extend(demux.feed(&ts_payload_packet(pid, true, 5, &pes_start(b"CCCC"))));
    out.extend(demux.flush());
    assert_eq!(out.len(), 1, "the truncated picture is not emitted");
    assert_eq!(&out[0].data[..4], b"CCCC");
    assert!(out[0].discontinuity);
}

// A VC-1 picture travels on the extended stream_id with its length stated.
#[test]
fn a_vc1_picture_short_of_its_length_before_a_gap_is_dropped() {
    let pid = 0x1011;
    let mut demux = TsDemuxer::new(&[pid]);
    let mut start = vec![
        0x00, 0x00, 0x01, 0xFD, 0x03, 0xE8, 0x80, 0x01, 0x03, 0x0F, 0x81, 0x55,
    ];
    start.extend_from_slice(b"AAAA");
    let mut out = demux.feed(&ts_payload_packet(pid, true, 0, &start));
    out.extend(demux.feed(&ts_payload_packet(pid, true, 5, &pes_start(b"CCCC"))));
    out.extend(demux.flush());
    assert_eq!(out.len(), 1, "the truncated picture is not emitted");
    assert_eq!(&out[0].data[..4], b"CCCC");
    assert!(out[0].discontinuity);
}

// TrueHD and DTS-HD share the extended stream_id: a short PES of theirs is still audio.
#[test]
fn extended_audio_short_of_its_length_before_a_gap_is_kept() {
    let pid = 0x1100;
    let mut demux = TsDemuxer::new(&[pid]);
    let mut start = vec![
        0x00, 0x00, 0x01, 0xFD, 0x03, 0xE8, 0x80, 0x01, 0x03, 0x0F, 0x81, 0x72,
    ];
    start.extend_from_slice(b"AAAA");
    let mut out = demux.feed(&ts_payload_packet(pid, true, 0, &start));
    out.extend(demux.feed(&ts_payload_packet(pid, true, 5, &pes_start(b"CCCC"))));
    out.extend(demux.flush());
    assert_eq!(out.len(), 2);
    assert_eq!(&out[0].data[..4], b"AAAA");
}

#[test]
fn an_mvc_dependent_view_is_scanned_as_one() {
    let mut data = pat_packet(0x0100);
    data.extend(pmt_packet(0x0100, &[(0x1B, 0x1011), (0x20, 0x1012)]));
    data.extend(pat_packet(0x0100));
    let streams = scan_streams(&data).expect("streams");
    let crate::disc::Stream::Video(v) = &streams[1] else {
        panic!("video expected: {:?}", streams[1]);
    };
    assert!(v.is_mvc_dependent() && v.secondary);
}

#[test]
fn secondary_audio_types_are_scanned_as_secondary() {
    let mut data = pat_packet(0x0100);
    let entries = [(0x81, 0x1100), (0xA1, 0x1A00), (0xA2, 0x1A01)];
    data.extend(pmt_packet(0x0100, &entries));
    data.extend(pat_packet(0x0100));
    let secondary: Vec<bool> = scan_streams(&data)
        .expect("streams")
        .iter()
        .map(|s| matches!(s, crate::disc::Stream::Audio(a) if a.secondary))
        .collect();
    assert_eq!(secondary, vec![false, true, true]);
}

#[test]
fn mpeg1_video_is_listed() {
    let mut data = pat_packet(0x0100);
    data.extend(pmt_packet(0x0100, &[(0x01, 0x1011)]));
    data.extend(pat_packet(0x0100));
    let streams = scan_streams(&data).unwrap_or_default();
    assert!(
        matches!(&streams[..], [crate::disc::Stream::Video(v)] if v.codec == crate::disc::Codec::Mpeg1),
        "{streams:?}"
    );
}

// `pat_packet` and `pmt_packet` carry a dummy CRC_32, so both sections are fallbacks.
#[test]
fn an_unchecked_psi_section_is_reported() {
    let mut data = pat_packet(0x0100);
    data.extend(pmt_packet(0x0100, &[(0x1B, 0x1011)]));
    data.extend(pat_packet(0x0100));
    let (_, events) = crate::testlog::capture(|| scan_streams(&data));
    let tables: Vec<&str> = events
        .iter()
        .filter(|e| e.level == tracing::Level::WARN)
        .filter_map(|e| e.field("table_id"))
        .collect();
    assert_eq!(tables, vec!["0", "2"]);
}

// A PES whose header never completed is lost: the one after it is flagged.
#[test]
fn a_pes_whose_header_never_completed_flags_the_next() {
    let pid = 0x1011;
    let mut demux = TsDemuxer::new(&[pid]);
    let mut out = demux.feed(&es_packet_exact(pid, true, &[0x00, 0x00, 0x01, 0xE0]));
    out.extend(demux.feed(&es_packet_exact(pid, true, &pes_start(b"CCCC"))));
    out.extend(demux.flush());
    assert_eq!(out.len(), 1);
    assert!(out[0].discontinuity);
}

// Stuffing with no optional field ends a PES, so a picture that finished just before a
// hole is whole.
#[test]
fn a_stuffed_picture_ahead_of_a_hole_is_kept() {
    let pid = 0x1011;
    let mut demux = TsDemuxer::new(&[pid]);
    let mut data = es_packet_exact(pid, true, &pes_start(b"AAAA"));
    data.extend(vec![0u8; 32 * BD_SOURCE_PACKET_BYTES]);
    data.extend(es_packet_exact(pid, true, &pes_start(b"CCCC")));
    // Make the second packet's counter the next one after the first.
    let second = data.len() - BD_SOURCE_PACKET_BYTES;
    data[second + 7] = (data[second + 7] & 0xF0) | ((data[7] + 1) & 0x0F);
    let mut out = demux.feed(&data);
    out.extend(demux.flush());
    assert_eq!(out.len(), 2, "both pictures come out");
    assert_eq!(out[0].data, b"AAAA");
}

// A short audio PES can hold whole frames: it is passed on and the next one flagged.
#[test]
fn a_short_audio_pes_before_a_gap_is_still_emitted() {
    let pid = 0x1100;
    let mut demux = TsDemuxer::new(&[pid]);
    let mut start = vec![0x00, 0x00, 0x01, 0xBD, 0x03, 0xE8, 0x80, 0x00, 0x00];
    start.extend_from_slice(b"AAAA");
    let mut out = demux.feed(&ts_payload_packet(pid, true, 0, &start));
    out.extend(demux.feed(&ts_payload_packet(pid, true, 5, &pes_start(b"CCCC"))));
    out.extend(demux.flush());
    assert_eq!(out.len(), 2);
    assert!(!out[0].discontinuity && out[1].discontinuity);
}

#[test]
fn a_bounded_pes_intact_across_a_hole_is_kept() {
    let pid = 0x1011;
    let mut demux = TsDemuxer::new(&[pid]);
    // 175 ES bytes here and 184 in the continuation, both declared.
    let len = (3 + 175 + 184u16).to_be_bytes();
    let mut start = vec![0x00, 0x00, 0x01, 0xE0, len[0], len[1], 0x80, 0x00, 0x00];
    start.extend_from_slice(&[b'A'; 175]);
    let mut data = ts_payload_packet(pid, true, 0, &start);
    data.extend(vec![0u8; 32 * BD_SOURCE_PACKET_BYTES]);
    data.extend(ts_payload_packet(pid, false, 1, &[b'B'; 184]));
    let mut out = demux.feed(&data);
    out.extend(demux.flush());
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].data.len(), 175 + 184);
    assert!(!out[0].discontinuity);
}

fn assert_one_video_on_1011(data: &[u8]) {
    use crate::disc::Stream;
    let streams = scan_streams(data).expect("the tables are found");
    assert_eq!(streams.len(), 1);
    assert!(matches!(&streams[0], Stream::Video(v) if v.pid == 0x1011));
}

// A private section: table_id 0x40, five bytes of body.
const FOREIGN_SECTION: [u8; 8] = [0x40, 0x30, 0x05, 0x01, 0x02, 0x03, 0x04, 0x05];

#[test]
fn a_pmt_behind_another_section_is_found() {
    let pmt = pmt_section(&[(0x1B, 0x1011)]);
    let mut body = [0xFFu8; 184];
    body[0] = 0x00; // pointer_field
    body[1..9].copy_from_slice(&FOREIGN_SECTION);
    body[9..9 + pmt.len()].copy_from_slice(&pmt);
    let mut data = pat_packet(0x0100);
    data.extend(bdts_packet(body, 0x0100, true));
    assert_one_video_on_1011(&data);
}

#[test]
fn a_pmt_header_split_across_packets_is_found() {
    let pmt = pmt_section(&[(0x1B, 0x1011)]);
    let mut head = [0xFFu8; 184];
    head[0] = 181; // pointer_field: two bytes of the PMT fit
    head[182..].copy_from_slice(&pmt[..2]);
    let mut tail = [0xFFu8; 184];
    tail[..pmt.len() - 2].copy_from_slice(&pmt[2..]);
    let mut data = pat_packet(0x0100);
    data.extend(bdts_packet(head, 0x0100, true));
    data.extend(bdts_packet(tail, 0x0100, false));
    assert_one_video_on_1011(&data);
}

// BD-ROM's secondary video PIDs (0x1B00-0x1B1F) beside a primary video.
#[test]
fn a_picture_in_picture_video_is_secondary() {
    let mut data = pat_packet(0x0100);
    data.extend(pmt_packet(0x0100, &[(0x1B, 0x1011), (0x1B, 0x1B00)]));
    assert_eq!(secondary_flags(&data), vec![false, true]);
}

fn secondary_flags(data: &[u8]) -> Vec<bool> {
    scan_streams(data)
        .expect("the PMT parses")
        .iter()
        .filter_map(|s| match s {
            crate::disc::Stream::Video(v) => Some(v.secondary),
            _ => None,
        })
        .collect()
}

// A PAT or PMT packet on `pid` rewritten to continuity_counter 0.
fn cc_zero(mut pkt: Vec<u8>) -> Vec<u8> {
    pkt[7] &= 0xF0;
    pkt
}

// A muxer that never advances the counter: the damaged first copy runs past its packet.
#[test]
fn a_damaged_pat_does_not_hide_later_copies_with_the_same_counter() {
    let mut body = [0xFFu8; 184];
    body[..4].copy_from_slice(&[0x00, 0x40, 0x3F, 0xFF]);
    let mut data = cc_zero(bdts_packet(body, 0, true));
    data.extend(cc_zero(pat_packet(0x0100)));
    data.extend(cc_zero(pat_packet(0x0100)));
    data.extend(cc_zero(pmt_packet(0x0100, &[(0x1B, 0x1011)])));
    assert_one_video_on_1011(&data);
}

// Zeros after a section parse as 3-byte PAT sections, which must not shut out the real one.
#[test]
fn zero_stuffing_is_not_taken_for_a_pat() {
    let mut body = [0u8; 184];
    body[1..9].copy_from_slice(&FOREIGN_SECTION);
    let mut data = bdts_packet(body, 0, true);
    data.extend(pat_packet(0x0100));
    data.extend(pmt_packet(0x0100, &[(0x1B, 0x1011)]));
    assert_one_video_on_1011(&data);
}

#[test]
fn a_lone_video_on_a_picture_in_picture_pid_stays_primary() {
    let mut data = pat_packet(0x0100);
    data.extend(pmt_packet(0x0100, &[(0x1B, 0x1B00)]));
    assert_eq!(secondary_flags(&data), vec![false]);
}

// A bounded audio PES joined across a whole counter cycle stays in step but short.
#[test]
fn an_audio_pes_joined_across_a_hidden_hole_is_dropped() {
    let pid = 0x1100;
    let len = (3 + 175 + 33 * 184u16).to_be_bytes();
    let mut start = vec![0x00, 0x00, 0x01, 0xBD, len[0], len[1], 0x80, 0x00, 0x00];
    start.extend_from_slice(&[b'A'; 175]);
    let mut data = ts_payload_packet(pid, true, 0, &start);
    data.extend(vec![0u8; 32 * BD_SOURCE_PACKET_BYTES]);
    data.extend(ts_payload_packet(pid, false, 1, &[b'B'; 184]));
    data.extend(ts_payload_packet(pid, true, 2, &pes_start(b"CCCC")));
    let mut demux = TsDemuxer::new(&[pid]);
    let mut out = demux.feed(&data);
    out.extend(demux.flush());
    assert_eq!(out.len(), 1, "{out:?}");
    assert_eq!(&out[0].data[..4], b"CCCC");
    assert!(out[0].discontinuity);
}

// The first payload ends with the PTS and DTS; the extension that says VC-1 follows.
#[test]
fn a_vc1_header_split_before_its_extension_is_still_video() {
    let pid = 0x1011;
    let mut demux = TsDemuxer::new(&[pid]);
    let mut pes = vec![0x00, 0x00, 0x01, 0xFD, 0x03, 0xE8, 0x80, 0xC1, 0x0D];
    pes.extend_from_slice(&[0x31, 0x00, 0x01, 0x00, 0x01]);
    pes.extend_from_slice(&[0x11, 0x00, 0x01, 0x00, 0x01]);
    pes.extend_from_slice(&[0x0F, 0x81, 0x55]);
    pes.extend_from_slice(b"AAAA");
    // An adaptation field leaves the first packet 19 payload bytes.
    let head = 19;
    let mut first = ts_payload_packet(pid, true, 0, &[]);
    let at = BD_SOURCE_PACKET_BYTES - head;
    first[7] = 0x30;
    first[8] = (at - 9) as u8;
    first[9] = 0x00;
    first[10..at].fill(0xFF);
    first[at..].copy_from_slice(&pes[..head]);
    let mut out = demux.feed(&first);
    out.extend(demux.feed(&ts_payload_packet(pid, false, 1, &pes[head..])));
    out.extend(demux.feed(&ts_payload_packet(pid, true, 5, &pes_start(b"CCCC"))));
    out.extend(demux.flush());
    assert_eq!(out.len(), 1, "the truncated picture is not emitted");
    assert_eq!(&out[0].data[..4], b"CCCC");
    assert!(out[0].discontinuity);
}

// A picture that declared more than arrived, with the stretch behind it unreadable to the end.
#[test]
fn a_picture_cut_by_a_hole_at_the_end_is_dropped() {
    let pid = 0x1011;
    let run = |declared: u16, es: &[u8], zeros: usize| {
        let mut start = vec![0x00, 0x00, 0x01, 0xE0];
        start.extend_from_slice(&declared.to_be_bytes());
        start.extend_from_slice(&[0x80, 0x00, 0x00]);
        start.extend_from_slice(es);
        let mut data = ts_payload_packet(pid, true, 0, &start);
        data.extend(vec![0u8; zeros * BD_SOURCE_PACKET_BYTES]);
        let mut demux = TsDemuxer::new(&[pid]);
        let mut out = demux.feed(&data);
        out.extend(demux.flush());
        out
    };
    assert_eq!(run(1000, b"AAAA", 32).len(), 0, "cut by the hole");
    assert_eq!(run(1000, b"AAAA", 0).len(), 1, "no hole");
    let whole = run(3 + 175, &[b'A'; 175], 32);
    assert_eq!(whole.len(), 1, "complete before the hole");
    assert_eq!(whole[0].data.len(), 175);
}

#[test]
fn an_unbounded_picture_cut_by_a_hole_at_the_end_is_dropped() {
    let pid = 0x1011;
    let run = |packet: Vec<u8>, zeros: usize| {
        let mut data = packet;
        data.extend(vec![0u8; zeros * BD_SOURCE_PACKET_BYTES]);
        let mut demux = TsDemuxer::new(&[pid]);
        let mut out = demux.feed(&data);
        out.extend(demux.flush());
        out.len()
    };
    let full = || ts_payload_packet(pid, true, 0, &pes_start(&[b'A'; 175]));
    assert_eq!(run(full(), 32), 0, "cut by the hole");
    assert_eq!(run(full(), 0), 1, "no hole");
    let stuffed = es_packet_exact(pid, true, &pes_start(b"AAAA"));
    assert_eq!(run(stuffed, 32), 1, "the stuffing says it ended");
}

// An adaptation field of one flags byte with no flag set is stuffing: the PES ended there.
#[test]
fn a_picture_ended_by_two_stuffing_bytes_ahead_of_a_hole_is_kept() {
    let pid = 0x1011;
    for (flags, kept) in [(0x00, 2), (0x40, 1)] {
        let mut data = ts_af_packet(pid, true, 0, Some(flags), &pes_start(&[b'A'; 173]));
        data.extend(vec![0u8; 4 * BD_SOURCE_PACKET_BYTES]);
        data.extend(ts_payload_packet(pid, true, 5, &pes_start(b"CCCC")));
        let mut demux = TsDemuxer::new(&[pid]);
        let mut out = demux.feed(&data);
        out.extend(demux.flush());
        assert_eq!(out.len(), kept, "flags {flags:#04x}");
    }
}

// A PES proven whole before a loss is seen is not in that loss.
#[test]
fn a_whole_pes_ahead_of_a_lost_start_is_kept() {
    type Row = (Vec<u8>, Option<Vec<u8>>);
    let pid = 0x1011;
    let cc = |mut pkt: Vec<u8>, cc: u8| {
        pkt[7] = (pkt[7] & 0xF0) | cc;
        pkt
    };
    let exact = |payload: &[u8], n: u8| cc(es_packet_exact(pid, true, payload), n);
    let declared = |len: u8| {
        let mut pes = vec![0, 0, 1, 0xE0, 0, len, 0x80, 0, 0];
        pes.extend([b'A'; 175]);
        ts_payload_packet(pid, true, 0, &pes)
    };
    let mut bounded = vec![0, 0, 1, 0xBD, 0, 7, 0x80, 0, 0];
    bounded.extend_from_slice(b"AAAA");
    // The first PES, and its data when it must come out.
    let firsts: [Row; 5] = [
        (exact(&bounded, 0), Some(b"AAAA".to_vec())),
        (exact(&pes_start(b"AAAA"), 0), Some(b"AAAA".to_vec())),
        (declared(178), Some(vec![b'A'; 175])),
        // Controls: no length and not stuffed, and short of its length.
        (
            ts_payload_packet(pid, true, 0, &pes_start(&[b'A'; 175])),
            None,
        ),
        (declared(188), None),
    ];
    for (row, (first, kept)) in firsts.into_iter().enumerate() {
        let mut errored = ts_payload_packet(pid, false, 1, &[b'B'; 184]);
        errored[5] |= 0x80;
        // The loss, and the counter of the start behind it.
        let losses = [
            (ts_payload_packet(pid, false, 2, &[b'B'; 184]), 3),
            (errored, 2),
            (null_marker_packet(), 1),
        ];
        for (loss, (damage, next)) in losses.into_iter().enumerate() {
            let mut demux = TsDemuxer::new(&[pid]);
            let mut out = demux.feed(&first);
            out.extend(demux.feed(&damage));
            out.extend(demux.feed(&exact(&pes_start(b"CCCC"), next)));
            out.extend(demux.flush());
            let want: Vec<(Vec<u8>, bool)> = (kept.clone().map(|d| (d, false)).into_iter())
                .chain([(b"CCCC".to_vec(), true)])
                .collect();
            let got: Vec<(Vec<u8>, bool)> = (out.into_iter())
                .map(|p| (p.data, p.discontinuity))
                .collect();
            assert_eq!(got, want, "first {row}, loss {loss}");
        }
    }
}

// An input that ends inside a packet lost that packet, and the picture it was part of.
#[test]
fn a_picture_cut_inside_a_packet_at_the_end_is_dropped() {
    type Row = (Vec<u8>, Vec<u8>, bool, usize);
    let pid = 0x1011;
    let full = ts_payload_packet(pid, true, 0, &pes_start(&[b'A'; 175]));
    let stuffed = es_packet_exact(pid, true, &pes_start(b"AAAA"));
    let cut = ts_payload_packet(pid, false, 1, &[b'B'; 184])[..100].to_vec();
    // First packet, what follows it, read by the mux, PES that come out.
    let rows: [Row; 5] = [
        (full.clone(), cut.clone(), true, 0),
        (full.clone(), Vec::new(), true, 1),
        (full.clone(), vec![0; 100], true, 1),
        (stuffed, cut.clone(), true, 1),
        // A probe stops anywhere: nothing is cut.
        (full, cut, false, 1),
    ];
    for (row, (first, rest, mux, want)) in rows.into_iter().enumerate() {
        let data = [first, rest].concat();
        let mut demux = TsDemuxer::new(&[pid]);
        let mut out = match mux {
            true => demux.feed_at(0, &data),
            false => demux.feed(&data),
        };
        let (tail, events) = crate::testlog::capture(|| demux.flush());
        out.extend(tail);
        assert_eq!(out.len(), want, "row {row}");
        let warned = (events.iter())
            .any(|e| e.level == tracing::Level::WARN && e.message().contains("lost its tail"));
        assert_eq!(warned, want == 0, "row {row}");
    }
}

#[test]
fn a_pes_cut_in_its_header_at_the_end_is_reported() {
    let pid = 0x1011;
    let mut demux = TsDemuxer::new(&[pid]);
    let packet = es_packet_exact(pid, true, &[0, 0, 1, 0xE0]);
    assert!(demux.feed_at(0, &packet).is_empty());
    let (out, events) = crate::testlog::capture(|| demux.flush());
    assert!(out.is_empty());
    let warned = (events.iter())
        .filter(|e| e.level == tracing::Level::WARN && e.message().contains("cut in its header"))
        .count();
    assert_eq!(warned, 1);
}

// A file ends where its last PES should: one short of its stated length was cut. A disc
// title's end is no such proof.
#[test]
fn a_pes_short_of_its_stated_length_at_the_end_is_counted() {
    for (id, declared, file, want) in [
        (0xE0u8, 1000u16, true, (0usize, 1u64)),
        (0xE0, 178, true, (1, 0)),
        (0xE0, 0, true, (1, 0)),
        (0xBD, 1000, true, (1, 1)),
        (0xE0, 1000, false, (1, 0)),
        (0xBD, 1000, false, (1, 0)),
    ] {
        let len = declared.to_be_bytes();
        let mut pes = vec![0, 0, 1, id, len[0], len[1], 0x80, 0, 0];
        pes.extend_from_slice(&[0x5A; 175]);
        let pid = 0x1011;
        let mut demux = TsDemuxer::new(&[pid]);
        if file {
            demux.ends_with_file();
        }
        let mut out = demux.feed_at(0, &ts_payload_packet(pid, true, 0, &pes));
        out.extend(demux.flush());
        let lost = demux
            .lost_packets()
            .load(std::sync::atomic::Ordering::Relaxed);
        assert_eq!((out.len(), lost), want, "id {id:#x}, {declared}, {file}");
    }
    // A probe stops anywhere.
    let mut pes = vec![0, 0, 1, 0xE0, 0x03, 0xE8, 0x80, 0, 0];
    pes.extend_from_slice(&[0x5A; 175]);
    let mut demux = TsDemuxer::new(&[0x1011]);
    demux.ends_with_file();
    let mut out = demux.feed(&ts_payload_packet(0x1011, true, 0, &pes));
    out.extend(demux.flush());
    let lost = demux.lost_packets();
    assert_eq!(out.len(), 1);
    assert_eq!(lost.load(std::sync::atomic::Ordering::Relaxed), 0);
}
