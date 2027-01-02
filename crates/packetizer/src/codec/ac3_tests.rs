use super::*;
use crate::test_util::pes_packet;

fn make_ac3_frame(fscod: u8, frmsizecod: u8) -> Vec<u8> {
    let size = AC3_FRAME_SIZES[frmsizecod as usize][fscod as usize] * 2;
    let mut frame = vec![0u8; size];
    frame[0] = 0x0B;
    frame[1] = 0x77;
    frame[4] = (fscod << 6) | frmsizecod;
    frame[5] = 0x08 << 3; // bsid = 8 (AC-3)
    finalize_ac3_crc(&mut frame);
    frame
}

// Sets the trailing CRC word so the frame's [2..] residue is zero (passes
// the decodability gate); leaves the crc1 field (bytes 2-3) untouched.
fn finalize_ac3_crc(frame: &mut [u8]) {
    let n = frame.len();
    if n < 4 {
        return;
    }
    let c = crc16_ansi(&frame[2..n - 2]);
    frame[n - 2] = (c >> 8) as u8;
    frame[n - 1] = (c & 0xFF) as u8;
}

#[test]
fn parse_empty_pes() {
    let mut parser = Ac3Parser::new();
    let pes = pes_packet(0, None, vec![]);
    assert!(parser.parse(&pes).is_empty());
}

#[test]
fn discontinuity_drops_truncated_partial() {
    // A partial frame is buffered, then a discontinuity-marked PES brings a
    // fresh complete frame. The partial must be DROPPED, not spliced, or the
    // parser emits one corrupt frame from [stale partial | head of fresh].
    let mut parser = Ac3Parser::new();
    let frame_data = make_ac3_frame(0, 2); // 160 bytes, starts with 0x0B77

    // First PES: only the first half of a frame (no boundary marker).
    let pes1 = pes_packet(0, Some(90000), frame_data[..80].to_vec());
    assert!(
        parser.parse(&pes1).is_empty(),
        "partial frame should not emit"
    );

    // Concealed gap: a fresh whole frame, marked discontinuity.
    let fresh = make_ac3_frame(0, 2);
    let pes2 = Packet {
        discontinuity: true,
        ..pes_packet(0, Some(99000), fresh.clone())
    };
    let frames = parser.parse(&pes2);
    assert_eq!(frames.len(), 1, "exactly one clean frame across the gap");
    assert_eq!(
        frames[0].data, fresh,
        "emitted frame is the fresh post-gap frame, not a spliced partial"
    );
    assert_eq!(frames[0].pts_ns, pts_to_ns(99_000));
    assert_eq!(parser.tally.dropped_frames(), 0, "cut by the gap, no fault");
    assert_eq!(parser.lost_units(), 0);
}

#[test]
fn empty_discontinuity_pes_still_drops_partial() {
    // Defensive ordering: the discontinuity clear runs BEFORE the empty-data
    // guard, so even an empty-payload discontinuity PES drops the stranded
    // partial instead of leaking the signal and splicing on the next PES.
    let mut parser = Ac3Parser::new();
    let frame_data = make_ac3_frame(0, 2); // 160 bytes

    // Partial first half buffered.
    let pes1 = pes_packet(0, Some(90000), frame_data[..80].to_vec());
    assert!(parser.parse(&pes1).is_empty());

    // Empty-payload discontinuity PES: must still clear the partial.
    let gap = Packet {
        discontinuity: true,
        ..pes_packet(0, None, vec![])
    };
    assert!(parser.parse(&gap).is_empty(), "empty PES emits nothing");

    // A fresh whole frame (no discontinuity now): if the partial had leaked,
    // this would splice into a frankenstein; instead it emits cleanly.
    let fresh = make_ac3_frame(0, 2);
    let pes2 = pes_packet(0, Some(99000), fresh.clone());
    let frames = parser.parse(&pes2);
    assert_eq!(frames.len(), 1, "one clean frame, partial was dropped");
    assert_eq!(
        frames[0].data, fresh,
        "no splice — partial did not leak past the empty gap PES"
    );
    assert_eq!(frames[0].pts_ns, pts_to_ns(99_000));
    assert_eq!(parser.tally.dropped_frames(), 0, "cut by the gap, no fault");
    assert_eq!(parser.lost_units(), 0);
}

#[test]
fn sync_word_split_across_pes_is_preserved() {
    // A frame whose 0x0B77 syncword straddles the PES boundary (0x0B at the
    // tail of PES 1, 0x77 at the head of PES 2) must still be emitted whole.
    let mut parser = Ac3Parser::new();
    let frame_data = make_ac3_frame(0, 2); // 160 bytes, starts with 0x0B 0x77

    // PES 1: a complete frame, then a single 0x0B (first half of next sync).
    let mut pes1_data = frame_data.clone();
    pes1_data.push(0x0B);
    let pes1 = pes_packet(0, Some(90000), pes1_data);
    let frames1 = parser.parse(&pes1);
    assert_eq!(frames1.len(), 1, "first complete frame emitted");

    // PES 2: 0x77 (second half of sync) + rest of the second frame.
    let mut pes2_data = vec![0x77];
    pes2_data.extend_from_slice(&frame_data[2..]);
    let pes2 = pes_packet(0, Some(93000), pes2_data);
    let frames2 = parser.parse(&pes2);
    assert_eq!(frames2.len(), 1, "split-sync frame must be recovered");
    assert_eq!(frames2[0].data.len(), 160);
}

#[test]
fn buffer_stays_bounded_across_many_garbage_pes() {
    // The carry-over buffer must never grow without bound: carry-from-`pos`
    // drops pre-sync junk, and a never-completing frame is bounded by the
    // 8192-byte frame cap and the MAX_AC3_BUF resync guard.
    let mut parser = Ac3Parser::new();
    for i in 0..256 {
        // Vary the trailing byte so we also exercise the lone-0x0B retain.
        let mut data = vec![0x55u8; 8192];
        if i % 3 == 0 {
            *data.last_mut().unwrap() = 0x0B;
        }
        let pes = pes_packet(0, None, data);
        let frames = parser.parse(&pes);
        assert!(frames.is_empty());
        assert!(
            parser.acc.len() <= MAX_AC3_BUF,
            "buffer grew to {} (cap {})",
            parser.acc.len(),
            MAX_AC3_BUF
        );
    }
    // After all that garbage the retained tail is at most a single partial
    // syncword byte — never an accumulation of whole PES packets.
    assert!(parser.acc.len() <= 1, "retained {} bytes", parser.acc.len());
}

#[test]
fn flush_emits_complete_buffered_frame_at_eos() {
    // A complete final frame sitting in the carry-over buffer with no
    // following PES must be drained by flush() at EOS.
    let mut parser = Ac3Parser::new();
    let frame_data = make_ac3_frame(0, 2);
    parser.acc.seed(&frame_data.clone());
    parser.flush_pts_ns = pts_to_ns(99000);
    let f = parser.flush();
    assert_eq!(f.len(), 1, "complete buffered frame drained at EOS");
    assert_eq!(f[0].data.len(), 160);
    assert_eq!(f[0].pts_ns, pts_to_ns(99000), "flush uses carried PTS");
    assert!(f[0].duration_ns.is_some(), "flush sets duration");
    assert!(parser.acc.is_empty(), "buffer consumed by flush");
}

#[test]
fn flush_carries_running_pts_from_partial_tail() {
    // After a full frame emits in parse, the partial next frame held in the
    // buffer is timed at the running per-frame PTS; flush completing it must
    // use that, not the original PES base.
    let mut parser = Ac3Parser::new();
    let frame_data = make_ac3_frame(0, 2);
    let mut data = frame_data.clone();
    data.extend_from_slice(&frame_data[..40]); // partial frame 2 held
    let pes = pes_packet(0, Some(90000), data);
    let f = parser.parse(&pes);
    assert_eq!(f.len(), 1, "frame 1 emitted in parse");
    let dur = f[0].duration_ns.unwrap() as i64;
    // The held partial's flush PTS should be base + one frame duration.
    assert_eq!(parser.flush_pts_ns, pts_to_ns(90000) + dur);
}

#[test]
fn flush_drops_partial_tail() {
    // A partial frame (cannot be sized/completed) at EOS is dropped, not
    // emitted truncated.
    let mut parser = Ac3Parser::new();
    let frame_data = make_ac3_frame(0, 2);
    parser.acc.seed(&frame_data[..80]); // half a frame
    assert!(parser.flush().is_empty(), "partial tail dropped");
}

#[test]
fn per_frame_pts_increments_within_one_pes() {
    // Two AC-3 frames in a single PES must get distinct, increasing PTS —
    // one per frame, not the single PES timestamp on both.
    let mut parser = Ac3Parser::new();
    let frame_data = make_ac3_frame(0, 2); // 48kHz, 1536 samples
    let mut data = frame_data.clone();
    data.extend_from_slice(&frame_data);
    let pes = pes_packet(0, Some(90000), data);
    let f = parser.parse(&pes);
    assert_eq!(f.len(), 2);
    assert_eq!(f[0].data.len(), 160);
    assert_eq!(f[0].pts_ns, pts_to_ns(90000), "frame 0 uses PES base PTS");
    // 1536 samples @ 48kHz = 32 ms = 32_000_000 ns.
    let expect = 1536u64 * 1_000_000_000 / 48_000;
    assert_eq!(f[0].duration_ns, Some(expect));
    assert_eq!(
        f[1].pts_ns - f[0].pts_ns,
        expect as i64,
        "frame 1 PTS advances by one frame duration, not equal to frame 0"
    );
}

// One 1536-sample frame (E-AC-3 at fscod 3: fscod2 picks the reduced rate, 6 blocks) per rate
// code. Legacy AC-3 has no fscod2; a reserved code or a short header falls back to 48 kHz.
#[test]
fn frame_duration_follows_the_rate_code() {
    let eac3 = |byte4: u8| vec![0x0B, 0x77, 0x00, 0x00, byte4, 16 << 3];
    let rounded = |rate: u64| (1536 * 1_000_000_000 + rate / 2) / rate;
    for (case, data, ns) in [
        ("AC-3 48 kHz", make_ac3_frame(0, 2), 32_000_000),
        ("AC-3 44.1 kHz", make_ac3_frame(1, 0), rounded(44_100)),
        ("AC-3 32 kHz", make_ac3_frame(2, 0), 48_000_000),
        ("E-AC-3 fscod2 0", eac3(0xC0), 64_000_000),
        ("E-AC-3 fscod2 1", eac3(0xD0), rounded(22_050)),
        ("E-AC-3 fscod2 2", eac3(0xE0), 96_000_000),
        ("E-AC-3 fscod2 3, reserved", eac3(0xF0), 32_000_000),
        (
            "AC-3 fscod 3, reserved",
            vec![0x0B, 0x77, 0, 0, 0xC0, 8 << 3],
            32_000_000,
        ),
        ("short header", vec![0x0B, 0x77, 0x00, 0x00], 32_000_000),
    ] {
        assert_eq!(frame_duration_ns(&data, get_bsid(&data)), ns, "{case}");
    }
}

// Every valid code is in `ac3_frame_sizes_match_the_bit_rate_table`. Reserved fscod 3
// (A/52 §5.4.1.3), reserved codes 38..=63 and a short header size nothing.
#[test]
fn ac3_frame_size_unmappable_is_zero() {
    for data in [
        &[0x0B, 0x77, 0, 0, 0xC0, 0x00][..],
        &[0x0B, 0x77, 0, 0, 0x26, 0x00],
        &[0x0B, 0x77, 0, 0, 0x3F, 0x00],
        &[0x0B, 0x77, 0, 0],
        &[],
    ] {
        assert_eq!(ac3_frame_size(data), 0, "{data:02x?}");
    }
}

// --- E-AC-3 frame sizing (frmsiz field bytes 2-3) ---

// A/52 Annex E: bytes = (frmsiz + 1) * 2, frmsiz = byte2[2:0] << 8 | byte3; the upper 5 bits
// of byte 2 (strmtyp, substreamid) are masked off. Under 4 bytes there is no frmsiz.
#[test]
fn eac3_frame_size_formula() {
    for (data, want) in [
        (&[0x0B, 0x77, 0x07, 0xFF][..], 4096),
        (&[0x0B, 0x77, 0x00, 0x02], 6),
        (&[0x0B, 0x77, 0xFF, 0x00], 1793 * 2),
        (&[0x0B, 0x77, 0x00], 0),
    ] {
        assert_eq!(eac3_frame_size(data), want, "{data:02x?}");
    }
}

// --- get_bsid: byte 5 bits 7..3, the AC-3/E-AC-3 selector ---

// bsid is byte 5 bits 7..3 (A/52 §5.3.2), the low 3 bits ignored; 11 is the first E-AC-3
// value. A 5-byte input has none.
#[test]
fn get_bsid_extracts_bits_7_3() {
    for (byte5, want) in [(0xA8, 21), (0x0F, 1), (10 << 3, 10), (11 << 3, 11)] {
        assert_eq!(
            get_bsid(&[0x0B, 0x77, 0, 0, 0, byte5]),
            want,
            "{byte5:#04x}"
        );
    }
    assert_eq!(get_bsid(&[0x0B, 0x77, 0, 0, 0]), 0);
}

// --- E-AC-3 frame duration: numblkscod table ---

// A/52 Annex E numblkscod (byte4 bits 5-4) gives 1, 2, 3 or 6 blocks of 256 samples. At
// fscod 3 those bits are fscod2 and the count is 6: fscod2 0 is 24 kHz, 64 ms.
#[test]
fn eac3_numblkscod_block_counts() {
    let ns = |samples: u64| (samples * 1_000_000_000 + 24_000) / 48_000;
    for (byte4, want) in [
        (0x00, ns(256)),
        (0x10, ns(512)),
        (0x20, ns(768)),
        (0x30, ns(1536)),
        (0xC0, 64_000_000),
    ] {
        let data = [0x0B, 0x77, 0x00, 0x00, byte4, 0x00];
        assert_eq!(frame_duration_ns(&data, 16), want, "byte4 {byte4:#04x}");
    }
}

// --- frame acceptance / rejection at the size boundaries ---

#[test]
fn eac3_frame_at_min_frame_bytes_passes_sizing_then_crc_gate() {
    // Smallest frame SIZING accepts is MIN_FRAME_BYTES = 6 (frmsiz=2). An
    // all-zero 6-byte frame passes sizing (proven COUNTED as a drop, not
    // size-skipped) but fails CRC; the following real AC-3 frame is emitted.
    let mut parser = Ac3Parser::new();
    // 0x0B 0x77 | byte2=0 byte3=2 (frmsiz=2 → 6 bytes) | byte4=0 | byte5 bsid
    let mut data = vec![0x0B, 0x77, 0x00, 0x02, 0x00, 16 << 3];
    data.extend_from_slice(&make_ac3_frame(0, 2));
    let f = parser.parse(&make_eac3_pes(data));
    assert_eq!(f.len(), 1, "6-byte frame dropped (CRC), real AC-3 emitted");
    assert_eq!(f[0].data.len(), 160, "the surviving frame is the real AC-3");
    assert_eq!(
        parser.tally.dropped_frames(),
        1,
        "the 6-byte frame reached the gate"
    );
}

#[test]
fn eac3_max_frmsiz_frame_within_window_accepted() {
    // E-AC-3 frmsiz is an 11-bit field, so its max value 0x7FF = 2047 →
    // (2048)*2 = 4096 bytes, inside the MIN_FRAME_BYTES..=8192 accept window
    // and, with a valid CRC, must be emitted.
    let mut parser = Ac3Parser::new();
    let mut frame = vec![0u8; 4096];
    frame[0] = 0x0B;
    frame[1] = 0x77;
    frame[2] = 0x07; // frmsiz high
    frame[3] = 0xFF; // frmsiz low → 0x7FF = 2047 → 4096 bytes
    frame[5] = 16 << 3; // bsid 16 (E-AC-3)
    finalize_ac3_crc(&mut frame); // pass the decodability gate
    // Trailing E-AC-3 AU is HELD at end of call (a dependent substream may
    // follow), so it's closed by flush() at EOS, not in-call.
    let mut f = parser.parse(&make_eac3_pes(frame));
    f.extend(parser.flush());
    assert_eq!(f.len(), 1, "4096-byte E-AC-3 frame within window accepted");
    assert_eq!(f[0].data.len(), 4096);
}

#[test]
fn undersized_sync_skips_two_bytes_and_resyncs() {
    // A sync whose decoded size is below MIN_FRAME_BYTES (here an E-AC-3
    // frmsiz=0 → 2-byte "frame") is rejected by skipping exactly 2 bytes
    // past the sync, then resyncing to the next real frame.
    let mut parser = Ac3Parser::new();
    let mut data = vec![0x0B, 0x77, 0x00, 0x00, 0x00, 16 << 3];
    data.extend_from_slice(&make_ac3_frame(0, 2)); // real frame follows
    let f = parser.parse(&make_eac3_pes(data));
    assert_eq!(f.len(), 1, "junk sync skipped, real frame found");
    assert_eq!(f[0].data.len(), 160);
}

// --- find_ac3_sync ---

// A sync is both bytes: a lone trailing 0x0B, or 0x0B before another byte, is none.
#[test]
fn find_ac3_sync_needs_both_bytes() {
    for (data, want) in [
        (&[0xFF, 0x0B, 0x77, 0x00][..], Some(1)),
        (&[0x0B, 0x77], Some(0)),
        (&[0xFF, 0xFF, 0x0B], None),
        (&[0x0B], None),
        (&[], None),
        (&[0x0B, 0x76, 0x0B, 0x78], None),
    ] {
        assert_eq!(find_ac3_sync(data), want, "{data:02x?}");
    }
}

#[test]
fn flush_with_no_sync_is_empty() {
    // flush on a buffer with no syncword yields nothing and clears.
    let mut parser = Ac3Parser::new();
    parser.acc.seed(&[0xAA, 0xBB, 0xCC]);
    assert!(parser.flush().is_empty());
}

// --- acmod_channels: channel count from the AC-3 BSI bitstream ---

// Builds a minimal AC-3 BSI header (8 bytes) with a given acmod + lfeon,
// writing byte6/7 bits MSB-first in the order acmod_channels reads them.
fn make_bsi(acmod: u8, lfeon: bool) -> Vec<u8> {
    // Collect the bit sequence after byte 6 bit 7: acmod(3), [cmixlev(2)],
    // [surmixlev(2)], [dsurmod(2)], lfeon(1). Mix-level/dsurmod bits are
    // arbitrary (0 here) — only their PRESENCE shifts lfeon's position.
    let mut bits: Vec<u8> = Vec::new();
    for i in (0..3).rev() {
        bits.push((acmod >> i) & 1);
    }
    if (acmod & 0x1) != 0 && acmod != 0x1 {
        bits.push(0);
        bits.push(0); // cmixlev
    }
    if (acmod & 0x4) != 0 {
        bits.push(0);
        bits.push(0); // surmixlev
    }
    if acmod == 0x2 {
        bits.push(0);
        bits.push(0); // dsurmod
    }
    bits.push(lfeon as u8); // lfeon
    // Pack bits MSB-first starting at byte 6.
    let mut frame = vec![0u8; 8];
    frame[0] = 0x0B;
    frame[1] = 0x77;
    frame[5] = 8 << 3; // bsid = 8 (legacy AC-3), bsmod = 0
    for (idx, &b) in bits.iter().enumerate() {
        let bitpos = 6 * 8 + idx;
        if b != 0 {
            frame[bitpos / 8] |= 1 << (7 - (bitpos % 8));
        }
    }
    frame
}

#[test]
fn acmod_channels_every_mode_with_and_without_lfe() {
    // A/52 Table 5.8 base counts, spelled independently of ACMOD_CHANNELS. lfeon sits
    // after cmixlev/surmixlev/dsurmod, so a misplaced cursor misreads it.
    let base = [2u8, 1, 2, 3, 3, 4, 4, 5];
    for (acmod, &n) in base.iter().enumerate() {
        let acmod = acmod as u8;
        assert_eq!(
            acmod_channels(&make_bsi(acmod, false)),
            Some(n),
            "acmod {acmod}"
        );
        assert_eq!(
            acmod_channels(&make_bsi(acmod, true)),
            Some(n + 1),
            "acmod {acmod} + LFE"
        );
    }
}

#[test]
fn acmod_channels_short_frame_is_none() {
    // Fewer than 8 bytes cannot carry the BSI bits → None (caller falls
    // back to the IFO-claimed channel count).
    assert_eq!(acmod_channels(&[0x0B, 0x77, 0, 0, 0, 8 << 3]), None);
    assert_eq!(acmod_channels(&[]), None);
}

#[test]
fn acmod_channels_eac3_is_none() {
    // E-AC-3 (bsid >= 11) uses a different BSI layout; acmod_channels
    // declines so the caller keeps the passed count.
    let mut data = make_bsi(2, false);
    data[5] = 16 << 3; // bsid = 16 (E-AC-3)
    assert_eq!(acmod_channels(&data), None);
}

// --- decodability (CRC) gate: keep clean frames, drop corrupt ones ---

/// A structurally-valid AC-3 frame with one payload byte corrupted so its
/// native CRC fails (header/size intact, so the framer delimits it normally).
fn make_corrupt_ac3_frame(fscod: u8, frmsizecod: u8) -> Vec<u8> {
    let mut f = make_ac3_frame(fscod, frmsizecod);
    f[20] ^= 0xFF; // flip a payload byte → CRC no longer zero
    assert!(!frame_crc_ok(&f), "corruption must break the CRC");
    f
}

#[test]
fn crc_fail_frame_is_dropped_survivors_kept() {
    // good / corrupt / good in one PES: the corrupt middle frame is dropped
    // (CRC), the two clean frames are emitted, and the drop is counted.
    let mut parser = Ac3Parser::new();
    let mut data = make_ac3_frame(0, 2);
    data.extend_from_slice(&make_corrupt_ac3_frame(0, 2));
    data.extend_from_slice(&make_ac3_frame(0, 2));
    let f = parser.parse(&make_eac3_pes(data));
    // Only two of three survive; flush has nothing (all closed in-call).
    assert_eq!(f.len(), 2, "corrupt frame dropped, two clean survive");
    assert_eq!(parser.tally.dropped_frames(), 1);
    assert_eq!(
        parser.tally.dropped_duration_ns(),
        32_000_000,
        "one 32ms frame of silence"
    );
    let base = pts_to_ns(90000);
    assert_eq!(f[0].pts_ns, base, "f0 at PES base");
    assert_eq!(
        f[1].pts_ns,
        base + 2 * 32_000_000,
        "the survivor keeps its true timeline: a gap, not a shift"
    );
}

#[test]
fn bsid_over_16_is_dropped() {
    // bsid > 16 is out of range (ETSI TS 102 366 defines no bsid above 16).
    // A frame with bsid = 17 that still sizes must be dropped, not emitted.
    let mut frame = vec![0u8; 128];
    frame[0] = 0x0B;
    frame[1] = 0x77;
    frame[3] = 63; // frmsiz = 63 → (63+1)*2 = 128 bytes (E-AC-3 sizing)
    frame[5] = 17 << 3; // bsid = 17 (> 16)
    assert_eq!(get_bsid(&frame), 17);
    let tally = super::super::dropgate::DropTally::new("ac3");
    assert_eq!(ac3_drop_reason(&tally, &frame, 17), Some(DropReason::Bsid));
}

// --- E-AC-3 substream grouping: one access unit per independent substream ---

/// Builds a synthetic E-AC-3 syncframe of exactly `size` bytes with the given
/// strmtyp/substreamid; fscod/numblkscod/acmod fixed at 48kHz/6 blocks/5.1, bsid 16, CRC
/// finalized.
fn make_eac3_frame(strmtyp: u8, substreamid: u8, size: usize) -> Vec<u8> {
    assert!(size >= MIN_FRAME_BYTES && size.is_multiple_of(2));
    let frmsiz = size / 2 - 1;
    let mut f = vec![0u8; size];
    f[0] = 0x0B;
    f[1] = 0x77;
    f[2] = (strmtyp << 6) | (substreamid << 3) | ((frmsiz >> 8) as u8 & 0x07);
    f[3] = (frmsiz & 0xFF) as u8;
    f[4] = 0x3F;
    f[5] = 16 << 3;
    finalize_ac3_crc(&mut f);
    f
}

#[test]
fn eac3_independent_plus_dependent_is_one_access_unit() {
    // Per ETSI TS 102 366 Annex E an AU is the independent substream
    // plus every dependent substream that follows it — both must emerge as ONE
    // frame with the independent PTS and ONE duration (not double it).
    let mut parser = Ac3Parser::new();
    let indep = make_eac3_frame(0, 0, 160);
    let dep = make_eac3_frame(1, 0, 96);
    let indep2 = make_eac3_frame(0, 0, 160);
    let mut data = indep.clone();
    data.extend_from_slice(&dep);
    data.extend_from_slice(&indep2);

    // The next independent substream closes the first access unit in-call;
    // the trailing one is held for a possible dependent in the next PES and
    // closed by flush().
    let f = parser.parse(&make_eac3_pes(data));
    assert_eq!(f.len(), 1, "independent + dependent = exactly one AU");
    let mut expect = indep.clone();
    expect.extend_from_slice(&dep);
    assert_eq!(f[0].data, expect, "AU carries both substreams, in order");
    assert_eq!(
        f[0].pts_ns,
        pts_to_ns(90000),
        "AU is stamped with the INDEPENDENT substream's PTS"
    );
    assert_eq!(
        f[0].duration_ns,
        Some(32_000_000),
        "dependent substream adds no duration (same 32 ms time period)"
    );

    let f2 = parser.flush();
    assert_eq!(f2.len(), 1, "held trailing AU drained at EOS");
    assert_eq!(
        f2[0].pts_ns,
        pts_to_ns(90000) + 32_000_000,
        "next AU advances by ONE frame duration, not two"
    );
    assert_eq!(parser.tally.dropped_frames(), 0, "nothing dropped");
}

#[test]
fn plain_ac3_frames_are_not_grouped_or_delayed() {
    // NO REGRESSION for legacy AC-3 (bsid < 11): it has no substream structure
    // (byte 2 is crc1, not strmtyp), so every syncframe is a complete AU,
    // emitted in the SAME call — never merged, never held for a dependent.
    let mut parser = Ac3Parser::new();
    let mut data = Vec::new();
    for _ in 0..3 {
        data.extend_from_slice(&make_ac3_frame(0, 2)); // 160 bytes, bsid=8
    }
    let f = parser.parse(&make_eac3_pes(data));
    assert_eq!(f.len(), 3, "three AC-3 frames, three access units, in-call");
    for (i, fr) in f.iter().enumerate() {
        assert_eq!(fr.data.len(), 160, "frame {i} not merged with a neighbour");
        assert_eq!(fr.pts_ns, pts_to_ns(90000) + i as i64 * 32_000_000);
        assert_eq!(fr.duration_ns, Some(32_000_000));
    }
    assert!(parser.acc.is_empty(), "nothing held back for plain AC-3");
    assert!(parser.flush().is_empty(), "flush has nothing left to drain");
    assert_eq!(parser.tally.dropped_frames(), 0);
}

#[test]
fn eac3_access_unit_split_across_pes_is_grouped() {
    // The AU boundary is only known at the NEXT independent substream, so a
    // trailing one is held across the PES boundary: the dependent half in the
    // next PES still joins it, keeping the FIRST PES's PTS.
    let mut parser = Ac3Parser::new();
    let indep = make_eac3_frame(0, 0, 160);
    let dep = make_eac3_frame(1, 0, 96);
    let indep2 = make_eac3_frame(0, 0, 160);

    let mut d1 = indep.clone();
    d1.extend_from_slice(&dep[..40]); // dependent substream split mid-frame
    let pes1 = pes_packet(0, Some(90000), d1);
    assert!(
        parser.parse(&pes1).is_empty(),
        "AU held: its dependent substream may continue in the next PES"
    );

    let mut d2 = dep[40..].to_vec();
    d2.extend_from_slice(&indep2);
    let pes2 = pes_packet(0, Some(92880), d2); // base + 32 ms in 90 kHz ticks
    let f = parser.parse(&pes2);
    assert_eq!(f.len(), 1, "the straddling AU emerges whole, exactly once");
    let mut expect = indep.clone();
    expect.extend_from_slice(&dep);
    assert_eq!(f[0].data, expect, "independent + dependent, contiguous");
    assert_eq!(
        f[0].pts_ns,
        pts_to_ns(90000),
        "held AU keeps its own (first PES) PTS, not the second PES's"
    );
}

#[test]
fn eac3_dependent_syncword_split_across_pes_still_groups() {
    // The straddling-syncword path must survive grouping: the dependent
    // substream's 0x0B77 is split (0x0B ends PES 1, 0x77 starts PES 2).
    let mut parser = Ac3Parser::new();
    let indep = make_eac3_frame(0, 0, 160);
    let dep = make_eac3_frame(1, 0, 96);

    let mut d1 = indep.clone();
    d1.push(0x0B);
    let pes1 = pes_packet(0, Some(90000), d1);
    assert!(
        parser.parse(&pes1).is_empty(),
        "AU held, lone 0x0B retained"
    );

    let mut d2 = vec![0x77];
    d2.extend_from_slice(&dep[2..]);
    let pes2 = pes_packet(0, Some(92880), d2);
    assert!(
        parser.parse(&pes2).is_empty(),
        "still held: no next independent substream yet"
    );
    let f = parser.flush();
    assert_eq!(f.len(), 1, "one grouped AU at EOS");
    let mut expect = indep.clone();
    expect.extend_from_slice(&dep);
    assert_eq!(
        f[0].data, expect,
        "split-sync dependent substream recovered"
    );
    assert_eq!(f[0].pts_ns, pts_to_ns(90000));
}

#[test]
fn orphan_dependent_substream_is_skipped() {
    // A dependent substream with no independent parent (stream joined mid-AU)
    // cannot be decoded on its own: skip it instead of shipping it as an
    // access unit, and do not let it consume any of the timeline.
    let mut parser = Ac3Parser::new();
    let mut data = make_eac3_frame(1, 0, 96); // dependent first — no parent
    data.extend_from_slice(&make_ac3_frame(0, 2)); // legacy AC-3 follows
    let mut f = parser.parse(&make_eac3_pes(data));
    f.extend(parser.flush());
    assert_eq!(f.len(), 1, "only the parentable frame is emitted");
    assert_eq!(f[0].data.len(), 160, "the AC-3 frame, not the orphan");
    assert_eq!(
        f[0].pts_ns,
        pts_to_ns(90000),
        "orphan consumed no time — following audio keeps its true PTS"
    );
}

#[test]
fn eac3_additional_independent_substream_stays_in_the_frame_set() {
    // A frame set is substream 0 plus dependents, then OPTIONAL
    // additional independent substreams 1..7 — ALL the SAME time period.
    // Keying the AU boundary on `strmtyp` alone would double the PTS advance.
    let mut parser = Ac3Parser::new();
    let ind0 = make_eac3_frame(0, 0, 160); // main programme
    let dep0 = make_eac3_frame(1, 0, 96); // its dependent (7.1 extension)
    let ind1 = make_eac3_frame(0, 1, 128); // associated service
    let dep1 = make_eac3_frame(1, 1, 96); // its dependent
    let mut set = ind0.clone();
    set.extend_from_slice(&dep0);
    set.extend_from_slice(&ind1);
    set.extend_from_slice(&dep1);

    // Three consecutive frame sets: the third closes the second, and the
    // third itself is held for a possible continuation and drained by flush().
    let mut data = Vec::new();
    for _ in 0..3 {
        data.extend_from_slice(&set);
    }
    let mut f = parser.parse(&make_eac3_pes(data));
    f.extend(parser.flush());

    assert_eq!(
        f.len(),
        3,
        "one access unit per frame set — NOT one per independent substream"
    );
    let base = pts_to_ns(90000);
    for (i, fr) in f.iter().enumerate() {
        assert_eq!(
            fr.data, set,
            "frame set {i} emerges whole, all four substreams in bitstream order"
        );
        assert_eq!(
            fr.pts_ns,
            base + i as i64 * 32_000_000,
            "frame set {i} advances by ONE 32 ms period, not two"
        );
        assert_eq!(
            fr.duration_ns,
            Some(32_000_000),
            "the additional independent substream adds no duration"
        );
    }
    assert_eq!(parser.tally.dropped_frames(), 0, "nothing dropped");
}

#[test]
fn eac3_stream_joined_mid_frame_set_resyncs_at_substreamid_0() {
    // A stream whose first syncframe is ADDITIONAL substream (substreamid 3)
    // joined a set whose mandatory substreamid-0 was never seen. It's skipped
    // (carries the set's time period, not its own); resyncs at substreamid-0.
    let mut parser = Ac3Parser::new();
    let orphan = make_eac3_frame(0, 3, 128);
    let orphan_dep = make_eac3_frame(1, 3, 96);
    let ind0 = make_eac3_frame(0, 0, 160);
    let mut data = orphan;
    data.extend_from_slice(&orphan_dep);
    data.extend_from_slice(&ind0);
    let mut f = parser.parse(&make_eac3_pes(data));
    f.extend(parser.flush());
    assert_eq!(f.len(), 1, "only the frame set that has substreamid 0");
    assert_eq!(f[0].data, ind0, "the orphan substreams are not shipped");
    assert_eq!(
        f[0].pts_ns,
        pts_to_ns(90000),
        "orphans consumed no time — the resynced audio keeps its true PTS"
    );
}

#[test]
fn eac3_strmtyp2_starts_a_new_access_unit() {
    // strmtyp 2 is an INDEPENDENT substream (Annex E), and strmtyp 3 is
    // reserved — neither may be folded into the preceding access unit.
    let mut parser = Ac3Parser::new();
    let mut data = make_eac3_frame(0, 0, 160);
    data.extend_from_slice(&make_eac3_frame(2, 0, 96));
    data.extend_from_slice(&make_eac3_frame(3, 0, 96));
    let mut f = parser.parse(&make_eac3_pes(data));
    f.extend(parser.flush());
    assert_eq!(f.len(), 3, "strmtyp 0 / 2 / 3 = three access units");
    assert_eq!(f[0].data.len(), 160);
    assert_eq!(f[1].data.len(), 96);
    assert_eq!(f[2].data.len(), 96);
}

#[test]
fn ac3_core_plus_eac3_dependent_is_one_access_unit() {
    // The backwards-compatible Dolby Digital Plus arrangement: a legacy AC-3
    // core syncframe followed by an E-AC-3 dependent substream. The dependent
    // substream must attach to the AC-3 core, not become its own access unit.
    let mut parser = Ac3Parser::new();
    let core = make_ac3_frame(0, 2); // bsid = 8, 160 bytes
    let dep = make_eac3_frame(1, 0, 96);
    let mut data = core.clone();
    data.extend_from_slice(&dep);
    data.extend_from_slice(&make_ac3_frame(0, 2)); // next core closes the AU
    let f = parser.parse(&make_eac3_pes(data));
    assert_eq!(f.len(), 1, "core + dependent = one AU (second core held)");
    let mut expect = core.clone();
    expect.extend_from_slice(&dep);
    assert_eq!(f[0].data, expect);
    assert_eq!(f[0].pts_ns, pts_to_ns(90000), "core's PTS");
    assert_eq!(f[0].duration_ns, Some(32_000_000), "one frame duration");
}

#[test]
fn corrupt_dependent_substream_drops_the_whole_access_unit() {
    // A dependent substream failing its native CRC poisons the whole AU:
    // emitting the independent half alone ships a pair no decoder can
    // reassemble. The drop still accounts for one duration (gap, not shift).
    let mut parser = Ac3Parser::new();
    let mut dep = make_eac3_frame(1, 0, 96);
    dep[20] ^= 0xFF; // break the dependent substream's CRC
    assert!(!frame_crc_ok(&dep));
    let mut data = make_eac3_frame(0, 0, 160);
    data.extend_from_slice(&dep);
    data.extend_from_slice(&make_eac3_frame(0, 0, 160));
    let mut f = parser.parse(&make_eac3_pes(data));
    f.extend(parser.flush());
    assert_eq!(f.len(), 1, "poisoned AU dropped, the clean one survives");
    assert_eq!(parser.tally.dropped_frames(), 1);
    assert_eq!(
        parser.tally.dropped_duration_ns(),
        32_000_000,
        "one 32 ms gap"
    );
    assert_eq!(
        f[0].pts_ns,
        pts_to_ns(90000) + 32_000_000,
        "survivor keeps its true timeline"
    );
}

// A 256-byte, one-block E-AC-3 syncframe: (0,0) opens a unit, (1,0) extends it.
fn eac3_substream_frame(strmtyp: u8, substreamid: u8) -> Vec<u8> {
    let mut f = make_eac3_frame(strmtyp, substreamid, 256);
    f[4] = 0;
    finalize_ac3_crc(&mut f);
    f
}

// A held access unit's carry-over bytes must not be re-scanned/re-CRCed from byte 0 on
// every packet (quadratic work).
#[test]
fn a_held_access_unit_is_not_rescanned_from_its_first_frame_every_packet() {
    const DEPENDENTS: usize = 200;

    let mut parser = Ac3Parser::new();
    // Opens the access unit.
    let emitted = parser.parse(&make_eac3_pes(eac3_substream_frame(0, 0)));
    assert!(
        emitted.is_empty(),
        "the access unit is held open, not emitted"
    );
    for _ in 0..DEPENDENTS {
        let f = parser.parse(&make_eac3_pes(eac3_substream_frame(1, 0)));
        assert!(f.is_empty(), "a dependent substream extends the open unit");
    }

    let fed = (DEPENDENTS + 1) as u64;
    assert!(
        parser.frames_scanned <= 2 * fed,
        "the scanner examined {} syncframes for {fed} fed — a held access \
             unit must be resumed, not re-derived",
        parser.frames_scanned
    );

    // ...and the resume must not have cost correctness: the whole frame
    // set is still one access unit, emitted intact at EOS.
    let out = parser.flush();
    assert_eq!(out.len(), 1, "the frame set is a single access unit");
    assert_eq!(
        out[0].data.len(),
        256 * (DEPENDENTS + 1),
        "every substream of the frame set belongs to it"
    );
}

// A gap ends the HELD access unit: it is emitted whole, and its offsets are never applied
// to post-gap bytes.
#[test]
fn a_discontinuity_ends_the_held_access_unit() {
    let mut parser = Ac3Parser::new();

    // Open an access unit and extend it, so a held unit exists describing
    // offsets into a large buffer.
    assert!(
        parser
            .parse(&make_eac3_pes(eac3_substream_frame(0, 0)))
            .is_empty(),
        "the access unit is held open, not emitted"
    );
    for _ in 0..8 {
        assert!(
            parser
                .parse(&make_eac3_pes(eac3_substream_frame(1, 0)))
                .is_empty(),
            "a dependent substream extends the open unit"
        );
    }

    // The gap. Its post-gap payload is deliberately far SHORTER than the
    // held unit's bytes, so a stale held unit indexes past its end.
    let mut gap = make_eac3_pes(eac3_substream_frame(0, 0));
    gap.discontinuity = true;
    let pre = parser.parse(&gap);
    let lens: Vec<usize> = pre.iter().map(|f| f.data.len()).collect();
    assert_eq!(lens, [9 * 256], "the held unit comes out at the gap");

    let out = parser.flush();
    let lens: Vec<usize> = out.iter().map(|f| f.data.len()).collect();
    assert_eq!(lens, [256], "no post-gap byte joins a pre-gap one");
}

// An access unit that keeps gaining substreams past MAX_AC3_BUF is dropped WITH its held
// state, so the next PES starts clean instead of resuming a stale held unit.
#[test]
fn an_oversized_held_access_unit_is_dropped_with_its_held_state() {
    const PER_PES: usize = 128;
    let mut data = eac3_substream_frame(0, 0);
    for _ in 1..PER_PES {
        data.extend_from_slice(&eac3_substream_frame(1, 0));
    }
    let mut parser = Ac3Parser::new();
    let mut fed = 0usize;
    while fed <= MAX_AC3_BUF {
        assert!(parser.parse(&make_eac3_pes(data.clone())).is_empty());
        fed += data.len();
        // Later PES start with a dependent: it only extends the held unit.
        data = eac3_substream_frame(1, 0).repeat(PER_PES);
    }
    assert_eq!(parser.acc.len(), 0, "the oversized carry-over is dropped");
    assert_eq!(parser.tally.dropped_frames(), 1);

    // A stale held unit (end ~1 MiB) would index past this 256-byte buffer.
    assert!(
        parser
            .parse(&make_eac3_pes(eac3_substream_frame(0, 0)))
            .is_empty()
    );
    let out = parser.flush();
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].data.len(), 256, "only the post-guard unit survives");
}

// helper: PES with a generic pts for E-AC-3 tests
fn make_eac3_pes(data: Vec<u8>) -> Packet {
    pes_packet(0, Some(90000), data)
}

/// An access unit that began in an earlier packet keeps THAT packet's
/// source offset. The packet that completes it is a different clip at a
/// seam, and taking its offset places the audio in the wrong one.
#[test]
fn an_access_unit_carries_the_source_of_the_packet_it_began_in() {
    let mut parser = Ac3Parser::new();
    let frame = make_ac3_frame(0, 4);

    let p1 = Packet {
        source: Some(crate::SourcePos::at_byte(1_000)),
        ..pes_packet(0x1100, Some(90_000), frame[..frame.len() / 2].to_vec())
    };
    assert!(parser.parse(&p1).is_empty(), "partial frame held");

    let mut rest = frame[frame.len() / 2..].to_vec();
    rest.extend_from_slice(&make_ac3_frame(0, 4));
    let p2 = Packet {
        source: Some(crate::SourcePos::at_byte(9_000)),
        ..pes_packet(0x1100, Some(180_000), rest)
    };
    let frames = parser.parse(&p2);
    assert!(!frames.is_empty(), "the completed unit is emitted");
    assert_eq!(
        frames[0].source.map(|s| s.byte),
        Some(1_000),
        "the unit belongs to the packet its FIRST byte came from"
    );
}
// A track that becomes POISONED while an access unit is held open across a PES boundary
// must not emit that unit on resume.
#[test]
fn a_held_access_unit_is_dropped_when_the_track_poisons_before_it_resumes() {
    // One more than the verdict gate: the Nth close is what poisons.
    const CORRUPT_AUS: usize = 200;

    let mut parser = Ac3Parser::new();
    let mut data = Vec::new();
    for _ in 0..CORRUPT_AUS {
        let mut f = eac3_substream_frame(0, 0);
        // Corrupt a payload byte AFTER CRC finalization: header stays intact so
        // the frame is still parsed whole and fails only CRC — a VERIFIED
        // drop, the only kind that feeds the poison verdict.
        f[100] ^= 0xFF;
        assert!(!frame_crc_ok(&f), "the fixture frame must fail its CRC");
        data.extend_from_slice(&f);
    }
    // The clean access unit. Last in the PES, so it is held open.
    let clean = eac3_substream_frame(0, 0);
    assert!(
        frame_crc_ok(&clean),
        "the held unit is individually decodable"
    );
    data.extend_from_slice(&clean);

    let emitted = parser.parse(&make_eac3_pes(data));
    assert!(
        emitted.is_empty(),
        "every corrupt unit is dropped and the clean one is held; got {} frame(s)",
        emitted.len()
    );
    // The state the re-check depends on: the track IS poisoned, and the
    // held unit was opened before that verdict existed.
    assert!(
        parser.tally.is_poisoned(),
        "fixture must actually cross the whole-track poison threshold"
    );

    // Resume. The next PES opens a new unit, which closes the held one.
    let out = parser.parse(&make_eac3_pes(eac3_substream_frame(0, 0)));
    assert!(
        out.is_empty(),
        "an access unit held across the boundary must not be emitted once \
             the track is poisoned; got {} frame(s) totalling {} bytes",
        out.len(),
        out.iter().map(|f| f.data.len()).sum::<usize>()
    );
    // ...and nothing may leak at end of stream either.
    let tail = parser.flush();
    assert!(
        tail.is_empty(),
        "a poisoned track emits nothing at EOS; got {} frame(s)",
        tail.len()
    );
    assert!(
        parser.tally.dropped_frames() > CORRUPT_AUS as u64,
        "the held unit must be ACCOUNTED as a drop, not silently discarded"
    );
}

// An access unit starting in a LATER PES adopts that PES's PTS even when it differs from
// the running cadence, so a real PTS jump is followed rather than drifted past.
#[test]
fn an_access_unit_in_a_later_pes_adopts_its_pts_over_the_cadence() {
    let mut parser = Ac3Parser::new();
    let frame = make_ac3_frame(0, 4);
    let pes = |pts: i64| pes_packet(0, Some(pts), frame.clone());
    let f1 = parser.parse(&pes(90_000));
    assert_eq!(f1[0].pts_ns, pts_to_ns(90_000));
    // Cadence would put this one at 90_000 + 32 ms; the PES says 180_000.
    let f2 = parser.parse(&pes(180_000));
    assert_eq!(f2.len(), 1);
    assert_eq!(f2[0].pts_ns, pts_to_ns(180_000));
}

fn ac3_pes(data: Vec<u8>, pts: Option<i64>) -> Packet {
    Packet {
        pts,
        ..make_eac3_pes(data)
    }
}

fn parse_all(packets: Vec<Packet>) -> (Ac3Parser, Vec<AccessUnit>) {
    let mut parser = Ac3Parser::new();
    let mut frames = Vec::new();
    for p in packets {
        frames.extend(parser.parse(&p));
    }
    frames.extend(parser.flush());
    (parser, frames)
}

// A dependent substream in the PES after its core still joins it.
#[test]
fn a_dependent_in_the_next_pes_joins_its_core() {
    let core = || make_ac3_frame(0, 2);
    let dep = || make_eac3_frame(1, 0, 96);
    let (_, f) = parse_all(vec![
        ac3_pes(core(), Some(90_000)),
        ac3_pes(dep(), Some(90_000)),
        ac3_pes(core(), Some(92_880)),
        ac3_pes(dep(), Some(92_880)),
        ac3_pes(core(), Some(95_760)),
    ]);
    let lens: Vec<usize> = f.iter().map(|f| f.data.len()).collect();
    assert_eq!(lens, [160, 256, 160]);
    let pts: Vec<i64> = f.iter().map(|f| f.pts_ns).collect();
    assert_eq!(
        pts,
        [pts_to_ns(90_000), pts_to_ns(92_880), pts_to_ns(95_760)]
    );
}

// A frame cut short fails its CRC; the good frame starting inside its declared size survives.
#[test]
fn a_cut_frame_does_not_swallow_the_next_one() {
    let k = make_ac3_frame(0, 30); // 1792 bytes
    let (m, m2) = (k.clone(), k.clone());
    let mut second = vec![0x55u8; 300];
    second.extend_from_slice(&m[..1715]);
    let mut third = m[1715..].to_vec();
    third.extend_from_slice(&m2);
    let (parser, f) = parse_all(vec![
        ac3_pes(k[..1000].to_vec(), Some(90_000)),
        ac3_pes(second, Some(95_760)),
        ac3_pes(third, Some(98_640)),
    ]);
    let lens: Vec<usize> = f.iter().map(|f| f.data.len()).collect();
    assert_eq!(lens, [1792, 1792]);
    let pts: Vec<i64> = f.iter().map(|f| f.pts_ns).collect();
    assert_eq!(pts, [pts_to_ns(95_760), pts_to_ns(98_640)]);
    assert_eq!(parser.tally.dropped_frames(), 1);
}

#[test]
fn a_straddling_first_frame_takes_its_pes_pts() {
    let frame = make_ac3_frame(0, 2);
    let (_, f) = parse_all(vec![
        ac3_pes(frame[..80].to_vec(), Some(90_000)),
        ac3_pes(frame[80..].to_vec(), None),
    ]);
    assert_eq!(f.len(), 1);
    assert_eq!(f[0].data.len(), 160);
    assert_eq!(f[0].pts_ns, 1_000_000_000);
}

#[test]
fn a_straddling_unit_after_a_held_one_takes_its_pes_pts() {
    let frame = make_eac3_frame(0, 0, 160);
    let (_, f) = parse_all(vec![
        ac3_pes(frame.clone(), Some(90_000)),
        ac3_pes(frame[..80].to_vec(), Some(180_000)),
        ac3_pes(frame[80..].to_vec(), None),
    ]);
    let pts: Vec<i64> = f.iter().map(|f| f.pts_ns).collect();
    assert_eq!(pts, [pts_to_ns(90_000), pts_to_ns(180_000)]);
}

// A frame whose header is damaged leaves a counted silence of its length.
#[test]
fn a_damaged_header_costs_one_counted_slot() {
    let good = || make_ac3_frame(0, 2);
    let mut bad_size = good();
    bad_size[4] = 0xC0;
    let mut bad_sync = good();
    bad_sync[..2].copy_from_slice(&[0, 0]);
    let base = pts_to_ns(90_000);
    for bad in [&bad_size, &bad_sync] {
        let data = [good(), bad.clone(), good()].concat();
        let (parser, f) = parse_all(vec![ac3_pes(data, Some(90_000))]);
        let pts: Vec<i64> = f.iter().map(|f| f.pts_ns).collect();
        assert_eq!(pts, [base, base + 64_000_000]);
        assert_eq!(parser.tally.dropped_frames(), 1);
        assert_eq!(parser.tally.dropped_duration_ns(), 32_000_000);
    }
    // The PES timestamp belongs to the lost frame: the survivor follows one slot later.
    let (parser, f) = parse_all(vec![
        ac3_pes(good(), Some(90_000)),
        ac3_pes([bad_size, good()].concat(), Some(92_880)),
    ]);
    assert_eq!(f.len(), 2);
    assert_eq!(f[1].pts_ns, pts_to_ns(92_880) + 32_000_000);
    assert_eq!(parser.tally.dropped_frames(), 1);
}

#[test]
fn junk_after_a_held_unit_closes_it() {
    let mut data = make_eac3_frame(0, 0, 160);
    data.extend_from_slice(&[0u8; 300]);
    let mut parser = Ac3Parser::new();
    assert_eq!(parser.parse(&ac3_pes(data, Some(90_000))).len(), 1);
}

#[test]
fn a_pts_less_pes_continues_after_a_whole_one() {
    let frame = make_ac3_frame(0, 2);
    let (_, f) = parse_all(vec![
        ac3_pes(frame.clone(), Some(90_000)),
        ac3_pes(frame, None),
    ]);
    assert_eq!(f.len(), 2);
    assert_eq!(f[1].pts_ns, 1_032_000_000);
}

// A/52 Table 5.18: each bit rate owns two codes; a 44.1 kHz frame pads the odd one.
#[test]
fn ac3_frame_sizes_match_the_bit_rate_table() {
    let kbps: [usize; 19] = [
        32, 40, 48, 56, 64, 80, 96, 112, 128, 160, 192, 224, 256, 320, 384, 448, 512, 576, 640,
    ];
    for (i, &rate) in kbps.iter().enumerate() {
        for pad in 0..2 {
            let code = (2 * i + pad) as u8;
            let size = |fscod: u8| ac3_frame_size(&[0x0B, 0x77, 0, 0, (fscod << 6) | code, 0x40]);
            assert_eq!(size(0), rate * 2 * 2, "48 kHz, code {code}");
            assert_eq!(size(2), rate * 3 * 2, "32 kHz, code {code}");
            let words = rate * 1000 * 1536 / 44_100 / 16 + pad;
            assert_eq!(size(1), words * 2, "44.1 kHz, code {code}");
        }
    }
}

// Work bound: a buffer dense in large false headers must not be CRC-checked many times over.
#[test]
fn inner_candidate_crc_work_is_bounded() {
    // An E-AC-3 header declaring 4090 bytes, every 8 bytes.
    let data = [0x0B, 0x77, 0x07, 0xFC, 0x3F, 0x80, 0, 0].repeat(32 * 1024);
    let len = data.len();
    let mut parser = Ac3Parser::new();
    INNER_CRC_BYTES.with(|c| c.set(0));
    parser.parse(&ac3_pes(data, Some(90_000)));
    let checked = INNER_CRC_BYTES.with(|c| c.get());
    assert!(checked > 0, "the fixture must reach the inner search");
    assert!(
        checked <= 4 * len + 64 * 1024,
        "{checked} bytes checked for {len} fed"
    );
}

const FRAME_NS: i64 = 32_000_000;

fn slot_pts(slots: &[i64]) -> Vec<i64> {
    slots
        .iter()
        .map(|k| pts_to_ns(90_000) + k * FRAME_NS)
        .collect()
}

// A size that runs past the data must not take the good frames behind it.
#[test]
fn a_damaged_size_near_the_end_keeps_the_frames_behind_it() {
    let good = make_ac3_frame(0, 20);
    let mut bad = good.clone();
    bad[4] = 36; // declares 2560 bytes
    let data = [&good[..], &good, &bad, &good, &good].concat();
    for gap in [false, true] {
        let mut parser = Ac3Parser::new();
        let mut f = parser.parse(&ac3_pes(data.clone(), Some(90_000)));
        f.extend(if gap {
            parser.parse(&Packet {
                discontinuity: true,
                ..ac3_pes(Vec::new(), None)
            })
        } else {
            parser.flush()
        });
        let pts: Vec<i64> = f.iter().map(|f| f.pts_ns).collect();
        assert_eq!(pts, slot_pts(&[0, 1, 3, 4]), "gap: {gap}");
        assert_eq!(parser.tally.dropped_frames(), 1);
        assert_eq!(parser.tally.dropped_duration_ns(), FRAME_NS as u64);
    }
}

// A legacy frame whose bsid flips to E-AC-3 reads as a dependent of 2562 bytes.
fn flipped_bsid_frame() -> Vec<u8> {
    let mut bad = make_ac3_frame(0, 20);
    bad[2] = 0x45;
    bad[3] = 0;
    finalize_ac3_crc(&mut bad);
    bad[5] ^= 0x20;
    bad
}

#[test]
fn a_flipped_bsid_does_not_take_the_unit_before_it() {
    let good = make_ac3_frame(0, 20);
    let bad = flipped_bsid_frame();
    let data = [&good[..], &good, &bad, &good, &good, &good, &good].concat();
    let (parser, f) = parse_all(vec![ac3_pes(data, Some(90_000))]);
    let pts: Vec<i64> = f.iter().map(|f| f.pts_ns).collect();
    assert_eq!(pts, slot_pts(&[0, 1, 3, 4, 5, 6]));
    assert_eq!(parser.tally.dropped_frames(), 1);
    assert_eq!(parser.tally.dropped_duration_ns(), FRAME_NS as u64);
    assert!(!parser.saw_extension);
}

#[test]
fn a_damaged_core_in_an_extended_track_costs_only_its_own_unit() {
    let dep = make_eac3_frame(1, 0, 96);
    let unit = [make_ac3_frame(0, 20), dep.clone()].concat();
    let bad = [flipped_bsid_frame(), dep].concat();
    let data = [&unit[..], &unit, &bad, &unit, &unit].concat();
    let (parser, f) = parse_all(vec![ac3_pes(data, Some(90_000))]);
    let lens: Vec<usize> = f.iter().map(|f| f.data.len()).collect();
    assert_eq!(lens, [864; 4]);
    let pts: Vec<i64> = f.iter().map(|f| f.pts_ns).collect();
    assert_eq!(pts, slot_pts(&[0, 1, 3, 4]));
    assert_eq!(parser.tally.dropped_frames(), 1);
}

#[test]
fn a_unit_whose_first_bytes_end_a_pes_takes_that_pes_pts() {
    let frame = make_ac3_frame(0, 20);
    for head in [3, 1] {
        let mut second = vec![0x55u8; 500];
        second.extend_from_slice(&frame[..head]);
        let (_, f) = parse_all(vec![
            ac3_pes(frame.clone(), Some(90_000)),
            Packet {
                discontinuity: true,
                ..ac3_pes(second, Some(180_000))
            },
            ac3_pes(frame[head..].to_vec(), None),
        ]);
        let pts: Vec<i64> = f.iter().map(|f| f.pts_ns).collect();
        assert_eq!(
            pts,
            [pts_to_ns(90_000), pts_to_ns(180_000)],
            "{head} head bytes"
        );
    }
}

// The same without a gap: a packet that holds only the first bytes of a frame times that frame.
#[test]
fn a_packet_with_only_the_start_of_a_frame_times_it() {
    let frame = make_ac3_frame(0, 20);
    let (_, f) = parse_all(vec![
        ac3_pes(frame.clone(), Some(90_000)),
        ac3_pes(frame[..3].to_vec(), Some(93_600)),
        ac3_pes(frame[3..].to_vec(), None),
    ]);
    let pts: Vec<i64> = f.iter().map(|f| f.pts_ns).collect();
    assert_eq!(pts, [pts_to_ns(90_000), pts_to_ns(93_600)]);
}

#[test]
fn a_damaged_run_at_the_end_is_counted() {
    let good = make_ac3_frame(0, 20);
    let mut bad = good.clone();
    bad[..2].copy_from_slice(&[0, 0]);
    let mut data = good.repeat(3);
    data.extend(bad.repeat(10));
    for gap in [false, true] {
        let mut parser = Ac3Parser::new();
        let f = parser.parse(&ac3_pes(data.clone(), Some(90_000)));
        assert_eq!(f.len(), 3);
        if gap {
            parser.parse(&Packet {
                discontinuity: true,
                ..ac3_pes(Vec::new(), None)
            });
        } else {
            parser.flush();
        }
        assert_eq!(parser.tally.dropped_frames(), 10, "gap: {gap}");
        assert_eq!(parser.tally.dropped_duration_ns(), 10 * FRAME_NS as u64);
    }
}

#[test]
fn a_track_with_no_valid_frame_is_reported() {
    let (parser, f) = parse_all(vec![ac3_pes(vec![0x55; 20_000], Some(90_000))]);
    assert!(f.is_empty());
    assert_eq!(parser.tally.dropped_frames(), 1);
}

// A dependent that fails its check still poisons the unit it belongs to.
#[test]
fn a_damaged_dependent_still_takes_its_unit() {
    let core = make_ac3_frame(0, 20);
    let dep = make_eac3_frame(1, 0, 96);
    let mut dep_bad = dep.clone();
    dep_bad[20] ^= 0xFF;
    let unit = [core.clone(), dep].concat();
    let data = [&unit[..], &core, &dep_bad, &unit].concat();
    let (parser, f) = parse_all(vec![ac3_pes(data, Some(90_000))]);
    let pts: Vec<i64> = f.iter().map(|f| f.pts_ns).collect();
    assert_eq!(pts, slot_pts(&[0, 2]));
    assert_eq!(parser.tally.dropped_frames(), 1);
}

// A PES that takes the buffer past its cap must not evict the unit held from the one before.
#[test]
fn a_pes_past_the_buffer_cap_does_not_replace_the_held_unit() {
    let unit = make_eac3_frame(0, 0, 160);
    let big = [vec![0; 16 * 1024 * 1024], unit.clone()].concat();
    let (parser, f) = parse_all(vec![
        ac3_pes(unit.clone(), Some(90_000)),
        ac3_pes(big, Some(92_880)),
    ]);
    assert_eq!(f.len(), 2);
    for frame in &f {
        assert_eq!(frame.data, unit);
    }
    assert!(parser.tally.dropped_frames() > 0);
}

// A unit that lost its dependent must not become the measure for the bytes lost with it.
#[test]
fn a_lost_dependent_does_not_delay_the_units_after_it() {
    let i = make_eac3_frame(0, 0, 160);
    let d = make_eac3_frame(1, 0, 256);
    let z = vec![0u8; 256];
    let head = [&i[..], &d, &i].concat();
    let tail = [&z[..], &i, &d, &i, &d].concat();
    for packets in [
        vec![ac3_pes([&head[..], &tail].concat(), Some(90_000))],
        vec![
            ac3_pes(head.clone(), Some(90_000)),
            ac3_pes(tail.clone(), None),
        ],
    ] {
        let (parser, f) = parse_all(packets);
        let pts: Vec<i64> = f.iter().map(|f| f.pts_ns).collect();
        let lens: Vec<usize> = f.iter().map(|f| f.data.len()).collect();
        assert_eq!(pts, slot_pts(&[0, 1, 2, 3]));
        assert_eq!(lens, [416, 160, 416, 416]);
        assert_eq!(parser.tally.dropped_frames(), 0);
    }
}

// A dependent whose type bits are damaged reads as a new unit; it is still this one's.
#[test]
fn a_dependent_with_a_damaged_type_still_takes_its_unit() {
    let i = make_eac3_frame(0, 0, 160);
    let d = make_eac3_frame(1, 0, 256);
    let mut bad = d.clone();
    bad[2] &= 0x07;
    let head = [&i[..], &d, &i].concat();
    let data = [&head[..], &bad, &i, &d].concat();
    let split = head.len() + 100;
    for packets in [
        vec![ac3_pes(data.clone(), Some(90_000))],
        vec![
            ac3_pes(data[..split].to_vec(), Some(90_000)),
            ac3_pes(data[split..].to_vec(), None),
        ],
    ] {
        let (parser, f) = parse_all(packets);
        let pts: Vec<i64> = f.iter().map(|f| f.pts_ns).collect();
        assert_eq!(pts, slot_pts(&[0, 2]));
        assert_eq!(parser.tally.dropped_frames(), 1);
    }
}

// Work bound: a held unit fed one byte at a time must not copy every mark for every byte.
#[test]
fn mark_work_of_a_held_unit_is_linear() {
    use crate::codec::pesbuf::MARK_WORK;
    let dep = make_eac3_frame(1, 0, 4090);
    let packets = 1 + dep.len();
    let mut parser = Ac3Parser::new();
    MARK_WORK.with(|c| c.set(0));
    let mut f = parser.parse(&ac3_pes(make_eac3_frame(0, 0, 160), Some(90_000)));
    for &b in &dep {
        f.extend(parser.parse(&ac3_pes(vec![b], None)));
    }
    f.extend(parser.flush());
    let work = MARK_WORK.with(|c| c.get());
    assert_eq!(f.len(), 1);
    assert_eq!(f[0].data.len(), 4250);
    assert!(work <= 32 * packets, "{work} marks for {packets} packets");
}

// A unit held for its dependent, then followed by a core alone, is not counted as a loss.
#[test]
fn a_core_only_unit_split_across_packets_is_kept() {
    let i = make_eac3_frame(0, 0, 160);
    let d = make_eac3_frame(1, 0, 256);
    let data = [&i[..], &d, &i, &i].concat();
    let split = data.len() - 60;
    let (parser, f) = parse_all(vec![
        ac3_pes(data[..split].to_vec(), Some(90_000)),
        ac3_pes(data[split..].to_vec(), None),
    ]);
    let pts: Vec<i64> = f.iter().map(|f| f.pts_ns).collect();
    assert_eq!(pts, slot_pts(&[0, 1, 2]));
    assert_eq!(parser.tally.dropped_frames(), 0);
}

#[test]
fn drop_reason_labels_are_the_logged_names() {
    let labels = [
        DropReason::TrackPoisoned,
        DropReason::Bsid,
        DropReason::Crc,
        DropReason::Size,
    ]
    .map(DropReason::as_str);
    assert_eq!(labels, ["track-poisoned", "bsid", "crc", "size"]);
}

// A dependent with damaged type bits, cut by a gap, is not a lost unit of its own.
#[test]
fn a_damaged_dependent_cut_by_a_gap_is_not_a_lost_unit() {
    let i = make_eac3_frame(0, 0, 160);
    let d = make_eac3_frame(1, 0, 256);
    let mut bad = d.clone();
    bad[2] &= 0x07;
    let head = [&i[..], &d, &i, &bad[..200]].concat();
    let after = Packet {
        discontinuity: true,
        ..ac3_pes([&i[..], &d].concat(), None)
    };
    let (parser, f) = parse_all(vec![ac3_pes(head, Some(90_000)), after]);
    let pts: Vec<i64> = f.iter().map(|f| f.pts_ns).collect();
    assert_eq!(pts, slot_pts(&[0, 1, 2]));
    assert_eq!(parser.tally.dropped_frames(), 0);
}

#[test]
fn a_lost_dependent_is_reported() {
    let i = make_eac3_frame(0, 0, 160);
    let d = make_eac3_frame(1, 0, 256);
    let z = vec![0u8; 256];
    let data = [&i[..], &d, &i, &z, &i, &d, &i, &d].concat();
    let (_, events) = crate::testlog::capture(|| parse_all(vec![ac3_pes(data, Some(90_000))]));
    assert!(events.iter().any(|e| {
        e.level == tracing::Level::WARN && e.message().contains("extension substreams")
    }));
}

// Behind a gap lies the tail of the frame it cut, which may hold a false syncword.
#[test]
fn a_false_sync_in_the_tail_behind_a_gap_is_no_loss() {
    let good = make_ac3_frame(0, 20);
    let mut tail = [0x22u8; 40];
    tail[10..16].copy_from_slice(&[0x0B, 0x77, 0x01, 0x01, 0x00, 0x40]);
    let mut behind = ac3_pes([&tail[..], &good, &good].concat(), Some(900_000));
    behind.discontinuity = true;
    let (p, frames) = parse_all(vec![ac3_pes(good.clone(), Some(90_000)), behind]);
    assert_eq!(frames.len(), 3);
    assert!(frames.iter().all(|f| f.data == good));
    assert_eq!(frames[1].pts_ns, pts_to_ns(900_000));
    assert_eq!(frames[2].pts_ns, pts_to_ns(900_000) + 32_000_000);
    assert_eq!(p.lost_units(), 0);

    // The next damaged frame is one again.
    let bad = make_corrupt_ac3_frame(0, 20);
    let mut behind = ac3_pes([&good[..], &bad, &good].concat(), Some(900_000));
    behind.discontinuity = true;
    let (p, _) = parse_all(vec![ac3_pes(good.clone(), Some(90_000)), behind]);
    assert_eq!(p.lost_units(), 1);
}

#[test]
fn a_frame_cut_just_before_its_end_is_no_loss() {
    let good = make_ac3_frame(0, 20);
    for short in [1, 2, 300] {
        let data = [&good[..], &good[..good.len() - short]].concat();
        let (p, frames) = parse_all(vec![ac3_pes(data, Some(90_000))]);
        assert_eq!(frames.len(), 1, "{short}");
        assert_eq!(p.lost_units(), 0, "{short}");
    }
}

#[test]
fn a_damaged_first_frame_running_past_its_packet_keeps_its_slot() {
    let good = make_ac3_frame(0, 20);
    let mut bad = good.clone();
    bad[4] = 36; // declares 2560 bytes
    let (_, f) = parse_all(vec![
        ac3_pes([&bad[..], &good, &good].concat(), Some(90_000)),
        ac3_pes(good.repeat(2), None),
    ]);
    let pts: Vec<i64> = f.iter().map(|f| f.pts_ns).collect();
    assert_eq!(pts, slot_pts(&[1, 2, 3, 4]));
}

#[test]
fn a_false_sync_before_the_first_frame_does_not_delay_it() {
    let good = make_ac3_frame(0, 20);
    let mut tail = [0x22u8; 40];
    tail[10..16].copy_from_slice(&[0x0B, 0x77, 0x01, 0x01, 0x00, 0x40]);
    let data = [&tail[..], &good, &good].concat();
    let (p, frames) = parse_all(vec![ac3_pes(data, Some(90_000))]);
    assert_eq!(frames.len(), 2);
    assert_eq!(frames[0].data, good, "the junk is not part of it");
    assert_eq!(frames[0].pts_ns, pts_to_ns(90_000));
    assert_eq!(p.lost_units(), 0);
}

// The tail of a frame lost at a gap is a fragment, even a word or two short of a frame (48 kHz
// has one size): the next one keeps its PES timestamp and nothing is counted.
#[test]
fn a_fragment_after_a_gap_is_no_loss() {
    let frame = make_ac3_frame(0, 30);
    for cut in [1, 2, 22] {
        let mut parser = Ac3Parser::new();
        assert_eq!(parser.parse(&ac3_pes(frame.clone(), Some(90_000))).len(), 1);
        let mut gap = ac3_pes([&frame[cut..], &frame[..]].concat(), Some(95_760));
        gap.discontinuity = true;
        let f = parser.parse(&gap);
        assert_eq!(f.len(), 1);
        assert_eq!(f[0].pts_ns, pts_to_ns(95_760), "cut {cut}");
        assert_eq!(parser.tally.dropped_frames(), 0, "cut {cut}");
    }
}

// 44.1 kHz frames differ by a word, so a lost run one word short of a frame is still one.
#[test]
fn a_lost_short_frame_at_44100_is_counted() {
    let long = make_ac3_frame(1, 21);
    let mut bad = make_ac3_frame(1, 20);
    bad[..2].fill(0);
    let mut parser = Ac3Parser::new();
    parser.parse(&ac3_pes([&long[..], &bad, &long].concat(), Some(90_000)));
    parser.flush();
    assert_eq!(parser.tally.dropped_frames(), 1);
}

// Work bound: failed frames that hold a good one just inside them are not all CRC-checked.
#[test]
fn failed_outer_frame_crc_work_is_bounded() {
    let good = make_eac3_frame(0, 0, 8);
    // A header declaring 4096 bytes, in front of two good frames.
    let data = [&[0x0B, 0x77, 0x07, 0xFF, 0x3F, 0x80][..], &good, &good]
        .concat()
        .repeat(8192);
    let len = data.len();
    let mut parser = Ac3Parser::new();
    OUTER_CRC_BYTES.with(|c| c.set(0));
    parser.parse(&ac3_pes(data, Some(90_000)));
    let checked = OUTER_CRC_BYTES.with(|c| c.get());
    assert!(checked > 0, "the fixture must reach the CRC check");
    assert!(
        checked <= 5 * len + 64 * 1024,
        "{checked} bytes checked for {len} fed"
    );
}

#[test]
fn one_packet_cannot_make_unbounded_frames() {
    let mut parser = Ac3Parser::new();
    let data = make_eac3_frame(0, 0, 8).repeat(70_000);
    assert_eq!(parser.parse(&ac3_pes(data, Some(90_000))).len(), 65_536);
    assert_eq!(parser.lost_units(), 1);
    let two = make_eac3_frame(0, 0, 160).repeat(2);
    let mut next = parser.parse(&ac3_pes(two, Some(900_000)));
    next.extend(parser.flush());
    assert_eq!(next.len(), 2);
}

// Behind a gap, packets without a syncword still say what the time is now.
#[test]
fn a_damaged_packet_behind_a_gap_sets_the_clock() {
    let good = make_ac3_frame(0, 30);
    let bad = vec![0x55u8; good.len()];
    for lost in [1, 2] {
        let mut packets = vec![ac3_pes(good.clone(), Some(900_000))];
        for i in 0..lost {
            packets.push(Packet {
                discontinuity: i == 0,
                ..ac3_pes(bad.clone(), Some(1_800_000 + i * 2_880))
            });
        }
        packets.push(ac3_pes(good.repeat(2), None));
        let (_, f) = parse_all(packets);
        let pts: Vec<i64> = f.iter().map(|f| f.pts_ns).collect();
        let first = 20_000_000_000 + lost * FRAME_NS;
        assert_eq!(pts, [10_000_000_000, first, first + FRAME_NS], "{lost}");
    }
}
