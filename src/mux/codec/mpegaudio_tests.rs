use super::*;

fn make_pes(data: Vec<u8>, pts: Option<i64>) -> PesPacket {
    PesPacket {
        source: None,
        pid: 0x1100,
        pts,
        dts: None,
        data,
        discontinuity: false,
    }
}

/// A valid MPEG-1 Layer III header: sync 0xFFF, version MPEG-1 (11), layer
/// III (01), bitrate_index 9, sample-rate 0 (44.1 kHz), no CRC. Bytes:
/// 0xFF 0xFB 0x90 0x00 — the canonical MP3 frame header. The header fixes the
/// frame at 417 bytes (128 kbit/s, 44.1 kHz), so there is no size argument.
const MP3_FRAME_BYTES: usize = 417;
fn mp3_frame() -> Vec<u8> {
    let mut f = vec![0xFF, 0xFB, 0x90, 0x00];
    f.resize(MP3_FRAME_BYTES, 0xAA);
    f
}

#[test]
fn mp3_frame_fixture_is_exactly_one_frame() {
    let f = mp3_frame();
    assert_eq!(
        frame_header(&f, &mut None, false).map(|h| h.bytes),
        Some(f.len())
    );
}

#[test]
fn valid_header_is_kept() {
    let mut p = MpegAudioParser::new();
    let f = p.parse(&make_pes(mp3_frame(), Some(90000)));
    assert_eq!(f.len(), 1);
    assert_eq!(f[0].pts_ns, pts_to_ns(90000));
    assert_eq!(p.dropped_frames(), 0);
}

#[test]
fn pes_without_pts_advances_by_sample_count() {
    // A PES with no PTS (legal for audio, e.g. after a discontinuity) must
    // advance from the last timestamp by sample count — resetting to 0 would corrupt
    // A/V sync. Mirrors the adts.rs guard test.
    let mut p = MpegAudioParser::new();
    p.parse(&make_pes(mp3_frame(), Some(90000)));
    let f = p.parse(&make_pes(mp3_frame(), None));
    assert_eq!(f.len(), 1);
    assert_eq!(
        f[0].pts_ns,
        pts_to_ns(90000) + 1152 * 1_000_000_000 / 44100,
        "continuation advances by one MPEG audio frame"
    );
}

// Same contract as ADTS: header is invalid → frame duration (which would
// come from the header) is unavailable, so drop duration is reported as
// zero, not derived/guessed.
#[test]
fn dropped_frames_are_counted_but_their_duration_is_not_invented() {
    let mut parser = MpegAudioParser::new();
    // Reserved layer field (00) — rejected per ISO/IEC 11172-3.
    let mut bad = mp3_frame();
    bad[1] &= !0b0000_0110;
    for i in 0..3 {
        let out = parser.parse(&make_pes(bad.clone(), Some(i * 90_000)));
        assert!(out.is_empty(), "an invalid MPEG-audio frame is not emitted");
    }
    assert_eq!(parser.dropped_frames(), 3, "every drop is counted");
    assert_eq!(
        parser.dropped_duration_ns(),
        0,
        "the duration comes from the header that just failed validation, so \
             it is reported as unmeasured rather than guessed"
    );
}

#[test]
fn reserved_version_field_is_dropped() {
    // version field = 01 (reserved) → rejected. byte1 = 111_01_01_1 = 0xEB
    // keeps the 11-bit sync (0xFF + top 3 bits 111) but sets version bits to 01.
    let mut p = MpegAudioParser::new();
    let mut frame = mp3_frame();
    frame[1] = 0xEB;
    let f = p.parse(&make_pes(frame, Some(90000)));
    assert!(f.is_empty(), "reserved version dropped");
    assert_eq!(p.dropped_frames(), 1);
}

#[test]
fn reserved_sample_rate_is_dropped() {
    // Sync present but sample-rate field = 3 (reserved) → rejected per spec.
    // 0xFF 0xFB then byte2 with bits 11..10 = 11: 0x9C.
    let mut p = MpegAudioParser::new();
    let mut frame = mp3_frame();
    frame[2] = 0x9C; // freq field = 3
    let f = p.parse(&make_pes(frame, Some(90000)));
    assert!(f.is_empty(), "reserved sample rate dropped");
    assert_eq!(p.dropped_frames(), 1);
}

#[test]
fn reserved_layer_is_dropped() {
    // Layer field 00 (reserved). byte1 bits 2..1 = 00 → 0xF9 keeps sync
    // (0xFFF needs byte1 top 3 bits set) and sets layer=00.
    let mut p = MpegAudioParser::new();
    let mut frame = mp3_frame();
    frame[1] = 0xF9; // 1111_1001: sync ok (top 3 =111), version 11, layer 00
    let f = p.parse(&make_pes(frame, Some(0)));
    assert!(f.is_empty(), "reserved layer dropped");
    assert_eq!(p.dropped_frames(), 1);
}

#[test]
fn bad_bitrate_index_15_is_dropped() {
    let mut p = MpegAudioParser::new();
    let mut frame = mp3_frame();
    frame[2] = 0xF0; // bitrate_index = 1111
    assert!(p.parse(&make_pes(frame, Some(0))).is_empty());
    assert_eq!(p.dropped_frames(), 1);
}

#[test]
fn free_format_bitrate_zero_is_kept() {
    // Free format (bitrate_index == 0) is legal and decodable — it must NOT
    // be dropped (that would be a false positive on a clean stream).
    let mut p = MpegAudioParser::new();
    let mut frame = mp3_frame();
    frame[2] = 0x00; // bitrate_index = 0000 (free format); sync/layer/rate ok
    // Its size is the spacing to the next header: the last frame waits for EOS.
    let mut f = p.parse(&make_pes(frame.repeat(2), Some(0)));
    f.extend(p.flush());
    assert_eq!(f.len(), 2, "free-format frames kept");
    assert_eq!(p.dropped_frames(), 0);
}

// Free-format frame: bitrate_index 0, 44.1 kHz, no padding, 300 bytes total.
fn free_frame() -> Vec<u8> {
    let mut f = vec![0xFF, 0xFB, 0x00, 0x00];
    f.resize(300, 0xAA);
    f
}

// Free-format size comes from sync spacing, so several frames in one PES each get
// one frame's duration instead of one AU swallowing the rest of the buffer.
#[test]
fn free_format_frames_in_one_pes_are_split_with_distinct_pts() {
    let mut p = MpegAudioParser::new();
    let mut f = p.parse(&make_pes(free_frame().repeat(3), Some(0)));
    assert_eq!(f.len(), 2, "the third awaits a confirming header");
    f.extend(p.flush());
    assert_eq!(f.len(), 3, "EOS emits the known-size third");
    for (i, fr) in f.iter().enumerate() {
        assert_eq!(fr.data, free_frame());
        assert_eq!(fr.pts_ns, i as i64 * (1152 * 1_000_000_000i64 / 44100));
    }
}

// A learned free-format size excludes padding: a padded frame (padding bit set) is one slot
// longer, so the next header is looked for one byte later.
#[test]
fn free_format_frames_with_alternating_padding_keep_their_exact_bytes() {
    let plain = free_frame();
    let mut padded = free_frame();
    padded[2] |= 0x02; // padding bit
    padded.push(0xAA); // Layer III padding is one slot
    let (plain, padded) = (plain.as_slice(), padded.as_slice());
    // Starting on a padded frame learns the size from a padded spacing.
    for frames in [
        [plain, padded, plain, padded, plain, padded],
        [padded, plain, padded, plain, padded, plain],
    ] {
        let mut p = MpegAudioParser::new();
        let mut f = p.parse(&make_pes(frames.concat(), Some(0)));
        f.extend(p.flush());
        assert_eq!(f.len(), 6);
        for (got, want) in f.iter().zip(frames) {
            assert_eq!(got.data, want);
        }
        assert_eq!(p.dropped_frames(), 0);
    }
}

#[test]
fn free_format_frame_split_across_pes_reassembles() {
    let data = free_frame().repeat(2);
    for split in [1, 4, 150, 299, 300, 301, 450] {
        let mut p = MpegAudioParser::new();
        let mut f = p.parse(&make_pes(data[..split].to_vec(), Some(0)));
        f.extend(p.parse(&make_pes(data[split..].to_vec(), None)));
        f.extend(p.parse(&make_pes(free_frame(), None)));
        f.extend(p.flush());
        assert_eq!(f.len(), 3, "split {split}");
        assert!(f.iter().all(|fr| fr.data == free_frame()), "split {split}");
    }
}

// A false free-format header in a CBR stream never finds a matching successor; the
// wait is capped at the largest legal free-format frame, so CBR framing resumes.
#[test]
fn false_free_format_header_does_not_stall_cbr() {
    let mut p = MpegAudioParser::new();
    let mut first = vec![0xFF, 0xFB, 0x00, 0x00];
    first.extend_from_slice(&mp3_frame());
    let mut n = p.parse(&make_pes(first, Some(0))).len();
    for _ in 0..9 {
        n += p.parse(&make_pes(mp3_frame(), None)).len();
    }
    assert_eq!(
        n, 10,
        "every CBR frame emitted without waiting for the buffer cap"
    );
}

// A matching header closer than a minimal frame is not the spacing; keep looking.
#[test]
fn too_close_free_format_match_is_skipped() {
    let mut data = vec![0xFF, 0xFB, 0x00, 0x00];
    data.extend_from_slice(&free_frame().repeat(3));
    let f = MpegAudioParser::new().parse(&make_pes(data, Some(0)));
    // The header 4 bytes in is skipped, so the first frame spans to the one at 304.
    let sizes: Vec<usize> = f.iter().map(|fr| fr.data.len()).collect();
    assert_eq!(sizes, [304, 300]);
}

// The learned size is re-checked against the next header: a new stream after a gap
// (or a size change) is relearned rather than misframed.
#[test]
fn free_format_size_is_relearned() {
    let short = |n: usize| {
        let mut f = free_frame();
        f.truncate(n);
        f
    };
    let mut p = MpegAudioParser::new();
    assert!(
        !p.parse(&make_pes(free_frame().repeat(3), Some(0)))
            .is_empty()
    );
    let gap = PesPacket {
        discontinuity: true,
        ..make_pes(short(200).repeat(3), Some(900_000))
    };
    let f = p.parse(&gap);
    assert_eq!(
        f[0].data.len(),
        300,
        "the pending pre-gap frame is emitted first"
    );
    assert!(f.len() > 1);
    assert!(
        f[1..].iter().all(|fr| fr.data.len() == 200),
        "relearned after the gap"
    );
    let mut p = MpegAudioParser::new();
    let mut data = free_frame().repeat(2);
    data.extend_from_slice(&short(200).repeat(3));
    let f = p.parse(&make_pes(data, Some(0)));
    let sizes: Vec<usize> = f.iter().map(|fr| fr.data.len()).collect();
    assert_eq!(sizes, [300, 300, 200, 200], "relearned on a size change");
}

// A lone free-format frame has no successor to size it; EOS emits it.
#[test]
fn lone_free_format_frame_is_emitted_at_flush() {
    let mut p = MpegAudioParser::new();
    assert!(p.parse(&make_pes(free_frame(), Some(0))).is_empty());
    let f = p.flush();
    assert_eq!(f.len(), 1);
    assert_eq!(f[0].data, free_frame());
}

// Layer II free format at 768 kbit/s, 48 kHz: 2304-byte frames, above any table rate.
#[test]
fn high_rate_layer2_free_format_frames() {
    let mut frame = vec![0xFF, 0xFD, 0x04, 0x00];
    frame.resize(2304, 0xAA);
    let mut p = MpegAudioParser::new();
    let mut f = p.parse(&make_pes(frame.repeat(3), Some(0)));
    f.extend(p.flush());
    assert_eq!(f.len(), 3);
    assert!(f.iter().all(|fr| fr.data == frame));
}

// The complete free-format frame awaiting its successor is emitted before a gap
// clears the buffer, not silently lost.
#[test]
fn pending_free_format_frame_survives_a_discontinuity() {
    let mut p = MpegAudioParser::new();
    let mut f = p.parse(&make_pes(free_frame().repeat(2), Some(0)));
    let gap = PesPacket {
        discontinuity: true,
        ..make_pes(free_frame().repeat(2), Some(900_000))
    };
    f.extend(p.parse(&gap));
    assert_eq!(
        f.len(),
        3,
        "both pre-gap frames plus the first post-gap one"
    );
    assert_eq!(p.dropped_frames(), 0);
}

// At EOS the learned size frames the last unit; trailing ID3v1 "TAG" bytes are not
// absorbed into it.
#[test]
fn eos_uses_learned_size_not_trailing_junk() {
    let mut data = free_frame().repeat(2);
    data.extend_from_slice(b"TAG");
    data.resize(data.len() + 125, b' ');
    let mut p = MpegAudioParser::new();
    let mut f = p.parse(&make_pes(data, Some(0)));
    f.extend(p.flush());
    assert_eq!(f.len(), 2);
    assert!(f.iter().all(|fr| fr.data == free_frame()));
}

// L042: a first PES that starts mid-frame frames from the first chained header.
#[test]
fn a_first_pes_starting_mid_frame_frames_from_the_first_header() {
    let mut data = vec![0x11; 100];
    data.extend_from_slice(&mp3_frame().repeat(2));
    let mut p = MpegAudioParser::new();
    let f = p.parse(&make_pes(data, Some(90_000)));
    assert_eq!(f.len(), 2);
    assert!(f.iter().all(|fr| fr.data == mp3_frame()));
    assert_eq!(f[0].pts_ns, pts_to_ns(90_000));
}

// Both sides of one rule: after a drop, a frame whose size cannot be settled by EOS is no
// lock. A lone real free-format frame there is lost (free format never occurs on DVD/BD),
// so a false free-format header in corrupt payload cannot swallow the good frames after it.
#[test]
fn a_free_format_size_unsettled_at_eos_is_no_lock() {
    let mut bad = mp3_frame();
    bad[2] = 0x9C; // reserved sample rate
    let mut p = MpegAudioParser::new();
    assert_eq!(p.parse(&make_pes(mp3_frame(), Some(0))).len(), 1);
    p.parse(&make_pes([bad.clone(), free_frame()].concat(), None));
    assert!(
        p.flush().is_empty(),
        "limit: the lone free-format frame is not emitted"
    );

    let mut fake_in_bad = bad;
    fake_in_bad[40..44].copy_from_slice(&[0xFF, 0xFB, 0x00, 0x00]); // free format, no successor
    let tail = [mp3_frame(), mp3_frame()].concat();
    let mut p = MpegAudioParser::new();
    let mut f = p.parse(&make_pes(mp3_frame(), Some(0)));
    f.extend(p.parse(&make_pes([&fake_in_bad[..], &tail].concat(), None)));
    f.extend(p.flush());
    assert_eq!(
        f.len(),
        3,
        "both good frames after the false header are kept"
    );
}

// A good frame between two corrupt ones is kept: it ends at a sync-shaped header and
// matches the stream's key. A stray header with another sampling rate is not.
#[test]
fn good_then_corrupt_frames_keep_the_good_one() {
    let mut bad = mp3_frame();
    bad[2] = 0x9C; // reserved sample rate
    let mut fake = vec![0xFF, 0xFB, 0x14, 0x00]; // 32 kbit/s at 48 kHz (96 bytes)
    fake.resize(96, 0x11);
    bad[40..136].copy_from_slice(&fake);
    bad[136..138].copy_from_slice(&[0xFF, 0xE0]);
    let data = [mp3_frame(), bad.clone(), mp3_frame(), bad, mp3_frame()].concat();
    let mut p = MpegAudioParser::new();
    let mut f = p.parse(&make_pes(data, Some(0)));
    f.extend(p.flush());
    assert_eq!(f.len(), 3);
    assert!(f.iter().all(|fr| fr.data == mp3_frame()));
    assert_eq!(p.dropped_frames(), 2);
}

// [11172-3 §2.4.2.3] "'00' stereo / '01' joint_stereo (intensity_stereo and/or ms_stereo)":
// a stereo stream may code any frame as joint_stereo, so after a drop that frame is kept.
#[test]
fn a_joint_stereo_frame_in_a_stereo_stream_is_kept_after_a_drop() {
    let mut bad = mp3_frame();
    bad[2] = 0x9C; // reserved sample rate
    let mut joint = mp3_frame();
    joint[3] = 0x40; // mode '01' joint_stereo
    let data = [mp3_frame(), bad.clone(), joint.clone(), bad, mp3_frame()].concat();
    let mut p = MpegAudioParser::new();
    let mut f = p.parse(&make_pes(data, Some(0)));
    f.extend(p.flush());
    assert_eq!(f.len(), 3);
    assert_eq!(f[1].data, joint);
}

// [11172-3 §2.4.2.3] "To change the layer, a reset of the decoder is required." and "A reset
// of the decoder is required to change the sampling rate." Mode may change (e.g. stereo to
// single_channel at a programme boundary), so after a drop such a frame is kept.
#[test]
fn a_mode_change_is_kept_after_a_drop() {
    let with_mode = |mode: u8| {
        let mut f = mp3_frame();
        f[3] = mode << 6;
        f
    };
    let mut bad = mp3_frame();
    bad[2] = 0x9C; // reserved sample rate
    for (from, to) in [(0, 3), (1, 2)] {
        let data = [
            with_mode(from),
            bad.clone(),
            with_mode(to),
            bad.clone(),
            with_mode(to),
        ];
        let mut p = MpegAudioParser::new();
        let mut f = p.parse(&make_pes(data.concat(), Some(0)));
        f.extend(p.flush());
        assert_eq!(f.len(), 3, "mode {from} to {to}");
        assert_eq!(f[1].data, with_mode(to), "mode {from} to {to}");
    }
}

// A 4-byte header: version 3 = ID '1' (11172-3), 2 = ID '0' (13818-3); layer 3/2/1 = I/II/III.
fn mpa(version: u8, layer: u8, bitrate_index: u8, sf: u8, padding: u8, mode: u8) -> Vec<u8> {
    let mut f = vec![0xFF, 0xE1 | version << 3 | layer << 1];
    f.extend([bitrate_index << 4 | sf << 2 | padding << 1, mode << 6]);
    f
}
fn hdr(f: &[u8]) -> Option<Header> {
    frame_header(f, &mut None, false)
}

// [11172-3 §2.4.2.3] syncword: "the bit string '1111 1111 1111'." (11 of them checked).
#[test]
fn spec_syncword() {
    let f = mpa(3, 1, 9, 0, 0, 0);
    assert!(matches!(mpa_verdict(&f), MpaVerdict::Valid));
    for bit in 0..11 {
        let mut g = f.clone();
        g[bit / 8] &= !(0x80 >> (bit % 8));
        assert!(
            matches!(mpa_verdict(&g), MpaVerdict::NoSync),
            "sync bit {bit}"
        );
    }
}

// [13818-3 §2.4.2.3] ID: "Equals '1' for ISO/IEC 11172-3, '0' for extension to lower
// sampling frequencies." Its sampling_frequency table: "'00' 22,05", "'01' 24", "'10' 16".
#[test]
fn spec_id_selects_the_sampling_frequency_table() {
    for (sf, mpeg1, mpeg2) in [(0, 44100, 22050), (1, 48000, 24000), (2, 32000, 16000)] {
        assert_eq!(hdr(&mpa(3, 2, 4, sf, 0, 0)).unwrap().rate, mpeg1);
        assert_eq!(hdr(&mpa(2, 2, 4, sf, 0, 0)).unwrap().rate, mpeg2);
    }
}

// [11172-3 §2.4.2.3] sampling_frequency: "'11' reserved"; [13818-3] likewise for ID '0'.
#[test]
fn spec_sampling_frequency_11_is_reserved() {
    for version in [3, 2] {
        assert!(matches!(
            mpa_verdict(&mpa(version, 2, 4, 3, 0, 0)),
            MpaVerdict::Invalid
        ));
    }
}

// [11172-3 §2.4.2.3] Layer: "11" Layer I, "10" Layer II, "01" Layer III, "00" reserved.
#[test]
fn spec_layer_table() {
    let samples = |layer| hdr(&mpa(3, layer, 4, 0, 0, 0)).map(|h| h.samples);
    assert_eq!(
        [samples(3), samples(2), samples(1)],
        [Some(384), Some(1152), Some(1152)]
    );
    assert!(matches!(
        mpa_verdict(&mpa(3, 0, 4, 0, 0, 0)),
        MpaVerdict::Invalid
    ));
}

// [11172-3 §2.4.2.3] bit_rate_index rows (Layer I / II / III kbit/s): '0001' 32 32 32,
// '0010' 64 48 40, '1001' 288 160 128, '1110' 448 384 320.
#[test]
fn spec_mpeg1_bitrate_table() {
    for (i, l1, l2, l3) in [
        (1, 32, 32, 32),
        (2, 64, 48, 40),
        (9, 288, 160, 128),
        (14, 448, 384, 320),
    ] {
        assert_eq!(
            (MPEG1_L1[i], MPEG1_L2[i], MPEG1_L3[i]),
            (l1, l2, l3),
            "index {i}"
        );
    }
}

// [13818-3 §2.4.2.3] "for ID=0" (Layer I / Layer II, Layer III kbit/s): '0001' 32 8,
// '1001' 144 80, '1110' 256 160, '1111' forbidden forbidden.
#[test]
fn spec_mpeg2_bitrate_table() {
    for (i, l1, l23) in [(1, 32, 8), (9, 144, 80), (14, 256, 160)] {
        assert_eq!((MPEG2_L1[i], MPEG2_L23[i]), (l1, l23), "index {i}");
    }
    for layer in 1..4 {
        assert!(matches!(
            mpa_verdict(&mpa(2, layer, 15, 0, 0, 0)),
            MpaVerdict::Invalid
        ));
        assert!(matches!(
            mpa_verdict(&mpa(3, layer, 15, 0, 0, 0)),
            MpaVerdict::Invalid
        ));
    }
}

// [11172-3 §2.4.2.3] bit_rate_index: "The all zero value indicates the 'free format'
// condition": legal, sized by the distance to the next syncword.
#[test]
fn spec_free_format_is_legal() {
    assert!(matches!(
        mpa_verdict(&mpa(3, 1, 0, 0, 0, 0)),
        MpaVerdict::Valid
    ));
}

// [11172-3 §2.4.3.1] "N = 12 * bit_rate / sampling_frequency." for Layer I, in slots of
// four bytes ([§2.1]); padding_bit '1': "the frame contains an additional slot".
#[test]
fn spec_layer1_frame_is_n_four_byte_slots() {
    // 384 kbit/s at 48 kHz: N = 96 slots.
    assert_eq!(hdr(&mpa(3, 3, 12, 1, 0, 0)).unwrap().bytes, 96 * 4);
    assert_eq!(hdr(&mpa(3, 3, 12, 1, 1, 0)).unwrap().bytes, 97 * 4);
}

// [11172-3 §2.4.3.1] "N = 144 * bit_rate / sampling_frequency." (Layers II and III) "If this
// calculation does not give an integer number the result is truncated".
#[test]
fn spec_layer2_and_3_frames_are_n_byte_slots() {
    assert_eq!(hdr(&mpa(3, 2, 10, 1, 0, 0)).unwrap().bytes, 576); // 192 kbit/s, 48 kHz
    assert_eq!(hdr(&mpa(3, 2, 10, 1, 1, 0)).unwrap().bytes, 577);
    assert_eq!(hdr(&mpa(3, 1, 9, 0, 0, 0)).unwrap().bytes, 417); // 128 kbit/s: 417.96
    assert_eq!(hdr(&mpa(3, 1, 9, 0, 1, 0)).unwrap().bytes, 418);
}

// [11172-3 §2.4.2.3] protection_bit: "Equals '1' if no redundancy has been added, '0' if
// redundancy has been added." The crc_check stays inside the frame; the size is the same.
#[test]
fn spec_protection_bit_does_not_change_the_frame_size() {
    let plain = mpa(3, 1, 9, 0, 0, 0);
    let mut crc = plain.clone();
    crc[1] &= !1;
    assert!(matches!(mpa_verdict(&crc), MpaVerdict::Valid));
    let (a, b) = (hdr(&crc).unwrap(), hdr(&plain).unwrap());
    assert_eq!((a.bytes, a.skip), (b.bytes, b.skip));
}

// [11172-3 §2.4.2.3] "To change the layer, a reset of the decoder is required." and "A reset
// of the decoder is required to change the sampling rate."; "Layer III supports variable
// bitrate by switching the bit_rate_index". Nothing restricts the mode, so it is not keyed.
#[test]
fn spec_stream_key() {
    let key = |f: Vec<u8>| mpa_stream_key(&f);
    let base = key(mpa(3, 1, 9, 0, 0, 0));
    assert_eq!(
        base,
        key(mpa(3, 1, 11, 0, 1, 0)),
        "bitrate and padding vary"
    );
    for mode in 1..4 {
        assert_eq!(
            base,
            key(mpa(3, 1, 9, 0, 0, mode)),
            "mode {mode} may change"
        );
    }
    assert_ne!(base, key(mpa(3, 2, 9, 0, 0, 0)), "layer");
    assert_ne!(base, key(mpa(3, 1, 9, 1, 0, 0)), "sampling_frequency");
    assert_ne!(base, key(mpa(2, 1, 9, 0, 0, 0)), "ID");
}

#[test]
fn a_packet_without_sync_is_no_frame() {
    // MPEG audio has no headerless form: nothing to emit, and the track says so.
    let mut p = MpegAudioParser::new();
    let f = p.parse(&make_pes(vec![0x00, 0x11, 0x22, 0x33, 0x44], Some(0)));
    assert!(f.is_empty());
    assert!(p.flush().is_empty());
    assert_eq!(p.dropped_frames(), 1);
}

#[test]
fn drop_preserves_sync_via_own_pts() {
    let mut p = MpegAudioParser::new();
    let mut bad = mp3_frame();
    bad[2] = 0x9C; // reserved sample rate
    assert!(p.parse(&make_pes(bad, Some(90000))).is_empty());
    // The first frame after a drop waits for a successor to confirm it, here EOS.
    let mut f = p.parse(&make_pes(mp3_frame(), Some(96000)));
    f.extend(p.flush());
    assert_eq!(f.len(), 1);
    assert_eq!(
        f[0].pts_ns,
        pts_to_ns(96000),
        "next frame keeps its own PTS"
    );
}

// Complete frames have already been emitted; EOF must not turn a trailing invalid header or
// partial frame into another access unit.
#[test]
fn flush_adds_no_phantom_frame_after_the_last_real_packet() {
    let mut p = MpegAudioParser::new();
    let mut emitted = Vec::new();
    emitted.extend(p.parse(&make_pes(mp3_frame(), Some(90_000))));
    emitted.extend(p.parse(&make_pes(mp3_frame(), Some(180_000))));
    // An invalid header (version field 01 = reserved) is dropped, not buffered.
    emitted.extend(p.parse(&make_pes(vec![0xFF, 0xEB, 0x90, 0x00, 0xAA], Some(270_000))));
    assert_eq!(emitted.len(), 2, "two valid packets out, one dropped");
    assert_eq!(p.dropped_frames(), 1);

    let tail = p.flush();
    assert!(
        tail.is_empty(),
        "nothing is buffered past the last packet; flush produced {:?}",
        tail.iter()
            .map(|f| (f.pts_ns, f.data.len()))
            .collect::<Vec<_>>()
    );
    // Total frame count over the whole stream equals the valid input count —
    // a manufactured tail frame would break this even if it were non-empty.
    assert_eq!(emitted.len() + tail.len(), 2);
}

// The `codec/mod.rs` text guard can't see `source: facts.source`; only a
// runtime check proves an emitted frame carries the byte it was read from
// (needed for multi-clip placement by byte, not timestamp inference).
#[test]
fn an_emitted_frame_carries_the_packets_source_offset() {
    let mut p = MpegAudioParser::new();
    let mut pes = make_pes(mp3_frame(), Some(90_000));
    pes.source = Some(crate::pes::SourcePos::at_byte(7_777));
    let f = p.parse(&pes);
    assert!(!f.is_empty(), "the frame is emitted");
    assert_eq!(f[0].source.map(|s| s.byte), Some(7_777));
}
#[test]
fn every_pes_split_reassembles_a_complete_mpeg_frame() {
    let data = mp3_frame();
    for split in 1..data.len() {
        let mut p = MpegAudioParser::new();
        assert!(
            p.parse(&make_pes(data[..split].to_vec(), Some(90000)))
                .is_empty()
        );
        let frames = p.parse(&make_pes(data[split..].to_vec(), None));
        assert_eq!(frames.len(), 1, "split {split}");
        assert_eq!(frames[0].data, data);
        assert_eq!(frames[0].pts_ns, 1_000_000_000);
        assert_eq!(p.dropped_frames(), 0);
    }
}

#[test]
fn multiple_mpeg_frames_in_one_pes_get_distinct_timestamps() {
    let data = mp3_frame();
    let mut p = MpegAudioParser::new();
    let frames = p.parse(&make_pes(data.repeat(3), Some(0)));
    assert_eq!(frames.len(), 3);
    for (i, frame) in frames.iter().enumerate() {
        assert_eq!(frame.data, data);
        assert_eq!(frame.pts_ns, i as i64 * (1152 * 1_000_000_000i64 / 44100));
    }
}

#[test]
fn frame_sizes_cover_versions_layers_and_padding() {
    for (header, bytes, samples, rate) in [
        ([0xff, 0xfb, 0x90, 0], 417, 1152, 44100),
        ([0xff, 0xfb, 0x92, 0], 418, 1152, 44100),
        ([0xff, 0xfd, 0xa4, 0], 576, 1152, 48000),
        ([0xff, 0xff, 0x90, 0], 312, 384, 44100),
        ([0xff, 0xf3, 0x80, 0], 208, 576, 22050),
        ([0xff, 0xe3, 0x80, 0], 417, 576, 11025),
    ] {
        let h = frame_header(&header, &mut None, false).unwrap();
        assert_eq!((h.bytes, h.samples, h.rate), (bytes, samples, rate));
    }
}

// A free-format header (bitrate_index 0) followed by zeros: no successor sync exists.
fn free_no_successor(version: u8, layer: u8, len: usize) -> Vec<u8> {
    let mut f = mpa(version, layer, 0, 0, 0, 0);
    f.resize(len, 0);
    f
}

#[test]
fn free_format_search_ceilings_are_exact_per_layer() {
    // (version, layer code, largest legal free-format frame in bytes)
    for (version, layer, max) in [
        (3, 3, 1536),
        (3, 2, 4608),
        (3, 1, 2597),
        (2, 1, 1302),
        (2, 3, 1536),
    ] {
        assert!(
            hdr(&free_no_successor(version, layer, max + 3)).is_none(),
            "v{version} l{layer}: no successor within {max} is not a header"
        );
        let h = hdr(&free_no_successor(version, layer, max + 2));
        assert_eq!(
            h.map(|h| h.bytes),
            Some(max + 3),
            "v{version} l{layer}: one byte short of the ceiling still waits"
        );
    }
}

#[test]
fn free_format_bytes_learned_size_waits_then_relearns() {
    let sync = [0xFF, 0, 0];
    let with_sync_at = |len: usize, at: usize| {
        let mut d = vec![0u8; len];
        d[at..at + 3].copy_from_slice(&sync);
        d
    };
    // Learned size 10: two bytes short of the predicted next header, wait.
    let mut fs = Some(10);
    assert_eq!(
        free_format_bytes(&with_sync_at(12, 6), &mut fs, 0, 100, false),
        Some(13)
    );
    assert_eq!(fs, Some(10), "the learned size stands while waiting");
    // A full header-width past the prediction with no header there: relearn.
    let mut fs = Some(10);
    assert_eq!(
        free_format_bytes(&with_sync_at(13, 6), &mut fs, 0, 100, false),
        Some(6)
    );
    assert_eq!(fs, Some(6));
    // Header exactly where predicted.
    let mut fs = Some(10);
    assert_eq!(
        free_format_bytes(&with_sync_at(13, 10), &mut fs, 0, 100, false),
        Some(10)
    );
}

#[test]
fn free_format_bytes_learned_size_includes_padding_and_eos() {
    let mut fs = Some(10);
    let d = vec![0u8; 12];
    assert_eq!(free_format_bytes(&d, &mut fs, 2, 100, true), Some(12));
    let mut fs = Some(10);
    assert_eq!(
        free_format_bytes(&d[..11], &mut fs, 2, 100, true),
        Some(12),
        "at eos, fewer than a frame's bytes waits"
    );
}

#[test]
fn free_format_bytes_learns_size_without_padding() {
    let mut d = vec![0u8; 20];
    d[8..11].copy_from_slice(&[0xFF, 0, 0]);
    let mut fs = None;
    assert_eq!(free_format_bytes(&d, &mut fs, 2, 100, false), Some(8));
    assert_eq!(fs, Some(6), "padding is not part of the learned size");
}

#[test]
fn free_format_bytes_ceiling_and_eos_boundaries() {
    let d = |n: usize| vec![0u8; n];
    assert_eq!(free_format_bytes(&d(23), &mut None, 0, 20, false), None);
    assert_eq!(free_format_bytes(&d(22), &mut None, 0, 20, false), Some(23));
    // eos: a lone frame must be longer than its padding plus a header.
    assert_eq!(free_format_bytes(&d(6), &mut None, 2, 100, true), Some(7));
    assert_eq!(free_format_bytes(&d(7), &mut None, 2, 100, true), Some(7));
    assert_eq!(free_format_bytes(&d(9), &mut None, 2, 100, true), Some(9));
}

#[test]
fn stream_key_ignores_the_protection_bit() {
    let a = mpa(3, 1, 9, 0, 0, 0);
    let mut b = a.clone();
    b[1] &= !1;
    assert_ne!(a[1], b[1]);
    assert_eq!(mpa_stream_key(&a), mpa_stream_key(&b));
}

#[test]
fn measured_drop_duration_is_reported_by_the_parser() {
    let mut p = MpegAudioParser::new();
    p.parse(&make_pes(mp3_frame(), Some(0)));
    let mut bad = mp3_frame();
    bad[1] &= !0b0000_0110;
    p.parse(&make_pes([bad.clone(), bad].concat(), None));
    p.parse(&make_pes(
        [mp3_frame(), mp3_frame()].concat(),
        Some(3 * 2351),
    ));
    p.flush();
    assert!(p.dropped_frames() >= 1);
    assert!(p.dropped_duration_ns() > 0, "the timestamp gap is measured");
}

// A stream joined mid-frame, whose first header runs past the packet, waits for that frame.
#[test]
fn a_first_header_running_past_the_packet_is_waited_for() {
    let mut f = mpa(3, 2, 14, 1, 0, 0);
    f.resize(1152, 0);
    let mut first = vec![0x11u8; 900];
    first.extend_from_slice(&f[..1110]);
    let second = [&f[1110..], &f[..]].concat();
    let mut p = MpegAudioParser::new();
    assert!(p.parse(&make_pes(first, Some(90_000))).is_empty());
    let got = p.parse(&make_pes(second, Some(92_160)));
    assert_eq!(got.len(), 2);
    assert!(got.iter().all(|g| g.data == f));
    assert_eq!(got[0].pts_ns, 1_000_000_000);
    assert_eq!(got[1].pts_ns, 1_024_000_000);
}

#[test]
fn a_false_bitrate_at_the_end_keeps_the_frames_behind_it() {
    let mut bad = mp3_frame();
    bad[2] = 0xE0; // 320 kbit/s: declares 1044 bytes
    let data = [mp3_frame(), mp3_frame(), bad, mp3_frame()].concat();
    let mut p = MpegAudioParser::new();
    let mut f = p.parse(&make_pes(data, Some(90_000)));
    f.extend(p.flush());
    let lens: Vec<usize> = f.iter().map(|f| f.data.len()).collect();
    assert_eq!(lens, [MP3_FRAME_BYTES; 3]);
    assert_eq!(p.dropped_frames(), 1);
}

#[test]
fn a_leading_fragment_is_not_a_frame() {
    let mut p = MpegAudioParser::new();
    let mut f = p.parse(&make_pes(vec![0x11; 100], Some(90_000)));
    f.extend(p.parse(&make_pes(mp3_frame().repeat(2), Some(92_351))));
    f.extend(p.flush());
    assert_eq!(f.len(), 2);
    assert!(f.iter().all(|f| f.data == mp3_frame()));
    assert_eq!(f[0].pts_ns, pts_to_ns(92_351));
    assert_eq!(p.dropped_frames(), 0);
}

#[test]
fn a_split_second_header_does_not_cost_a_frame() {
    let frame = mp3_frame();
    let mut first = vec![0x11; 100];
    first.extend_from_slice(&frame);
    first.extend_from_slice(&frame[..2]);
    let mut p = MpegAudioParser::new();
    let mut f = p.parse(&make_pes(first, Some(90_000)));
    f.extend(p.parse(&make_pes(frame[2..].to_vec(), None)));
    f.extend(p.flush());
    assert_eq!(f.len(), 2);
    assert!(f.iter().all(|f| f.data == frame));
}

#[test]
fn only_a_false_sync_behind_a_gap_is_no_loss() {
    let frame = mp3_frame();
    let mut false_sync = [0x11u8; 60];
    false_sync[20..24].copy_from_slice(&frame[..4]);
    for (gap, lost) in [(true, 0), (false, 1)] {
        let mut p = MpegAudioParser::new();
        let mut f = p.parse(&make_pes(frame.repeat(3), Some(90_000)));
        let mut next = make_pes([&false_sync[..], &frame.repeat(3)].concat(), Some(900_000));
        next.discontinuity = gap;
        f.extend(p.parse(&next));
        f.extend(p.flush());
        assert_eq!(f.len(), 6, "{gap}");
        assert_eq!(p.lost_units(), lost, "{gap}");
    }
}

// A gap flagged on an empty packet still ends the run: the fragment behind it is no loss.
#[test]
fn a_gap_on_an_empty_packet_does_not_count_a_false_loss() {
    let mut p = MpegAudioParser::new();
    let mut f = p.parse(&make_pes(mp3_frame(), Some(90_000)));
    let mut gap = make_pes(Vec::new(), None);
    gap.discontinuity = true;
    f.extend(p.parse(&gap));
    let tail = [vec![0xAA; 217], mp3_frame().repeat(3)].concat();
    f.extend(p.parse(&make_pes(tail, None)));
    f.extend(p.flush());
    assert_eq!(f.len(), 4);
    assert_eq!(p.lost_units(), 0);
}

#[test]
fn a_false_first_header_is_not_a_frame() {
    let mut mp2 = mpa(3, 2, 8, 1, 0, 0);
    mp2.resize(hdr(&mp2).expect("a valid header").bytes, 0x55);
    let heads: [&[u8]; 2] = [
        &[0xFF, 0xFB, 0x90, 0x00],
        &[0xFF, 0x12, 0xFF, 0xFB, 0x90, 0x00],
    ];
    for head in heads {
        let data = [head.to_vec(), vec![0x55; 500], mp2.repeat(3)].concat();
        let mut p = MpegAudioParser::new();
        let mut f = p.parse(&make_pes(data, Some(90_000)));
        f.extend(p.flush());
        assert_eq!(f.len(), 3, "head {head:02x?}");
        assert!(f.iter().all(|fr| fr.data == mp2), "head {head:02x?}");
    }
}
