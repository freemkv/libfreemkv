use super::*;
use crate::test_util::dolby::*;

#[test]
fn ac3_bsi_fields_are_extracted_from_their_own_lanes() {
    let c = parse_dolby(&ac3_frame_distinct()).expect("parsed");
    // fscod is byte4 bits 7-6: shifting the other way yields 0 → 48 kHz.
    assert_eq!(c.fscod, 1, "fscod = byte4 >> 6");
    assert_eq!(c.sample_rate, 44_100, "FSCOD_RATES[1]");
    assert_eq!(c.bsid, 8);
    // bsmod is byte5 bits 2-0, MASKED off bsid: `|` instead of `&` leaks
    // bsid into it (0x45 | 0x07 = 71, not 5).
    assert_eq!(c.bsmod, 5, "bsmod = byte5 & 0x07");
    assert_eq!(c.acmod, 6, "2/2");
    assert!(c.lfeon);
    assert_eq!(c.channels, 5, "2/2 + LFE");
    assert_eq!(c.bit_rate_code, 18, "frmsizecod 37 >> 1");
}

#[test]
fn dolby_syncword_needs_both_bytes() {
    // 0x0B alone is not a syncframe. Matching on either byte anchors the parse
    // two bytes early, so every BSI field reads from the wrong offset — bsid 0
    // instead of 8, an entirely different stream description from the same buffer.
    let mut f = vec![0x0B, 0x00];
    f.extend_from_slice(&ac3_frame_5_1());
    let c = parse_dolby(&f).expect("parsed at the real syncword");
    assert_eq!(c.bsid, 8, "sync is 0x0B77, not 0x0B or 0x77");
    assert_eq!(c.acmod, 7);
    assert_eq!(c.channels, 6);
}

#[test]
fn dolby_frame_shorter_than_the_bsi_is_refused_not_indexed() {
    // The length guard is `< 6` because byte 5 (bsid) is read immediately
    // after it. Five bytes must be refused; six must still parse.
    assert!(
        parse_dolby(&[0x0B, 0x77, 0x00, 0x00, 0x00]).is_none(),
        "5 bytes cannot hold the bsid byte"
    );
    // Exactly 6 bytes is the smallest E-AC-3 header this can read, and it
    // must NOT be refused: the guard is `<`, not `<=`.
    let c = parse_dolby(&eac3_frame_fscod3()).expect("6 bytes is enough for the Annex-E BSI");
    assert_eq!(c.bsid, 16);
}

// A 16-byte E-AC-3 syncframe at 48 kHz, six blocks, with or without a `chanmap`.
fn eac3_substream(dependent: bool, acmod: u8, lfe: bool, chanmap: Option<u16>) -> Vec<u8> {
    let mut f = vec![0u8; 16];
    f[..6].copy_from_slice(&[0x0B, 0x77, 0, 7, 0x30, 16 << 3]);
    f[2] = u8::from(dependent) << 6;
    f[4] |= acmod << 1 | u8::from(lfe);
    if let Some(m) = chanmap {
        // The chanmap flag is bit 51.
        f[6] = 0x10 | (m >> 12) as u8;
        f[7] = (m >> 4) as u8;
        f[8] = (m << 4) as u8;
    }
    f
}

// A location counts once, whichever substream names it (A/52 Annex E, chanmap).
#[test]
fn channels_of_an_access_unit_are_the_union_of_its_substreams() {
    for (base, dependent, channels, chan_loc) in [
        // Centre, Ls, Rs and LFE on a stereo base.
        ((2, false), (4, false, Some(0x5801)), 6, 0),
        // Without a chanmap its own mode names the channels: 5.1.
        ((2, false), (7, true, None), 6, 0),
        // Lts/Rts on a 5.1 base.
        ((7, true), (2, false, Some(0x0004)), 8, 0),
        // Ls, Rs and Lrs/Rrs on a 5.1 base: the usual 7.1.
        ((7, true), (6, false, Some(0x1A00)), 8, 0b10),
    ] {
        let (acmod, lfe, chanmap) = dependent;
        let mut au = eac3_substream(false, base.0, base.1, None);
        au.extend(eac3_substream(true, acmod, lfe, chanmap));
        let c = parse_frame_set(&au).expect("parsed");
        assert_eq!(c.num_dep_sub, 1, "{base:?} {dependent:?}");
        assert_eq!(c.channels, channels, "{base:?} {dependent:?}");
        assert_eq!(c.chan_loc, chan_loc, "{base:?} {dependent:?}");
        assert_eq!(dolby_channels(&au), Some(channels as u8));
    }
}

/// Annex-E syncframe with fscod=3 — the reduced-sample-rate path, which no
/// other fixture reaches. fscod2=2 -> 16 kHz, 6 blocks; acmod=2, lfeon=0.
fn eac3_frame_fscod3() -> Vec<u8> {
    vec![0x0B, 0x77, 0x00, 0x0F, 0xE4, 0x80]
}

#[test]
fn eac3_bsi_fields_are_extracted_from_their_own_lanes() {
    let c = parse_dolby(&eac3_frame_distinct()).expect("parsed");
    assert_eq!(c.bsid, 16);
    assert_eq!(c.fscod, 1, "byte4 bits 7-6");
    assert_eq!(c.sample_rate, 44_100);
    assert_eq!(c.acmod, 5, "3/1: byte4 bits 3-1");
    assert!(c.lfeon, "byte4 bit 0");
    assert_eq!(c.channels, 5, "3/1 + LFE");
    // data_rate exercises frmsiz (11 bits across bytes 2-3) and numblkscod (byte4
    // bits 5-4) together: 584B/256 samples @44.1kHz = 584·8·44100/256/1000 = 804 kbit/s.
    // Dropping frmsiz's high 3 bits, or reading numblkscod as 3 blocks not 1, moves it.
    assert_eq!(c.data_rate_kbps, 804);
}

#[test]
fn eac3_fscod3_selects_the_reduced_rate_table_by_fscod2() {
    // ETSI TS 102 366 Annex E.1.3.4: when fscod==3, the numblkscod bits become
    // fscod2 instead, indexing a DIFFERENT rate table (frame always 6 blocks).
    // fscod2=2 → 16 kHz; read as numblkscod or wrong-masked, this lands on 24 kHz.
    let c = parse_dolby(&eac3_frame_fscod3()).expect("parsed");
    assert_eq!(c.fscod, 3);
    assert_eq!(c.sample_rate, 16_000, "EAC3_REDUCED_RATES[fscod2=2]");
    assert_eq!(c.acmod, 2);
    assert!(!c.lfeon);
    assert_eq!(c.channels, 2);
    // 6 blocks (1536 samples), 32 bytes → 32·8·16000/1536/1000 = 2 kbit/s.
    assert_eq!(c.data_rate_kbps, 2, "fscod3 frames are always 6 blocks");
}

// A/52 §5.4.2: cmixlev present iff (acmod&0x1) && acmod!=0x1, surmixlev iff acmod&0x4,
// dsurmod iff acmod==0x2. A wrongly skipped or kept 2-bit field shifts `lfeon`.
#[test]
#[allow(clippy::unusual_byte_groupings)]
fn ac3_optional_mix_fields_are_skipped_exactly_when_present() {
    for (byte6, want) in [
        (0b011_01_1_00, (3, true, 4)),  // cmixlev only
        (0b100_01_1_00, (4, true, 4)),  // surmixlev only
        (0b010_10_0_00, (2, false, 2)), // dsurmod
        (0b001_1_0000, (1, true, 2)),   // none: lfeon follows acmod
    ] {
        let c = parse_dolby(&[0x0B, 0x77, 0x00, 0x00, 0x00, 0x40, byte6, 0x00]).expect("parsed");
        assert_eq!((c.acmod, c.lfeon, c.channels), want, "byte6 {byte6:#010b}");
    }
}

// Every optional field ahead of `bsmod`, set and filled with ones: one read too short or too long
// gives another value.
#[test]
fn eac3_bsmod_is_found_behind_the_mixing_metadata() {
    let set = |n: usize| "1".repeat(n + 1);
    let fill = |n: usize| "1".repeat(n);
    // Two programmes: dialnorm and compr of each, LFE level, pgmscl and pgmscl2 and extpgmscl,
    // twelve bits by `mixdef`, panning of each, one block.
    let level = fill(5) + &set(8);
    let dual_mono = [
        level.repeat(2) + "1" + &set(5) + &set(6).repeat(3),
        "10".to_owned() + &fill(12) + &set(14).repeat(2) + &set(5) + "1110",
    ]
    .concat();
    // Downmix, centre and surround levels, five bits by `mixdef`, every second of six blocks.
    let surround = [
        fill(5) + "01" + &fill(2 + 6 + 6) + "00001" + &fill(5),
        "1".to_owned() + &(set(5) + "0").repeat(3) + "1011",
    ]
    .concat();
    let unsure = fill(5) + "01" + &fill(14) + "00011" + "1111";
    let rows = [
        ("00", "000", dual_mono, 6),
        ("11", "111", surround, 3),
        ("11", "111", unsure, 0),
        ("11", "111", fill(5) + "00", 0),
    ];
    for (blocks, acmod, fields, want) in rows {
        // Sync word, an independent substream of 64 bytes at 48 kHz, LFE, bsid 16.
        let head = format!("0000101101110111000000000001111100{blocks}{acmod}110000");
        assert_eq!(head.len(), 45);
        let bits = head + &fields + &"0".repeat(64);
        let frame: Vec<u8> = (bits.as_bytes().as_chunks::<8>().0.iter())
            .map(|b| b.iter().fold(0, |v, &bit| (v << 1) | (bit - b'0')))
            .collect();
        let c = parse_dolby(&frame).expect("parses");
        assert_eq!(c.bsmod, want, "{fields}");
    }
}
