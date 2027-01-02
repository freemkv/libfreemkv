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
