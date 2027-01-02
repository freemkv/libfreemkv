use super::*;

#[test]
// The loop variable is the DOMAIN VALUE being checked (a DTS AMODE), not a cursor
// into a collection — it's what the table is keyed by and the assertion names.
// `.iter().enumerate()` would rename the thing under test to `i` and read worse.
#[allow(clippy::needless_range_loop)]
fn ddts_channel_layout_speaker_count_matches_declared_channels() {
    // The `ddts` box carries BOTH a channel count and a 16-bit speaker mask; a
    // decoder may trust either, so they must agree for all 16 AMODEs. Paired
    // mask bits (ETSI TS 102 114) contribute 2 speakers, single bits 1; LFE (bit3) is added separately.
    const SPEAKERS_PER_BIT: [u8; 16] = [
        1, // bit0  C
        2, // bit1  L/R
        2, // bit2  Ls/Rs
        0, // bit3  LFE      (counted separately)
        1, // bit4  Cs
        2, // bit5  Lh/Rh
        2, // bit6  Lsr/Rsr
        1, // bit7  Ch
        1, // bit8  Oh
        2, // bit9  Lc/Rc
        2, // bit10 Lw/Rw
        2, // bit11 Lss/Rss
        0, // bit12 LFE2     (counted separately)
        2, // bit13 Lhs/Rhs
        1, // bit14 Chr
        2, // bit15 Lhr/Rhr
    ];
    let speakers = |mask: u16| -> u8 {
        (0..16)
            .filter(|b| mask & (1 << b) != 0)
            .map(|b| SPEAKERS_PER_BIT[b])
            .sum()
    };

    for amode in 0..=15usize {
        let mask = dts_channel_layout(amode, false);
        assert_eq!(
            speakers(mask),
            DTS_AMODE_CHANNELS[amode],
            "AMODE {amode}: mask {mask:#06x} describes {} speakers but \
                 DTS_AMODE_CHANNELS declares {} — the ddts box contradicts itself",
            speakers(mask),
            DTS_AMODE_CHANNELS[amode],
        );
    }
}

// Pins each AMODE's exact speaker mask (ETSI TS 102 114 table); the count
// check above cannot tell two same-count AMODEs (11 vs 12) apart.
#[test]
fn ddts_channel_layout_masks_are_exact_per_amode() {
    let expect: [u16; 16] = [
        0x0001, 0x0002, 0x0002, 0x0002, 0x0002, 0x0003, 0x0012, 0x0013, 0x0006, 0x0007, 0x0206,
        0x0143, 0x0053, 0x0207, 0x0246, 0x0217,
    ];
    for (amode, want) in expect.iter().enumerate() {
        assert_eq!(dts_channel_layout(amode, false), *want, "AMODE {amode}");
        assert_eq!(
            dts_channel_layout(amode, true),
            *want | 0x0008,
            "AMODE {amode}+LFE"
        );
    }
}

#[test]
fn dts_reserved_amode_is_rejected_not_guessed() {
    // AMODE (6 bits) 16..=63 are RESERVED: no channel count or mask is known.
    // amode = (f[7]&0x0F)<<2 | (f[8]>>6); f[7] low
    // nibble 0b0100 gives amode 16..19 depending on f[8]'s top bits (SFREQ stays 13).
    let frame = |f7: u8, f8: u8| {
        vec![
            0x7F, 0xFE, 0x80, 0x01, 0x00, 0x05, 0xF2, f7, f8, 0x00, 0x00, 0x00,
        ]
    };
    for (f7, f8, amode) in [(0xF4, 0x34, 16), (0xF4, 0xF4, 19), (0xFF, 0xF4, 63)] {
        assert!(
            parse_dts(&frame(f7, f8)).is_none(),
            "reserved AMODE {amode} must not parse"
        );
    }
    // The boundary below it still parses, so the guard is not over-broad.
    let c = parse_dts(&frame(0xF3, 0xF4)).expect("AMODE 15 is valid and must parse");
    assert_eq!((c.amode, c.channels), (15, 8));
}

#[test]
fn dts_core_sync_needs_all_four_bytes() {
    // 0x7FFE8001 is a 32-bit sync; a partial match (leading 0x7F or trailing
    // 0x8001) anchors the parse wrong, so every field after it is read from the
    // wrong offset: AMODE 4 (2 ch) instead of 9 (5.1) out of the same buffer.
    let mut f = vec![0x7F, 0x00, 0x80, 0x01];
    f.extend_from_slice(&[
        0x7F, 0xFE, 0x80, 0x01, 0x00, 0x3C, 0x05, 0xF2, 0x77, 0x00, 0x02, 0x00,
    ]);
    let c = parse_dts(&f).expect("parsed at the real core sync");
    assert_eq!(c.amode, 9, "sync is 0x7FFE8001, not a prefix of it");
    assert_eq!(c.channels, 6);
    assert_eq!(c.sample_rate, 48_000);
    assert_eq!(c.core_size, 96);
}

#[test]
fn dts_frame_shorter_than_the_core_header_is_refused_not_indexed() {
    // The guard is `< 11` because byte 10 (LFF) is read after it. Ten bytes
    // must be refused; eleven — the exact header length — must still parse.
    let short = vec![0x7F, 0xFE, 0x80, 0x01, 0x01, 0x3F, 0x00, 0x02, 0x74, 0x00];
    assert_eq!(short.len(), 10);
    assert!(parse_dts(&short).is_none(), "10 bytes cannot hold LFF");
    let exact = vec![
        0x7F, 0xFE, 0x80, 0x01, 0x01, 0x3F, 0x00, 0x02, 0x74, 0x00, 0x0A,
    ];
    assert_eq!(exact.len(), 11);
    let c = parse_dts(&exact).expect("11 bytes is the full core header");
    assert!(c.lfe, "LFF is the last field the guard covers");
}

// NBLKS (7 bits, bytes 4-5) and FSIZE (14 bits, bytes 5-7; ETSI TS 102 114 §5.3.1) have
// their high parts set: 79 blocks, core 12289. byte10=0x0A also sets bit3, so only a MASK
// isolates LFF=1 from its neighbours.
#[test]
fn dts_split_fields_keep_their_high_bits() {
    let c = parse_dts(&[
        0x7F, 0xFE, 0x80, 0x01, 0x01, 0x3F, 0x00, 0x02, 0x74, 0x00, 0x0A, 0x00,
    ])
    .expect("parsed");
    assert_eq!(c.frame_samples, 2560, "NBLKS 79 → (79+1)·32");
    assert_eq!(c.core_size, 12_289, "FSIZE 0x3000 + 1");
    assert_eq!(c.amode, 9);
    assert_eq!(c.sample_rate, 48_000);
    assert!(c.lfe, "LFF = 1");
    assert_eq!(c.channels, 6, "AMODE 9 (5 ch) + LFE");
    assert_eq!(c.channel_layout & 0x0008, 0x0008, "LFE bit in the mask");
}

// DTS-ES: the XCh extension adds a rear centre to the core.
#[test]
fn a_dts_es_rear_centre_is_declared() {
    use crate::test_util::dts::dts_au;
    let es = parse_dts(&dts_au(9, 1, true, None)).expect("parsed");
    assert_eq!((es.channels, es.channel_layout & 0x0010), (7, 0x0010));
    let core = parse_dts(&dts_au(9, 1, false, None)).expect("parsed");
    assert_eq!((core.channels, core.channel_layout & 0x0010), (6, 0));
}
