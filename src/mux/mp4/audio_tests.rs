use super::*;

/// A synthetic legacy AC-3 header: syncword, crc, fscod=0 (48k),
/// frmsizecod, bsid=8, bsmod=0, acmod=7 (3/2), lfeon=1 → 5.1.
// Underscores here mark BITFIELD boundaries in the header being built (e.g. a
// 5-bit field then a 3-bit field), not thousands-style digit groups — regrouping
// them uniformly would satisfy the lint by destroying the only thing they encode.
#[allow(clippy::unusual_byte_groupings)]
fn ac3_frame_5_1() -> Vec<u8> {
    let mut f = vec![0x0B, 0x77, 0x00, 0x00];
    // byte4: fscod(2)=0 | frmsizecod(6)=0b010110 (22)
    f.push(0b00_010110);
    // byte5: bsid(5)=8 (0b01000) | bsmod(3)=0
    f.push(0b01000_000);
    // byte6: acmod(3)=7 (0b111) | cmixlev(2) | surmixlev(2) | lfeon(1)...
    // acmod=7 has centre (needs cmixlev) and surround (needs surmixlev):
    // 111 | 00 | 00 | 1(lfeon) = 0b111_00_00_1
    f.push(0b111_00_00_1);
    f.push(0x00);
    f
}

#[test]
fn aac_config_maps_channel_configurations() {
    // AAC-LC, 44.1 kHz; the channel configuration sits in bits 6..3 of byte 1.
    let cfg = |c: u8| aac_config(&[0x12, c << 3]);
    assert_eq!(cfg(1), Some((1, 44_100)));
    assert_eq!(cfg(6), Some((6, 44_100)));
    assert_eq!(cfg(7), Some((8, 44_100)), "config 7 is 7.1");
    assert_eq!(cfg(0), None, "PCE layout is not describable");
    assert_eq!(cfg(8), None, "reserved");
}

#[test]
fn aac_config_refuses_escaped_object_types_and_oversized_configs() {
    assert_eq!(aac_config(&[0xF8, 0x08]), None);
    let mut asc = vec![0x12, 0x10];
    asc.resize(100, 0);
    assert!(aac_config(&asc).is_some());
    asc.push(0);
    assert_eq!(aac_config(&asc), None);
}

#[test]
fn mpeg_audio_rate_follows_the_version_bits() {
    let rate = |h1: u8| {
        mpeg_sample_entry(Codec::Mp3, &[0xFF, h1, 0x00, 0xC0], &[])
            .and_then(|e| entry_sample_rate(&e))
    };
    assert_eq!(rate(0xFB), Some(44_100), "MPEG-1");
    assert_eq!(rate(0xF3), Some(22_050), "MPEG-2");
    assert_eq!(rate(0xE3), Some(11_025), "MPEG-2.5");
    assert_eq!(rate(0xF1), None, "reserved layer");
    assert_eq!(rate(0xEB), None, "reserved version");
}

#[test]
fn ac3_bsi_and_dac3() {
    let c = parse_dolby(&ac3_frame_5_1()).expect("parsed");
    assert!(c.bsid < 11, "legacy AC-3");
    assert_eq!(c.fscod, 0);
    assert_eq!(c.sample_rate, 48_000);
    assert_eq!(c.bsid, 8);
    assert_eq!(c.acmod, 7);
    assert!(c.lfeon);
    assert_eq!(c.channels, 6, "3/2 + LFE = 5.1");
    assert_eq!(c.bit_rate_code, 22 >> 1);

    let dac3 = dac3_box(&c);
    // [size:4]["dac3"][3-byte payload] = 11 bytes.
    assert_eq!(dac3.len(), 11);
    assert_eq!(&dac3[4..8], b"dac3");
}

/// A synthetic Annex-E (E-AC-3) syncframe: bsid=16, fscod=0 (48 kHz),
/// numblkscod=3 (6 blocks), acmod=7 (3/2), lfeon=1 → 5.1, frmsiz=63 (128 B).
// Underscores here mark BITFIELD boundaries in the header being built (e.g. a
// 5-bit field then a 3-bit field), not thousands-style digit groups — regrouping
// them uniformly would satisfy the lint by destroying the only thing they encode.
#[allow(clippy::unusual_byte_groupings)]
fn eac3_frame_5_1() -> Vec<u8> {
    // E-AC-3: syncword | strmtyp/substreamid/frmsiz | fscod/numblks/acmod/lfeon | bsid
    let mut f = vec![0x0B, 0x77];
    f.push(0x00); // strmtyp=0, substreamid=0, frmsiz high=0
    f.push(0x3F); // frmsiz low = 63 → frame 128 bytes
    // byte4: fscod(2)=0 | numblkscod(2)=3 (6 blocks) | acmod(3)=7 | lfeon(1)=1
    f.push(0b00_11_111_1);
    // byte5: bsid(5)=16 (E-AC-3) | dialnorm high(3)
    f.push(0b10000_000);
    f.push(0x00);
    f
}

/// Decode `data_rate` (the leading 13 bits) back out of an emitted `dec3`
/// box body, so a test measures the FILE and not this module's arithmetic.
fn dec3_data_rate(dec3: &[u8]) -> u16 {
    assert_eq!(&dec3[4..8], b"dec3");
    (u16::from_be_bytes([dec3[8], dec3[9]]) >> 3) & 0x1FFF
}

#[test]
fn eac3_bsi_and_dec3() {
    let f = eac3_frame_5_1();
    let c = parse_dolby(&f).expect("parsed");
    assert!(c.bsid >= 11, "E-AC-3");
    assert_eq!(c.bsid, 16);
    assert_eq!(c.fscod, 0);
    assert_eq!(c.sample_rate, 48_000);
    assert_eq!(c.acmod, 7);
    assert!(c.lfeon);
    assert_eq!(c.channels, 6);
    let dec3 = dec3_box(&c);
    // [size:4]["dec3"][5-byte payload] = 13 bytes.
    assert_eq!(dec3.len(), 13);
    assert_eq!(&dec3[4..8], b"dec3");
}

#[test]
fn ac3plus_with_a_legacy_syncframe_is_declared_ac3_not_a_zero_rate_ec3() {
    // A Codec::Ac3Plus track whose first syncframe is legacy AC-3 (bsid 8 < 11)
    // has no nominal data rate; an `ec-3` entry built from it would declare
    // 0 kbps, violating ETSI TS 102 366 F.6.1 — emit ac-3/dac3 (Annex F.4) instead.
    let e = dolby_dts_sample_entry(Codec::Ac3Plus, &ac3_frame_5_1(), 0).expect("entry built");
    assert_eq!(
        &e[4..8],
        b"ac-3",
        "a legacy AC-3 syncframe gets the AC3SampleEntry"
    );
    assert!(
        e.windows(4).any(|w| w == b"dac3"),
        "AC3SpecificBox present in the emitted entry"
    );
    assert!(
        !e.windows(4).any(|w| w == b"dec3"),
        "no EC3SpecificBox may describe an AC-3 syncframe"
    );
}

#[test]
fn ec3_entry_declares_a_nonzero_data_rate_decoded_from_the_box() {
    // A real Annex-E syncframe still gets `ec-3` + `dec3`, and the data_rate
    // read back out of the emitted box is the frame's nominal rate, not 0.
    // 128 B / 1536 samples @ 48 kHz = 32 kbit/s.
    let e = dolby_dts_sample_entry(Codec::Ac3Plus, &eac3_frame_5_1(), 0).expect("entry built");
    assert_eq!(&e[4..8], b"ec-3");
    let i = e
        .windows(4)
        .position(|w| w == b"dec3")
        .expect("EC3SpecificBox present");
    let rate = dec3_data_rate(&e[i - 4..]);
    assert_ne!(
        rate, 0,
        "ETSI TS 102 366 Annex F.6.1: data_rate is in kbit/s"
    );
    assert_eq!(rate, 32);
}

#[test]
fn dec3_data_rate_saturates_at_the_13_bit_field_maximum() {
    // `data_rate` is a 13-bit field (max 8191 kbit/s). The `& mask` in `push`
    // wraps anything larger into a small, wrong rate — 9000 became 808.
    let c = DolbyConfig {
        fscod: 0,
        bsid: 16,
        bsmod: 0,
        acmod: 7,
        lfeon: true,
        bit_rate_code: 0,
        data_rate_kbps: 9000,
        sample_rate: 48_000,
        channels: 6,
        num_dep_sub: 0,
        chan_loc: 0,
    };
    let rate = dec3_data_rate(&dec3_box(&c));
    assert_eq!(
        rate, 8191,
        "an out-of-range rate saturates, it does not wrap"
    );
    assert_ne!(rate, 808, "9000 & 0x1FFF");
}

#[test]
fn sample_entry_shape() {
    let c = parse_dolby(&ac3_frame_5_1()).unwrap();
    let e = audio_sample_entry(b"ac-3", c.channels, c.sample_rate, &dac3_box(&c));
    assert_eq!(&e[4..8], b"ac-3");
    // channelcount at entry-body offset 16 (after 6 reserved + 2 dri + 8 reserved).
    let ch = u16::from_be_bytes([e[8 + 16], e[8 + 17]]);
    assert_eq!(ch, 6);
}

// MPEG-4 audio and MPEG-1/2 audio are `mp4a` + `esds` (14496-14 §5.6, OTI 0x40/0x6B/0x69).
#[test]
fn aac_and_mpeg_audio_get_mp4a_esds_entries() {
    for c in [Codec::Aac, Codec::Mp2, Codec::Mp3] {
        assert!(audio_fits(c), "{c:?}");
    }
    let esds = |e: &[u8]| {
        e.windows(4)
            .position(|w| w == b"esds")
            .map(|i| e[i + 4..].to_vec())
    };
    // AAC-LC 48 kHz stereo: channels/rate from the ASC, which is the DecoderSpecificInfo.
    let e = mpeg_sample_entry(Codec::Aac, &[0x21], &[0x11, 0x90]).unwrap();
    assert_eq!(&e[4..8], b"mp4a");
    assert_eq!(u16::from_be_bytes([e[24], e[25]]), 2);
    assert_eq!(
        u32::from_be_bytes([e[32], e[33], e[34], e[35]]) >> 16,
        48_000
    );
    let d = esds(&e).unwrap();
    assert_eq!(
        d[4..9],
        [0x03, 0x19, 0x00, 0x00, 0x00],
        "ES_Descriptor, ES_ID 0"
    );
    assert_eq!(d[9..12], [0x04, 0x11, 0x40], "DecoderConfig, OTI 0x40");
    assert_eq!(d[12], 0x15, "audio stream");
    assert_eq!(
        d[24..28],
        [0x05, 0x02, 0x11, 0x90],
        "ASC as DecoderSpecificInfo"
    );
    assert_eq!(d[28..], [0x06, 0x01, 0x02], "SLConfig predefined 2");
    // MPEG-1 Layer III 44.1 kHz mono → 0x6B; MPEG-2 Layer II 24 kHz stereo → 0x69.
    let e = mpeg_sample_entry(Codec::Mp3, &[0xFF, 0xFB, 0x90, 0xC4], &[]).unwrap();
    assert_eq!(u16::from_be_bytes([e[24], e[25]]), 1);
    assert_eq!(
        u32::from_be_bytes([e[32], e[33], e[34], e[35]]) >> 16,
        44_100
    );
    assert_eq!(esds(&e).unwrap()[11], 0x6B);
    let e = mpeg_sample_entry(Codec::Mp2, &[0xFF, 0xF5, 0x84, 0x04], &[]).unwrap();
    assert_eq!(
        u32::from_be_bytes([e[32], e[33], e[34], e[35]]) >> 16,
        24_000
    );
    assert_eq!(esds(&e).unwrap()[11], 0x69);
    assert!(
        mpeg_sample_entry(Codec::Aac, &[0x21], &[]).is_none(),
        "no ASC"
    );
    assert!(mpeg_sample_entry(Codec::Mp3, &[0x0B, 0x77, 0, 0], &[]).is_none());
}

#[test]
fn fit_oracle_covers_dolby_and_dts() {
    assert!(audio_fits(Codec::Ac3));
    assert!(audio_fits(Codec::Ac3Plus));
    assert!(audio_fits(Codec::Dts));
    assert!(audio_fits(Codec::DtsHdMa));
    assert!(!audio_fits(Codec::TrueHd));
    assert!(!audio_fits(Codec::Lpcm));
}

#[test]
fn dts_core_5_1_and_ddts() {
    // Synthetic DTS core: SFREQ=13 (48k), AMODE=9 (5ch), LFF=1 (LFE) → 5.1.
    let f = vec![
        0x7F, 0xFE, 0x80, 0x01, 0x00, 0x3C, 0x05, 0xF2, 0x77, 0x00, 0x02, 0x00,
    ];
    let c = parse_dts(&f).expect("dts core parsed");
    assert_eq!(c.sample_rate, 48_000);
    assert_eq!(c.amode, 9);
    assert!(c.lfe);
    assert_eq!(c.channels, 6, "5 core + LFE = 5.1");
    assert_eq!(c.channel_layout, 0x000F, "C + L/R + Ls/Rs + LFE");
    assert_eq!(c.core_size, 96);
    assert_eq!(c.frame_samples, 512);

    let ddts = ddts_box(&c, c.sample_rate);
    assert_eq!(&ddts[4..8], b"ddts");
    // DTSSamplingFrequency (first field) = 48000.
    assert_eq!(
        u32::from_be_bytes([ddts[8], ddts[9], ddts[10], ddts[11]]),
        48_000
    );
    // Sample entry uses dtsc (no extension in this synthetic frame).
    let e = dolby_dts_sample_entry(Codec::DtsHdMa, &f, 0).unwrap();
    assert_eq!(&e[4..8], b"dtsc");
}

// ETSI TS 102 114 E.2.2: a 48 kHz core in a 96 kHz stream → entry 48000, ddts 96000.
#[test]
fn a_96k_dts_stream_writes_its_max_rate_in_ddts_and_the_family_base_in_the_entry() {
    let f = vec![
        0x7F, 0xFE, 0x80, 0x01, 0x00, 0x3C, 0x05, 0xF2, 0x77, 0x00, 0x02, 0x00,
    ];
    let e = dolby_dts_sample_entry(Codec::DtsHdMa, &f, 96_000).unwrap();
    assert_eq!(&e[32..34], &48_000u16.to_be_bytes(), "entry samplerate");
    let ddts = e.windows(4).position(|w| w == b"ddts").unwrap();
    assert_eq!(&e[ddts + 4..ddts + 8], &96_000u32.to_be_bytes());
    // FrameDuration counts samples at DTSSamplingFrequency: 512 core samples
    // at 48 kHz are 1024 at 96 kHz → code 1.
    let c = parse_dts(&f).unwrap();
    assert_eq!(ddts_tail(&ddts_box(&c, 96_000))[0] >> 6, 1);
    assert_eq!(ddts_tail(&ddts_box(&c, 48_000))[0] >> 6, 0);
    // A title rate that is not a multiple of the core rate is ignored.
    let e = dolby_dts_sample_entry(Codec::DtsHdMa, &f, 44_100).unwrap();
    let ddts = e.windows(4).position(|w| w == b"ddts").unwrap();
    assert_eq!(&e[ddts + 4..ddts + 8], &48_000u32.to_be_bytes());
}

// ETSI TS 102 114 E.2.2.2 families, with the 4x-interpolated core rates of
// Table 5-6 (8/11.025/12 kHz) in the same family as their 2x siblings.
#[test]
fn dts_entry_rate_maps_every_rate_to_its_family_base() {
    for (rate, base) in [
        (12_000, 48_000),
        (24_000, 48_000),
        (48_000, 48_000),
        (96_000, 48_000),
        (192_000, 48_000),
        (11_025, 44_100),
        (22_050, 44_100),
        (44_100, 44_100),
        (88_200, 44_100),
        (176_400, 44_100),
        (8_000, 32_000),
        (16_000, 32_000),
        (32_000, 32_000),
        (64_000, 32_000),
        (128_000, 32_000),
        (36_000, 36_000),
    ] {
        assert_eq!(dts_entry_rate(rate), base, "{rate}");
    }
}

#[test]
fn dts_ext_sync_inside_core_is_not_a_false_positive() {
    // A 4-byte ext-sync pattern INSIDE the compressed core payload must NOT be
    // read as a DTS-HD extension → stays dtsc. fsize=0x3FFF makes core_size far
    // larger than the frame, so the search starts past the end and never tests it.
    let f = vec![
        0x7F, 0xFE, 0x80, 0x01, 0x00, 0x07, 0xFF, 0xF2, 0x74, 0x00, 0x00, 0x00, 0x64, 0x58, 0x20,
        0x25,
    ];
    let c = parse_dts(&f).expect("parses");
    assert!(!c.has_extension, "ext-sync inside core is not an extension");
    let e = dolby_dts_sample_entry(Codec::DtsHdMa, &f, 0).unwrap();
    assert_eq!(&e[4..8], b"dtsc");
}

#[test]
fn dts_ext_sync_at_core_end_is_detected() {
    // fsize=8 → core_size=9; the EXSS sync sits exactly at byte 9 (right after
    // the core) and MUST be detected → dtsh. Guards the off-by-4 boundary.
    let f = vec![
        0x7F, 0xFE, 0x80, 0x01, 0x00, 0x00, 0x00, 0x80, 0x34, 0x64, 0x58, 0x20, 0x25,
    ];
    let c = parse_dts(&f).expect("parses");
    assert_eq!(c.core_size, 9);
    assert!(c.has_extension, "EXSS sync at core end is a real extension");
    let e = dolby_dts_sample_entry(Codec::DtsHdMa, &f, 0).unwrap();
    assert_eq!(&e[4..8], b"dtsh");
}

#[test]
fn dts_high_amode_channel_counts_are_declared() {
    // DTS_AMODE_CH must declare the true count for AMODE 13→7, 14→8, 15→8 (ETSI
    // TS 102 114 §5.3.1) — the old 10-entry table fell through `unwrap_or(6)`.
    // Frame layout mirrors dts_core_5_1_and_ddts; AMODE splits f[7]<<2 | f[8]>>6.
    let frame = |f7: u8, f8: u8| {
        vec![
            0x7F, 0xFE, 0x80, 0x01, 0x00, 0x05, 0xF2, f7, f8, 0x00, 0x00, 0x00,
        ]
    };
    // AMODE 13 → base 7 channels.
    let c = parse_dts(&frame(0xF3, 0x74)).expect("amode 13 parses");
    assert_eq!(c.amode, 13);
    assert!(!c.lfe);
    assert_eq!(c.channels, 7, "AMODE 13 core is 7 channels, not 6");
    // AMODE 14 → base 8 channels.
    let c = parse_dts(&frame(0xF3, 0xB4)).expect("amode 14 parses");
    assert_eq!(c.amode, 14);
    assert_eq!(c.channels, 8, "AMODE 14 core is 8 channels, not 6");
    // AMODE 15 → base 8 channels.
    let c = parse_dts(&frame(0xF3, 0xF4)).expect("amode 15 parses");
    assert_eq!(c.amode, 15);
    assert_eq!(c.channels, 8, "AMODE 15 core is 8 channels, not 6");
}

#[test]
fn ddts_core_size_clamps_instead_of_wrapping_to_zero() {
    // core_size = FSIZE + 1 with FSIZE 14 bits, so its maximum is 16384 — one
    // past the 14-bit ddts CoreSize field. Masking wrapped that to 0, telling a
    // decoder the core frame is empty.
    let c = DtsConfig {
        sample_rate: 48_000,
        channels: 6,
        amode: 9,
        lfe: true,
        core_size: 16_384,
        frame_samples: 512,
        has_extension: false,
        channel_layout: dts_channel_layout(9, true),
    };
    let b = ddts_box(&c, c.sample_rate);
    // Decode CoreSize back out of the emitted box: 8-byte header + 13 bytes
    // (freq/bitrates/depth) precede the 56-bit tail, where CoreSize sits after
    // FrameDuration(2)+StreamConstruction(5)+CoreLFEPresent(1)+CoreLayout(6) = bits 14..28.
    let tail = &b[8 + 13..];
    assert!(tail.len() >= 4, "packed tail present");
    let word = u32::from_be_bytes([tail[0], tail[1], tail[2], tail[3]]);
    let core_size = (word >> 4) & 0x3FFF;
    assert_eq!(
        core_size, 16_383,
        "a 16384-byte core must be declared as the 14-bit maximum, not wrapped"
    );
    assert_ne!(core_size, 0, "wrapping to 0 declares an empty core frame");
}

#[test]
fn ddts_multi_asset_flag_is_clear_for_a_single_asset_with_an_extension() {
    // MultiAssetFlag signals more than one audio ASSET; a DTS-HD MA track's XLL
    // extension substream is still ONE asset, so deriving the flag from "EXSS
    // follows the core" told a parser to select a nonexistent second asset — 0 is honest.
    let f = vec![
        0x7F, 0xFE, 0x80, 0x01, 0x00, 0x00, 0x00, 0x80, 0x34, 0x64, 0x58, 0x20, 0x25,
    ];
    let c = parse_dts(&f).expect("parses");
    assert!(c.has_extension, "fixture must exercise the extension path");

    // Decode the flag from the emitted box: 8-byte header + 13 bytes precede the
    // 56-bit tail, where MultiAssetFlag is bit 48 — after FrameDuration+
    // StreamConstruction+CoreLFEPresent+CoreLayout+CoreSize+StereoDownmix+RepType+ChannelLayout — MSB of byte 7.
    let b = ddts_box(&c, c.sample_rate);
    let tail = &b[8 + 13..];
    assert_eq!(tail.len(), 7, "56-bit packed tail");
    assert_eq!(
        (tail[6] >> 7) & 1,
        0,
        "MultiAssetFlag must not be set from has_extension"
    );
}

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
            DTS_AMODE_CH[amode],
            "AMODE {amode}: mask {mask:#06x} describes {} speakers but \
                 DTS_AMODE_CH declares {} — the ddts box contradicts itself",
            speakers(mask),
            DTS_AMODE_CH[amode],
        );
        // LFE must be additive: same speakers plus the LFE bit, nothing else.
        let with_lfe = dts_channel_layout(amode, true);
        assert_eq!(
            with_lfe,
            mask | 0x0008,
            "AMODE {amode}: LFE must only set bit3"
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
    // AMODE (6 bits) 16..=63 are RESERVED — no channel count/mask is known; the
    // old code guessed 6 channels. amode = (f[7]&0x0F)<<2 | (f[8]>>6); f[7] low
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
    assert_eq!(c.amode, 15);
}

// ── (E-)AC-3 bit-field extraction ──────────────────────────────────────
// Fixtures give every BSI field a DISTINCT value (unlike `ac3_frame_5_1`, which
// hides a dropped bit/wrong-lane read), read back from the EMITTED payload.

/// dac3 payload (3 bytes) out of an emitted AC3SpecificBox.
fn dac3_payload(b: &[u8]) -> [u8; 3] {
    assert_eq!(&b[4..8], b"dac3");
    [b[8], b[9], b[10]]
}

/// dec3 payload (5 bytes) out of an emitted EC3SpecificBox.
fn dec3_payload(b: &[u8]) -> [u8; 5] {
    assert_eq!(&b[4..8], b"dec3");
    [b[8], b[9], b[10], b[11], b[12]]
}

/// AC-3 syncframe with every BSI field distinct: fscod=1 (44.1 kHz),
/// frmsizecod=37 (bit_rate_code 18), bsid=8, bsmod=5, acmod=6 (2/2),
/// lfeon=1 -> 4.1 = 5 channels.
fn ac3_frame_distinct() -> Vec<u8> {
    vec![0x0B, 0x77, 0x00, 0x00, 0x65, 0x45, 0xC4, 0x00]
}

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
fn dac3_payload_packs_each_field_at_its_spec_offset() {
    // ETSI TS 102 366 Annex F.4, AC3SpecificBox = 24 bits: fscod(2) bsid(5) bsmod(3)
    // acmod(3) lfeon(1) bit_rate_code(5) rsvd(5) = 01 01000 101 110 1 10010 00000
    // = 51 76 40. Nothing else in this module asserts the dac3 BODY, so this pins it.
    let c = parse_dolby(&ac3_frame_distinct()).expect("parsed");
    assert_eq!(dac3_payload(&dac3_box(&c)), [0x51, 0x76, 0x40]);
}

#[test]
fn dac3_truncates_an_oversized_field_instead_of_bleeding_into_its_neighbour() {
    // Every field from `parse_ac3` is already masked to its width; this pins
    // `push`'s own contract of writing exactly `bits` bits — a mask one bit too
    // wide lets bsmod=8 set bsid's bit, silently renumbering the bsid.
    let cfg = |bsmod, bit_rate_code| DolbyConfig {
        fscod: 1,
        bsid: 8,
        bsmod,
        acmod: 6,
        lfeon: true,
        bit_rate_code,
        data_rate_kbps: 0,
        sample_rate: 44_100,
        channels: 5,
        num_dep_sub: 0,
        chan_loc: 0,
    };
    // bsmod 8 is one past the 3-bit field, bit_rate_code 32 one past the
    // 5-bit field; both must be written as 0, changing no other field.
    assert_eq!(
        dac3_payload(&dac3_box(&cfg(8, 32))),
        dac3_payload(&dac3_box(&cfg(0, 0))),
        "an out-of-range field is truncated to its own lane"
    );
}

#[test]
fn ac3_optional_mix_level_fields_are_skipped_exactly_when_present() {
    // A/52 §5.4.2: cmixlev present iff (acmod&0x1) && acmod!=0x1; surmixlev iff
    // acmod&0x4. A wrongly skipped/kept 2-bit field shifts `lfeon`, reading LFE
    // and channel count from the wrong lane. acmod=3: byte6=011|cmixlev01|lfeon1|00=0x6C.
    let c = parse_dolby(&[0x0B, 0x77, 0x00, 0x00, 0x00, 0x40, 0x6C, 0x00]).expect("parsed");
    assert_eq!(c.acmod, 3);
    assert!(c.lfeon, "acmod 3 has no surmixlev to skip");
    assert_eq!(c.channels, 4, "3/0 + LFE");
    // acmod=4 (2/1): surround, no centre → surmixlev present, cmixlev not.
    // byte6 = 100 | surmixlev 01 | lfeon 1 | pad 00 = 0x8C
    let c = parse_dolby(&[0x0B, 0x77, 0x00, 0x00, 0x00, 0x40, 0x8C, 0x00]).expect("parsed");
    assert_eq!(c.acmod, 4);
    assert!(c.lfeon, "acmod 4's surmixlev must be skipped");
    assert_eq!(c.channels, 4, "2/1 + LFE");
    // acmod=6 (2/2): surround, no centre — same rule, LFE still found.
    let c = parse_dolby(&ac3_frame_distinct()).expect("parsed");
    assert!(c.lfeon);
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

#[test]
fn parse_eac3_refuses_a_frame_shorter_than_its_own_header() {
    // `parse_dolby` guards this today, but `parse_eac3` reads f[5] and so
    // owns the same precondition independently; if the caller's guard ever
    // moves, this one must still refuse rather than panic.
    assert!(parse_eac3(&[0x0B, 0x77, 0x00, 0x00, 0x00]).is_none());
    assert!(parse_eac3(&eac3_frame_fscod3()).is_some(), "6 bytes parses");
}

/// Annex-E syncframe with every field distinct: frmsiz=0x123 (292 words
/// -> 584 bytes), fscod=1 (44.1 kHz), numblkscod=0 (1 block -> 256 samples),
/// acmod=5 (3/1), lfeon=1 -> 5 channels, bsid=16.
fn eac3_frame_distinct() -> Vec<u8> {
    vec![0x0B, 0x77, 0x01, 0x23, 0x4B, 0x80, 0x00]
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
fn dec3_payload_packs_each_field_at_its_spec_offset() {
    // ETSI TS 102 366 Annex F.6.1, EC3SpecificBox (40 bits, one independent
    // substream): data_rate(13)=804 num_ind_sub(3)=0 fscod(2)=1 bsid(5)=16
    // reserved/asvc/bsmod(3)=0 acmod(3)=5 lfeon(1)=1 num_dep_sub(4)=0 → 19 20 60 0B 00.
    let c = parse_dolby(&eac3_frame_distinct()).expect("parsed");
    assert_eq!(dec3_payload(&dec3_box(&c)), [0x19, 0x20, 0x60, 0x0B, 0x00]);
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

// ── DTS core header + ddts arithmetic ────────────────────────────────────

/// The 56-bit packed tail of an emitted `ddts` box: 8-byte box header, then
/// DTSSamplingFrequency(4) + maxBitrate(4) + avgBitrate(4) +
/// pcmSampleDepth(1) = 13 bytes.
fn ddts_tail(b: &[u8]) -> [u8; 7] {
    assert_eq!(&b[4..8], b"ddts");
    let t = &b[8 + 13..];
    [t[0], t[1], t[2], t[3], t[4], t[5], t[6]]
}

/// maxBitrate / avgBitrate read back out of an emitted `ddts` box.
fn ddts_bitrates(b: &[u8]) -> (u32, u32) {
    assert_eq!(&b[4..8], b"ddts");
    (
        u32::from_be_bytes([b[12], b[13], b[14], b[15]]),
        u32::from_be_bytes([b[16], b[17], b[18], b[19]]),
    )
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

/// A DTS core whose split fields all have their high parts set, so a lost
/// high bit is visible: NBLKS=79 -> 2560 samples; FSIZE=0x3000 -> core 12289.
fn dts_frame_high_bits_set() -> Vec<u8> {
    vec![
        0x7F, 0xFE, 0x80, 0x01, 0x01, 0x3F, 0x00, 0x02, 0x74, 0x00, 0x0A, 0x00,
    ]
}

#[test]
fn dts_split_fields_keep_their_high_bits() {
    // NBLKS (7 bits, bytes 4-5) and FSIZE (14 bits, bytes 5-7; ETSI TS 102 114
    // §5.3.1) straddle byte boundaries. Shifting the high part wrong drops it
    // silently: 79 blocks becomes 15, a 12289-byte core becomes 1 — into the bitrate.
    let c = parse_dts(&dts_frame_high_bits_set()).expect("parsed");
    assert_eq!(c.frame_samples, 2560, "NBLKS 79 → (79+1)·32");
    assert_eq!(c.core_size, 12_289, "FSIZE 0x3000 + 1");
    assert_eq!(c.amode, 9);
    assert_eq!(c.sample_rate, 48_000);
}

#[test]
fn dts_lff_is_masked_out_of_its_neighbours_not_xored() {
    // LFF is 2 bits at byte10 bits 2-1; byte10=0x0A also sets bit3, so `>>1`
    // gives 0b101 and only a MASK isolates LFF=1. The 5.1 fixtures can't catch
    // an XOR bug here (0b110=2 is also "LFE present"); this drops a channel instead.
    let c = parse_dts(&dts_frame_high_bits_set()).expect("parsed");
    assert!(c.lfe, "LFF = 1");
    assert_eq!(c.channels, 6, "AMODE 9 (5 ch) + LFE");
    assert_eq!(c.channel_layout & 0x0008, 0x0008, "LFE bit in the mask");
}

#[test]
fn dts_ext_sync_in_the_last_core_byte_is_not_an_extension() {
    // EXSS search starts exactly at core_size=FSIZE+1. Here FSIZE=9 (core_size
    // 10) and the ext-sync begins at byte 9 — the LAST core byte, just before
    // the window. An off-by-one either way tests that byte and wrongly emits `dtsh`.
    let f = vec![
        0x7F, 0xFE, 0x80, 0x01, 0x00, 0x00, 0x00, 0x92, 0x74, 0x64, 0x58, 0x20, 0x25,
    ];
    let c = parse_dts(&f).expect("parsed");
    assert_eq!(c.core_size, 10, "FSIZE 9 + 1");
    assert!(
        !c.has_extension,
        "the pattern ends at the core's last byte, inside it"
    );
    let e = dolby_dts_sample_entry(Codec::Dts, &f, 0).expect("entry built");
    assert_eq!(&e[4..8], b"dtsc");
}

#[test]
fn ddts_bitrate_is_the_rounded_core_rate() {
    // core_size·8·sample_rate/frame_samples, rounded to nearest. 8·8·44100 =
    // 2822400 bits per 512 samples → 5512.5 bit/s, must round UP to 5513 via
    // +den/2 — otherwise the declared rate is systematically low.
    let c = DtsConfig {
        sample_rate: 44_100,
        channels: 6,
        amode: 9,
        lfe: true,
        core_size: 8,
        frame_samples: 512,
        has_extension: false,
        channel_layout: dts_channel_layout(9, true),
    };
    let (max, avg) = ddts_bitrates(&ddts_box(&c, c.sample_rate));
    assert_eq!(max, 5513, "2822400/512 = 5512.5 → 5513");
    assert_eq!(avg, 5513, "both fields carry the same computed rate");
}

#[test]
fn ddts_bitrate_is_zero_rather_than_a_division_by_zero() {
    // frame_samples is the divisor. A core header that yields 0 samples per
    // frame must produce a 0 bitrate, not divide by it.
    let c = DtsConfig {
        sample_rate: 48_000,
        channels: 6,
        amode: 9,
        lfe: true,
        core_size: 96,
        frame_samples: 0,
        has_extension: false,
        channel_layout: dts_channel_layout(9, true),
    };
    assert_eq!(ddts_bitrates(&ddts_box(&c, c.sample_rate)), (0, 0));
}

#[test]
fn ddts_frame_duration_code_covers_every_band() {
    // FrameDuration (tail's top 2 bits) codes core length: 0=512, 1=1024,
    // 2=2048, 3=4096 samples. NBLKS is 7 bits, so (NBLKS+1)·32 reaches 4096
    // and every band is live — the wrong band declares the wrong duration.
    let dur = |frame_samples| {
        let c = DtsConfig {
            sample_rate: 48_000,
            channels: 6,
            amode: 9,
            lfe: true,
            core_size: 96,
            frame_samples,
            has_extension: false,
            channel_layout: dts_channel_layout(9, true),
        };
        ddts_tail(&ddts_box(&c, c.sample_rate))[0] >> 6
    };
    assert_eq!(dur(512), 0, "512 samples");
    assert_eq!(dur(1024), 1, "1024 samples");
    assert_eq!(dur(2048), 2, "2048 samples");
    assert_eq!(dur(4096), 3, "4096 samples");
    // Band boundaries, so a band cannot quietly absorb its neighbour.
    assert_eq!(dur(513), 1);
    assert_eq!(dur(1025), 2);
    assert_eq!(dur(2049), 3);
}

#[test]
fn sample_entry_samplerate_does_not_overflow_at_96k() {
    // 96 kHz > 65535: the 16.16 integer part must saturate, not wrap to garbage.
    let e = audio_sample_entry(b"ac-3", 6, 96_000, &[]);
    // 8-byte box header + body offset 24 (6+2+8+2+2+2+2) → samplerate at 32;
    // high 16 bits = the integer rate.
    assert_eq!(&e[32..34], &[0xFF, 0xFF], "capped to 65535, not wrapped");
}

#[test]
fn reserved_sample_rate_codes_are_refused() {
    let mut f = eac3_frame_5_1();
    f[4] = 0b1111_1111; // fscod=3, fscod2=3 (reserved)
    assert!(parse_dolby(&f).is_none());
    let mut f = ac3_frame_5_1();
    f[4] = 0b11_010110; // fscod=3 (reserved)
    assert!(parse_dolby(&f).is_none());
    let mut f = vec![
        0x7F, 0xFE, 0x80, 0x01, 0x00, 0x3C, 0x05, 0xF2, 0x77, 0x00, 0x02, 0x00,
    ];
    assert!(parse_dts(&f).is_some());
    f[8] = 0x43; // SFREQ 0 is invalid
    assert!(parse_dts(&f).is_none());
}

// A dependent substream of 128 bytes carrying `chanmap` Lrs/Rrs: strmtyp=1, acmod 7,
// no LFE, bsid 16, dialnorm 0, compre 0, chanmape 1.
#[allow(clippy::unusual_byte_groupings)]
fn dependent_frame_lrs_rrs() -> Vec<u8> {
    let mut f = vec![
        0x0B,
        0x77,
        0x40,
        0x3F,
        0b00_11_111_0,
        0b10000_000,
        0b0001_0000,
        0x20,
    ];
    f.resize(128, 0);
    f
}

// (fourcc, channelcount, dec3 payload) of the entry built for one access unit.
fn ddplus_entry(au: &[u8]) -> ([u8; 4], u16, Option<Vec<u8>>) {
    let e = dolby_dts_sample_entry(Codec::Ac3Plus, au, 0).expect("entry built");
    let dec3 = e.windows(4).position(|w| w == b"dec3").map(|i| {
        let size = u32::from_be_bytes([e[i - 4], e[i - 3], e[i - 2], e[i - 1]]) as usize;
        e[i + 4..i - 4 + size].to_vec()
    });
    (
        [e[4], e[5], e[6], e[7]],
        u16::from_be_bytes([e[24], e[25]]),
        dec3,
    )
}

#[test]
fn a_dependent_substream_is_declared_in_dec3() {
    let mut au = eac3_frame_5_1();
    au.resize(128, 0);
    au.extend(dependent_frame_lrs_rrs());
    let (fourcc, channels, dec3) = ddplus_entry(&au);
    assert_eq!(&fourcc, b"ec-3");
    assert_eq!(channels, 8);
    let b = dec3.expect("dec3 present");
    assert_eq!(b.len(), 6);
    assert_eq!((b[4] >> 1) & 15, 1, "num_dep_sub");
    assert_eq!(b[5], 0x02, "chan_loc Lrs/Rrs");
    assert_eq!(u16::from_be_bytes([b[0], b[1]]) >> 3, 64, "data_rate");
}

#[test]
fn an_ac3_core_with_a_dependent_is_ec3() {
    let mut au = ac3_frame_5_1();
    let size = crate::mux::codec::ac3::ac3_frame_size(&au);
    au.resize(size, 0);
    au.extend(dependent_frame_lrs_rrs());
    let (fourcc, channels, _) = ddplus_entry(&au);
    assert_eq!(&fourcc, b"ec-3");
    assert_eq!(channels, 8);
}

#[test]
#[allow(clippy::unusual_byte_groupings)]
fn ac3_dsurmod_and_mono_mix_fields_are_handled() {
    let parse = |byte6: u8| {
        let c = parse_dolby(&[0x0B, 0x77, 0x00, 0x00, 0x00, 0x40, byte6, 0x00]).expect("parsed");
        (c.acmod, c.lfeon, c.channels)
    };
    // acmod 2 carries dsurmod before lfeon.
    assert_eq!(parse(0b010_10_0_00), (2, false, 2));
    // acmod 1 has no cmixlev: lfeon follows it directly.
    assert_eq!(parse(0b001_1_0000), (1, true, 2));
}

#[test]
fn e_ac3_labelled_as_ac3_is_written_as_ec3() {
    let e = dolby_dts_sample_entry(Codec::Ac3, &eac3_frame_5_1(), 48_000).expect("entry built");
    assert_eq!(&e[4..8], b"ec-3");
    assert!(e.windows(4).any(|w| w == b"dec3"));
}

// DTS-ES: the XCh extension adds a rear centre to the core.
#[test]
fn a_dts_es_rear_centre_is_declared() {
    use crate::mux::codec::dts::tests::dts_au;
    let es = parse_dts(&dts_au(9, 1, true, None)).expect("parsed");
    assert_eq!((es.channels, es.channel_layout & 0x0010), (7, 0x0010));
    let core = parse_dts(&dts_au(9, 1, false, None)).expect("parsed");
    assert_eq!((core.channels, core.channel_layout & 0x0010), (6, 0));
}

#[test]
fn eac3_frames_of_fewer_than_six_blocks_are_reported() {
    let mut f = eac3_frame_5_1();
    f[4] = 0x0F; // numblkscod 0: one block; acmod 7, lfeon
    f.resize(128, 0);
    let (entry, events) = crate::testlog::capture(|| dolby_dts_sample_entry(Codec::Ac3Plus, &f, 0));
    assert!(entry.is_some());
    let warns = events
        .iter()
        .filter(|e| e.level == tracing::Level::WARN && e.message().contains("six blocks"))
        .count();
    assert_eq!(warns, 1);
}

#[test]
fn bytes_ahead_of_the_syncword_do_not_trip_the_short_frame_warning() {
    let f = [vec![0u8, 0], eac3_frame_5_1()].concat();
    let (entry, events) = crate::testlog::capture(|| dolby_dts_sample_entry(Codec::Ac3Plus, &f, 0));
    assert!(entry.is_some());
    assert!(
        !events
            .iter()
            .any(|e| e.message().contains("fewer than six blocks"))
    );
}

// ETSI TS 102 114 Table E-3 lists CoreLayout for AMODE 0, 2 and 4 to 9 only; 31 points at
// ChannelLayout.
#[test]
fn ddts_core_layout_names_only_listed_arrangements() {
    for (f7, f8, want) in [
        (0xF0, 0x77, 31),
        (0xF0, 0xF7, 31),
        (0xF3, 0x77, 31),
        (0xF0, 0xB7, 2),
        (0xF2, 0x77, 9),
    ] {
        let f = [
            0x7F, 0xFE, 0x80, 0x01, 0x00, 0x3C, 0x05, f7, f8, 0x00, 0x02, 0x00,
        ];
        let c = parse_dts(&f).expect("parses");
        let layout = ddts_tail(&ddts_box(&c, c.sample_rate))[1] >> 2;
        assert_eq!(layout, want, "AMODE {}", c.amode);
    }
}

// An X96 extension inside the core decodes at twice the core's rate.
#[test]
fn a_dts_96_24_core_declares_twice_its_rate() {
    for (b10, rate, duration) in [(0x52, 96_000u32, 1), (0x42, 48_000, 0)] {
        let f = [
            0x7F, 0xFE, 0x80, 0x01, 0x00, 0x3C, 0x05, 0xF2, 0x77, 0x00, b10, 0x00,
        ];
        let e = dolby_dts_sample_entry(Codec::Dts, &f, 48_000).expect("entry built");
        let at = e.windows(4).position(|w| w == b"ddts").unwrap();
        assert_eq!(&e[at + 4..at + 8], &rate.to_be_bytes());
        assert_eq!(ddts_tail(&e[at - 4..])[0] >> 6, duration);
        assert_eq!(entry_sample_rate(&e), Some(48_000));
    }
}

#[test]
fn eac3_bsmod_is_read_from_the_informational_metadata() {
    let bsmod = |f: &[u8]| {
        let c = parse_dolby(f).expect("parsed");
        (dec3_payload(&dec3_box(&c))[3] >> 4) & 7
    };
    let tail = |t: &[u8]| bsmod(&[&eac3_frame_5_1()[..6], t].concat());
    let mut f = eac3_frame_5_1();
    assert_eq!(bsmod(&f), 0, "no informational metadata");
    f[6] = 0x0A;
    assert_eq!(bsmod(&f), 2);
    // Mixing metadata with every optional part absent.
    assert_eq!(tail(&[0x10, 0x00, 0x00, 0xA0]), 2);
    // Every optional part present, mixdef 1 and six block flags.
    let all = [
        0x20, 0x10, 0x00, 0x20, 0x81, 0x01, 0x06, 0x08, 0x20, 0x82, 0x08, 0x28,
    ];
    assert_eq!(tail(&all), 2);
    // mixdef 3: sources disagree on its length, so the default stands.
    assert_eq!(tail(&[0x10, 0x00, 0x06, 0x00, 0x00, 0x05, 0x00]), 0);
}
