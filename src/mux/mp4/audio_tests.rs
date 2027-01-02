use super::*;
use crate::mux::codec::dolby::parse_dolby;
use crate::mux::codec::dolby::tests::{ac3_frame_5_1, ac3_frame_distinct, eac3_frame_distinct};
use crate::mux::codec::dts_core::dts_channel_layout;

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
fn dec3_payload_packs_each_field_at_its_spec_offset() {
    // ETSI TS 102 366 Annex F.6.1, EC3SpecificBox (40 bits, one independent
    // substream): data_rate(13)=804 num_ind_sub(3)=0 fscod(2)=1 bsid(5)=16
    // reserved/asvc/bsmod(3)=0 acmod(3)=5 lfeon(1)=1 num_dep_sub(4)=0 → 19 20 60 0B 00.
    let c = parse_dolby(&eac3_frame_distinct()).expect("parsed");
    assert_eq!(dec3_payload(&dec3_box(&c)), [0x19, 0x20, 0x60, 0x0B, 0x00]);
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
fn e_ac3_labelled_as_ac3_is_written_as_ec3() {
    let e = dolby_dts_sample_entry(Codec::Ac3, &eac3_frame_5_1(), 48_000).expect("entry built");
    assert_eq!(&e[4..8], b"ec-3");
    assert!(e.windows(4).any(|w| w == b"dec3"));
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
