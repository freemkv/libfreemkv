use super::*;
use crate::bytes::{be16, be32};
use packetizer::codec::dolby::parse_dolby;
use packetizer::codec::dts_core::dts_channel_layout;
use packetizer::test_util::dolby::{ac3_frame_5_1, ac3_frame_distinct, eac3_frame_distinct};
use packetizer::test_util::dts::make_dts_core;

const EXSS_SYNC: [u8; 4] = [0x64, 0x58, 0x20, 0x25];

// What a sample entry says: its type, channels and rate, and the type and payload of its
// configuration box.
#[derive(Debug, PartialEq)]
struct Said {
    fourcc: [u8; 4],
    channels: u16,
    rate: u32,
    config: [u8; 4],
    payload: Vec<u8>,
}

fn said(codec: Codec, frame: &[u8], stream_hz: u32) -> Said {
    let e = dolby_dts_sample_entry(codec, frame, stream_hz).expect("entry built");
    assert_eq!(
        be32(&e, 36) as usize,
        e.len() - 36,
        "the config box ends it"
    );
    Said {
        fourcc: be32(&e, 4).to_be_bytes(),
        channels: be16(&e, 24),
        rate: entry_sample_rate(&e).expect("rate"),
        config: be32(&e, 40).to_be_bytes(),
        payload: e[44..].to_vec(),
    }
}

// ── AAC and MPEG audio ───────────────────────────────────────────────────

#[test]
fn aac_config_takes_only_what_the_esds_can_carry() {
    // AAC-LC, 44.1 kHz; the channel configuration sits in bits 6..3 of byte 1.
    for (channel_config, channels) in [
        (0, None), // a PCE describes the channels
        (1, Some(1)),
        (6, Some(6)),
        (7, Some(8)),
        (8, None), // reserved
    ] {
        let got = aac_config(&[0x12, channel_config << 3]);
        assert_eq!(got, channels.map(|c| (c, 44_100)), "{channel_config}");
    }
    assert_eq!(aac_config(&[0xF8, 0x08]), None, "escaped object type");
    let mut asc = vec![0x12, 0x10];
    asc.resize(100, 0);
    assert!(aac_config(&asc).is_some());
    asc.push(0);
    assert_eq!(aac_config(&asc), None, "101 bytes");
}

// ISO/IEC 14496-14 §5.6: the configuration is the DecoderSpecificInfo of the `esds`.
#[test]
fn aac_gets_an_mp4a_entry_with_its_configuration() {
    let e = mpeg_sample_entry(Codec::Aac, &[0x21], &[0x11, 0x90]).unwrap();
    assert_eq!(&e[4..8], b"mp4a");
    assert_eq!((be16(&e, 24), entry_sample_rate(&e)), (2, Some(48_000)));
    assert_eq!(&e[40..44], b"esds");
    let d = &e[48..];
    assert_eq!(d[..5], [0x03, 0x19, 0, 0, 0], "ES_Descriptor, ES_ID 0");
    let decoder = [0x04, 0x11, 0x40, 0x15];
    assert_eq!(d[5..9], decoder, "DecoderConfig: OTI 0x40, audio stream");
    assert_eq!(d[20..24], [0x05, 0x02, 0x11, 0x90], "DecoderSpecificInfo");
    assert_eq!(d[24..], [0x06, 0x01, 0x02], "SLConfig predefined 2");
    assert!(mpeg_sample_entry(Codec::Aac, &[0x21], &[]).is_none());
}

// The object type, channels and rate.
#[test]
fn mpeg_audio_is_described_by_its_frame_header() {
    for (codec, header, want) in [
        (
            Codec::Mp3,
            [0xFF, 0xFB, 0x90, 0xC4],
            Some((0x6B, 1, 44_100)),
        ),
        // MPEG-2 halves the rate, MPEG-2.5 quarters it.
        (
            Codec::Mp3,
            [0xFF, 0xF3, 0x00, 0xC0],
            Some((0x69, 1, 22_050)),
        ),
        (
            Codec::Mp3,
            [0xFF, 0xE3, 0x00, 0xC0],
            Some((0x69, 1, 11_025)),
        ),
        (
            Codec::Mp2,
            [0xFF, 0xF5, 0x84, 0x04],
            Some((0x69, 2, 24_000)),
        ),
        (Codec::Mp3, [0xFF, 0xF1, 0x00, 0xC0], None), // reserved layer
        (Codec::Mp3, [0xFF, 0xEB, 0x00, 0xC0], None), // reserved version
        (Codec::Mp3, [0x0B, 0x77, 0x00, 0x00], None),
    ] {
        let got = mpeg_sample_entry(codec, &header, &[])
            .map(|e| (e[55], be16(&e, 24), entry_sample_rate(&e).unwrap()));
        assert_eq!(got, want, "{header:02X?}");
    }
}

// ── AC-3 and E-AC-3 ──────────────────────────────────────────────────────

// E-AC-3, 48 kHz, 5.1: bsid 16, six blocks, frmsiz 63, so 128 bytes.
// Underscores mark the fields of the header.
#[allow(clippy::unusual_byte_groupings)]
fn eac3_frame_5_1() -> Vec<u8> {
    vec![0x0B, 0x77, 0x00, 0x3F, 0b00_11_111_1, 0b10000_000, 0x00]
}

// `core` filled up to `size`, and a dependent substream of 128 bytes carrying `chanmap`
// Lrs/Rrs: strmtyp 1, acmod 7, no LFE, bsid 16, dialnorm 0, compre 0, chanmape 1.
#[allow(clippy::unusual_byte_groupings)]
fn with_dependent(mut core: Vec<u8>, size: usize) -> Vec<u8> {
    core.resize(size, 0);
    core.extend([0x0B, 0x77, 0x40, 0x3F, 0b00_11_111_0]);
    core.extend([0b10000_000, 0b0001_0000, 0x20]);
    core.resize(size + 128, 0);
    core
}

// ETSI TS 102 366 F.4 and F.6. The frame decides, not the codec the playlist named.
#[test]
fn dolby_entries_describe_the_frame() {
    use Codec::{Ac3, Ac3Plus};
    let eac3 = eac3_frame_5_1();
    let eac3_7_1 = with_dependent(eac3_frame_5_1(), 128);
    let core_size = packetizer::codec::ac3::ac3_frame_size(&ac3_frame_5_1());
    let ac3_7_1 = with_dependent(ac3_frame_5_1(), core_size);
    // A legacy frame has no data rate for a `dec3` to declare.
    let dac3: [(_, _, _, _, [u8; 3]); 2] = [
        (Ac3Plus, ac3_frame_5_1(), 6, 48_000, [0x10, 0x3D, 0x60]),
        (Ac3, ac3_frame_distinct(), 5, 44_100, [0x51, 0x76, 0x40]),
    ];
    for (codec, frame, channels, rate, payload) in dac3 {
        let want = Said {
            fourcc: *b"ac-3",
            channels,
            rate,
            config: *b"dac3",
            payload: payload.to_vec(),
        };
        assert_eq!(said(codec, &frame, 0), want);
    }
    // The data rate comes first, in 13 bits, and is that of both substreams of the last two.
    // These end with num_dep_sub 1 and chan_loc Lrs/Rrs.
    let dec3: [(_, _, _, _, &[u8]); 5] = [
        (Ac3Plus, &eac3, 6, 48_000, &[0x01, 0x00, 0x20, 0x0F, 0x00]),
        (Ac3, &eac3, 6, 48_000, &[0x01, 0x00, 0x20, 0x0F, 0x00]),
        (
            Ac3Plus,
            &eac3_frame_distinct(),
            5,
            44_100,
            &[0x19, 0x20, 0x60, 0x0B, 0x00],
        ),
        (
            Ac3Plus,
            &eac3_7_1,
            8,
            48_000,
            &[0x02, 0x00, 0x20, 0x0F, 0x02, 0x02],
        ),
        (
            Ac3Plus,
            &ac3_7_1,
            8,
            48_000,
            &[0x08, 0x00, 0x10, 0x0F, 0x02, 0x02],
        ),
    ];
    for (codec, frame, channels, rate, payload) in dec3 {
        let want = Said {
            fourcc: *b"ec-3",
            channels,
            rate,
            config: *b"dec3",
            payload: payload.to_vec(),
        };
        assert_eq!(said(codec, frame, 0), want);
    }
}

#[test]
fn a_dolby_value_past_its_field_changes_no_other() {
    let config = || DolbyConfig {
        fscod: 1,
        bsid: 8,
        bsmod: 0,
        acmod: 6,
        lfeon: true,
        bit_rate_code: 0,
        data_rate_kbps: 0,
        sample_rate: 44_100,
        channels: 5,
        num_dep_sub: 0,
        chan_loc: 0,
    };
    // One past the 3 and the 5 bits of these fields.
    let c = DolbyConfig {
        bsmod: 8,
        bit_rate_code: 32,
        ..config()
    };
    assert_eq!(dac3_box(&c)[8..], [0x50, 0x34, 0x00]);
    // The data rate saturates: 9000 cut to 13 bits would be a plausible 808.
    let c = DolbyConfig {
        data_rate_kbps: 9_000,
        ..config()
    };
    assert_eq!(be16(&dec3_box(&c), 8) >> 3, 8_191);
}

#[test]
fn eac3_bsmod_is_read_from_the_informational_metadata() {
    // The bytes after the sixth, in which dialnorm starts.
    let cases: [(&[u8], u8); 5] = [
        (&[0x00], 0), // no informational metadata
        (&[0x0A], 2),
        // Mixing metadata with every optional part absent.
        (&[0x10, 0x00, 0x00, 0xA0], 2),
        // Every optional part present, mixdef 1 and six block flags.
        (
            &[
                0x20, 0x10, 0x00, 0x20, 0x81, 0x01, 0x06, 0x08, 0x20, 0x82, 0x08, 0x28,
            ],
            2,
        ),
        // mixdef 3: sources disagree on its length, so the default stands.
        (&[0x10, 0x00, 0x06, 0x00, 0x00, 0x05, 0x00], 0),
    ];
    for (tail, want) in cases {
        let c = parse_dolby(&[&eac3_frame_5_1()[..6], tail].concat()).expect("parsed");
        assert_eq!((dec3_box(&c)[11] >> 4) & 7, want, "{tail:02X?}");
    }
}

#[test]
fn eac3_frames_of_fewer_than_six_blocks_are_reported() {
    let mut one_block = eac3_frame_5_1();
    one_block[4] = 0x0F; // numblkscod 0, acmod 7, lfeon
    one_block.resize(128, 0);
    // Bytes ahead of the syncword are not read as the block count.
    let late_sync = [vec![0, 0], eac3_frame_5_1()].concat();
    for (frame, want) in [(one_block, 1), (late_sync, 0)] {
        let (entry, events) =
            crate::testlog::capture(|| dolby_dts_sample_entry(Codec::Ac3Plus, &frame, 0));
        assert!(entry.is_some());
        let warned = events
            .iter()
            .filter(|e| e.level == tracing::Level::WARN && e.message().contains("six blocks"));
        assert_eq!(warned.count(), want, "{frame:02X?}");
    }
}

// ── DTS ──────────────────────────────────────────────────────────────────

// A DTS core of 96 bytes and 512 samples, 48 kHz, 5.1. Byte 10 holds the extension flags
// and LFF.
fn dts_core_5_1(b10: u8) -> [u8; 12] {
    [
        0x7F, 0xFE, 0x80, 0x01, 0x00, 0x3C, 0x05, 0xF2, 0x77, 0x00, b10, 0x00,
    ]
}

// The payload of a `ddts`: the rates, the sample depth and the packed fields.
fn ddts(frequency: u32, bitrate: u32, depth: u8, fields: [u8; 7]) -> Vec<u8> {
    let rates = [frequency, bitrate, bitrate].map(u32::to_be_bytes).concat();
    [&rates[..], &[depth], &fields].concat()
}

// ETSI TS 102 114 E.2.2: the entry has the base of the rate family, `ddts` the maximum rate,
// and FrameDuration (its top two bits) counts samples at that rate.
#[test]
fn a_dts_core_declares_the_rate_it_decodes_to() {
    for (b10, stream_hz, max_rate, first) in [
        (0x02, 0, 48_000, 0x03),
        (0x02, 96_000, 96_000, 0x43),
        (0x02, 44_100, 48_000, 0x03), // no multiple of the core's rate
        (0x42, 48_000, 48_000, 0x03),
        (0x52, 48_000, 96_000, 0x43), // an X96 extension inside the core
    ] {
        let fields = [first, 0x24, 0x06, 0x00, 0x00, 0x0F, 0x00];
        let want = Said {
            fourcc: *b"dtsc",
            channels: 6,
            rate: 48_000,
            config: *b"ddts",
            payload: ddts(max_rate, 72_000, 16, fields),
        };
        let got = said(Codec::DtsHdMa, &dts_core_5_1(b10), stream_hz);
        assert_eq!(got, want, "{b10:#04X} at {stream_hz}");
    }
}

// An extension substream is part of the same asset: MultiAssetFlag, the top bit of the last
// byte, stays clear.
#[test]
fn a_dts_hd_entry_declares_a_single_asset() {
    let au = [&make_dts_core(96)[..], &EXSS_SYNC].concat();
    let fields = [0x02, 0x00, 0x06, 0x00, 0x00, 0x01, 0x00];
    let want = Said {
        fourcc: *b"dtsh",
        channels: 1,
        rate: 48_000,
        config: *b"ddts",
        payload: ddts(48_000, 72_000, 24, fields),
    };
    assert_eq!(said(Codec::DtsHdMa, &au, 0), want);
}

// The sync word is at byte 96: behind the core, over its last byte, and inside it.
#[test]
fn only_an_extension_sync_behind_the_core_makes_dtsh() {
    for (core_size, fourcc) in [(96, *b"dtsh"), (97, *b"dtsc"), (16_384, *b"dtsc")] {
        let au = [&make_dts_core(core_size)[..96], &EXSS_SYNC].concat();
        let got = said(Codec::Dts, &au, 0);
        assert_eq!(got.fourcc, fourcc, "core of {core_size} bytes");
    }
}

// ETSI TS 102 114 E.2.2.2, with the core rates of Table 5-6 in the family of their multiples.
#[test]
fn dts_entry_rate_maps_every_rate_to_its_family_base() {
    for (base, rates) in [
        (48_000, [12_000, 24_000, 48_000, 96_000, 192_000]),
        (44_100, [11_025, 22_050, 44_100, 88_200, 176_400]),
        (32_000, [8_000, 16_000, 32_000, 64_000, 128_000]),
    ] {
        assert_eq!(rates.map(dts_entry_rate), [base; 5]);
    }
    assert_eq!(dts_entry_rate(36_000), 36_000);
}

fn dts_config() -> DtsConfig {
    DtsConfig {
        sample_rate: 48_000,
        channels: 6,
        amode: 9,
        lfe: true,
        core_size: 96,
        frame_samples: 512,
        has_extension: false,
        channel_layout: dts_channel_layout(9, true),
    }
}

#[test]
fn ddts_core_size_clamps_instead_of_wrapping_to_zero() {
    // FSIZE + 1 reaches one past the 14-bit field.
    let c = DtsConfig {
        core_size: 16_384,
        ..dts_config()
    };
    assert_eq!((be32(&ddts_box(&c, 48_000), 21) >> 4) & 0x3FFF, 16_383);
}

#[test]
fn ddts_bitrate_is_the_rounded_core_rate() {
    for (sample_rate, core_size, frame_samples, want) in [
        (44_100, 8, 512, 5_513), // 5512.5
        (48_000, 96, 0, 0),      // no division by zero
    ] {
        let c = DtsConfig {
            sample_rate,
            core_size,
            frame_samples,
            ..dts_config()
        };
        let b = ddts_box(&c, sample_rate);
        assert_eq!((be32(&b, 12), be32(&b, 16)), (want, want));
    }
}

#[test]
fn ddts_frame_duration_code_covers_every_band() {
    let code = |frame_samples| {
        let c = DtsConfig {
            frame_samples,
            ..dts_config()
        };
        ddts_box(&c, 48_000)[21] >> 6
    };
    let edges = [512, 513, 1024, 1025, 2048, 2049, 4096];
    assert_eq!(edges.map(code), [0, 1, 1, 2, 2, 3, 3]);
}

// ETSI TS 102 114 Table E-3 lists CoreLayout for AMODE 0, 2 and 4 to 9 only; 31 points at
// ChannelLayout.
#[test]
fn ddts_core_layout_names_only_listed_arrangements() {
    for (amode, b7, b8, want) in [
        (1, 0xF0, 0x77, 31),
        (2, 0xF0, 0xB7, 2),
        (3, 0xF0, 0xF7, 31),
        (9, 0xF2, 0x77, 9),
        (13, 0xF3, 0x77, 31),
    ] {
        let mut f = dts_core_5_1(0x02);
        (f[7], f[8]) = (b7, b8);
        let c = parse_dts(&f).expect("parses");
        assert_eq!(c.amode, amode);
        assert_eq!(ddts_box(&c, 48_000)[22] >> 2, want, "AMODE {amode}");
    }
}

// ── rates no entry can hold ──────────────────────────────────────────────

#[test]
fn sample_entry_samplerate_does_not_overflow_at_96k() {
    let e = audio_sample_entry(b"ac-3", 6, 96_000, &[]);
    assert_eq!(entry_sample_rate(&e), Some(65_535));
}

#[test]
fn reserved_sample_rate_codes_are_refused() {
    let mut eac3 = eac3_frame_5_1();
    eac3[4] = 0xFF; // fscod 3 and fscod2 3
    let mut ac3 = ac3_frame_5_1();
    ac3[4] |= 0xC0; // fscod 3
    let mut dts = dts_core_5_1(0x02);
    dts[8] = 0x43; // SFREQ 0
    for (codec, frame) in [
        (Codec::Ac3Plus, &eac3[..]),
        (Codec::Ac3, &ac3[..]),
        (Codec::Dts, &dts[..]),
    ] {
        let entry = dolby_dts_sample_entry(codec, frame, 0);
        assert!(entry.is_none(), "{codec:?}");
    }
}
