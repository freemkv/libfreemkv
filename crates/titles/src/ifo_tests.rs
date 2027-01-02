use super::*;
use crate::test_util::dvd::*;
use crate::testlog::{CapturedEvent, capture};
use udf::Fault;
use udf::fixture::FaultyDisc;

fn warnings(events: &[CapturedEvent]) -> Vec<&CapturedEvent> {
    let warn = |e: &&CapturedEvent| e.level == tracing::Level::WARN && e.target == "titles";
    events.iter().filter(warn).collect()
}

// ── Title table ─────────────────────────────────────────────────────────────

fn title_count(table: &TtSrpt) -> usize {
    table.titles.values().map(Vec::len).sum()
}

#[test]
fn tt_srpt_lists_the_titles_of_each_title_set() {
    for (entries, titles, complete) in [
        (
            &[(12, 1, 1), (5, 1, 2), (0x0102, 2, 1)][..],
            vec![(1, vec![(12, 1), (5, 2)]), (2, vec![(0x0102, 1)])],
            true,
        ),
        // A repeated title is one title.
        (
            &[(7, 2, 1), (7, 2, 1), (8, 2, 2)],
            vec![(2, vec![(7, 1), (8, 2)])],
            true,
        ),
        // Title set 0 and title 0 name no title: each is one lost.
        (&[(9, 0, 1), (4, 3, 1)], vec![(3, vec![(4, 1)])], false),
        (&[(9, 1, 0), (4, 1, 1)], vec![(1, vec![(4, 1)])], false),
    ] {
        let table = parse_tt_srpt(&build_tt_srpt(entries), 0).expect("a table");
        let want: BTreeMap<u8, Vec<(u16, u8)>> = titles.into_iter().collect();
        assert_eq!(table.titles, want, "{entries:?}");
        assert_eq!(table.complete, complete, "{entries:?}");
    }
}

// The count is an untrusted u16, and a DVD has at most 99 titles. All entries differ, as equal ones
// would be one title whatever the limit.
#[test]
fn tt_srpt_keeps_at_most_99_titles() {
    let distinct: Vec<(u16, u8, u8)> = (0..u16::MAX)
        .map(|i| (5, (i % 255) as u8 + 1, (i / 255 % 255) as u8 + 1))
        .collect();
    let mut data = build_tt_srpt(&distinct);
    for (declared, complete) in [(u16::MAX, false), (100, false), (99, true)] {
        put16(&mut data, 0, declared);
        let table = parse_tt_srpt(&data, 0).expect("a table");
        assert_eq!(title_count(&table), 99, "{declared}");
        assert_eq!(table.complete, complete, "{declared}");
    }

    let two_sets: Vec<_> = (0..99u8).map(|i| (3, 1 + i / 50, i + 1)).collect();
    let table = parse_tt_srpt(&build_tt_srpt(&two_sets), 0).expect("a table");
    let sizes: Vec<_> = table.titles.values().map(Vec::len).collect();
    assert_eq!(sizes, [50, 49]);

    let repeated = build_tt_srpt(&vec![(5, 1, 1); usize::from(u16::MAX)]);
    let table = parse_tt_srpt(&repeated, 0).expect("a table");
    assert_eq!(title_count(&table), 1);
}

#[test]
fn a_cut_tt_srpt_keeps_its_whole_entries() {
    let data = build_tt_srpt(&[(1, 1, 1), (2, 2, 1), (3, 3, 1)]);
    let table = parse_tt_srpt(&data[..8 + 12 + 6], 0).expect("a table");
    assert_eq!(table.titles, BTreeMap::from([(1, vec![(1, 1)])]));
    assert!(!table.complete);
}

// Title 1 has two entries, each with a flag of its own: both count.
#[test]
fn tt_srpt_has_the_playback_type_of_each_title() {
    let mut data = build_tt_srpt(&[(1, 1, 1), (1, 1, 2), (1, 1, 1)]);
    for (i, flags) in [TT_MULTI_OR_RANDOM_PGC, 0x01, TT_BUTTON_JUMPS]
        .iter()
        .enumerate()
    {
        data[8 + i * 12] = *flags;
    }
    let table = parse_tt_srpt(&data, 0).expect("a table");
    let both = TT_MULTI_OR_RANDOM_PGC | TT_BUTTON_JUMPS;
    let want = BTreeMap::from([((1, 1), both), ((1, 2), 0x01)]);
    assert_eq!(table.playback, want);
    assert!(table.complete);
}

#[test]
fn tt_srpt_reports_the_entries_it_drops() {
    let dropped = |entries: &[(u16, u8, u8)]| -> Vec<String> {
        let data = build_tt_srpt(entries);
        let (_, events) = capture(|| parse_tt_srpt(&data, 0).expect("a table"));
        let warned = warnings(&events).into_iter();
        warned
            .map(|e| e.field("dropped").unwrap_or("?").to_string())
            .collect()
    };
    assert_eq!(dropped(&[(1, 1, 1), (1, 0, 2), (1, 1, 0)]), ["2"]);
    assert!(dropped(&[(1, 1, 1), (1, 1, 2), (1, 1, 3)]).is_empty());
}

// ── Playing times ───────────────────────────────────────────────────────────

#[test]
fn a_bcd_byte_has_two_decimal_digits() {
    for (byte, want) in [
        (0x00, Some(0)),
        (0x09, Some(9)),
        (0x10, Some(10)),
        (0x59, Some(59)),
        (0x99, Some(99)),
        (0xAA, None),
        (0x0F, None),
        (0xF0, None),
    ] {
        assert_eq!(bcd(byte), want, "{byte:#04x}");
    }
}

// The last byte has the rate in its high two bits: 01 is 25 frames a second, 11 is 30 that last
// 1.001 seconds.
#[test]
fn a_playing_time_is_a_timecode_of_its_rate() {
    for (time, frames, secs) in [
        (0x0123_4540, Some(125_625), 5025.0),
        (0x0000_1052, Some(262), 10.48),
        (0x0000_0052, Some(12), 0.48),
        (0x0100_00C0, Some(108_000), 3603.6),
        (0x0001_02C0, Some(1860), 62.062),
        (0x0001_30D5, Some(2715), 90.5905),
        (0x0019_58E4, Some(35_964), 1199.9988),
        (0x0000_00E5, Some(25), 25.0 * 1001.0 / 30000.0),
        // Other rates are unknown: the frames do not count.
        (0x0000_0000, None, 0.0),
        (0x0001_0019, None, 60.0),
        (0x0001_0099, None, 60.0),
        (0x1000_0000, None, 36_000.0),
        // An hour that is not BCD counts as 0.
        (0xFF01_0240, Some(1550), 62.0),
    ] {
        assert_eq!(timecode_frames(time).map(|t| t.0), frames, "{time:#010x}");
        let got = playing_secs(time);
        assert!((got - secs).abs() < 1e-9, "{time:#010x}: {got}");
    }
}

// ── Stream attributes ───────────────────────────────────────────────────────

#[test]
fn the_video_attributes_are_bit_fields() {
    use {Codec::*, DvdAspect::*, TvSystem::*};
    for (b0, b1, standard, aspect, codec) in [
        (0x40, 0, Ntsc, R4x3, Mpeg2),
        (0x4C, 0, Ntsc, R16x9, Mpeg2),
        (0x50, 0, Pal, R4x3, Mpeg2),
        (0x5C, 0, Pal, R16x9, Mpeg2),
        (0x0C, 0, Ntsc, R16x9, Mpeg1),
        (0x10, 0, Pal, R4x3, Mpeg1),
        (0x1C, 0, Pal, R16x9, Mpeg1),
        // Two zero bytes do not say MPEG-1.
        (0x00, 0, Ntsc, R4x3, Mpeg2),
        (0x00, 0x40, Ntsc, R4x3, Mpeg1),
        // The low two bits are not the TV system. 2 of it and 1 of the aspect are reserved.
        (0x03, 0, Ntsc, R4x3, Mpeg1),
        (0x60, 0, Ntsc, R4x3, Mpeg2),
        (0x44, 0, Ntsc, R4x3, Mpeg2),
    ] {
        let (attr, events) = capture(|| video_attr(b0, b1));
        let case = format!("{b0:#04x} {b1:#04x}");
        assert_eq!(attr.standard, standard, "{case}");
        assert_eq!(attr.aspect, aspect, "{case}");
        assert_eq!(attr.codec, codec, "{case}");
        let lines = match standard {
            Ntsc => Resolution::R480i,
            Pal => Resolution::R576i,
        };
        assert_eq!(attr.resolution, lines, "{case}");
        assert!(events.is_empty(), "{case}: {events:?}");
    }
    let (_, events) = capture(|| video_attr(0x4C, 0x04));
    assert_eq!(warnings(&events).len(), 1, "a reduced size: {events:?}");
}

#[test]
fn audio_attr_parsing() {
    for (b0, b1, codec, channels, sample_rate) in [
        (0x00, 0x05, Codec::Ac3, 6, 48_000),
        (0x20, 0x00, Codec::Unknown(1), 1, 48_000),
        (0x40, 0x05, Codec::Mp2, 6, 48_000),
        (0x60, 0x05, Codec::Mp2, 6, 48_000),
        (0x80, 0x01, Codec::Lpcm, 2, 48_000),
        (0xC0, 0x11, Codec::Dts, 2, 96_000),
        // Reserved sample rates.
        (0x00, 0x20, Codec::Ac3, 1, 48_000),
        (0x00, 0x30, Codec::Ac3, 1, 48_000),
    ] {
        let data = [0xFF, 0xFF, b0, b1, b'e', b'n', 0x7F, 3, 0, 0];
        let attr = parse_audio_attr(&data, 2).expect("8 bytes");
        let case = format!("{b0:#04x} {b1:#04x}");
        assert_eq!(attr.codec, codec, "{case}");
        assert_eq!(attr.channels, channels, "{case}");
        assert_eq!(attr.sample_rate, sample_rate, "{case}");
        assert_eq!(attr.language, "eng", "{case}");
        assert_eq!(attr.code_extension, 3, "{case}");
        // Only coding mode 3 has an extension stream.
        assert_eq!(attr.mpeg_ext, b0 == 0x60, "{case}");
        if !matches!(codec, Codec::Unknown(_)) {
            assert_eq!(attr.codec.kind(), crate::CodecKind::Audio, "{case}");
        }
        assert!(parse_audio_attr(&data, 3).is_err());
    }
}

#[test]
fn a_language_that_is_no_two_letter_code_is_und() {
    for (code, want) in [
        (*b"en", "eng"),
        (*b"fr", "fra"),
        (*b"de", "deu"),
        (*b"EN", "eng"),
        (*b"iw", "heb"),
        ([0, 0], "und"),
        (*b"!n", "und"),
        (*b"{n", "und"),
        (*b"e!", "und"),
        (*b"e{", "und"),
        (*b"E\0", "und"),
        (*b"\0E", "und"),
        ([0xC3, 0xA9], "und"),
    ] {
        assert_eq!(language(&code), want, "{code:?}");
    }
}

// Bit 15 says the stream plays; bits 14-11 are reserved.
#[test]
fn an_audio_control_entry_names_a_physical_stream() {
    for (ctl, want) in [
        (0x8000, Some(0)),
        (0x8A00, Some(2)),
        (0xFFFF, Some(7)),
        (0x7FFF, None),
    ] {
        assert_eq!(audio_stream_number(ctl), want, "{ctl:#06x}");
    }
}

// An entry is the presence bit, then 5 bits each for 4:3, wide, letterbox and pan-scan display.
// 0 stands for no stream here.
#[test]
fn a_subpicture_control_entry_names_a_stream_for_each_display() {
    use DvdAspect::*;
    for (aspect, ctls, want) in [
        (
            R4x3,
            &[0x9FE1_0203, 0x0001_0203, 0x8000_0000, 0x8500_0000][..],
            &[0x3F, 0, 0x20, 0x25][..],
        ),
        (R16x9, &[0x9FE1_0203, 0x0001_0203], &[0x21, 0]),
        (R16x9, &[0x8000_0102, 0x8003_0405], &[0x20, 0x23]),
        // Wide 0 is a stream like any other while nothing else is on it.
        (R16x9, &[0x8000_0100], &[0x20]),
        (R16x9, &[0x8100_0002], &[0x20]),
        (R16x9, &[0x8000_0000], &[0x20]),
        (
            R16x9,
            &[0x8000_0100, 0x0000_0200, 0x8000_0100],
            &[0x20, 0, 0x20],
        ),
        // Different entries that all say wide 0 are told apart by their letterbox ids.
        (R16x9, &[0x8000_0100, 0x8000_0200], &[0x21, 0x22]),
        (
            R16x9,
            &[
                0x8000_0000,
                0x8000_0100,
                0x8000_0100,
                0x0000_0200,
                0x8000_0200,
            ],
            &[0x20, 0x21, 0x21, 0, 0x22],
        ),
        // Pan-scan tells more of these apart; on a tie it is letterbox.
        (
            R16x9,
            &[0x8000_0101, 0x8000_0102, 0x8000_0203],
            &[0x21, 0x22, 0x23],
        ),
        (R16x9, &[0x8000_0103, 0x8000_0204], &[0x21, 0x22]),
        // Then pan-scan, and 4:3 last.
        (R16x9, &[0x8300_0001, 0x8400_0002], &[0x21, 0x22]),
        (R16x9, &[0x8100_0000, 0x8200_0000], &[0x21, 0x22]),
        // The 4:3 id is the last choice here too, and without a free one wide 0 stays.
        (
            R16x9,
            &[0x8000_0000, 0x8500_0000, 0x8001_0000],
            &[0x20, 0x25, 0x21],
        ),
        (
            R16x9,
            &[0x8000_0000, 0x8000_0101, 0x8001_0000],
            &[0x20, 0x20, 0x21],
        ),
        // A second entry at wide 0 does not take the wide id of a later one.
        (
            R16x9,
            &[0x8000_0100, 0x8000_0100, 0x8000_0102, 0x8001_0300],
            &[0x20, 0x20, 0x22, 0x21],
        ),
        // A repeated entry keeps the id that it was given.
        (
            R16x9,
            &[0x8000_0000, 0x8000_0500, 0x8000_0500, 0x8001_0000],
            &[0x20, 0x25, 0x25, 0x21],
        ),
    ] {
        let want: Vec<Option<u8>> = want
            .iter()
            .map(|&id| Some(id).filter(|&i| i != 0))
            .collect();
        assert_eq!(resolve_subpicture_ids(ctls, aspect), want, "{ctls:#010x?}");
    }
}

// ── Cells ───────────────────────────────────────────────────────────────────

#[test]
fn a_cell_category_is_bit_fields() {
    // Flags: seamless play, interleaved, new STC, seamless angle.
    for (raw, block_mode, block_type, flags, other_angle) in [
        (0x00, 0, 0, [0, 0, 0, 0], false),
        (0x08, 0, 0, [1, 0, 0, 0], false),
        (0x04, 0, 0, [0, 1, 0, 0], false),
        (0x02, 0, 0, [0, 0, 1, 0], false),
        (0x01, 0, 0, [0, 0, 0, 1], false),
        (0x0F, 0, 0, [1, 1, 1, 1], false),
        (0x10, 0, 1, [0, 0, 0, 0], false),
        (0x40, 1, 0, [0, 0, 0, 0], false),
        // The first cell of an angle block, one inside it and its last.
        (0x50, 1, 1, [0, 0, 0, 0], false),
        (0x90, 2, 1, [0, 0, 0, 0], true),
        (0xD0, 3, 1, [0, 0, 0, 0], true),
    ] {
        let c = CellCategory::decode(raw);
        assert_eq!((c.block_mode, c.block_type), (block_mode, block_type));
        let got = [
            c.seamless_play,
            c.interleaved,
            c.stc_discontinuity,
            c.seamless_angle,
        ];
        assert_eq!(got.map(u8::from), flags, "{raw:#04x}");
        assert_eq!(c.is_plain_feature(), raw & 0xF0 == 0, "{raw:#04x}");
        assert_eq!(c.is_secondary_block_piece(), other_angle, "{raw:#04x}");
    }
}

#[test]
fn one_angle_of_a_block_is_played() {
    for (categories, played) in [
        (&[0x00, 0x00, 0x00][..], &[0, 1, 2][..]),
        (&[0x90, 0xD0, 0x00, 0x00], &[2, 3]),
        (&[0x00, 0x50, 0x90, 0xD0, 0x00], &[0, 1, 4]),
        // Never nothing: when every cell is another angle's, all are played.
        (&[0x90, 0xD0], &[0, 1]),
        (&[], &[]),
    ] {
        let cells: Vec<Cell> = (0..)
            .zip(categories)
            .map(|(i, &c)| (c, [0; 4], i, i))
            .collect();
        let title = parse_pgc(&build_pgc([0; 4], &cells, &[]), 0, 1).expect("a PGC");
        let got: Vec<u32> = played_cells(&title.cells).map(|c| c.first_sector).collect();
        assert_eq!(got, played, "{categories:x?}");
        let first = played.first().map_or(0, |&c| c as usize);
        assert_eq!(title.feature_start_cell(), first, "{categories:x?}");
    }
}

// ── Program chains ──────────────────────────────────────────────────────────

// `n` seconds (below 60) as a BCD time of 30 frames a second, which last `n` * 1.001.
fn secs(n: u8) -> [u8; 4] {
    [0, 0, ((n / 10) << 4) | (n % 10), 0xC0]
}

// The same with no frame rate: `n` seconds.
fn plain(n: u8) -> [u8; 4] {
    [0, 0, secs(n)[2], 0]
}

// Cells of (category, time), ten sectors each.
fn cells_of(cells: &[(u8, [u8; 4])]) -> Vec<Cell> {
    let cells = (0..).zip(cells);
    cells
        .map(|(i, &(category, time))| (category, time, i * 10, i * 10 + 9))
        .collect()
}

fn close(a: &[f64], b: &[f64]) -> bool {
    a.len() == b.len() && a.iter().zip(b).all(|(a, b)| (a - b).abs() < 1e-9)
}

#[test]
fn a_pgc_has_its_cells_controls_and_palette() {
    let cells = [(0x90, secs(5), 100, 200), (0x00, secs(7), 300, 0x0102_0304)];
    let mut pgc = build_pgc([0x01, 0x59, 0x30, 0xC0], &cells, &[]);
    // The control tables are filled, and the bytes on either side.
    pgc[0x0B] = 0xFF;
    for i in 0..8 {
        put16(&mut pgc, 0x0C + i * 2, 0x8100 + i as u16);
    }
    for i in 0..32 {
        put32(&mut pgc, 0x1C + i * 4, 0x8003_0400 + i as u32);
    }
    pgc[0xA3] = 0xFF;
    let colors: Vec<[u8; 4]> = (0..16)
        .map(|i| [0x10 + i, 0x30 + i, 0x50 + i, 0x70 + i])
        .collect();
    pgc[0xA4..0xE4].copy_from_slice(colors.as_flattened());

    let title = parse_pgc(&pgc, 0, 5).expect("a PGC");
    assert_eq!(title.chapters, 5);
    assert!(close(&[title.duration_secs], &[7177.17]), "its own time");
    let got: Vec<_> = (title.cells.iter())
        .map(|c| (c.category, c.duration_secs, c.first_sector, c.last_sector))
        .collect();
    let want = [(0x90, 5.005, 100, 200), (0x00, 7.007, 300, 0x0102_0304)];
    assert_eq!(got, want);
    let ast: [u16; 8] = std::array::from_fn(|i| 0x8100 + i as u16);
    let spst: [u32; 32] = std::array::from_fn(|i| 0x8003_0400 + i as u32);
    assert_eq!(title.ast_ctl, ast);
    assert_eq!(title.spst_ctl, spst);
    assert_eq!(title.palette, Some(colors));
}

// One colour byte makes a palette; the padding byte does not.
#[test]
fn a_palette_without_a_colour_is_none() {
    for (i, present) in [
        (None, false),
        (Some(0), false),
        (Some(1), true),
        (Some(2), true),
        (Some(3), true),
    ] {
        let mut pgc = build_pgc(secs(30), &[], &[]);
        if let Some(i) = i {
            pgc[0xA4 + 7 * 4 + i] = 0x40;
        }
        let title = parse_pgc(&pgc, 0, 1).expect("a PGC");
        assert_eq!(title.palette.is_some(), present, "byte {i:?}");
    }
}

#[test]
fn a_pgc_without_a_time_lasts_as_long_as_its_cells() {
    for (time, cells, want) in [
        (
            [0; 4],
            vec![(0, secs(10)), (0, secs(20)), (0, secs(31))],
            61.061,
        ),
        // A time of its own stands.
        ([0, 1, 0, 0x40], vec![(0, plain(59))], 60.0),
        // One angle of a block counts, unless there is no other cell.
        (
            [0; 4],
            vec![
                (0x00, plain(20)),
                (0x50, plain(10)),
                (0x90, plain(10)),
                (0xD0, plain(10)),
                (0x00, plain(20)),
            ],
            50.0,
        ),
        ([0; 4], vec![(0x90, plain(10)), (0xD0, plain(10))], 20.0),
    ] {
        let title = parse_pgc(&build_pgc(time, &cells_of(&cells), &[]), 0, 1).expect("a PGC");
        assert!(close(&[title.duration_secs], &[want]), "{title:?}");
    }
}

// With an invalid digit the time reads shorter than it is.
#[test]
fn an_invalid_digit_in_the_pgc_time_gives_way_to_the_cells() {
    let cells = cells_of(&[(0, [0x01, 0x45, 0x00, 0xC0])]);
    let pgc = build_pgc([0xFF, 0x45, 0x00, 0xC0], &cells, &[]);
    // Logged once, though the PGC is also read for what the title can reach.
    let (data, pgcit, ptt) = tables(&[pgc], &[&[(1, 1)]]);
    let (titles, events) = capture(|| parse_pgcit(&data, pgcit, ptt, &[(1, 1)]).expect("a table"));
    assert!(close(&[titles[0].duration_secs], &[6306.3]), "{titles:?}");
    assert_eq!(warnings(&events).len(), 1, "{events:?}");

    // Cells that say less than what is left of it do not count.
    let pgc = build_pgc([0xFF, 0x45, 0x00, 0xC0], &cells_of(&[(0, secs(10))]), &[]);
    let title = parse_pgc(&pgc, 0, 1).expect("a PGC");
    assert!(close(&[title.duration_secs], &[2702.7]), "{title:?}");
}

// A program is marked at the time of the cells before its first one.
#[test]
fn chapters_start_where_their_programs_do() {
    for (cells, programs, want) in [
        (
            vec![(0, secs(10)), (0, secs(20)), (0, secs(31))],
            vec![1, 2, 3],
            vec![0.0, 10.01, 30.03],
        ),
        (
            vec![(0, plain(5)), (0, plain(7)), (0, plain(9))],
            vec![1, 3],
            vec![0.0, 12.0],
        ),
        // One angle of a block takes time.
        (
            vec![
                (0, plain(5)),
                (0x50, plain(7)),
                (0xD0, plain(7)),
                (0, plain(9)),
            ],
            vec![1, 4],
            vec![0.0, 12.0],
        ),
        // Cells without a rate count as plain seconds.
        (
            vec![(0, plain(10)), (0, secs(20)), (0, plain(5))],
            vec![1, 2, 3],
            vec![0.0, 10.0, 30.02],
        ),
        // The first rate is that of every frame: 250 + 600 frames at 25 a second.
        (
            vec![(0, [0, 0, 0x10, 0x40]), (0, secs(20)), (0, secs(10))],
            vec![1, 3],
            vec![0.0, 34.0],
        ),
        // A program past the last cell starts at the end.
        (vec![(0, plain(10))], vec![0xFF], vec![10.0]),
        // One at cell 0, which there is not, at the head.
        (vec![(0, plain(10))], vec![0, 1], vec![0.0, 0.0]),
        // When every cell is another angle's, all are played and take time.
        (
            vec![(0x90, plain(10)), (0xD0, plain(10))],
            vec![1, 2],
            vec![0.0, 10.0],
        ),
    ] {
        let pgc = build_pgc(secs(59), &cells_of(&cells), &programs);
        let title = parse_pgc(&pgc, 0, 1).expect("a PGC");
        assert!(
            close(&title.chapter_times, &want),
            "{cells:x?} {programs:?}: {:?}",
            title.chapter_times
        );
    }
}

// The cells of a real title of over an hour: each mark is a whole number of frames, where summed
// seconds would drift.
#[test]
fn chapter_marks_do_not_drift() {
    let cells = [
        0x010200, 0x044412, 0x013211, 0x134201, 0x005928, 0x003108, 0x010200, 0x195824, 0x005928,
        0x003108, 0x010200, 0x195826, 0x005928,
    ]
    .map(|time: u32| (0, (time | 0xC0).to_be_bytes()));
    let frames: [u32; 14] = [
        0, 1860, 10_392, 13_163, 37_824, 39_622, 40_560, 42_420, 78_384, 80_182, 81_120, 82_980,
        118_946, 120_744,
    ];
    let programs: Vec<u8> = (1..=14).collect();
    let pgc = build_pgc(secs(59), &cells_of(&cells), &programs);
    let title = parse_pgc(&pgc, 0, 14).expect("a PGC");
    let want = frames.map(|f| f64::from(f) * 1001.0 / 30000.0);
    assert!(close(&title.chapter_times, &want), "{title:?}");
    assert!(close(&title.chapter_times[13..], &[4028.8248]));
}

#[test]
fn a_damaged_pgc_keeps_what_it_holds() {
    let cells = cells_of(&[(0, secs(10)), (0, secs(20)), (0, secs(31))]);
    let good = build_pgc(secs(59), &cells, &[1, 2, 3]);
    let with = |at: usize, value: u16| {
        let mut pgc = good.clone();
        put16(&mut pgc, at, value);
        pgc
    };
    let counts = |programs: u8, cells: u8| with(2, u16::from_be_bytes([programs, cells]));
    let cut = |len: usize| good[..PGC_CELLS + len].to_vec();
    let times = [0.0, 10.01, 30.03];
    for (case, pgc, cells, marks, truncated) in [
        ("whole", good.clone(), 3, &times[..], false),
        ("no cell table", with(0xE8, 0), 0, &[], true),
        ("no program map", with(0xE6, 0), 3, &[], false),
        ("more cells than records", counts(3, 8), 3, &times, true),
        ("cut between cells", cut(48), 2, &times, true),
        ("cut in a cell", cut(36), 1, &[0.0, 10.01, 10.01], true),
    ] {
        let title = parse_pgc(&pgc, 0, 1).expect(case);
        assert_eq!(title.cells.len(), cells, "{case}");
        assert!(close(&title.chapter_times, marks), "{case}: {title:?}");
        assert_eq!(title.truncated, truncated, "{case}");
    }
    // A program map that runs past the end stops there.
    let title = parse_pgc(&counts(255, 3), 0, 1).expect("a PGC");
    assert_eq!(title.chapter_times.len(), good.len() - 0xEC);
    assert!(close(&title.chapter_times[..3], &times));
    // The fixed fields have to be there.
    assert!(parse_pgc(&good[..0xEA], 0, 1).is_ok());
    assert!(parse_pgc(&good[..0xE9], 0, 1).is_err());
}

// Each program without an entry in the map is a chapter lost.
#[test]
fn a_program_map_short_of_its_programs_is_logged() {
    let good = build_pgc(
        secs(30),
        &cells_of(&[(0, secs(10)), (0, secs(20))]),
        &[1, 2],
    );
    // The map is at 0xEC and runs to the end of the IFO at the most.
    let behind = tables(&[], &[&[(1, 1), (1, 2)]]);
    let held = (good.len() - 0xEC + behind.0.len() - behind.2).to_string();
    for (case, changes, want) in [
        ("no map", &[(0xE6, 0)][..], &[("2", "0")][..]),
        ("200 programs", &[(0x02, 0xC802)], &[("200", held.as_str())]),
        ("whole", &[], &[]),
        ("no programs, no map", &[(0xE6, 0), (0x02, 0x0002)], &[]),
        ("no cells, no map", &[(0xE6, 0), (0x02, 0x0200)], &[]),
    ] {
        let mut pgc = good.clone();
        for &(at, value) in changes {
            put16(&mut pgc, at, value);
        }
        // Once, though the PGC is also read for what the title can reach.
        let (data, pgcit, ptt) = tables(&[pgc], &[&[(1, 1), (1, 2)]]);
        let (titles, events) = capture(|| parse_pgcit(&data, pgcit, ptt, &[(2, 1)]));
        assert_eq!(titles.expect(case).len(), 1, "{case}");
        let field = |e: &CapturedEvent, name| e.field(name).unwrap_or("?").to_string();
        let warned = warnings(&events).into_iter();
        let got: Vec<_> = warned
            .map(|e| (field(e, "declared"), field(e, "kept")))
            .collect();
        let want: Vec<_> = (want.iter())
            .map(|&(declared, kept)| (declared.to_string(), kept.to_string()))
            .collect();
        assert_eq!(got, want, "{case}");
    }
}

// ── Part and PGC tables ─────────────────────────────────────────────────────

// PGCs of 11 and 22 seconds.
fn two_pgcs() -> [Vec<u8>; 2] {
    [(11, 0), (22, 50)].map(|(n, at)| build_pgc(secs(n), &[(0, secs(n), at, at + 9)], &[]))
}

// A PGC table away from byte 0 and after it a part table, with where they are.
fn tables(pgcs: &[Vec<u8>], parts: &[&[(u16, u16)]]) -> (Vec<u8>, usize, usize) {
    let mut data = vec![0; 512];
    data.extend(build_pgcit(pgcs));
    let ptt = data.len();
    data.extend(build_ptt_srpt(parts));
    (data, 512, ptt)
}

#[test]
fn a_title_plays_the_pgc_of_its_first_part() {
    // For each title: its number, seconds, distinct PGCs, and whether its PGC is proven.
    for (parts, titles, want) in [
        (
            &[&[(2, 1)][..], &[(1, 1)], &[(2, 1)]][..],
            &[(5, 1), (6, 2), (7, 3)][..],
            vec![
                (1, 22.022, 1, true),
                (2, 11.011, 1, true),
                (3, 22.022, 1, true),
            ],
        ),
        // Without a part, or with one that names no PGC of the table, title n takes PGC n.
        (
            &[],
            &[(5, 1), (7, 2)],
            vec![(1, 11.011, 0, false), (2, 22.022, 0, false)],
        ),
        (&[], &[(5, 2)], vec![(2, 22.022, 0, false)]),
        (&[], &[(5, 3)], vec![]),
        (&[&[(0, 1)]], &[(5, 1)], vec![(1, 11.011, 1, false)]),
        (
            &[&[(9, 1)], &[(9, 1)]],
            &[(5, 1), (6, 2)],
            vec![(1, 11.011, 1, false), (2, 22.022, 1, false)],
        ),
        // Parts in several PGCs: the first is played.
        (
            &[&[(1, 1), (2, 1), (3, 1)], &[(2, 1), (2, 2)]],
            &[(3, 1), (2, 2)],
            vec![(1, 11.011, 3, true), (2, 22.022, 1, true)],
        ),
    ] {
        let (data, pgcit, ptt) = tables(&two_pgcs(), parts);
        let got = parse_pgcit(&data, pgcit, ptt, titles).expect("a table");
        let got: Vec<_> = (got.iter())
            .map(|t| (t.vts_title_num, t.duration_secs, t.pgcs, t.mapped))
            .collect();
        assert_eq!(got, want, "{parts:?}");
        // A part table at byte 0 is none.
        let absent = parse_pgcit(&data, pgcit, 0, &[(5, 1)]).expect("a table");
        assert_eq!((absent[0].duration_secs, absent[0].mapped), (11.011, false));
    }
}

#[test]
fn a_pgc_table_without_the_titles_entry_has_no_title() {
    for len in 0..8 {
        assert!(
            parse_pgcit(&vec![0; len], 0, 0, &[(5, 1)]).is_err(),
            "{len}"
        );
    }
    let titles = |data: &[u8]| parse_pgcit(data, 0, 0, &[(5, 3)]).expect("a table").len();
    assert_eq!(titles(&[0; 8]), 0, "no entries");
    let mut data = vec![0; 20];
    put16(&mut data, 0, 3);
    assert_eq!(titles(&data), 0, "the entry is past the end");
    // Bytes after a table of two read as a third entry, of a PGC that is there.
    let [first, second] = two_pgcs();
    let mut data = build_pgcit(&[first.clone(), first]);
    let at = data.len() as u32;
    data.extend(second);
    put32(&mut data, 28, at);
    assert_eq!(titles(&data), 0, "the entry is past the count");
    put16(&mut data, 0, 3);
    assert_eq!(titles(&data), 1);
}

#[test]
fn a_part_list_ends_with_its_table() {
    let parts: Vec<(u16, u16)> = (1..=10).map(|n| (3, n)).collect();
    let mut data = vec![0; 8];
    data.extend(build_ptt_srpt(&[&parts, &[]]));
    // Title 2's offset is past the table's last byte, and other bytes follow.
    put32(&mut data, 8 + 12, 0x0100);
    data.resize(0x200, 0x11);
    assert_eq!(ptt_srpt_parts(&data, 8, 1), Some(parts));
    assert_eq!(ptt_srpt_pgc_index(&data, 8, 1), Some(2));
    assert_eq!(ptt_srpt_pgc_index(&data, 8, 2), None);
    assert_eq!(ptt_srpt_pgc_index(&data, 8, 3), None, "past the count");
    // Title 1's entry still reads, but the table says that it has no title.
    put16(&mut data, 8, 0);
    assert_eq!(ptt_srpt_pgc_index(&data, 8, 1), None, "a count of 0");
    put16(&mut data, 8, 2);
    put32(&mut data, 8 + 4, 15);
    assert_eq!(ptt_srpt_pgc_index(&data, 8, 1), None, "past the last byte");
}

#[test]
fn a_part_list_past_the_ptt_limit_is_unreadable() {
    let mut data = vec![0; 8];
    data.extend(build_ptt_srpt(&[&[(1, 1); 2000]]));
    assert_eq!(ptt_srpt_parts(&data, 8, 1), None);
}

#[test]
fn a_title_whose_offset_is_the_next_ones_has_no_parts() {
    let mut data = vec![0; 8];
    data.extend(build_ptt_srpt(&[&[], &[(1, 1), (1, 2)]]));
    assert_eq!(data[16..20], data[20..24], "equal offsets");
    assert_eq!(ptt_srpt_parts(&data, 8, 1), None);
    assert_eq!(ptt_srpt_pgc_index(&data, 8, 1), None);
    assert_eq!(ptt_srpt_parts(&data, 8, 2), Some(vec![(1, 1), (1, 2)]));
    assert_eq!(ptt_srpt_pgc_index(&data, 8, 2), Some(0));
}

// ── Reach ───────────────────────────────────────────────────────────────────

// A PGC of one 10-second cell of ten sectors from `first`, and then PGC `next` (0: none).
fn reach_pgc(first: u32, next: u16) -> Vec<u8> {
    let mut pgc = build_pgc(secs(10), &[(0, secs(10), first, first + 9)], &[1]);
    put16(&mut pgc, PGC_NEXT_PGCN, next);
    pgc
}

// What a title that starts in the first of `pgcs` reaches, by its parts.
fn reach_of(pgcs: &[Vec<u8>], parts: &[(u16, u16)]) -> Option<DvdReach> {
    title_reach(&build_pgcit(pgcs), 0, pgcs.len(), 0, Some(parts))
}

const PART_1: &[(u16, u16)] = &[(1, 1)];
const TWO_PARTS: &[(u16, u16)] = &[(1, 1), (2, 1)];

#[test]
fn a_title_reaches_its_parts_and_their_chains() {
    for (pgcs, parts) in [
        ([reach_pgc(0, 2), reach_pgc(100, 0)], PART_1),
        ([reach_pgc(0, 0), reach_pgc(100, 0)], TWO_PARTS),
    ] {
        let reach = reach_of(&pgcs, parts).expect("bounded");
        assert_eq!(reach.sectors, 20);
        assert!(close(&[reach.secs], &[20.02]), "{reach:?}");
        assert_eq!(reach.beyond, [(100, 109)]);
    }
    // One angle of a block counts.
    let angles = [0x00, 0x50, 0x90, 0xD0, 0x00].map(|category| (category, secs(10)));
    let angles = build_pgc(secs(50), &cells_of(&angles), &[1]);
    assert_eq!(reach_of(&[angles], PART_1).expect("bounded").sectors, 30);
    // A cell's sectors saturate, as in an extent.
    let whole = build_pgc(secs(10), &[(0, secs(10), 0, u32::MAX)], &[1]);
    let sectors = reach_of(&[whole], PART_1).expect("bounded").sectors;
    assert_eq!(sectors, u64::from(u32::MAX));
    // When every cell is another angle's, all are played.
    let others = cells_of(&[(0x90, secs(10)), (0xD0, secs(10))]);
    let others = build_pgc(secs(20), &others, &[1]);
    assert_eq!(reach_of(&[others], PART_1).expect("bounded").sectors, 20);
}

#[test]
fn a_title_that_cannot_be_followed_reaches_the_unknown() {
    let pgcs = [reach_pgc(0, 0), reach_pgc(100, 0)];
    assert!(title_reach(&build_pgcit(&pgcs), 0, 2, 0, None).is_none());
    let mut random = reach_pgc(100, 0);
    random[PGC_PG_PLAYBACK_MODE] = 1;
    let inverted = build_pgc(secs(10), &[(0, secs(10), 109, 100)], &[1]);
    for (case, pgcs, parts) in [
        ("no parts", pgcs.to_vec(), &[][..]),
        ("a part in PGC 0", pgcs.to_vec(), &[(1, 1), (0, 1)]),
        ("a loop", vec![reach_pgc(0, 2), reach_pgc(100, 1)], PART_1),
        ("a loop of one", vec![reach_pgc(0, 1)], PART_1),
        ("a random PGC", vec![reach_pgc(0, 2), random], PART_1),
        ("an inverted cell", vec![reach_pgc(0, 2), inverted], PART_1),
    ] {
        assert!(reach_of(&pgcs, parts).is_none(), "{case}");
    }
    // The chained PGC's only cell is cut.
    let data = build_pgcit(&[reach_pgc(0, 2), reach_pgc(100, 0)]);
    let cut = &data[..data.len() - 10];
    assert!(title_reach(cut, 0, 2, 0, Some(PART_1)).is_none());
}

// Three PGCs are there. In a table of two the third is past it, though its entry reads.
#[test]
fn a_title_reaches_no_pgc_past_the_table() {
    for (next, parts) in [(0, &[(1, 1), (3, 1)][..]), (3, PART_1)] {
        let data = build_pgcit(&[reach_pgc(0, next), reach_pgc(100, 0), reach_pgc(200, 0)]);
        assert!(title_reach(&data, 0, 3, 0, Some(parts)).is_some());
        assert!(title_reach(&data, 0, 2, 0, Some(parts)).is_none());
    }
}

// A LinkPTTN stays in the PGC only when the title has no other.
#[test]
fn a_part_link_across_pgcs_reaches_the_unknown() {
    // `if gprm0 != 1 goto 3`, LinkPTTN 2, Break.
    let ladder = [
        [0x00, 0xB1, 0, 0, 0, 1, 0, 3],
        [0x20, 0x05, 0, 0, 0, 0, 0, 2],
        BREAK,
    ];
    let pgcs = [
        with_commands(reach_pgc(0, 0), &ladder, &[], &[]),
        reach_pgc(100, 0),
    ];
    assert!(reach_of(&pgcs, PART_1).is_some());
    assert!(reach_of(&pgcs, TWO_PARTS).is_none());
}

#[test]
fn a_chain_past_256_pgcs_reaches_the_unknown() {
    let chain = |n: u16| -> Vec<Vec<u8>> {
        let next = |i| if i < n { i + 1 } else { 0 };
        (1..=n)
            .map(|i| reach_pgc(u32::from(i) * 10, next(i)))
            .collect()
    };
    assert!(reach_of(&chain(256), PART_1).is_some());
    assert!(reach_of(&chain(257), PART_1).is_none());
}

// PGCs of one-sector cells, as many as `counts` says, PGC i from sector i * `stride`; and a part
// in each.
fn pgcs_of(counts: &[u32], stride: u32) -> (Vec<Vec<u8>>, Vec<(u16, u16)>) {
    let pgcs = (0..).zip(counts).map(|(i, &n)| {
        let cell = |c| (0, secs(1), i * stride + c * 2, i * stride + c * 2);
        build_pgc(secs(1), &(0..n).map(cell).collect::<Vec<_>>(), &[1])
    });
    let parts = (1..=counts.len() as u16).map(|p| (p, 1)).collect();
    (pgcs.collect(), parts)
}

// A small hostile IFO cannot multiply the ranges by repeating a PGC, and there is a limit to
// different ones: 1024 are in, 1025 out.
#[test]
fn the_ranges_beyond_the_pgc_are_bounded() {
    let beyond = |counts: &[u32], stride| {
        let (pgcs, parts) = pgcs_of(counts, stride);
        reach_of(&pgcs, &parts).map(|r| r.beyond.len())
    };
    assert_eq!(beyond(&[255; 256], 0), Some(255));
    assert_eq!(beyond(&[1, 255, 255, 255, 255, 4], 1000), Some(1024));
    assert_eq!(beyond(&[1, 255, 255, 255, 255, 5], 1000), None);
}

// The cells before the start of a title that starts inside its PGC are still within its reach.
#[test]
fn cells_before_the_first_part_stay_within_reach() {
    let pgc = build_pgc(secs(40), &cells_of(&[(0, secs(10)); 4]), &[1, 2, 3, 4]);
    let (data, pgcit, ptt) = tables(&[pgc], &[&[(1, 3), (1, 4)]]);
    let titles = parse_pgcit(&data, pgcit, ptt, &[(2, 1)]).expect("a table");
    assert_eq!(titles[0].cells[0].first_sector, 20);
    let reach = titles[0].reach.as_ref().expect("bounded");
    assert_eq!(reach.beyond, [(0, 9), (10, 19)]);
}

// ── Commands ────────────────────────────────────────────────────────────────

const NOP: [u8; 8] = [0; 8];
const BREAK: [u8; 8] = [0x00, 0x02, 0, 0, 0, 0, 0, 0];
// LinkPGN 5.
const LINK_ELSEWHERE: [u8; 8] = [0x20, 0x06, 0, 0, 0, 0, 0, 5];

thread_local! {
    // How many commands `command_flow` looked at, in this test's thread.
    pub(super) static COMMAND_INSPECTIONS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

fn count_inspections<T>(f: impl FnOnce() -> T) -> (T, usize) {
    COMMAND_INSPECTIONS.set(0);
    let result = f();
    (result, COMMAND_INSPECTIONS.get())
}

// Appends a table of pre, post and cell commands.
fn with_commands(mut pgc: Vec<u8>, pre: &[[u8; 8]], post: &[[u8; 8]], cell: &[[u8; 8]]) -> Vec<u8> {
    let table = pgc.len() as u16;
    put16(&mut pgc, PGC_CMD_TBL_PTR, table);
    for commands in [pre, post, cell, &[]] {
        pgc.extend_from_slice(&(commands.len() as u16).to_be_bytes());
    }
    for commands in [pre, post, cell] {
        pgc.extend_from_slice(commands.as_flattened());
    }
    pgc
}

fn nops(pre: usize, post: usize, cell: usize) -> Vec<u8> {
    let [pre, post, cell] = [pre, post, cell].map(|n| vec![NOP; n]);
    with_commands(reach_pgc(100, 0), &pre, &post, &cell)
}

#[test]
fn set_nvtmr_leaves_but_other_set_commands_only_link() {
    let flow = |b0, b1, b7| command_flow(&[b0, b1, 0, 0, 0, 0, 0, b7]);
    assert!(flow(0x42, 0, 0) == Flow::Leaves, "operation 2 is the timer");
    assert!(flow(0x41, 0, 0) == Flow::Stays);
    assert!(flow(0x41, 0x06, 5) == Flow::EntersPgc);
}

#[test]
fn some_path_through_the_pre_commands_starts_at_the_first_cell() {
    let goto_line = |kind, line| [0x00, kind, 0, 0, 0, 0, 0, line];
    let goto = |kind| goto_line(kind, 3);
    for (pre, starts) in [
        (&[][..], true),
        (&[NOP], true),
        (&[BREAK], true),
        (&[LINK_ELSEWHERE, BREAK], false),
        // LinkPGN 1.
        (&[[0x20, 0x06, 0, 0, 0, 0, 0, 1]], true),
        // A conditional goto may fall through to the Break, a plain one does not. SetTmpPML
        // always goes on.
        (&[goto(0x11), BREAK, LINK_ELSEWHERE], true),
        (&[goto(0x01), BREAK, LINK_ELSEWHERE], false),
        (&[goto(0x03), BREAK, LINK_ELSEWHERE], true),
        // A plain goto to itself or back never ends; with a condition it may go on.
        (&[goto_line(0x01, 1)], false),
        (&[NOP, goto_line(0x01, 1)], false),
        (&[goto_line(0x11, 1)], true),
    ] {
        assert_eq!(may_start_at_first_cell(pre), starts, "{pre:x?}");
    }
}

#[test]
fn a_command_table_that_cannot_be_read_is_not_an_empty_one() {
    assert_eq!(command_flow_in_order(&reach_pgc(0, 0)), Some(false), "none");
    assert_eq!(command_flow_in_order(&nops(0, 0, 0)), Some(false));
    let whole = with_commands(reach_pgc(0, 0), &[BREAK], &[NOP], &[NOP]);
    let table = usize::from(be16(&whole, PGC_CMD_TBL_PTR));
    let with = |at: usize, value: u16| {
        let mut pgc = whole.clone();
        put16(&mut pgc, at, value);
        command_flow_in_order(&pgc)
    };
    let cell_command = PGC_CELLS + 2;
    assert_eq!(with(cell_command, 1), Some(false));
    assert_eq!(with(cell_command, 2), None, "the cell runs command 2 of 1");
    assert_eq!(command_flow_in_order(&whole[..whole.len() - 1]), None);
    assert_eq!(with(table, 100), None, "commands past the end");
    let end = whole.len() as u16 - 2;
    assert_eq!(with(PGC_CMD_TBL_PTR, end), None, "counts past the end");
}

// A PGC has at most 255 commands. More than that is not looked at, however often it is used.
#[test]
fn a_command_table_past_255_is_not_looked_at() {
    let flow = |pgc: &[u8]| count_inspections(|| command_flow_in_order(pgc));
    for (pre, post, cell) in [
        (256, 0, 0),
        (128, 128, 0),
        (128, 127, 1),
        (0, 0, 256),
        (65_535, 0, 0),
    ] {
        let case = format!("{pre} {post} {cell}");
        assert_eq!(flow(&nops(pre, post, cell)), (None, 0), "{case}");
    }
    // The table's own last byte, often wrong, is not used.
    for last_byte in [0, 1, 2047] {
        let mut pgc = nops(255, 0, 0);
        let table = usize::from(be16(&pgc, PGC_CMD_TBL_PTR));
        put16(&mut pgc, table + 6, last_byte);
        assert_eq!(flow(&pgc), (Some(false), 510), "{last_byte}");
    }
    let mut pgc = nops(128, 126, 1);
    pgc[PGC_CELLS + 3] = 1;
    assert_eq!(flow(&pgc), (Some(false), 383));
    // The command that the cell runs, the last of them, now leaves.
    let last = pgc.len() - 8;
    pgc[last..last + 2].copy_from_slice(&[0x20, 2]);
    assert_eq!(command_flow_in_order(&pgc), None);
}

// It costs the title its proof and nothing else.
#[test]
fn a_title_with_too_many_commands_is_listed_unproven() {
    let parse = |pre| {
        let (data, pgcit, ptt) = tables(&[nops(pre, 0, 0)], &[PART_1, PART_1]);
        let (titles, looked) =
            count_inspections(|| parse_pgcit(&data, pgcit, ptt, &[(1, 2)]).expect("a table"));
        let [title]: [DvdTitle; 1] = titles.try_into().expect("one title");
        (title, looked > 0)
    };
    let (bounded, looked) = parse(255);
    assert!(looked && bounded.sequential && bounded.reach.is_some());
    let (mut title, looked) = parse(256);
    assert!(!looked && !title.sequential && title.reach.is_none());
    assert_eq!((title.vts_title_num, title.cells.len()), (2, 1));
    title.sequential = true;
    title.reach = bounded.reach.clone();
    assert_eq!(format!("{title:?}"), format!("{bounded:?}"));
}

// 256 chained PGCs that share one program, one cell and one table of 256 commands.
#[test]
fn a_shared_command_table_past_255_is_never_looked_at() {
    const HEADER: usize = 0xEC;
    let shared = 8 + 256 * 8 + 256 * HEADER;
    let template = nops(256, 0, 0);
    let mut data = vec![0; 8 + 256 * 8];
    put16(&mut data, 0, 256);
    for i in 0..256 {
        let at = data.len();
        put32(&mut data, 12 + i * 8, at as u32);
        data.extend_from_slice(&template[..HEADER]);
        put16(
            &mut data,
            at + PGC_NEXT_PGCN,
            if i < 255 { i as u16 + 2 } else { 0 },
        );
        for pointer in [PGC_CMD_TBL_PTR, PGC_PGM_MAP_PTR, PGC_CELL_PLAYBACK_PTR] {
            let target = shared - HEADER + usize::from(be16(&template, pointer));
            put16(&mut data, at + pointer, (target - at) as u16);
        }
    }
    data.extend_from_slice(&template[HEADER..]);
    let ptt = data.len();
    data.extend(build_ptt_srpt(&[PART_1; 99]));
    let info: Vec<_> = (1..=99).map(|ttn| (1, ttn)).collect();
    let (titles, looked) = count_inspections(|| parse_pgcit(&data, 0, ptt, &info));
    let titles = titles.expect("a table");
    assert_eq!(looked, 0);
    assert_eq!(titles.len(), 99);
    for (title, ttn) in titles.iter().zip(1..) {
        assert_eq!(title.vts_title_num, ttn);
        assert!(title.mapped && !title.sequential && title.reach.is_none());
        assert_eq!((title.cells.len(), title.chapters), (1, 1));
    }
}

// ── Text data ───────────────────────────────────────────────────────────────

const TX_DISC: u8 = 0x01;
const TX_TITLE: u8 = 0x02;
const TX_CHAPTER: u8 = 0x04;

fn names(v: &[Option<&str>]) -> Vec<Option<String>> {
    v.iter().map(|n| n.map(str::to_string)).collect()
}

// The text data's titles are those of the title table, in order. Other items are passed over.
#[test]
fn chapter_names_belong_to_the_titles_in_order() {
    let txtdt = build_txtdt_mg(
        TXTDT_CHARSET_ISO8859_1,
        &[
            (TX_DISC, b"disc1"),
            (0x08, b"authoring tag"),
            (TX_TITLE, b"feature"),
            (TX_CHAPTER, b"1_opening"),
            (TX_CHAPTER, b" 1_show "),
            (TX_CHAPTER, b"END"),
            (TX_TITLE, b"extra"),
            (TX_CHAPTER, b"Caf\xe9"),
            (TX_CHAPTER, b"Chapter 2"),
        ],
    );
    let vmg = with_txtdt(build_vmg(&[(3, 1, 1), (2, 2, 1)]), &txtdt);
    let first = names(&[Some("1_opening"), Some("1_show"), Some("END")]);
    let second = names(&[Some("Café"), Some("Chapter 2")]);
    assert_eq!(
        parse_txtdt_chapter_names(&vmg, SECTOR_BYTES),
        BTreeMap::from([((1, 1), first), ((2, 1), second)])
    );
}

// A title whose names are not as many as its chapters, or none of them usable, has none.
#[test]
fn garbled_chapter_names_are_none() {
    let long = vec![b'x'; TXTDT_MAX_NAME + 1];
    let items: &[(u8, &[u8])] = &[
        (TX_TITLE, b"t1"),
        (TX_CHAPTER, b""),
        (TX_CHAPTER, b"bell\x07"),
        (TX_CHAPTER, b"c1\x85"),
        (TX_CHAPTER, &long),
        (TX_CHAPTER, b"ok"),
        (TX_TITLE, b"t2"),
        (TX_CHAPTER, b"only one of three"),
        (TX_TITLE, b"t3"),
        (TX_CHAPTER, b"   "),
    ];
    let latin1 = build_txtdt_mg(TXTDT_CHARSET_ISO8859_1, items);
    let vmg = with_txtdt(build_vmg(&[(5, 1, 1), (3, 1, 2), (1, 1, 3)]), &latin1);
    let kept = names(&[None, None, None, None, Some("ok")]);
    assert_eq!(
        parse_txtdt_chapter_names(&vmg, SECTOR_BYTES),
        BTreeMap::from([((1, 1), kept)])
    );

    // Shift JIS is not decoded: only ASCII stays.
    let items: &[(u8, &[u8])] = &[
        (TX_TITLE, b"t"),
        (TX_CHAPTER, b"\x83e"),
        (TX_CHAPTER, b"ascii"),
    ];
    let vmg = with_txtdt(build_vmg(&[(2, 1, 1)]), &build_txtdt_mg(0x12, items));
    assert_eq!(
        parse_txtdt_chapter_names(&vmg, SECTOR_BYTES),
        BTreeMap::from([((1, 1), names(&[None, Some("ascii")]))])
    );
}

// ISO 646 text may hold Latin-1 letters, a NUL ends a name as a tab does, and 255 bytes are not too
// long. A title that the title table lists twice has the first of its names.
#[test]
fn chapter_names_are_read_as_discs_write_them() {
    let longest = "x".repeat(255);
    let items: &[(u8, &[u8])] = &[
        (TX_TITLE, b"t"),
        (TX_CHAPTER, b"Caf\xe9"),
        (TX_CHAPTER, b"one\0two"),
        (TX_CHAPTER, longest.as_bytes()),
        (TX_TITLE, b"t again"),
        (TX_CHAPTER, b"a"),
        (TX_CHAPTER, b"b"),
        (TX_CHAPTER, b"c"),
    ];
    let text = build_txtdt_mg(TXTDT_CHARSET_ISO646, items);
    let vmg = with_txtdt(build_vmg(&[(3, 1, 1), (3, 1, 1)]), &text);
    let want = names(&[Some("Café"), Some("one"), Some(longest.as_str())]);
    assert_eq!(
        parse_txtdt_chapter_names(&vmg, SECTOR_BYTES),
        BTreeMap::from([((1, 1), want)])
    );

    // A title table cut off in the start sector of its entry, and in the title number.
    let text = build_txtdt_mg(TXTDT_CHARSET_ISO8859_1, &items[..2]);
    let mut vmg = with_txtdt(build_vmg(&[]), &text);
    let at = vmg.len();
    vmg.extend_from_slice(&build_tt_srpt(&[(1, 1, 1)])[..16]);
    let want = BTreeMap::from([((1, 1), names(&[Some("Café")]))]);
    assert_eq!(parse_txtdt_chapter_names(&vmg, at), want);
    vmg.pop();
    assert_eq!(parse_txtdt_chapter_names(&vmg, at), BTreeMap::new());
}

// Every item of a full table names the same long run without an end, which is the table itself:
// each costs one short look.
#[test]
fn a_name_without_an_end_is_not_followed_far() {
    let items = usize::from(u16::MAX / 2);
    let base = TXTDT_MG_HDR + 8 + TXTDT_LU_ITEMS;
    let mut d = vec![0xFF; base + 4 + items * 8 + 1024 * 1024];
    d[..TXTDT_MG_HDR + 8].fill(0x01);
    put32(&mut d, TXTDT_MG_HDR + 4, TXTDT_MG_HDR as u32 + 8);
    let last = d.len() as u32 - 1;
    put32(&mut d, 0x10, last);
    for i in 0..items {
        let item = base + 4 + i * 8;
        d[item] = if i == 0 { TX_TITLE } else { TX_CHAPTER };
        put16(&mut d, item + 6, 0x0404);
    }
    let vmg = with_txtdt(build_vmg(&[(2, 1, 1)]), &d);
    let started = std::time::Instant::now();
    let titles = txtdt_titles(&vmg).expect("text data");
    assert_eq!(titles[0].len(), items - 1);
    assert!(titles[0].iter().all(Option::is_none));
    let took = started.elapsed();
    assert!(took < std::time::Duration::from_secs(5), "took {took:?}");
}

#[test]
fn damaged_text_data_is_read_within_bounds() {
    let vmg = build_vmg(&[(2, 1, 1)]);
    let mg = vmg.len();
    let items: &[(u8, &[u8])] = &[(TX_TITLE, b"t"), (TX_CHAPTER, b"a"), (TX_CHAPTER, b"b")];
    let good = with_txtdt(vmg.clone(), &build_txtdt_mg(TXTDT_CHARSET_ISO646, items));
    let read = |vmg: &[u8]| parse_txtdt_chapter_names(vmg, SECTOR_BYTES);
    assert_eq!(read(&good).len(), 1);
    assert!(read(&vmg).is_empty(), "no text data");

    let base = mg + TXTDT_MG_HDR + 8 + TXTDT_LU_ITEMS;
    for (case, at, value) in [
        ("text data past the end", TXTDT_MG_PTR, 1000),
        ("text data far past the end", TXTDT_MG_PTR, u32::MAX),
        ("last byte short", mg + 0x10, 0x20),
        ("last byte huge", mg + 0x10, u32::MAX),
        ("no units", mg + 0x0C, 0),
        ("unit huge", mg + TXTDT_MG_HDR + 4, u32::MAX),
        ("item count huge", base, 0xFFFF_0000),
        ("name past the end", base + 4 + 8 + 4, 0x0000_FFFF),
    ] {
        let mut d = good.clone();
        put32(&mut d, at, value);
        if let Some(names) = read(&d).get(&(1, 1)) {
            assert_eq!(names.len(), 2, "{case}");
        }
    }
    for len in 0..good.len() {
        read(&good[..len]);
    }
    for at in mg..good.len() {
        let mut d = good.clone();
        d[at] = 0xFF;
        read(&d);
    }
}

// ── Title sets and their copies ─────────────────────────────────────────────

const IFO: &str = "VTS_01_0.IFO";
const BUP: &str = "VTS_01_0.BUP";

// Two titles whose part table gives them each other's PGC.
fn swapped_vts() -> Vec<u8> {
    with_ptt(build_vts_ifo(7, &two_pgcs()), &[&[(2, 1)], PART_1])
}

// The same without a part table, and with PGC 2 lost besides.
fn unmapped_vts() -> Vec<u8> {
    build_vts_ifo(7, &two_pgcs())
}

fn one_title_lost() -> Vec<u8> {
    let mut vts = unmapped_vts();
    put32(&mut vts, PGCIT + 20, 0x00FF_FFFF);
    vts
}

fn bad_magic(mut vts: Vec<u8>) -> Vec<u8> {
    vts[0] = b'X';
    vts
}

// Title set 1 of a disc with these files, whose title table gives `titles`.
fn read_vts(files: &[(&str, &[u8])], titles: &[(u16, u8)]) -> Result<DvdTitleSet> {
    let (mut disc, udf) = video_ts_disc(files);
    parse_vts(&mut disc, &udf, 1, titles)
}

#[test]
fn a_title_set_has_its_streams_titles_and_place() {
    let mut vts = swapped_vts();
    put16(&mut vts, 0x202, 0xFFFF);
    put16(&mut vts, 0x254, 0xFFFF);
    vts[0x258 + 6..0x258 + 10].copy_from_slice(&[b'd', b'e', 0x7F, 9]);
    let ts = read_vts(&[(IFO, &vts)], &[(5, 1)]).expect("a title set");
    assert_eq!(ts.audio_streams.len(), 8);
    assert_eq!(ts.subtitle_streams.len(), 32);
    let subtitle = |i: usize| {
        (
            &*ts.subtitle_streams[i].language,
            ts.subtitle_streams[i].code_extension,
        )
    };
    assert_eq!((subtitle(0), subtitle(1)), (("und", 0), ("deu", 9)));
    assert_eq!(ts.vob_start_sector, file_lba(0) + 7);
    assert_eq!(ts.titles[0].duration_secs, 22.022);
}

// Reads title set 1, of two titles, from the IFO `vts`, and gives the sectors read.
fn reads_of(vts: &[u8]) -> Vec<u32> {
    let (disc, udf) = video_ts_disc(&[(IFO, vts)]);
    let mut src = FaultyDisc::new(disc, &[], Fault::Sector, 0);
    let ts = parse_vts(&mut src, &udf, 1, &[(1, 1), (1, 2)]).expect("a title set");
    assert_eq!(ts.titles.len(), 2);
    src.reads
}

// The File Entries stand before the files: no read goes back to them.
#[test]
fn a_title_set_is_read_in_disc_order() {
    let reads = reads_of(&swapped_vts());
    assert!(reads.contains(&file_lba(0)), "{reads:?}");
    assert!(reads.is_sorted(), "{reads:?}");
}

// Its tables are at the start, and a real one has well below 1 MiB.
#[test]
fn a_title_set_is_read_up_to_4_mib() {
    let mut vts = swapped_vts();
    vts.resize(5 << 20, 0);
    let reads = reads_of(&vts);
    let data = reads.iter().filter(|&&lba| lba >= file_lba(0)).count();
    assert_eq!(data, (4 << 20) / SECTOR_BYTES);
}

#[test]
fn a_file_that_is_no_title_set_is_an_error() {
    let mut short = unmapped_vts();
    short.truncate(0x100);
    for vts in [bad_magic(unmapped_vts()), short] {
        let r = read_vts(&[(IFO, &vts)], &[(5, 1)]);
        assert!(matches!(r, Err(Error::Ifo)), "{r:?}");
    }
}

// The video is where the IFO says, also when its copy is read. Without an IFO it is at the first
// VOB.
#[test]
fn the_bup_stands_in_for_a_bad_ifo() {
    let (bad, good) = (bad_magic(unmapped_vts()), unmapped_vts());
    let titles = [(1, 1), (1, 2)];
    let ts = read_vts(&[(IFO, &bad), (BUP, &good)], &titles).expect("the BUP");
    assert_eq!(ts.titles.len(), 2);
    assert_eq!(ts.vob_start_sector, file_lba(0) + 7);
    let files: [(&str, &[u8]); 2] = [(BUP, &good), ("VTS_01_1.VOB", &[0; 2048])];
    let ts = read_vts(&files, &titles).expect("the BUP");
    assert_eq!(ts.vob_start_sector, file_lba(1));
}

// Three cells in one title, whole, and damaged in ways that the BUP makes good.
fn three_cells() -> Vec<u8> {
    let pgc = build_pgc(secs(30), &cells_of(&[(0, secs(10)); 3]), &[1]);
    with_ptt(build_vts_ifo(7, &[pgc]), &[PART_1])
}

#[test]
fn the_better_copy_of_a_title_set_is_used() {
    let pgc = pgc_at(&three_cells(), 0);
    let three_with = |at: usize, bytes: &[u8]| {
        let mut vts = three_cells();
        vts[at..at + bytes.len()].copy_from_slice(bytes);
        vts
    };
    // One cell record fits between the moved table and the end of the file.
    let moved = (three_cells().len() - pgc - 24) as u16;
    let no_cells = three_with(pgc + 3, &[0]);
    let one_cell = three_with(pgc + 0xE8, &moved.to_be_bytes());
    let inverted = three_with(pgc + PGC_CELLS + 24 + 20, &5u32.to_be_bytes());
    let whole = three_cells();
    // How the first title is: its cells, whether they are cut, and whether its reach is known.
    let first = |files: &[(&str, &[u8])]| {
        let ts = read_vts(files, &[(1, 1)]).expect("a title set");
        let t = &ts.titles[0];
        (t.cells.len(), t.truncated, t.reach.is_some())
    };
    for (damaged, alone) in [
        (&no_cells, (0, false, true)),
        (&one_cell, (1, true, false)),
        (&inverted, (3, false, false)),
    ] {
        assert_eq!(first(&[(IFO, damaged), (BUP, &whole)]), (3, false, true));
        assert_eq!(first(&[(IFO, damaged)]), alone);
        assert_eq!(first(&[(IFO, damaged), (BUP, damaged)]), alone);
    }
    // A PGC that the part table names counts for more than all its cells in one that is a guess.
    let guessed = three_with(0xC8, &[0; 4]);
    assert_eq!(
        first(&[(IFO, &one_cell), (BUP, &guessed)]),
        (1, true, false)
    );

    let titles = [(1, 1), (1, 2)];
    let lost = one_title_lost();
    let ts = read_vts(&[(IFO, &lost), (BUP, &unmapped_vts())], &titles).expect("the BUP");
    assert_eq!(ts.titles.len(), 2, "more titles");
    let ts = read_vts(&[(IFO, &lost)], &titles).expect("the IFO");
    assert_eq!(ts.titles.len(), 1);
    let files: [(&str, &[u8]); 2] = [(IFO, &unmapped_vts()), (BUP, &swapped_vts())];
    let ts = read_vts(&files, &titles).expect("the BUP");
    assert_eq!(ts.titles[0].duration_secs, 22.022, "a part table");
}

// A title whose part list cannot be read, but for its first entry. Cells count for more.
#[test]
fn a_readable_part_list_counts_for_less_than_the_cells() {
    let good = with_ptt(build_vts_ifo(7, &two_pgcs()), &[TWO_PARTS]);
    let mut no_list = good.clone();
    put32(&mut no_list, PTT_SRPT + 4, 0x00FF_FFFF);
    let mut no_cells = good.clone();
    let pgc = pgc_at(&good, 0);
    put16(&mut no_cells, pgc + 0xE8, (good.len() - pgc - 10) as u16);
    let used = |bup: &[u8]| {
        let ts = read_vts(&[(IFO, &no_list), (BUP, bup)], &[(2, 1)]).expect("a title set");
        (ts.titles[0].pgcs, ts.titles[0].cells.len())
    };
    assert_eq!(used(&good), (2, 1));
    assert_eq!(used(&no_cells), (0, 1));
}

#[test]
fn a_bup_in_use_that_is_damaged_itself_is_reported() {
    let mut partial = swapped_vts();
    put16(&mut partial, PTT_SRPT, 1);
    let files: [(&str, &[u8]); 2] = [(IFO, &unmapped_vts()), (BUP, &partial)];
    let (ts, events) = capture(|| read_vts(&files, &[(1, 1), (1, 2)]));
    ts.expect("a title set");
    let warned = warnings(&events);
    for text in ["using BUP", "by position"] {
        assert!(
            warned.iter().any(|e| e.message().contains(text)),
            "{text}: {events:?}"
        );
    }
}

// A read fault in either copy. What a dead bus keeps from being read is not known, so it is no
// answer; a bad sector leaves the other copy, and is named in the log.
#[test]
fn a_read_fault_in_a_copy_is_not_taken_for_its_content() {
    let (bad, good) = (bad_magic(unmapped_vts()), unmapped_vts());
    let lost = one_title_lost();
    let read = |ifo: &[u8], bad_file: u32, fault| {
        let (disc, udf) = video_ts_disc(&[(IFO, ifo), (BUP, &good)]);
        let mut src = FaultyDisc::new(disc, &[file_lba(bad_file)], fault, 0);
        let (ts, events) = capture(|| parse_vts(&mut src, &udf, 1, &[(1, 1), (1, 2)]));
        let said = |text: &str| {
            let named = |e: &&CapturedEvent| e.field("error").is_some_and(|e| e.contains("Sector"));
            let said = events.iter().filter(|e| e.message().contains(text));
            said.filter(named).count()
        };
        let said = (said("using BUP"), said("its BUP cannot be used"));
        (ts.map(|ts| ts.titles.len()), said)
    };
    for (ifo, file) in [(&bad, 1), (&lost, 1), (&good, 0)] {
        let (r, _) = read(ifo, file, Fault::Ended);
        assert!(matches!(r, Err(Error::Udf(udf::Error::Read(_)))), "{r:?}");
    }
    let (r, said) = read(&lost, 1, Fault::Sector);
    assert_eq!((r.ok(), said), (Some(1), (0, 1)));
    let (r, said) = read(&good, 0, Fault::Sector);
    assert_eq!((r.ok(), said), (Some(2), (1, 0)));
}

// ── VIDEO_TS.IFO and its copy ───────────────────────────────────────────────

// Reads the VMG `vmg` on a disc with title set 1, of two titles, and `bup` as VIDEO_TS.BUP.
fn read_vmg(vmg: &[u8], bup: Option<&[u8]>) -> Result<DvdInfo> {
    let vts = unmapped_vts();
    let mut files: Vec<(&str, &[u8])> = vec![(IFO, &vts)];
    files.extend(bup.map(|bup| ("VIDEO_TS.BUP", bup)));
    let (mut disc, udf) = video_ts_disc(&files);
    parse_vmg_with(&mut disc, &udf, vmg)
}

#[test]
fn a_vmg_is_read_with_the_title_sets_that_are_there() {
    // The title table is at sector 3: its pointer counts sectors, not bytes.
    let mut vmg = build_vmg(&[(5, 1, 1), (5, 2, 1)]);
    let table = vmg.split_off(SECTOR_BYTES);
    vmg.resize(3 * SECTOR_BYTES, 0);
    vmg.extend(table);
    put32(&mut vmg, 0xC4, 3);
    put16(&mut vmg, 0x22, 0x11FE);
    let info = read_vmg(&vmg, None).expect("a VMG");
    assert_eq!(info.title_sets.len(), 1, "title set 2 has no IFO");
    assert_eq!(info.title_sets[0].vts_number, 1);
    assert_eq!(info.title_sets[0].titles[0].vts_title_num, 1);
    assert_eq!(info.region_mask, 0xFE, "its second byte");
    assert!(!info.complete);

    let with_table = |sector| {
        let mut vmg = vmg.clone();
        put32(&mut vmg, 0xC4, sector);
        vmg
    };
    for (case, vmg) in [
        ("magic", bad_magic(vmg.clone())),
        ("short", vmg[..0xC7].to_vec()),
        ("table past the end", with_table(1000)),
        ("table far past the end", with_table(u32::MAX)),
    ] {
        let r = read_vmg(&vmg, None);
        assert!(matches!(r, Err(Error::Ifo)), "{case}: {r:?}");
    }
}

#[test]
fn a_damaged_title_table_gives_way_to_a_fuller_one() {
    let both = build_vmg(&[(1, 1, 1), (1, 1, 2)]);
    let declaring = |titles: &[(u16, u8, u8)], n: u16| {
        let mut vmg = build_vmg(titles);
        put16(&mut vmg, SECTOR_BYTES, n);
        vmg
    };
    // Title sets that are not on the disc.
    let made_up: Vec<_> = (0..90).map(|i| (1, 100 + i, 1)).collect();
    for (case, vmg, bup, complete) in [
        (
            "an entry lost",
            build_vmg(&[(1, 1, 1), (1, 0, 2)]),
            &both,
            true,
        ),
        (
            "a wrong count",
            declaring(&[(1, 1, 1), (1, 1, 2)], 0x0105),
            &both,
            true,
        ),
        ("garbage", declaring(&made_up, 0x4142), &both, true),
        (
            "a smaller BUP",
            build_vmg(&[(1, 1, 1), (1, 1, 2), (1, 0, 3)]),
            &build_vmg(&[(1, 1, 1)]),
            false,
        ),
    ] {
        let info = read_vmg(&vmg, Some(bup)).expect(case);
        assert_eq!(info.title_sets.len(), 1, "{case}");
        assert_eq!(info.title_sets[0].titles.len(), 2, "{case}");
        assert_eq!(info.complete, complete, "{case}");
    }
    // With no title left the caller takes the whole BUP.
    let info = read_vmg(&build_vmg(&[(1, 1, 0)]), Some(&both)).expect("a VMG");
    assert!(info.title_playback.is_empty());
}

#[test]
fn a_title_restored_from_the_bup_has_its_names() {
    let items: &[(u8, &[u8])] = &[
        (TX_TITLE, b"a"),
        (TX_CHAPTER, b"one"),
        (TX_TITLE, b"b"),
        (TX_CHAPTER, b"two"),
    ];
    let text = build_txtdt_mg(TXTDT_CHARSET_ISO646, items);
    let vmg = with_txtdt(build_vmg(&[(1, 1, 1), (1, 0, 2)]), &text);
    let bup = with_txtdt(build_vmg(&[(1, 1, 1), (1, 1, 2)]), &text);
    let info = read_vmg(&vmg, Some(&bup)).expect("a VMG");
    assert_eq!(info.chapter_names[&(1, 2)], names(&[Some("two")]));
    // A BUP without text data leaves the names of the IFO.
    let bup = build_vmg(&[(1, 1, 1), (1, 1, 2)]);
    let info = read_vmg(&vmg, Some(&bup)).expect("a VMG");
    assert_eq!(info.chapter_names[&(1, 1)], names(&[Some("one")]));
}

#[test]
fn a_title_table_copy_that_cannot_be_read_is_reported() {
    let vmg = build_vmg(&[(1, 1, 1), (1, 0, 2)]);
    let (info, events) = capture(|| read_vmg(&vmg, None));
    info.expect("the title sets are there");
    let why = Some("/VIDEO_TS/VIDEO_TS.BUP not found");
    let said = |e: &&CapturedEvent| e.field("error") == why && e.message().contains("VIDEO_TS.BUP");
    assert!(warnings(&events).iter().any(said), "{events:?}");
}
