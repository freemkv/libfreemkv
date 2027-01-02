use super::*;
use crate::test_util::bluray::{mpls, play_item, stn_entry};
use crate::testlog::CapturedEvent;

const AUDIO: [u8; 8] = [0, 1, 0, 0, 0, 0, 0, 0];
const VIDEO: [u8; 8] = [1, 0, 0, 0, 0, 0, 0, 0];

fn video(pid: u16) -> Vec<u8> {
    stn_entry(pid, &[0x1B, 0x61])
}

fn audio(pid: u16, coding_type: u8, lang: &str) -> Vec<u8> {
    stn_entry(pid, &[&[coding_type, 0x61][..], lang.as_bytes()].concat())
}

fn pg(pid: u16, lang: &str) -> Vec<u8> {
    stn_entry(pid, &[&[0x90][..], lang.as_bytes()].concat())
}

// The playlist of `items`, and the warnings its parsing gives.
fn parse_logged(data: &[u8]) -> (Playlist, Vec<CapturedEvent>) {
    let (playlist, mut events) = crate::testlog::capture(|| parse(data).expect("parse"));
    events.retain(|e| e.target == "titles" && e.level == tracing::Level::WARN);
    (playlist, events)
}

fn playlist(items: &[Vec<u8>]) -> Playlist {
    parse(&mpls(items, &[])).expect("parse")
}

fn one_item(counts: [u8; 8], entries: &[Vec<u8>]) -> Playlist {
    playlist(&[play_item(b"00001", 0..9_000_000, counts, entries)])
}

fn primary_clip(pl: &Playlist) -> &str {
    &pl.play_items[pl.primary_play_item].clip_id
}

fn pids(pl: &Playlist) -> Vec<u16> {
    pl.streams.iter().map(|s| s.pid).collect()
}

fn mark_start(data: &[u8]) -> usize {
    be32(data, 12) as usize
}

#[test]
fn play_items_carry_their_clip_and_times() {
    let mut bare = play_item(b"00007", 90_000..180_000, [0; 8], &[]);
    bare.truncate(20); // all that is read, and no stream table
    let pl = playlist(&[
        play_item(b"00001", 90_000..4_500_000, [0; 8], &[]),
        // A control character would hide the file, whose UDF name has none.
        play_item(b"\x1b[2J1", 4_500_000..9_000_000, [0; 8], &[]),
        bare,
    ]);
    let items: Vec<_> = pl
        .play_items
        .iter()
        .map(|i| (i.clip_id.as_str(), i.in_time, i.out_time))
        .collect();
    assert_eq!(
        items,
        [
            ("00001", 90_000, 4_500_000),
            ("[2J1", 4_500_000, 9_000_000),
            ("00007", 90_000, 180_000),
        ]
    );
    assert!(pl.streams.is_empty() && !pl.truncated);
}

#[test]
fn stream_attributes_are_read_by_kind() {
    let entry = || StreamEntry {
        pid: 0x1100,
        ..Default::default()
    };
    let lang = |s: &str| s.to_string();
    // The group (0 video, 1 audio, 2 PG), the attributes, and what they say.
    let cases: [(usize, &[u8], StreamEntry); 21] = [
        (
            0,
            &[0x24, 0x81, 0x12],
            StreamEntry {
                video_format: 8,
                video_rate: 1,
                dynamic_range: 1,
                color_space: 2,
                ..entry()
            },
        ),
        (
            0,
            &[0x1B, 0x84],
            StreamEntry {
                video_format: 8,
                video_rate: 4,
                ..entry()
            },
        ),
        // Only HEVC has a dynamic range, and a flag for HDR10+: bit 6, bit 7 being another.
        (
            0,
            &[0x1B, 0x61, 0x12, 0x40],
            StreamEntry {
                video_format: 6,
                video_rate: 1,
                ..entry()
            },
        ),
        (
            0,
            &[0x24, 0x81, 0x12, 0x40],
            StreamEntry {
                video_format: 8,
                video_rate: 1,
                dynamic_range: 1,
                color_space: 2,
                hdr_plus: true,
                ..entry()
            },
        ),
        (
            0,
            &[0x24, 0x81, 0x12, 0x80],
            StreamEntry {
                video_format: 8,
                video_rate: 1,
                dynamic_range: 1,
                color_space: 2,
                ..entry()
            },
        ),
        (
            0,
            &[0x24, 0x81, 0x12, 0],
            StreamEntry {
                video_format: 8,
                video_rate: 1,
                dynamic_range: 1,
                color_space: 2,
                ..entry()
            },
        ),
        (0, &[0x1B], entry()),
        (
            1,
            &[0x83, 0x61, b'e', b'n', b'g'],
            StreamEntry {
                audio_format: 6,
                audio_rate: 1,
                language: lang("eng"),
                ..entry()
            },
        ),
        (
            1,
            &[0x83, 0x61, b'e', b'n'],
            StreamEntry {
                audio_format: 6,
                audio_rate: 1,
                ..entry()
            },
        ),
        (
            1,
            &[0x81, 0x61, 0, 0, 0],
            StreamEntry {
                audio_format: 6,
                audio_rate: 1,
                ..entry()
            },
        ),
        // Padding is no part of a language, and what is not one word of letters is none.
        (
            1,
            &[0x81, 0x61, b'e', b'n', 0],
            StreamEntry {
                audio_format: 6,
                audio_rate: 1,
                language: lang("en"),
                ..entry()
            },
        ),
        (
            1,
            &[0x81, 0x61, b'e', 0, b'g'],
            StreamEntry {
                audio_format: 6,
                audio_rate: 1,
                ..entry()
            },
        ),
        (
            1,
            &[0x81, 0x61, b'e', b'1', b'g'],
            StreamEntry {
                audio_format: 6,
                audio_rate: 1,
                ..entry()
            },
        ),
        // A subtitle or a menu among the audio keeps its own layout.
        (
            1,
            &[0x90, b'j', b'p', b'n'],
            StreamEntry {
                language: lang("jpn"),
                ..entry()
            },
        ),
        (
            1,
            &[0x91, b'j', b'p', b'n'],
            StreamEntry {
                language: lang("jpn"),
                ..entry()
            },
        ),
        (1, &[0x90, b'e', b'n'], entry()),
        (1, &[0x83], entry()),
        (
            2,
            &[0x90, b'f', b'r', b'a'],
            StreamEntry {
                language: lang("fra"),
                ..entry()
            },
        ),
        (2, &[0x90], entry()),
        // Text subtitles name their character code before the language.
        (
            2,
            &[0x92, 1, b'e', b'n', b'g'],
            StreamEntry {
                language: lang("eng"),
                ..entry()
            },
        ),
        (2, &[0x92, 1, b'e', b'n'], entry()),
    ];
    for (group, attributes, want) in cases {
        let mut counts = [0; 8];
        counts[group] = 1;
        let pl = one_item(counts, &[stn_entry(0x1100, attributes)]);
        let want = StreamEntry {
            stream_type: group as u8 + 1,
            coding_type: attributes[0],
            ..want
        };
        assert_eq!(pl.streams, [want], "group {group}, {attributes:02x?}");
        assert!(!pl.truncated);
    }
}

#[test]
fn the_groups_of_a_table_are_read_in_their_order() {
    let with_refs = |entry: Vec<u8>, refs: &[u8]| [&entry[..], refs].concat();
    let entries = [
        video(0x1011),
        audio(0x1100, 0x83, "eng"),
        audio(0x1101, 0x86, "fra"),
        pg(0x1200, "eng"),
        pg(0x1201, "fra"),
        pg(0x1202, "deu"),
        // PiP PG: straight behind the PG, without references.
        pg(0x1C00, "jpn"),
        // IG: passed over.
        stn_entry(0x1400, &[0x91, b'e', b'n', b'g']),
        stn_entry(0x1401, &[0x91, b'e', b'n', b'g']),
        // One reference and its padding, or none.
        with_refs(audio(0x1A00, 0x83, "spa"), &[1, 0, 0x55, 0]),
        with_refs(audio(0x1A01, 0x83, "ita"), &[0, 0]),
        with_refs(video(0x1B00), &[1, 0, 0x55, 0, 1, 0, 0x66, 0]),
        with_refs(video(0x1B01), &[0, 0, 0, 0]),
        stn_entry(0x1015, &[0x24, 0x81, 0x12]),
    ];
    let pl = one_item([1, 2, 3, 2, 2, 2, 1, 1], &entries);
    let got: Vec<_> = pl
        .streams
        .iter()
        .map(|s| (s.stream_type, s.pid, s.secondary, s.language.as_str()))
        .collect();
    assert_eq!(
        got,
        [
            (1, 0x1011, false, ""),
            (2, 0x1100, false, "eng"),
            (2, 0x1101, false, "fra"),
            (3, 0x1200, false, "eng"),
            (3, 0x1201, false, "fra"),
            (3, 0x1202, false, "deu"),
            (3, 0x1C00, true, "jpn"),
            (5, 0x1A00, true, "spa"),
            (5, 0x1A01, true, "ita"),
            (6, 0x1B00, true, ""),
            (6, 0x1B01, true, ""),
            (7, 0x1015, true, ""),
        ]
    );
}

// The reference lists of a secondary stream may be missing at the end of the item.
#[test]
fn a_reference_list_past_the_item_is_not_read() {
    let half = [video(0x1B00), vec![0, 0]].concat();
    for (counts, last) in [
        ([1, 0, 0, 0, 1, 0, 0, 0], audio(0x1B00, 0x83, "eng")),
        ([1, 0, 0, 0, 0, 1, 0, 0], video(0x1B00)),
        ([1, 0, 0, 0, 0, 1, 0, 0], half),
    ] {
        let pl = one_item(counts, &[video(0x1011), last]);
        assert_eq!(pids(&pl), [0x1011, 0x1B00], "{counts:?}");
        assert!(!pl.truncated);
    }
}

#[test]
fn the_entry_type_says_where_the_pid_is() {
    for (entry, pid) in [
        (&[3, 1, 0x12, 0x34][..], 0x1234),
        // Behind a sub-path id and a sub-clip id.
        (&[5, 2, 0xAA, 0xBB, 0x12, 0x34], 0x1234),
        // Behind a sub-path id.
        (&[4, 3, 0xAA, 0x12, 0x34], 0x1234),
        (&[4, 4, 0x07, 0x10, 0x15], 0x1015),
        // An unknown type names none.
        (&[3, 9, 0x12, 0x34], 0),
        // Nor does an entry too short for one: what follows are the attributes.
        (&[1, 1], 0),
    ] {
        let pl = one_item(VIDEO, &[[entry, &[2, 0x1B, 0x61]].concat()]);
        assert_eq!(pids(&pl), [pid], "{entry:02x?}");
        assert_eq!(pl.streams[0].coding_type, 0x1B, "{entry:02x?}");
    }
}

#[test]
fn an_entry_that_does_not_fit_ends_the_table() {
    for (counts, entries, kept) in [
        // Lengths past the item, of the entry and of its attributes.
        (
            [2, 0, 0, 0, 0, 0, 0, 0],
            vec![video(0x1011), vec![200, 1]],
            1,
        ),
        (VIDEO, vec![vec![3, 1, 0x10, 0x11, 200, 0x1B]], 0),
        // No attributes, or none stated.
        (VIDEO, vec![vec![3, 1, 0x10, 0x11]], 0),
        (VIDEO, vec![vec![3, 1, 0x10, 0x11, 0]], 0),
        (VIDEO, vec![vec![3, 1, 0x10, 0x11, 0, 0]], 0),
        // A table that is its header alone.
        ([1; 8], vec![], 0),
        // References past the item, and an entry behind them.
        (
            [0, 0, 0, 0, 1, 0, 0, 1],
            vec![audio(0x1A00, 0x83, "eng"), vec![200, 0]],
            1,
        ),
    ] {
        let pl = one_item(counts, &entries);
        assert_eq!(pl.play_items.len(), 1);
        assert_eq!(pl.streams.len(), kept, "{entries:02x?}");
        assert!(pl.truncated, "{entries:02x?}");
    }
}

// The angles stand between the times of an item and its stream table.
#[test]
fn the_table_of_a_multi_angle_item_is_behind_its_angles() {
    let mut item = play_item(b"00001", 0..9_000_000, VIDEO, &[video(0x1011)]);
    item[10] = 0x10;
    item.splice(32..32, *b"\x02\x0000002M2TS\x00");
    let pl = playlist(&[item]);
    assert_eq!(pids(&pl), [0x1011]);
    assert_eq!(pl.streams[0].stream_type, STREAM_CATEGORY_VIDEO);
    assert_eq!(pl.streams[0].coding_type, 0x1B);
}

// Beside the angle flag stand reserved bits and how the item joins the one before.
#[test]
fn only_the_angle_flag_moves_the_stream_table() {
    for flags in [1, 5, 6, 0xE5] {
        let mut item = play_item(b"00001", 0..9_000_000, VIDEO, &[video(0x1011)]);
        item[10] = flags;
        let pl = playlist(&[item]);
        assert_eq!(pids(&pl), [0x1011], "{flags:#x}");
        assert!(!pl.truncated, "{flags:#x}");
    }
}

#[test]
fn a_file_without_a_play_item_list_is_refused() {
    let whole = mpls(&[play_item(b"00001", 0..9000, [0; 8], &[])], &[]);
    for len in [8, 10, 39] {
        assert!(parse(&whole[..len]).is_err(), "{len} bytes");
    }
    // The only item is cut.
    assert!(parse(&whole[..mark_start(&whole) - 3]).is_err());
    let mut magic = whole.clone();
    magic[..4].copy_from_slice(b"XXXX");
    assert!(parse(&magic).is_err());
    let mut outside = whole.clone();
    outside[8..12].copy_from_slice(&0xFFFF_0000u32.to_be_bytes());
    assert!(parse(&outside).is_err());

    // A header alone, whose list starts at its end, or ends there and is empty.
    let mut header = whole[..40].to_vec();
    header[12..16].fill(0);
    header[8..12].copy_from_slice(&40u32.to_be_bytes());
    assert!(parse(&header).is_err());
    header[8..12].copy_from_slice(&30u32.to_be_bytes());
    let pl = parse(&header).expect("a whole list of no items");
    assert!(pl.play_items.is_empty() && pl.streams.is_empty() && pl.marks.is_empty());
}

#[test]
fn a_cut_list_keeps_the_items_before_the_cut() {
    let item = |clip| play_item(clip, 0..9000, [0; 8], &[]);
    let two = mpls(&[item(b"00001"), item(b"00002")], &[]);
    let mut overstated = mpls(&[item(b"00001")], &[]);
    overstated[64..66].copy_from_slice(&2u16.to_be_bytes());
    for data in [
        &two[..mark_start(&two) - 38],
        &overstated[..mark_start(&overstated)],
    ] {
        let pl = parse(data).expect("the first item is whole");
        assert_eq!(pl.play_items.len(), 1);
        assert_eq!(pl.play_items[0].clip_id, "00001");
        assert!(pl.truncated && !pl.plays_in_order());
    }
}

#[test]
fn the_playback_type_is_read_where_the_header_has_one() {
    let mut data = mpls(&[play_item(b"00001", 0..9000, [0; 8], &[])], &[]);
    let pl = parse(&data).expect("parse");
    assert_eq!(pl.playback_type, Some(1));
    assert!(pl.plays_in_order());
    data[45] = 2;
    let pl = parse(&data).expect("parse");
    assert_eq!(pl.playback_type, Some(2));
    assert!(!pl.plays_in_order());
    // The list straight behind the header of 40 bytes.
    data.drain(40..58);
    data[8..12].copy_from_slice(&40u32.to_be_bytes());
    let pl = parse(&data).expect("parse");
    assert_eq!((pl.playback_type, pl.play_items.len()), (None, 1));
}

#[test]
fn marks_carry_their_type_item_and_time() {
    let marks = [
        (1, 0, 90_000),
        (2, 0, 180_000),
        (3, 0, 270_000),
        (0, 0, 360_000),
        (1, 0x0203, 0x0A0B_0C0D),
    ];
    let item = play_item(b"00001", 0..9_000_000, [0; 8], &[]);
    let pl = parse(&mpls(&[item], &marks)).expect("parse");
    let got: Vec<_> = pl
        .marks
        .iter()
        .map(|m| (m.mark_type, m.play_item_ref, m.timestamp))
        .collect();
    assert_eq!(got, marks);
    let chapters: Vec<bool> = pl.marks.iter().map(|m| m.is_chapter_mark()).collect();
    assert_eq!(chapters, [true, false, false, false, true]);
}

#[test]
fn a_playlist_without_marks_has_none() {
    let data = mpls(&[play_item(b"00001", 0..9000, [0; 8], &[])], &[]);
    // An empty table; none at all, which is not one at the file's start; one cut in its header.
    for (start, warnings) in [(mark_start(&data), 0), (0, 0), (data.len() - 3, 1)] {
        let mut data = data.clone();
        data[12..16].copy_from_slice(&(start as u32).to_be_bytes());
        let (pl, warned) = parse_logged(&data);
        assert!(pl.marks.is_empty(), "{start}");
        assert_eq!(warned.len(), warnings, "{start}: {warned:?}");
    }
}

#[test]
fn a_short_mark_table_keeps_its_marks_and_is_reported() {
    let item = play_item(b"00001", 0..9_000_000, [0; 8], &[]);
    let mut data = mpls(&[item], &[(1, 0, 100), (1, 0, 200)]);
    let at = mark_start(&data) + 4;
    data[at..at + 2].copy_from_slice(&99u16.to_be_bytes());
    let (pl, warned) = parse_logged(&data);
    assert_eq!(pl.marks.len(), 2);
    assert!(!pl.truncated);
    assert_eq!(warned.len(), 1, "{warned:?}");
}

// The marks go by the items as listed: that of the dropped one goes with it.
#[test]
fn a_short_item_is_dropped_with_its_marks() {
    let item = |clip| play_item(clip, 0..9000, [0; 8], &[]);
    let items = [vec![0; 10], item(b"00002"), item(b"00003")];
    let pl = parse(&mpls(&items, &[(1, 0, 5), (1, 1, 6), (1, 2, 7)])).expect("parse");
    assert!(pl.truncated);
    let clips: Vec<_> = pl.play_items.iter().map(|i| i.clip_id.as_str()).collect();
    assert_eq!(clips, ["00002", "00003"]);
    let marks: Vec<_> = pl
        .marks
        .iter()
        .map(|m| (m.play_item_ref, m.timestamp))
        .collect();
    assert_eq!(marks, [(0, 6), (1, 7)]);
}

#[test]
fn an_item_that_ends_inside_its_stream_table_is_damage() {
    let mut cut = play_item(b"00001", 0..9000, [0; 8], &[]);
    cut.truncate(40);
    // 255 angles, which would put the table far past the item.
    let mut angles = play_item(b"00001", 0..9000, VIDEO, &[video(0x1011)]);
    (angles[10], angles[32]) = (0x10, 0xFF);
    for item in [cut, angles] {
        let pl = playlist(&[item]);
        assert!(pl.truncated && pl.streams.is_empty(), "{pl:?}");
        assert_eq!(pl.play_items.len(), 1);
    }
}

#[test]
fn damaged_play_items_are_reported_once_per_kind() {
    let mut items = vec![vec![0; 4]; 50];
    items.extend(vec![vec![0; 40]; 50]);
    items.push(play_item(b"00001", 0..90_000, [0; 8], &[]));
    let (_, warned) = parse_logged(&mpls(&items, &[]));
    assert_eq!(warned.len(), 2, "{warned:?}");
}

#[test]
fn an_item_that_ends_before_it_starts_counts_as_no_time() {
    let (start, end) = (500, 100);
    let items = [10..110, start..end, 0..50].map(|t| play_item(b"00001", t, [0; 8], &[]));
    let (pl, warned) = parse_logged(&mpls(&items, &[]));
    assert_eq!(pl.play_items.len(), 3);
    assert_eq!(pl.duration_ticks(), 150);
    assert!(pl.truncated);
    assert_eq!(warned.len(), 1, "{warned:?}");
}

#[test]
fn the_longest_table_is_joined_by_the_pids_only_others_list() {
    let bumper = play_item(
        b"00001",
        0..90_000,
        [1, 2, 0, 0, 0, 0, 0, 0],
        &[
            video(0x1012),
            audio(0x1100, 0x81, "eng"),
            audio(0x1102, 0x81, "ita"),
        ],
    );
    let feature = play_item(
        b"00002",
        0..90_000_000,
        [1, 2, 1, 0, 0, 0, 0, 0],
        &[
            video(0x1011),
            audio(0x1100, 0x83, "eng"),
            audio(0x1101, 0x81, "deu"),
            pg(0x1200, "deu"),
        ],
    );
    let pl = playlist(&[bumper, feature]);
    assert_eq!(primary_clip(&pl), "00002");
    // The bumper's video is no second one of the feature.
    assert_eq!(pids(&pl), [0x1011, 0x1100, 0x1101, 0x1200, 0x1102]);
    assert_eq!(pl.stream_items, [1, 1, 1, 1, 0]);
    assert_eq!(pl.streams[1].coding_type, 0x83);
}

/// The longest item whose STN names a usable stream is primary: one listing nothing, or only
/// padding and PiP subtitles, never is, however long.
#[test]
fn the_primary_play_item_is_the_longest_with_a_usable_stream() {
    let supplier = |clip| play_item(clip, 0..9000, AUDIO, &[audio(0x1100, 0x81, "eng")]);
    for (counts, entries) in [
        ([0; 8], vec![]),
        (AUDIO, vec![audio(0x1100, 0, "eng")]),
        ([0, 0, 0, 0, 0, 0, 1, 0], vec![pg(0x1200, "eng")]),
    ] {
        let long = play_item(b"00001", 0..90_000, counts, &entries);
        let pl = playlist(&[long, supplier(b"00002")]);
        assert_eq!(primary_clip(&pl), "00002", "{counts:?}");
        assert_eq!(pl.streams[0].pid, 0x1100, "{counts:?}");
        assert_eq!(pl.streams[0].coding_type, 0x81, "{counts:?}");
    }
    // Equal lengths: the first item wins.
    let pl = playlist(&[supplier(b"00003"), supplier(b"00004")]);
    assert_eq!(primary_clip(&pl), "00003");
}

/// The union is by PID: a later item's entry replaces only a primary one that is padding or a
/// PiP subtitle, in place, and neither its own padding nor a PiP subtitle replaces anything.
#[test]
fn a_later_items_entry_replaces_only_an_unusable_one() {
    let primary = play_item(
        b"00001",
        0..90_000,
        [0, 2, 0, 0, 0, 0, 1, 0],
        &[
            audio(0x1100, 0x83, "eng"),
            audio(0x1101, 0, "und"),
            pg(0x1200, "und"),
        ],
    );
    let real = play_item(
        b"00002",
        0..9000,
        [0, 3, 1, 0, 0, 0, 0, 0],
        &[
            audio(0x1100, 0x81, "spa"),
            audio(0x1101, 0x81, "fra"),
            audio(0x1102, 0, "ita"),
            pg(0x1200, "deu"),
        ],
    );
    let pip = play_item(
        b"00003",
        0..9000,
        [0, 0, 0, 0, 0, 0, 2, 0],
        &[pg(0x1200, "jpn"), pg(0x1201, "kor")],
    );
    let rows = |items: &[Vec<u8>]| -> Vec<(u16, u8, String, bool)> {
        let row = |s: StreamEntry| (s.pid, s.coding_type, s.language, s.secondary);
        playlist(items).streams.into_iter().map(row).collect()
    };
    let row = |pid, coding, lang: &str, secondary| (pid, coding, lang.to_string(), secondary);
    assert_eq!(
        rows(&[primary.clone(), real, pip.clone()]),
        [
            row(0x1100, 0x83, "eng", false),
            row(0x1101, 0x81, "fra", false),
            row(0x1200, 0x90, "deu", false),
            row(0x1201, 0x90, "kor", true),
        ]
    );
    // The PiP item alone replaces neither the padding nor the primary's PiP subtitle.
    assert_eq!(
        rows(&[primary, pip]),
        [
            row(0x1100, 0x83, "eng", false),
            row(0x1101, 0, "und", false),
            row(0x1200, 0x90, "und", true),
            row(0x1201, 0x90, "kor", true),
        ]
    );
}

// A PID names one stream of a clip: the first usable entry says what it is. Another keeps its
// number.
#[test]
fn a_pid_listed_twice_in_one_table_is_one_stream() {
    for (entries, want) in [
        (
            [
                audio(0x1100, 0x83, "eng"),
                audio(0x1100, 0x81, "deu"),
                audio(0x1101, 0x81, "fra"),
            ],
            &[
                (0x1100, 0x83, false),
                (0x1100, 0x81, true),
                (0x1101, 0x81, false),
            ][..],
        ),
        // The entry behind padding is the stream, in a place of its own.
        (
            [
                audio(0x1100, 0, "und"),
                audio(0x1100, 0x83, "eng"),
                audio(0x1101, 0x81, "fra"),
            ],
            &[
                (0x1100, 0, false),
                (0x1100, 0x83, false),
                (0x1101, 0x81, false),
            ],
        ),
    ] {
        let pl = one_item([0, 3, 0, 0, 0, 0, 0, 0], &entries);
        let streams = pl.streams.iter();
        let got: Vec<_> = streams.map(|s| (s.pid, s.coding_type, s.repeat)).collect();
        assert_eq!(got, want);
        assert_eq!(pl.stream_items, vec![0; want.len()]);
    }
}

// A player counts the entries of each list, whatever they are. A subtitle among the audio has no
// number among the subtitles.
#[test]
fn the_number_of_a_stream_is_its_place_in_its_list() {
    let entries = [
        audio(0x1100, 0x81, "eng"),
        audio(0x1100, 0x81, "eng"),
        audio(0, 0x81, "eng"),
        pg(0x1210, "jpn"),
        audio(0x1101, 0x81, "fra"),
        pg(0x1200, "eng"),
        pg(0x1201, "fra"),
        pg(0x1200, "eng"),
        pg(0x1201, "fra"),
        pg(0x1202, "deu"),
    ];
    let mut kept = Playlists::default();
    kept.keep_title("00800.mpls", &one_item([0, 5, 5, 0, 0, 0, 0, 0], &entries));
    for (name, kind, want) in [
        ("00800.mpls", CodecKind::Audio, &[1, 5][..]),
        ("00800.mpls", CodecKind::Subtitle, &[0, 1, 2, 5]),
        ("00801.mpls", CodecKind::Audio, &[1, 2, 3]),
    ] {
        let got: Vec<_> = kept.numbers(name, kind).take(want.len()).collect();
        assert_eq!(got, want, "{name} {kind:?}");
    }
}

// Every text subtitle has PID 0x1800, each in a clip of its own: two languages are two streams.
#[test]
fn text_subtitles_share_a_pid_and_stay_apart() {
    let text = |clip: u8, lang: &str| {
        let attributes = [&[5, 0x92, 1][..], lang.as_bytes()].concat();
        [&[5, 2, clip, 0, 0x18, 0][..], &attributes].concat()
    };
    let entries = [text(1, "eng"), text(2, "fra"), pg(0x1200, "eng")];
    let pl = one_item([0, 0, 3, 0, 0, 0, 0, 0], &entries);
    let got: Vec<_> = pl
        .streams
        .iter()
        .map(|s| (s.pid, &s.language[..]))
        .collect();
    assert_eq!(got, [(0x1800, "eng"), (0x1800, "fra"), (0x1200, "eng")]);
    assert_eq!(pl.stream_items, [0, 0, 0]);
}

// Only the videos of other items are left out.
#[test]
fn the_primary_item_keeps_a_second_video_of_its_own() {
    let pl = one_item([2, 0, 0, 0, 0, 0, 0, 0], &[video(0x1011), video(0x1012)]);
    assert_eq!(pids(&pl), [0x1011, 0x1012]);
}

#[test]
fn an_audio_only_primary_item_takes_one_video() {
    let pl = playlist(&[
        play_item(b"00001", 0..90_000, AUDIO, &[audio(0x1100, 0x81, "eng")]),
        play_item(b"00002", 0..9000, VIDEO, &[video(0x1011)]),
        play_item(b"00002", 0..9000, VIDEO, &[video(0x1012)]),
    ]);
    assert_eq!(pids(&pl), [0x1100, 0x1011]);
}

/// Past the bound on the STN entries the play items are all kept, no further table is read, and
/// the playlist says it is not whole.
#[test]
fn stn_entries_past_the_cap_are_dropped_and_mark_the_playlist_truncated() {
    let full = |clip, ticks, pid| {
        let table = vec![audio(pid, 0x81, "eng"); 255];
        play_item(clip, 0..ticks, [0, 255, 0, 0, 0, 0, 0, 0], &table)
    };
    // 1028 items hold 262,140 entries; one more passes 262,144.
    let mut items = vec![full(b"00001", 90_000, 0x1100); 1028];
    assert!(!playlist(&items).truncated);
    items.push(full(b"00002", 9000, 0x1101));
    // Small enough to fit under the bound: still not read once a table was dropped.
    items.push(play_item(
        b"00003",
        0..9000,
        AUDIO,
        &[audio(0x1102, 0x81, "eng")],
    ));
    let (pl, warned) = parse_logged(&mpls(&items, &[]));
    assert_eq!(pl.play_items.len(), 1030);
    assert!(pl.streams.iter().all(|s| s.pid == 0x1100));
    assert!(pl.truncated);
    assert_eq!(warned.len(), 1, "{warned:?}");
}

/// PIDs have 13 bits and 0x1FFF is the null packet: an entry naming a higher one is no stream, which
/// bounds the streams of a crafted union. In the table of the title it keeps its place.
#[test]
fn stn_entries_with_an_impossible_pid_are_no_streams() {
    let item = |ticks, pids: &[u16]| {
        let entries: Vec<_> = pids.iter().map(|&p| audio(p, 0x81, "eng")).collect();
        let counts = [0, pids.len() as u8, 0, 0, 0, 0, 0, 0];
        play_item(b"00001", 0..ticks, counts, &entries)
    };
    let items = [
        item(90_000, &[0x1100, 0x1FFF, 0x1FFE]),
        item(9000, &[0x2000, 0x1101, 0xFFFF]),
    ];
    let (pl, warned) = parse_logged(&mpls(&items, &[]));
    assert_eq!(pids(&pl), [0x1100, 0, 0x1FFE, 0x1101]);
    assert_eq!(pl.stream_items, [0, 0, 0, 1]);
    assert_eq!(warned.len(), 1, "{warned:?}");

    // Every PID a u16 can name, spread over many items.
    let all: Vec<u16> = (1..=u16::MAX).collect();
    let items: Vec<_> = all.chunks(255).map(|pids| item(90_000, pids)).collect();
    assert_eq!(playlist(&items).streams.len(), 0x1FFE);
}

#[test]
fn a_stream_that_may_stay_empty_is_reported_once() {
    let attributes = [5, 0x83, 0x61, b'e', b'n', b'g'];
    for (entry, field, count) in [
        // A stream of a sub-path clip, listed once for both items.
        (&[5, 2, 0xAA, 0xBB, 0x11, 0][..], "streams", "1"),
        // An entry of an unknown type names no PID.
        (&[3, 9, 0x12, 0x34], "entries", "2"),
    ] {
        let item = play_item(b"00001", 0..9000, AUDIO, &[[entry, &attributes].concat()]);
        let (pl, warned) = parse_logged(&mpls(&[item.clone(), item], &[]));
        assert_eq!(warned.len(), 1, "{warned:?}");
        assert_eq!(warned[0].field(field), Some(count));
        assert!(!pl.truncated);
    }
}

// A playlist over clip 00001, then 00002, whose streams `pids` all come from the play item `item`.
fn two_clip_playlist(pids: std::ops::Range<u16>, item: usize) -> Playlist {
    let play_item = |clip: &str| PlayItem {
        clip_id: clip.to_string(),
        ..Default::default()
    };
    Playlist {
        play_items: vec![play_item("00001"), play_item("00002")],
        stream_items: vec![item; pids.len()],
        streams: pids
            .map(|pid| StreamEntry {
                stream_type: 2,
                pid,
                coding_type: 0x81,
                ..Default::default()
            })
            .collect(),
        ..Default::default()
    }
}

/// The record of which clip carries each PID is bounded over the scan, like the kept streams:
/// past the cap a title has none, and a title adding no PID is still recorded.
#[test]
fn the_recorded_stream_clips_are_capped_per_scan() {
    let mut kept = Playlists::default();
    kept.keep_title("00001.mpls", &two_clip_playlist(1..40_001, 1));
    kept.keep_title("00002.mpls", &two_clip_playlist(1..40_001, 1));
    kept.keep_title("00003.mpls", &two_clip_playlist(1..1, 1));
    let first = kept.title_clips("00001.mpls").expect("within the cap");
    assert_eq!((first.clip(40_000), first.clip(40_001)), ("00002", "00001"));
    assert!(kept.title_clips("00002.mpls").is_none(), "past the cap");
    let none_added = kept.title_clips("00003.mpls").expect("costs nothing");
    assert_eq!(none_added.clip(7), "00001");
}

#[test]
fn the_kept_playlists_stop_at_their_entry_cap() {
    for (entries, kept) in [(MAX_KEPT_ENTRIES, false), (MAX_KEPT_ENTRIES - 1, true)] {
        let mut playlists = Playlists {
            entries,
            ..Default::default()
        };
        playlists.keep("00800.mpls", two_clip_playlist(1..2, 0));
        assert_eq!(playlists.streams("00800.mpls").is_some(), kept, "{entries}");
    }
    // The room of entries that were dropped is not kept with the others.
    let mut wide = two_clip_playlist(1..2, 0);
    wide.streams.reserve(1000);
    let mut playlists = Playlists::default();
    playlists.keep("00800.mpls", wide);
    let kept = playlists.streams("00800.mpls").expect("room for it");
    assert!(kept.streams.capacity() < 1000);
}
