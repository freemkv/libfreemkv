use super::*;
use crate::test_util::{clip, extent};
use crate::{Clip, TitleSelectionEvidence};

const TICKS: u32 = 45_000;
const PRODUCER: &str = "playall-v1";

/// A title as its scanner describes it, from a line `<playlist> | <clip>:<in>-<out>[*repeat] ...`
/// with times in units of `scale` ticks.
fn listed(line: &str, scale: u32) -> DiscTitle {
    let (id, items) = line.split_once(" | ").unwrap();
    let mut clips: Vec<Clip> = Vec::new();
    for item in items.split_whitespace() {
        let (item, repeat) = item.split_once('*').unwrap_or((item, "1"));
        let (name, range) = item.split_once(':').unwrap();
        let (from, to) = range.split_once('-').unwrap();
        let at = |s: &str| s.parse::<u32>().unwrap() * scale;
        let played = clip(name, at(from), at(to));
        clips.extend(std::iter::repeat_n(played, repeat.parse().unwrap()));
    }
    DiscTitle {
        selection_evidence: TitleSelectionEvidence {
            segments: ContentSegment::from_clips(&clips),
            ..Default::default()
        },
        playlist_id: id.parse().unwrap(),
        duration_secs: clips.iter().map(|c| c.duration_secs).sum(),
        clips,
        ..DiscTitle::empty()
    }
}

fn scanned(lines: &[&str]) -> Vec<DiscTitle> {
    lines.iter().map(|line| listed(line, 1)).collect()
}

/// A DVD title as its scanner describes it: cells from a first to a last sector, no clips.
fn dvd(id: u16, cells: &[(u32, u32)]) -> DiscTitle {
    let extents: Vec<_> = cells
        .iter()
        .map(|&(first, last)| extent(first, last - first + 1))
        .collect();
    DiscTitle {
        selection_evidence: TitleSelectionEvidence {
            segments: ContentSegment::from_cell_extents(&extents),
            ..Default::default()
        },
        playlist_id: id,
        extents,
        ..DiscTitle::empty()
    }
}

fn assert_unknown(mut titles: Vec<DiscTitle>, reach: &[Reach], slack: u32, case: &str) {
    annotate(&mut titles, PRODUCER, true, reach, slack.into());
    for t in &titles {
        let episodes = &t.selection_evidence.episodes;
        assert_eq!(*episodes, EpisodeEvidence::Unknown, "{case}");
    }
}

/// Every title gets the same roster, named by `wrapper`, and the same count; `members` are the
/// playlists in it, each with its ordinal.
fn assert_roster(
    mut titles: Vec<DiscTitle>,
    reach: &[Reach],
    slack: u32,
    wrapper: u16,
    members: &[(u16, usize)],
) {
    annotate(&mut titles, PRODUCER, true, reach, slack.into());
    for t in &titles {
        let ordinal = members.iter().find(|m| m.0 == t.playlist_id).map(|m| m.1);
        let want = EpisodeEvidence::Authored {
            roster: format!("{PRODUCER}:{wrapper}").into(),
            title_count: titles.len(),
            ordinal,
        };
        assert_eq!(t.selection_evidence.episodes, want, "{}", t.playlist_id);
    }
}

// As scanned from a UHD disc with three episodes: 147 and 148 are longer cuts of them, 149 is the
// same as 168, and 162 and 99 are menu loops.
const THREE_EPISODE_UHD: &[&str] = &[
    "00163 | 00058:524280-143808671 00059:524280-139681423 00060:524280-141473838",
    "00147 | 00058:524280-143930667",
    "00166 | 00058:524280-143808671",
    "00149 | 00060:524280-141473838",
    "00168 | 00060:524280-141473838",
    "00148 | 00059:524280-139848464",
    "00167 | 00059:524280-139681423",
    "00162 | 00014:524280-2710839*301",
    "00099 | 00014:524280-2710839*100",
    "00150 | 00061:524280-1875629",
    "00098 | 00022:524280-1875629",
    "00161 | 00022:524280-1875629",
];

const TWO_EPISODE_UHD: &[&str] = &[
    "00148 | 00059:524280-144195307",
    "00167 | 00059:524280-144195307",
    "00147 | 00058:524280-140910775",
    "00166 | 00058:524280-140910775",
    "00149 | 00060:524280-1875629",
    "00168 | 00060:524280-1875629",
    "00163 | 00058:524280-140910775 00059:524280-144195307",
];
const TWO_EPISODES: &[(u16, usize)] = &[(166, 0), (147, 0), (167, 1), (148, 1)];

#[test]
fn a_play_all_partitions_into_its_episodes() {
    let members = [(166, 0), (167, 1), (168, 2), (149, 2)];
    assert_roster(scanned(THREE_EPISODE_UHD), &[], TICKS, 163, &members);
    // A title of no length, which has no segments and no sectors, changes nothing.
    let mut titles = scanned(THREE_EPISODE_UHD);
    titles.push(listed("31 | 00031:7-7", 1));
    assert_roster(titles, &[], TICKS, 163, &members);
}

#[test]
fn roster_label_names_the_lowest_aliased_wrapper_playlist() {
    let mut titles = scanned(TWO_EPISODE_UHD);
    titles.extend(scanned(&[
        "00170 | 00058:524280-140910775 00059:524280-144195307",
        "00009 | 00058:524280-140910775 00059:524280-144195307",
    ]));
    assert_roster(titles, &[], TICKS, 9, TWO_EPISODES);
}

// Three episodes of 45 minutes, if `episodes`, beside the playlists of the case (times in seconds).
#[test]
fn a_disc_without_one_clear_play_all_is_unknown() {
    let cases: &[(&str, bool, &[&str])] = &[
        (
            "a play-all inside another",
            true,
            &["10 | 1:0-2700 2:0-2700", "11 | 1:0-2700 2:0-2700 3:0-2700"],
        ),
        (
            "a longer cut of episode 2, which uses the play-all's piece",
            true,
            &["10 | 1:0-2700 2:0-2700 3:0-2700", "11 | 2:0-2700 9:0-600"],
        ),
        (
            "a play-all of the extras, shorter than an episode",
            true,
            &[
                "11 | 11:0-120",
                "12 | 12:0-120",
                "13 | 13:0-120",
                "20 | 11:0-120 12:0-120 13:0-120",
            ],
        ),
        (
            "a recap in the play-all",
            true,
            &["9 | 9:0-90", "10 | 9:0-90 1:0-2700 2:0-2700 3:0-2700"],
        ),
        (
            "an episode far shorter than its share",
            false,
            &[
                "1 | 1:0-10",
                "2 | 2:0-40",
                "3 | 3:0-2",
                "10 | 2:0-40 1:0-10 3:0-2",
            ],
        ),
        (
            "an episode with and without its last piece",
            false,
            &[
                "1 | 1:0-2000 2:0-100",
                "2 | 1:0-2000",
                "3 | 3:0-2100",
                "10 | 1:0-2000 2:0-100 3:0-2100",
            ],
        ),
        (
            "an episode played twice",
            true,
            &["10 | 1:0-2700 2:0-2700 1:0-2700"],
        ),
        (
            "a loop",
            false,
            &[
                "1 | 2:0-1000",
                "2 | 1:0-1000 2:0-1000",
                "3 | 2:0-1000 1:0-1000 2:0-1000",
            ],
        ),
        (
            "an intro before each episode",
            false,
            &[
                "1 | 9:0-60 1:0-2700",
                "2 | 9:0-60 2:0-2700",
                "10 | 9:0-60 1:0-2700 9:0-60 2:0-2700",
            ],
        ),
        (
            "two play-alls",
            true,
            &[
                "4 | 4:0-2700",
                "10 | 1:0-2700 2:0-2700",
                "11 | 3:0-2700 4:0-2700",
            ],
        ),
        (
            "a play-all without its episodes, twice",
            false,
            &["10 | 1:0-2700 2:0-2700", "11 | 1:0-2700 2:0-2700"],
        ),
        (
            "a clip without a name",
            false,
            &[
                "1 | 1:0-2700",
                "2 | :0-2700",
                "3 | 3:0-2700",
                "10 | 1:0-2700 :0-2700 3:0-2700",
            ],
        ),
    ];
    for (case, episodes, lines) in cases {
        let three: &[&str] = &["1 | 1:0-2700", "2 | 2:0-2700", "3 | 3:0-2700"];
        let three = if *episodes { three } else { &[] };
        let all = three.iter().chain(*lines);
        assert_unknown(all.map(|l| listed(l, TICKS)).collect(), &[], TICKS, case);
    }
}

// An episode has at least half of the mean length, and no other title outlasts the play-all.
#[test]
fn a_play_all_stands_up_to_the_limits_of_length() {
    for (second, other, proven) in [(30, 40, true), (31, 40, false), (30, 41, false)] {
        let lines = [
            "1 | 1:0-10".to_string(),
            format!("2 | 2:0-{second}"),
            format!("10 | 1:0-10 2:0-{second}"),
            format!("4 | 4:0-{other}"),
        ];
        let titles = lines.iter().map(|l| listed(l, TICKS)).collect();
        if proven {
            assert_roster(titles, &[], TICKS, 10, &[(1, 0), (2, 1)]);
        } else {
            assert_unknown(titles, &[], TICKS, &format!("{second}, {other}"));
        }
    }
}

// At either limit the partition still runs, past it not.
#[test]
fn the_work_is_bounded_by_titles_and_by_segments() {
    let filled = |titles: usize, segments: usize| {
        let mut all = scanned(TWO_EPISODE_UHD);
        let extras = 1000..1000 + (titles - all.len()) as u16;
        all.extend(extras.map(|id| listed(&format!("{id} | x{id}:0-30"), TICKS)));
        // One more segment than titles: the play-all has two.
        if let Some(loops) = segments.checked_sub(all.len() + 1) {
            all.push(listed(&format!("162 | 00014:0-50*{loops}"), TICKS));
        }
        let total = all.iter().map(|t| t.selection_evidence.segments.len());
        (all.len(), total.sum::<usize>(), all)
    };
    let few = TWO_EPISODE_UHD.len();
    let (titles, _, all) = filled(MAX_TITLES, 0);
    assert_eq!(titles, MAX_TITLES);
    assert_roster(all, &[], TICKS, 163, TWO_EPISODES);
    assert_unknown(filled(MAX_TITLES + 1, 0).2, &[], TICKS, "titles");
    let (_, segments, all) = filled(few, MAX_SEGMENTS);
    assert_eq!(segments, MAX_SEGMENTS);
    assert_roster(all, &[], TICKS, 163, TWO_EPISODES);
    assert_unknown(filled(few, MAX_SEGMENTS + 1).2, &[], TICKS, "segments");
}

// Each program twice, for its languages, then their play-all and an unrelated title.
#[test]
fn dvd_cells_partition_like_clips() {
    let [a, b, c] = [(100, 129), (200, 239), (300, 319)];
    let titles = vec![
        dvd(1, &[a]),
        dvd(2, &[a]),
        dvd(3, &[b]),
        dvd(4, &[b]),
        dvd(5, &[c]),
        dvd(6, &[c]),
        dvd(7, &[b, a, c]),
        dvd(8, &[(900, 939)]),
    ];
    let members = [(3, 0), (4, 0), (1, 1), (2, 1), (5, 2), (6, 2)];
    assert_roster(titles, &[], 0, 7, &members);
}

// Beside three titles and their play-all of 100 s and 30 sectors, one that the scanner could not
// describe: a roster stands only when that title can neither play longer nor read their sectors.
#[test]
fn an_undescribed_title_must_not_rival_the_play_all() {
    let at_most = |secs, sectors, beyond: &[(u64, u64)]| {
        Some(Reach::AtMost {
            secs,
            sectors,
            beyond: beyond.to_vec(),
        })
    };
    let (short, long, shared) = ((100, 104), (100, 199), (1105, 1107));
    for (cells, secs, reach, proven) in [
        // Without a reach it plays its own time and sectors.
        (short, 0.0, None, true),
        (long, 0.0, None, false),
        (short, 150.0, None, false),
        (shared, 0.0, None, false),
        (short, 0.0, Some(Reach::Unknown), false),
        (short, 0.0, at_most(50.0, 10, &[]), true),
        (short, 0.0, at_most(0.0, 30, &[]), true),
        (short, 0.0, at_most(100.0, 30, &[]), true),
        (short, 0.0, at_most(50.0, 40, &[]), false),
        (short, 0.0, at_most(150.0, 10, &[]), false),
        (short, 0.0, at_most(0.0, 20, &[(1110, 1120)]), true),
        (short, 0.0, at_most(0.0, 20, &[(1090, 1100)]), true),
        (short, 0.0, at_most(0.0, 20, &[(1105, 1115)]), false),
    ] {
        let mut undescribed = dvd(1, &[cells]);
        undescribed.selection_evidence.segments.clear();
        undescribed.duration_secs = secs;
        let parts = [(1000, 1009), (1100, 1109), (1200, 1209)];
        let mut play_all = dvd(20, &parts);
        play_all.duration_secs = 100.0;
        let [a, b, c] = parts;
        let titles = vec![
            undescribed,
            dvd(11, &[a]),
            dvd(12, &[b]),
            dvd(13, &[c]),
            play_all,
        ];
        let case = format!("{cells:?}, {secs} s, {reach:?}");
        let reach: Vec<Reach> = reach.into_iter().collect();
        if proven {
            assert_roster(titles, &reach, 0, 20, &[(11, 0), (12, 1), (13, 2)]);
        } else {
            assert_unknown(titles, &reach, 0, &case);
        }
    }
}

// The first piece of the play-all ends some ticks after the title it is.
#[test]
fn an_out_point_within_the_slack_is_the_same_piece() {
    let end = 3000 * TICKS;
    let trimmed = |over: u32| {
        vec![
            listed(&format!("1 | a:0-{} b:0-{end}", end + over), 1),
            listed(&format!("2 | a:0-{end}"), 1),
            listed(&format!("3 | b:0-{end}"), 1),
        ]
    };
    assert_roster(trimmed(TICKS / 2), &[], TICKS, 1, &[(2, 0), (3, 1)]);
    // A cut that ends much later is a title of its own and changes nothing.
    let mut with_longer_cut = trimmed(TICKS / 2);
    with_longer_cut.push(listed(&format!("4 | a:0-{}", end + 170 * TICKS), 1));
    assert_roster(with_longer_cut, &[], TICKS, 1, &[(2, 0), (3, 1)]);
    assert_unknown(trimmed(2 * TICKS), &[], TICKS, "past the slack");
    assert_unknown(trimmed(1), &[], 0, "no slack");
    // Two steps of 0.6 s: no one of the three is proven the same piece as another.
    let mut chain = trimmed(TICKS * 6 / 10);
    chain.push(listed(&format!("4 | a:0-{}", end + TICKS * 12 / 10), 1));
    assert_unknown(chain, &[], TICKS, "a chain wider than the slack");
}
