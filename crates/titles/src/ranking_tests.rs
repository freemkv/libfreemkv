use super::*;
use crate::test_util::{self as parts, audio_stream, subtitle_stream, video_stream};
use crate::{Chapter, Clip, ContentFormat, Resolution, VideoStream};

/// Helper: build a DiscTitle with a single video stream at the given resolution.
fn title_with_video(codec: Codec, resolution: Resolution) -> DiscTitle {
    DiscTitle {
        playlist: "00800.mpls".into(),
        playlist_id: 800,
        duration_secs: 7200.0,
        streams: vec![Stream::Video(VideoStream {
            resolution,
            ..video_stream(0x1011, codec)
        })],
        content_format: ContentFormat::BdTs,
        ..DiscTitle::empty()
    }
}

/// Build a DiscTitle with full control over the fields the title
/// sorter cares about. Used by the canonical-title-order tests.
fn title_with(playlist: &str, duration_secs: f64, size_bytes: u64, n_clips: usize) -> DiscTitle {
    let mut t = title_with_video(Codec::Hevc, Resolution::R2160p);
    t.playlist = playlist.into();
    t.duration_secs = duration_secs;
    t.size_bytes = size_bytes;
    t.clips = (0..n_clips)
        .map(|i| Clip {
            duration_secs: 1.0,
            ..parts::clip(&format!("{i:05}"), 0, 1)
        })
        .collect();
    t
}

// Regression for branching-UHD title ordering: mirrors the observed
// *The Amateur (2025)* layout (4h13m/92.4GB/253-clip play-all vs the
// real 2h02m/57.2GB/1-clip feature, 58.5GB disc).
#[test]
fn canonical_order_pushes_oversize_play_all_behind_real_main() {
    const CAPACITY: u64 = 58_500_000_000; // 58.5 GB
    let mut titles = [
        // Title 1 in the raw MPLS order — virtual play-all
        title_with(
            "00020.mpls",
            4.0 * 3600.0 + 13.0 * 60.0,
            92_400_000_000,
            253,
        ),
        // Title 2 — actual movie
        title_with("00800.mpls", 2.0 * 3600.0 + 2.0 * 60.0, 57_200_000_000, 1),
    ];
    titles.sort_by(|a, b| canonical_title_order(a, b, CAPACITY));
    assert_eq!(
        titles[0].playlist, "00800.mpls",
        "main feature should land at index 0"
    );
    assert_eq!(
        titles[1].playlist, "00020.mpls",
        "virtual play-all should be pushed back"
    );
}

/// Non-branching disc: largest title is the movie. With realistic sizes
/// (bytes track duration for same-codec content) size-first yields the same
/// ranking as duration — biggest/longest feature, then extra, then menu.
#[test]
fn canonical_order_preserves_natural_ranking_on_normal_disc() {
    const CAPACITY: u64 = 60_000_000_000;
    let mut titles = [
        title_with("00100.mpls", 600.0, 500_000_000, 1), // 10 min menu (small)
        title_with("00800.mpls", 7320.0, 55_000_000_000, 1), // 2h02m main feature
        title_with("00200.mpls", 1800.0, 2_000_000_000, 1), // 30 min extra
    ];
    titles.sort_by(|a, b| canonical_title_order(a, b, CAPACITY));
    assert_eq!(
        titles[0].playlist, "00800.mpls",
        "longest valid title still wins"
    );
    assert_eq!(titles[1].playlist, "00200.mpls");
    assert_eq!(titles[2].playlist, "00100.mpls");
}

// Contract pin (owner-flagged): `freemkv -t 1` maps to titles[0], which
// canonical_title_order orders main-feature-first, so titles[0] IS the
// movie. DVD-9 fixture: 1h49m feature alongside a menu loop and extra.
#[test]
fn title_index_0_is_main_feature_dvd_the_dash_t_1_contract() {
    const DVD9: u64 = 7_900_000_000; // dual-layer DVD
    let mut titles = [
        title_with("VTS_01_menu", 120.0, 200_000_000, 1), // 2m menu/setup loop
        title_with("VTS_02_main", 6540.0, 6_300_000_000, 1), // 1h49m main feature
        title_with("VTS_03_extra", 900.0, 800_000_000, 1), // 15m extra
    ];
    titles.sort_by(|a, b| canonical_title_order(a, b, DVD9));
    assert_eq!(
        titles[0].playlist, "VTS_02_main",
        "titles[0] (== what `freemkv -t 1` selects) must be the DVD main feature"
    );
}

// Title selection is by largest physical size, NOT clip count/duration: a
// 57 GB/11-clip feature must outrank a 1-clip bonus reel and a
// long-but-tiny decoy play-all (91 reused clips, 1h31m, 0.4 GB).
#[test]
fn canonical_title_order_picks_largest_feature() {
    fn title_sized(size_bytes: u64, duration_secs: f64, n_clips: usize) -> DiscTitle {
        DiscTitle {
            selection_evidence: Default::default(),
            playlist: String::new(),
            playlist_id: 0,
            duration_secs,
            size_bytes,
            clips: (0..n_clips)
                .map(|i| parts::clip(&format!("{i:05}"), 0, 0))
                .collect(),
            streams: Vec::new(),
            chapters: Vec::new(),
            extents: Vec::new(),
            content_format: ContentFormat::BdTs,
            codec_privates: Vec::new(),
        }
    }
    let capacity = 66_000_000_000u64;
    let feature = title_sized(57_000_000_000, 7860.0, 11); // 2h11m, 11 chapters
    let bonus = title_sized(1_200_000_000, 600.0, 1); // 10m, 1 clip
    let decoy = title_sized(400_000_000, 5460.0, 91); // 1h31m but tiny (reused)
    let mut v = [bonus, decoy, feature];
    v.sort_by(|a, b| canonical_title_order(a, b, capacity));
    assert_eq!(
        v[0].size_bytes, 57_000_000_000,
        "the largest real title is the main feature"
    );
}

// Issue #45: equal size/duration/audio siblings differing only on video-count or
// subtitle-count must pick the stream-richer playlist (not lowest id); truly
// identical siblings still fall through to lowest-id determinism.
#[test]
fn canonical_title_order_prefers_stream_richer_sibling_issue_45() {
    let cap = 100_000_000_000u64;
    let base = |id: u16| DiscTitle {
        playlist_id: id,
        size_bytes: 57_000_000_000,
        duration_secs: 8000.0,
        ..title_with_video(Codec::Hevc, Resolution::R2160p)
    };
    // Higher-id sibling carries an extra VIDEO stream (a Dolby Vision EL).
    let mut richer_v = base(801);
    richer_v.streams.push(Stream::Video(VideoStream {
        secondary: true,
        ..video_stream(0x1015, Codec::Hevc)
    }));
    let mut vv = [base(40), richer_v];
    vv.sort_by(|a, b| canonical_title_order(a, b, cap));
    assert_eq!(
        vv[0].playlist_id, 801,
        "the video-richer sibling (Dolby Vision EL) must win over the lowest id"
    );

    // Higher-id sibling carries an extra SUBTITLE track.
    let mut richer_s = base(801);
    richer_s
        .streams
        .push(Stream::Subtitle(subtitle_stream(0x12a4, Codec::Pgs)));
    let mut ss = [base(40), richer_s];
    ss.sort_by(|a, b| canonical_title_order(a, b, cap));
    assert_eq!(
        ss[0].playlist_id, 801,
        "the subtitle-richer sibling must win over the lowest id"
    );

    // Truly identical siblings → lowest-id determinism preserved.
    let mut ii = [base(808), base(800)];
    ii.sort_by(|a, b| canonical_title_order(a, b, cap));
    assert_eq!(
        ii[0].playlist_id, 800,
        "identical seamless siblings still pick the lowest id"
    );
}

// The rank flags outrank every physical key, in this order: the disc's own navigation, the
// authoring hint, then standalone before composite.
#[test]
fn main_feature_order_ranks_nav_then_authoring_then_standalone() {
    use std::cmp::Ordering;
    let rank = |nav, authoring, composite| TitleRank {
        nav,
        authoring,
        composite,
    };
    let (yes, no) = (true, false);
    let best_first = [
        rank(yes, yes, no),
        rank(yes, yes, yes),
        rank(yes, no, no),
        rank(yes, no, yes),
        rank(no, yes, no),
        rank(no, yes, yes),
        rank(no, no, no),
        rank(no, no, yes),
    ];
    // Every later title is larger and longer, so size alone would reverse the order.
    let titles: Vec<DiscTitle> = (1..=best_first.len() as u16)
        .map(|i| DiscTitle {
            playlist_id: i,
            size_bytes: u64::from(i) * 1_000_000_000,
            duration_secs: f64::from(i) * 600.0,
            ..title_with_video(Codec::Hevc, Resolution::R2160p)
        })
        .collect();
    let cap = 50_000_000_000;
    for a in 0..titles.len() {
        for b in a + 1..titles.len() {
            let order = |x: usize, y: usize| {
                main_feature_order(&titles[x], &titles[y], cap, &best_first[x], &best_first[y])
            };
            assert_eq!(order(a, b), Ordering::Less, "{a} before {b}");
            assert_eq!(order(b, a), Ordering::Greater, "{b} after {a}");
        }
    }
}

// The scan's own sort, where the disc's navigation, its labels and its sizes each name another
// title, and where the navigation names a title that wraps a shorter complete cut.
#[test]
fn the_navigated_title_wins_over_the_hint_and_over_being_a_composite() {
    let hint = |id| FeaturePlaylistHint {
        playlist_id: Some(id),
        filename: None,
    };
    let sorted = |mut titles: Vec<DiscTitle>, hinted: Option<u16>, nav: Option<u16>| {
        let hinted = hinted.map(hint);
        sort_main_feature(&mut titles, 88_000_000_000, hinted.as_ref(), nav);
        titles.iter().map(|t| t.playlist_id).collect::<Vec<_>>()
    };
    let three = || {
        vec![
            bd_title("00800.mpls", 800, 7000.0, 40_000_000_000, &["00001"]),
            bd_title("00801.mpls", 801, 7200.0, 50_000_000_000, &["00002"]),
            bd_title("00802.mpls", 802, 7300.0, 60_000_000_000, &["00003"]),
        ]
    };
    assert_eq!(sorted(three(), None, None), [802, 801, 800]);
    assert_eq!(sorted(three(), Some(801), None), [801, 802, 800]);
    assert_eq!(sorted(three(), Some(801), Some(800)), [800, 801, 802]);

    let wrapper_and_cut = || {
        let clips = ["00001", "00336"];
        vec![
            bd_title("00245.mpls", 245, 8350.3, 78_427_502_592, &clips),
            bd_title_chaptered("00001.mpls", 1, 8038.4, 76_525_627_392, &["00001"], 12),
        ]
    };
    assert!(rank_titles(&wrapper_and_cut(), None, None)[0].composite);
    assert_eq!(sorted(wrapper_and_cut(), None, None), [1, 245]);
    // A hint never promotes a composite; the disc's own navigation does.
    assert_eq!(sorted(wrapper_and_cut(), Some(245), None), [1, 245]);
    assert_eq!(sorted(wrapper_and_cut(), Some(1), Some(245)), [245, 1]);
}

// L088: canonical_title_order's final tiebreak (playlist_id) is a real sort
// key, same as the other 6 — the const naming them must not omit it.
#[test]
fn canonical_title_order_keys_names_every_sort_key_including_the_tiebreak() {
    assert_eq!(
        CANONICAL_TITLE_ORDER_KEYS.last(),
        Some(&"lowest-playlist-id"),
        "the const must name the comparator's final tiebreak key, not leave \
             callers to append it by hand"
    );
}

/// A BD title carrying video, `id`, `dur`/`size`, and the given clip ids.
fn bd_title(playlist: &str, id: u16, dur: f64, size: u64, clip_ids: &[&str]) -> DiscTitle {
    DiscTitle {
        selection_evidence: Default::default(),
        playlist: playlist.into(),
        playlist_id: id,
        duration_secs: dur,
        size_bytes: size,
        clips: clip_ids
            .iter()
            .map(|c| Clip {
                marks_on_pes_clock: true,
                feed_span: None,
                clip_id: (*c).into(),
                in_time: 0,
                out_time: 1,
                duration_secs: 1.0,
                source_packets: 0,
            })
            .collect(),
        ..title_with_video(Codec::Hevc, Resolution::R2160p)
    }
}

/// A BD title as [`bd_title`], plus a chapter table of `n_chapters` marks
/// evenly spanning `dur` (first at 0, last at `dur`) — models a COMPLETE
/// feature presentation for the issue #45 seamless-branch guard. `n_chapters`
/// must be ≥ 2 for the marks to span any runtime.
fn bd_title_chaptered(
    playlist: &str,
    id: u16,
    dur: f64,
    size: u64,
    clip_ids: &[&str],
    n_chapters: usize,
) -> DiscTitle {
    let chapters = (0..n_chapters)
        .map(|i| Chapter {
            time_secs: if n_chapters <= 1 {
                0.0
            } else {
                i as f64 * dur / (n_chapters - 1) as f64
            },
            name: (i + 1).to_string(),
        })
        .collect();
    DiscTitle {
        chapters,
        ..bd_title(playlist, id, dur, size, clip_ids)
    }
}

/// A BD title with `n_chapters` marks clustered in the first `span_secs` of a
/// `dur`-second runtime (first at 0, last at `span_secs`) — lets a test drive
/// the CHAPTER_SPAN_MIN_FRAC boundary independently of chapter count.
fn bd_title_chaptered_span(
    playlist: &str,
    id: u16,
    dur: f64,
    size: u64,
    clip_ids: &[&str],
    n_chapters: usize,
    span_secs: f64,
) -> DiscTitle {
    let chapters = (0..n_chapters)
        .map(|i| Chapter {
            time_secs: if n_chapters <= 1 {
                0.0
            } else {
                i as f64 * span_secs / (n_chapters - 1) as f64
            },
            name: (i + 1).to_string(),
        })
        .collect();
    DiscTitle {
        chapters,
        ..bd_title(playlist, id, dur, size, clip_ids)
    }
}

// Issue #45 boundary: marks that cluster in the first ~20% of runtime span
// < CHAPTER_SPAN_MIN_FRAC of duration, so they are NOT a complete feature.
#[test]
fn is_complete_feature_presentation_false_when_marks_cluster_early() {
    // 5 marks over the first 20% (span 0.2 < 0.5 of duration).
    let clustered =
        bd_title_chaptered_span("00001.mpls", 1, 1000.0, 1_000_000, &["00001"], 5, 200.0);
    assert!(
        !is_complete_feature_presentation(&clustered),
        "marks spanning < 0.5 of runtime are not a complete feature"
    );
}

// Issue #45 boundary: marks spanning exactly CHAPTER_SPAN_MIN_FRAC of the
// runtime (with >= MIN_FEATURE_CHAPTERS marks) DO look like a real feature.
#[test]
fn is_complete_feature_presentation_true_at_span_threshold() {
    // 2 marks (== MIN_FEATURE_CHAPTERS) spanning exactly 0.5 of duration.
    let at_threshold =
        bd_title_chaptered_span("00001.mpls", 1, 1000.0, 1_000_000, &["00001"], 2, 500.0);
    assert!(
        is_complete_feature_presentation(&at_threshold),
        "marks spanning >= 0.5 of runtime with enough marks are a complete feature"
    );
}

/// Same, but with an empty STN stream list — models a title whose FIRST
/// PlayItem is a non-video bumper (`has_video()` is false; `streams` reflect
/// PlayItem 0 only).
fn bd_title_no_stn_video(
    playlist: &str,
    id: u16,
    dur: f64,
    size: u64,
    clip_ids: &[&str],
) -> DiscTitle {
    DiscTitle {
        streams: Vec::new(),
        ..bd_title(playlist, id, dur, size, clip_ids)
    }
}

// Regression for a real UHD decoy hang: 00245.mpls is a WRAPPER COMPOSITE
// (bumper+feature+outro), LONGEST/LARGEST; demoted STRUCTURALLY by the chapter
// table (issue #45) — wrapped feature 00001 is chaptered, the decoy is not.
#[test]
fn main_feature_order_demotes_wrapper_composite_decoy() {
    let decoy = bd_title_no_stn_video(
        "00245.mpls",
        245,
        8350.3,
        78_427_502_592,
        &["00339", "00001", "00336"],
    );
    let feature = bd_title_chaptered("00001.mpls", 1, 8038.4, 76_525_627_392, &["00001"], 12);
    let extra = bd_title("00248.mpls", 248, 794.2, 60_000_000_000, &["00248"]);
    let capacity = 88_000_000_000u64;

    // Pre-gate: the physical comparator ranks the larger/longer decoy FIRST.
    assert_eq!(
        canonical_title_order(&decoy, &feature, capacity),
        std::cmp::Ordering::Less,
        "pre-gate physical order would pick the wrapper composite decoy"
    );
    // The decoy is classified a composite; the feature is standalone.
    let ranks = rank_titles(&[decoy.clone(), feature.clone()], None, None);
    assert!(ranks[0].composite, "the wrapper decoy is a composite");
    assert!(!ranks[1].composite, "the feature it wraps is standalone");

    let mut titles = vec![decoy, feature, extra];
    sort_main_feature(&mut titles, capacity, None, None);
    assert_eq!(
        titles[0].playlist_id, 1,
        "the standalone feature is selected as titles[0]"
    );
    assert_eq!(
        titles[2].playlist_id, 245,
        "the wrapper composite decoy is demoted to the back"
    );
}

// The O(n^2 * clips) composite scan is work-bounded: a pathological
// title/clip count must skip it (degrade to has-video + canonical
// order); at a normal count the wrapper is still detected.
#[test]
fn composite_scan_is_work_bounded() {
    let decoy = bd_title(
        "00245.mpls",
        245,
        8350.0,
        78_000_000_000,
        &["dead", "00001"],
    );
    // The wrapped feature carries the real chapter table (issue #45), so the
    // bumper limb correctly detects 00245 as its wrapper composite.
    let feature = bd_title_chaptered("00001.mpls", 1, 8000.0, 76_000_000_000, &["00001"], 12);
    let small = vec![decoy.clone(), feature.clone()];
    assert!(
        rank_titles(&small, None, None)[0].composite,
        "at a normal title count the wrapper is detected as composite"
    );
    // n^2 * max_clips over the budget (6000^2 * 2 = 7.2e7 > 5e7): the scan is
    // skipped and nothing is flagged composite.
    let mut many = vec![decoy, feature];
    while many.len() < 6000 {
        let i = many.len() as u16;
        many.push(bd_title("00099.mpls", i, 100.0, 1_000_000, &["x"]));
    }
    assert!(
        !rank_titles(&many, None, None)[0].composite,
        "above the work budget the composite scan is skipped, not run"
    );
}

// Audit T2: a composite that ALSO carries video (old has-video gate
// couldn't see this) is still demoted below the standalone feature it
// wraps, by clip-set containment alone.
#[test]
fn main_feature_order_demotes_video_composite() {
    let composite = bd_title(
        "00245.mpls",
        245,
        8350.3,
        78_427_502_592,
        &["00001", "00336"],
    );
    // The wrapped feature carries the real chapter table (issue #45); the
    // video-bearing wrapper carries none, so it stays demoted.
    let feature = bd_title_chaptered("00001.mpls", 1, 8038.4, 76_525_627_392, &["00001"], 12);
    let capacity = 88_000_000_000u64;

    let mut titles = vec![composite, feature];
    sort_main_feature(&mut titles, capacity, None, None);
    assert_eq!(
        titles[0].playlist_id, 1,
        "a video-bearing composite must still lose to the standalone feature it contains"
    );
}

// Audit T3: capacity unknown (0, READ CAPACITY failed) disables the
// fits-disc oversize gate, so an oversize play-all composite would win
// on size; clip-set composite detection demotes it regardless.
#[test]
fn main_feature_order_demotes_oversize_composite_when_capacity_unknown() {
    let playall = bd_title(
        "00099.mpls",
        99,
        15_180.0,
        92_400_000_000,
        &["00800", "00801", "00802", "00803"],
    );
    let feature = bd_title("00800.mpls", 800, 7320.0, 57_200_000_000, &["00800"]);
    let capacity = 0u64; // unknown → oversize gate inert

    let mut titles = vec![playall, feature];
    sort_main_feature(&mut titles, capacity, None, None);
    assert_eq!(
        titles[0].playlist_id, 800,
        "the standalone feature wins even when the oversize gate is disabled"
    );
}

/// Issue #45 (SAFETY): the REAL Alita BD-J numbers. Feature 00800 (4 clips,
/// 7317 s, 58.61 GB, 37 chapter marks) is a SUPERSET of its single-clip body
/// 00703 ([00688], 6951 s, 56.88 GB, 1 mark). The body is 0.97 of the feature's
/// size, so the size-only bumper limb fires (0.97 ≥ 0.90) while the body runs
/// over 0.85 of the feature so the concat limb does NOT — the OLD gate demoted
/// 00800 and ripped the body. The chapter-table guard keeps 00800: its body
/// subset carries one mark (< MIN_FEATURE_CHAPTERS), not a complete feature.
#[test]
fn seamless_branch_feature_not_demoted_issue_45() {
    // 00800: real feature = body + intro/credits/seamless branch segments,
    // with a full 37-mark chapter table.
    let feature = bd_title_chaptered(
        "00800.mpls",
        800,
        7317.0,
        58_610_000_000,
        &["00687", "00688", "00674", "00689"],
        37,
    );
    // 00703: single body clip, a PROPER subset, 6951 s (~0.95 of 00800's
    // duration → concat limb inert) and 56.88 GB (~0.97 of its size → old
    // bumper limb would fire) — one chapter mark, not a feature.
    let decoy = bd_title_chaptered("00703.mpls", 703, 6951.0, 56_880_000_000, &["00688"], 1);
    let capacity = 88_000_000_000u64;

    // The body subset is a proper subset with ≥90 % size — the OLD gate
    // flagged 00800 composite on that alone. It must no longer be flagged.
    let ranks = rank_titles(&[feature.clone(), decoy.clone()], None, None);
    assert!(
        !ranks[0].composite,
        "the seamless-branch feature must not be flagged a wrapper composite"
    );
    assert!(!ranks[1].composite, "the shorter body subset is standalone");

    let mut titles = vec![decoy, feature];
    sort_main_feature(&mut titles, capacity, None, None);
    assert_eq!(
        titles[0].playlist_id, 800,
        "the full seamless-branch feature is selected, not the shorter body decoy"
    );
}

/// The seamless-branch guard must NOT weaken the real play-all case: a
/// concat wrapper (00099, four distinct parts, ~4h13 = their SUM) whose body
/// subset is much SHORTER (00800, one part, ~2h02, <half the runtime) is
/// still flagged composite and demoted below that standalone part.
#[test]
fn true_play_all_concat_wrapper_still_demoted() {
    let playall = bd_title(
        "00099.mpls",
        99,
        15_180.0, // ~4h13 — the SUM of its four parts
        92_400_000_000,
        &["00800", "00801", "00802", "00803"],
    );
    // The real feature = one part, ~2h02, less than half the wrapper's runtime.
    let feature = bd_title("00800.mpls", 800, 7320.0, 57_200_000_000, &["00800"]);
    let capacity = 100_000_000_000u64;

    let ranks = rank_titles(&[playall.clone(), feature.clone()], None, None);
    assert!(
        ranks[0].composite,
        "a concat play-all whose subset is much shorter is still a composite"
    );
    assert!(!ranks[1].composite, "the standalone feature part is not");

    let mut titles = vec![playall, feature];
    sort_main_feature(&mut titles, capacity, None, None);
    assert_eq!(
        titles[0].playlist_id, 800,
        "the standalone feature wins; the concat play-all is demoted"
    );
}

/// Issue #45 (Alita BD-J): the disc has NO authoritative static playlist
/// chain (First-Play is a BD-J Xlet, index title's playlist has an empty
/// TableOfAccessiblePlayLists), so selection is a pure structural failsafe.
/// The chaptered feature 00800 is a SUPERSET of its un-chaptered body subset
/// 00703 that is 0.97 of its size — the size-only bumper limb would demote
/// it. The chapter-table guard keeps 00800 (its body carries one mark).
#[test]
fn alita_bdj_body_subset_does_not_demote_chaptered_feature_issue_45() {
    let feature = bd_title_chaptered(
        "00800.mpls",
        800,
        7317.0,
        58_610_000_000,
        &["00687", "00688", "00674", "00689"],
        37,
    );
    let body = bd_title_chaptered("00703.mpls", 703, 6951.0, 56_880_000_000, &["00688"], 1);
    let capacity = 88_000_000_000u64;

    let ranks = rank_titles(&[feature.clone(), body.clone()], None, None);
    assert!(
        !ranks[0].composite,
        "the chaptered feature must not be flagged a wrapper composite of its body"
    );

    // No hint, no nav — the BD-J disc gives neither; selection is structural.
    let mut titles = vec![body, feature];
    sort_main_feature(&mut titles, capacity, None, None);
    assert_eq!(
        titles[0].playlist_id, 800,
        "the chaptered feature is selected, not its un-chaptered body subset"
    );
}

/// Issue #45 (secondary determinism): the nine feature variants 00800-00808
/// share the body clip 00688 and differ only by opening logo, so they are
/// equal in size/duration/audio — the lowest-playlist_id final tie-break
/// deterministically picks 00800. All nine rank above the un-chaptered body
/// subset 00703, and none is demoted as a composite of it.
#[test]
fn alita_full_family_ranks_above_body() {
    let mut titles: Vec<DiscTitle> = (0..9)
        .map(|k| {
            let id = 800 + k as u16;
            bd_title_chaptered(
                &format!("008{k:02}.mpls"),
                id,
                7317.0,
                58_610_000_000,
                &[&format!("logo{k}"), "00688"],
                37,
            )
        })
        .collect();
    // The bare body: a proper subset of every family member, one chapter mark,
    // 0.97 of their size (would trip the old bumper limb).
    titles.push(bd_title_chaptered(
        "00703.mpls",
        703,
        6951.0,
        56_880_000_000,
        &["00688"],
        1,
    ));
    let capacity = 88_000_000_000u64;

    let ranks = rank_titles(&titles, None, None);
    assert!(
        ranks.iter().all(|r| !r.composite),
        "no equal-size seamless sibling nor its body subset is a composite"
    );

    sort_main_feature(&mut titles, capacity, None, None);
    assert_eq!(
        titles[0].playlist_id, 800,
        "the lowest-id feature variant is the deterministic pick among equals"
    );
    assert_eq!(
        titles.last().unwrap().playlist_id,
        703,
        "the smaller body subset ranks below the whole feature family"
    );
}

/// Issue #45 (SM3 topology, opposite of Alita): the real chaptered feature
/// 00001 is the SUBSET; the decoy 00245 = [bumper][feature][outro] is the
/// SUPERSET. Because the subset IS a complete feature presentation (real
/// chapter table), the bumper limb still fires and the wrapper stays demoted.
#[test]
fn bumper_wrapper_with_chaptered_subset_still_demoted() {
    let wrapper = bd_title(
        "00245.mpls",
        245,
        8350.0,
        78_000_000_000,
        &["00339", "00001", "00336"],
    );
    // 0.98 of the wrapper's size (bumper limb) and a full chapter table.
    let feature = bd_title_chaptered("00001.mpls", 1, 8038.0, 76_500_000_000, &["00001"], 24);
    let capacity = 88_000_000_000u64;

    let ranks = rank_titles(&[wrapper.clone(), feature.clone()], None, None);
    assert!(
        ranks[0].composite,
        "a bumper wrapper of a CHAPTERED feature subset is still a composite"
    );
    assert!(
        !ranks[1].composite,
        "the chaptered feature subset is standalone"
    );

    let mut titles = vec![wrapper, feature];
    sort_main_feature(&mut titles, capacity, None, None);
    assert_eq!(
        titles[0].playlist_id, 1,
        "the chaptered feature wins; its bumper wrapper is demoted"
    );
}

/// Issue #45: when the bumper-size subset carries NO chapter table it is not
/// a complete feature, so the bumper limb does not fire and the SUPERSET is
/// kept — the exact mechanism that saves Alita's 00800 over its body 00703.
#[test]
fn un_chaptered_bumper_subset_keeps_superset() {
    // Superset feature, chaptered.
    let superset = bd_title_chaptered(
        "00800.mpls",
        800,
        7317.0,
        58_610_000_000,
        &["00687", "00688", "00674", "00689"],
        30,
    );
    // Subset: 0.97 of the superset's size (bumper limb size), but NO chapters.
    let subset = bd_title("00703.mpls", 703, 6951.0, 56_880_000_000, &["00688"]);
    assert!(
        subset.chapters.is_empty(),
        "the body subset carries no marks"
    );
    let capacity = 88_000_000_000u64;

    let ranks = rank_titles(&[superset.clone(), subset.clone()], None, None);
    assert!(
        !ranks[0].composite,
        "an un-chaptered bumper-size subset must not demote its superset"
    );

    let mut titles = vec![subset, superset];
    sort_main_feature(&mut titles, capacity, None, None);
    assert_eq!(
        titles[0].playlist_id, 800,
        "the superset feature is kept, not the un-chaptered body subset"
    );
}

/// The disc's own authoring-designated feature wins even when it is NOT the
/// longest/largest title — a size-independent signal a decoy cannot forge.
#[test]
fn main_feature_order_honours_authoring_hint() {
    let hint = FeaturePlaylistHint {
        playlist_id: Some(222),
        filename: Some("00222.mpls".into()),
    };
    let authored = bd_title("00222.mpls", 222, 6000.0, 40_000_000_000, &["00222"]);
    let generic = bd_title("00001.mpls", 1, 8000.0, 80_000_000_000, &["00001"]);
    let capacity = 100_000_000_000u64;

    // No hint: the larger generic title wins on size.
    let mut no_hint = vec![authored.clone(), generic.clone()];
    sort_main_feature(&mut no_hint, capacity, None, None);
    assert_eq!(
        no_hint[0].playlist_id, 1,
        "without a hint the larger generic title wins"
    );

    // With the hint: the authored feature wins outright despite being smaller.
    let mut titles = vec![generic, authored];
    sort_main_feature(&mut titles, capacity, Some(&hint), None);
    assert_eq!(
        titles[0].playlist_id, 222,
        "the authoring hint promotes the designated feature above the larger title"
    );
}

// The disc's own HDMV navigation pick (nav_feature, resolved by bdnav
// playing First-Play) wins outright — above the authoring hint and
// physical size order — when the nav-resolved title has video.
#[test]
fn nav_feature_promotes_navigated_title_over_larger() {
    let navigated = bd_title("00222.mpls", 222, 6000.0, 40_000_000_000, &["00222"]);
    let generic = bd_title("00001.mpls", 1, 8000.0, 80_000_000_000, &["00001"]);
    let capacity = 100_000_000_000u64;

    // Nav resolves 222 → it wins despite the generic title being larger/longer.
    let mut titles = vec![generic.clone(), navigated.clone()];
    sort_main_feature(&mut titles, capacity, None, Some(222));
    assert_eq!(
        titles[0].playlist_id, 222,
        "the disc's own navigation pick wins outright"
    );

    // Sanity: without a nav result, the larger generic title wins.
    let mut titles = vec![generic, navigated];
    sort_main_feature(&mut titles, capacity, None, None);
    assert_eq!(titles[0].playlist_id, 1);
}

/// A nav result pointing at a STREAMLESS title is ignored (the `nav-feature`
/// key is video-gated exactly like the authoring hint), so a mis-resolve can
/// never select a decoy; selection falls through to the normal order.
#[test]
fn nav_feature_ignored_when_target_is_streamless() {
    // The SM3-shaped decoy: streamless wrapper composite of the feature's clip.
    let streamless = bd_title_no_stn_video(
        "00245.mpls",
        245,
        8350.0,
        78_000_000_000,
        &["00339", "00001", "00336"],
    );
    // The wrapped feature carries the real chapter table (issue #45), so the
    // streamless wrapper 00245 is detected as a composite and demoted.
    let feature = bd_title_chaptered("00001.mpls", 1, 8000.0, 76_000_000_000, &["00001"], 12);
    let capacity = 88_000_000_000u64;

    let mut titles = vec![streamless, feature];
    // Nav (wrongly) points at the streamless 245 — must be ignored.
    sort_main_feature(&mut titles, capacity, None, Some(245));
    assert_eq!(
        titles[0].playlist_id, 1,
        "a streamless nav target is ignored (video-gated), so the real feature wins"
    );
}

// Regression: the disc navigates to a Dolby-Vision seamless-branch
// playlist (tiny payload, real video) beside a 91.5 GB feature. Nav pick
// must ALSO clear the payload floor, falling through to size ranking.
#[test]
fn nav_feature_ignored_when_target_is_a_low_payload_branch() {
    let branch = bd_title("00001.mpls", 1, 7500.0, 400_000_000, &["b01", "b02", "b03"]);
    let feature = bd_title("00002.mpls", 2, 7680.0, 91_500_000_000, &["00002"]);
    let capacity = 100_000_000_000u64;

    assert!(
        branch.has_probable_video(),
        "the DV branch has video streams (only its payload is tiny)"
    );
    let mut titles = vec![branch, feature];
    // Nav resolves the branch (1) like a real player — must be payload-gated.
    sort_main_feature(&mut titles, capacity, None, Some(1));
    assert_eq!(
        titles[0].playlist_id, 2,
        "the 91.5 GB feature wins; the 0.4 GB nav-picked branch is not a rip target"
    );
}

/// A hint pointing at a STREAMLESS entry must not resurrect the decoy bug:
/// the authoring preference requires the designated title to have real video
/// streams, and a clip-less streamless title fails the `has-video` floor too.
#[test]
fn authoring_hint_never_promotes_a_streamless_title() {
    let hint = FeaturePlaylistHint {
        playlist_id: Some(245),
        filename: None,
    };
    let mut streamless = DiscTitle::empty();
    streamless.playlist = "00245.mpls".into();
    streamless.playlist_id = 245;
    streamless.duration_secs = 9000.0;
    streamless.size_bytes = 90_000_000_000;
    let feature = bd_title("00001.mpls", 1, 8000.0, 76_000_000_000, &["00001"]);
    let capacity = 100_000_000_000u64;

    let mut titles = vec![streamless, feature];
    sort_main_feature(&mut titles, capacity, Some(&hint), None);
    assert_eq!(
        titles[0].playlist_id, 1,
        "a hint at a streamless title must not override the has-video floor"
    );
}

/// Audit T4: an authoring hint pointing at a SHORT video branch/trailer must
/// not override the real feature — the hint is corroborated by duration.
#[test]
fn authoring_hint_not_honoured_for_short_branch() {
    let hint = FeaturePlaylistHint {
        playlist_id: Some(250),
        filename: None,
    };
    let feature = bd_title("00001.mpls", 1, 8038.4, 76_000_000_000, &["00001"]);
    let branch = bd_title("00250.mpls", 250, 561.0, 9_000_000_000, &["00250"]);
    let capacity = 100_000_000_000u64;

    let mut titles = vec![branch, feature];
    sort_main_feature(&mut titles, capacity, Some(&hint), None);
    assert_eq!(
        titles[0].playlist_id, 1,
        "a hint at a 9-minute branch must not beat the 2h13m feature"
    );
}

// A hint needs a real share of the feature's payload, however long the branch runs.
#[test]
fn authoring_hint_not_honoured_for_a_tiny_payload() {
    let hint = FeaturePlaylistHint {
        playlist_id: Some(250),
        filename: None,
    };
    let honoured = |size: u64| {
        let feature = bd_title("00001.mpls", 1, 8038.4, 76_000_000_000, &["00001"]);
        let branch = bd_title("00250.mpls", 250, 5_000.0, size, &["00250"]);
        rank_titles(&[branch, feature], Some(&hint), None)[0].authoring
    };
    assert!(!honoured(5_000_000_000));
    assert!(honoured(9_000_000_000));
}

// A trailer reusing one of the feature's clips is too small to make the feature a wrapper.
#[test]
fn a_small_subset_trailer_does_not_make_the_feature_composite() {
    let feature = bd_title("00001.mpls", 1, 7320.0, 57_200_000_000, &["00001", "00002"]);
    let trailer = bd_title("00002.mpls", 2, 120.0, 5_000_000_000, &["00001"]);
    let ranks = rank_titles(&[feature.clone(), trailer.clone()], None, None);
    assert!(!ranks[0].composite);
    let mut titles = vec![trailer, feature];
    sort_main_feature(&mut titles, 100_000_000_000, None, None);
    assert_eq!(titles[0].playlist_id, 1);
}

/// Audit T6: a REAL feature whose first PlayItem is a non-video bumper
/// (so its first-PlayItem STN reports v=0) must NOT be disqualified — the
/// permissive `has-video` floor keeps it, and the smaller bonus does not win.
#[test]
fn feature_with_non_video_first_playitem_not_disqualified() {
    let feature =
        bd_title_no_stn_video("00001.mpls", 1, 8038.4, 76_000_000_000, &["00339", "00001"]);
    let bonus = bd_title("00050.mpls", 50, 600.0, 5_000_000_000, &["00050"]);
    let capacity = 88_000_000_000u64;

    assert!(
        !feature.has_video() && feature.has_probable_video(),
        "the bumper-lead feature has no first-PlayItem video but IS probable video"
    );
    let mut titles = vec![bonus, feature];
    sort_main_feature(&mut titles, capacity, None, None);
    assert_eq!(
        titles[0].playlist_id, 1,
        "the bumper-lead feature is selected, not the small bonus"
    );
}

// Audit T7: when every title is streamless, the pick is still
// deterministic (largest) and the sort/image_crack_extents/diag pick
// all name the same title (audit R9 single-source-of-truth).
#[test]
fn all_streamless_fallback_is_deterministic_and_consistent() {
    let mut a = DiscTitle::empty();
    a.playlist = "00010.mpls".into();
    a.playlist_id = 10;
    a.duration_secs = 600.0;
    a.size_bytes = 500_000_000;
    a.extents = vec![extent(10, 100)];
    let mut b = DiscTitle::empty();
    b.playlist = "00020.mpls".into();
    b.playlist_id = 20;
    b.duration_secs = 400.0;
    b.size_bytes = 300_000_000;
    b.extents = vec![extent(200, 50)];
    let capacity = 50_000_000_000u64;

    let mut titles = vec![b, a];
    sort_main_feature(&mut titles, capacity, None, None);
    assert_eq!(
        titles[0].playlist_id, 10,
        "the largest title is the deterministic fallback pick"
    );
    // image_crack_extents must agree with titles[0] (R9).
    assert_eq!(
        image_crack_extents(&titles),
        titles[0].extents.as_slice(),
        "image-crack extents must be the selected title's (single source of truth)"
    );
}

/// Equal-clip TWINS (seamless-branching siblings) are NOT composites — a
/// composite requires a PROPER subset — so both stay eligible and the
/// physical tiebreak (here size) decides.
#[test]
fn equal_clip_twins_are_not_composite() {
    let t0 = bd_title("00800.mpls", 800, 7200.0, 57_000_000_000, &["00001"]);
    let t1 = bd_title("00801.mpls", 801, 7200.0, 56_000_000_000, &["00001"]);
    let ranks = rank_titles(&[t0, t1], None, None);
    assert!(
        !ranks[0].composite && !ranks[1].composite,
        "identical-clip twins must not be flagged composite"
    );
}

/// A video-only title (no audio tracks) is a valid feature — the gate keys
/// on video, not audio — so it is not disqualified.
#[test]
fn video_only_title_is_probable_video() {
    let t = bd_title("00001.mpls", 1, 7200.0, 60_000_000_000, &["00001"]);
    assert!(t.video_streams().next().is_some());
    assert!(t.streams.iter().all(|s| !matches!(s, Stream::Audio(_))));
    assert!(t.has_probable_video());
}

// ── canonical_title_order: the capacity gate is STRICTLY greater-than ──
// The gate is size_bytes <= capacity_bytes: a title whose size EXACTLY
// equals capacity is REAL and must outrank an oversize composite.
#[test]
fn canonical_order_capacity_gate_admits_a_title_that_exactly_fills_the_disc() {
    use std::cmp::Ordering;
    const CAP: u64 = 50_000_000_000;
    // Exactly fills the disc — physically possible, therefore real.
    let exact = title_with("00800.mpls", 7_200.0, CAP, 1);
    // Twice the disc: cannot exist unless clips are double-counted.
    let huge = title_with("00020.mpls", 15_000.0, CAP * 2, 253);
    // A smaller real title.
    let smaller = title_with("00200.mpls", 3_600.0, CAP / 2, 1);

    // exact (real) before huge (composite), whichever way round it is asked.
    assert_eq!(
        canonical_title_order(&exact, &huge, CAP),
        Ordering::Less,
        "a title that exactly fills the disc is real and outranks the oversize composite"
    );
    assert_eq!(
        canonical_title_order(&huge, &exact, CAP),
        Ordering::Greater,
        "the oversize composite is demoted behind the exactly-fitting real title"
    );
    // Both real: the LARGER real title wins. `exact` is the larger, so it
    // must still be treated as real when it is the RIGHT-hand argument.
    assert_eq!(
        canonical_title_order(&smaller, &exact, CAP),
        Ordering::Greater,
        "the exactly-fitting title is real on the right-hand side too, and it is larger"
    );
    assert_eq!(canonical_title_order(&exact, &smaller, CAP), Ordering::Less);
}

// capacity_bytes == 0 means UNKNOWN (READ CAPACITY failed): a literal
// gate reading inverts on 0, wrongly letting an empty title win
// titles[0]. The gate must be INERT when capacity is unknown.
#[test]
fn canonical_order_unknown_capacity_does_not_demote_every_real_title() {
    const UNKNOWN: u64 = 0; // READ CAPACITY failed
    let feature = title_with("00800.mpls", 7_320.0, 57_200_000_000, 1);
    // A playlist whose CLPI files are missing/unparseable: no declared size.
    let sizeless = title_with("00001.mpls", 120.0, 0, 1);
    let mut titles = [sizeless, feature];
    titles.sort_by(|a, b| canonical_title_order(a, b, UNKNOWN));
    assert_eq!(
        titles[0].playlist, "00800.mpls",
        "with an UNKNOWN capacity the real feature must still sort first; \
             a size-0 title must not be promoted ahead of it"
    );
    assert_eq!(titles[1].playlist, "00001.mpls");
}

// Control: making the gate inert on UNKNOWN capacity must not make it
// dead — with a KNOWN capacity an oversize composite is still demoted.
#[test]
fn canonical_order_known_capacity_still_demotes_a_genuinely_oversize_title() {
    use std::cmp::Ordering;
    const CAP: u64 = 58_500_000_000;
    let composite = title_with("00020.mpls", 15_180.0, 92_400_000_000, 253);
    let real = title_with("00800.mpls", 7_320.0, 57_200_000_000, 1);
    assert_eq!(
        canonical_title_order(&real, &composite, CAP),
        Ordering::Less,
        "a known capacity must still demote the oversize composite"
    );
    assert_eq!(
        canonical_title_order(&composite, &real, CAP),
        Ordering::Greater,
        "…in either argument order"
    );
}

/// A title carrying the given audio tracks, with size and duration fixed so
/// every comparison below falls through to the audio-richness tiebreak.
fn title_with_audio(audio: &[(Codec, AudioChannels)]) -> DiscTitle {
    DiscTitle {
        size_bytes: 40_000_000_000,
        duration_secs: 7_200.0,
        streams: audio
            .iter()
            .enumerate()
            .map(|(i, &(codec, channels))| {
                Stream::Audio(AudioStream {
                    channels,
                    ..audio_stream(0x1100 + i as u16, codec)
                })
            })
            .collect(),
        ..DiscTitle::empty()
    }
}

// Equal-size/duration siblings are separated by audio richness (any
// lossless, best channel count, track count). Each assertion varies ONE
// component; the final pair is identical and must compare Equal.
#[test]
fn canonical_order_breaks_equal_size_ties_on_audio_richness() {
    use std::cmp::Ordering;
    const CAP: u64 = 50_000_000_000;

    // (1) lossless beats lossy at the same channel count and track count.
    let lossless = title_with_audio(&[(Codec::DtsHdMa, AudioChannels::Stereo)]);
    let lossy = title_with_audio(&[(Codec::Ac3, AudioChannels::Stereo)]);
    assert_eq!(
        canonical_title_order(&lossless, &lossy, CAP),
        Ordering::Less,
        "a lossless track outranks a lossy one"
    );
    assert_eq!(
        canonical_title_order(&lossy, &lossless, CAP),
        Ordering::Greater
    );

    // (2) more channels wins when both are lossy and single-track.
    let surround = title_with_audio(&[(Codec::Ac3, AudioChannels::Surround51)]);
    assert_eq!(
        canonical_title_order(&surround, &lossy, CAP),
        Ordering::Less,
        "5.1 outranks stereo at the same losslessness"
    );

    // (3) more tracks wins when losslessness and channel count are equal.
    let two_tracks = title_with_audio(&[
        (Codec::Ac3, AudioChannels::Stereo),
        (Codec::Ac3, AudioChannels::Stereo),
    ]);
    assert_eq!(
        canonical_title_order(&two_tracks, &lossy, CAP),
        Ordering::Less,
        "the title with more audio tracks is the richer one"
    );

    // (4) identical audio really is a tie.
    let same = title_with_audio(&[(Codec::Ac3, AudioChannels::Stereo)]);
    assert_eq!(
        canonical_title_order(&same, &lossy, CAP),
        Ordering::Equal,
        "identical titles must compare Equal — the tiebreak is a real comparison, not a constant"
    );
}

/// The scan's own sort breaks an equal-size, equal-duration tie on audio richness, before
/// extra video, extra subtitles and the playlist number.
#[test]
fn the_main_feature_sort_puts_the_richer_audio_first() {
    const CAP: u64 = 50_000_000_000;
    let named = |id: u16, audio: &[(Codec, AudioChannels)]| DiscTitle {
        playlist_id: id,
        ..title_with_audio(audio)
    };
    let mut stereo = named(1, &[(Codec::Ac3, AudioChannels::Stereo)]);
    for pid in [0x1200, 0x1201] {
        stereo
            .streams
            .push(Stream::Subtitle(subtitle_stream(pid, Codec::Pgs)));
    }
    let two_stereo = [(Codec::Ac3, AudioChannels::Stereo); 2];
    let mut titles = vec![
        stereo,
        named(2, &two_stereo),
        named(3, &[(Codec::Ac3, AudioChannels::Surround51)]),
        named(4, &[(Codec::DtsHdMa, AudioChannels::Stereo)]),
    ];
    sort_main_feature(&mut titles, CAP, None, None);
    let ids: Vec<u16> = titles.iter().map(|t| t.playlist_id).collect();
    assert_eq!(
        ids,
        [4, 3, 2, 1],
        "lossless, then channels, then track count"
    );
}

fn chaptered(dur: f64, marks: &[f64]) -> DiscTitle {
    DiscTitle {
        duration_secs: dur,
        chapters: marks
            .iter()
            .enumerate()
            .map(|(i, &t)| Chapter {
                time_secs: t,
                name: (i + 1).to_string(),
            })
            .collect(),
        ..bd_title("00800.mpls", 800, dur, 1, &["00001"])
    }
}

#[test]
fn a_complete_feature_has_a_chapter_table_spanning_half_its_runtime() {
    assert!(is_complete_feature_presentation(&chaptered(
        100.0,
        &[0.0, 50.0]
    )));
    assert!(is_complete_feature_presentation(&chaptered(
        100.0,
        &[10.0, 60.0, 99.0]
    )));
    // Span just under half the runtime.
    assert!(!is_complete_feature_presentation(&chaptered(
        100.0,
        &[0.0, 49.0]
    )));
    // Late clustered marks span nothing even though their times are large.
    assert!(!is_complete_feature_presentation(&chaptered(
        100.0,
        &[40.0, 50.0]
    )));
    // One mark, or none, is not a chapter table.
    assert!(!is_complete_feature_presentation(&chaptered(100.0, &[0.0])));
    assert!(!is_complete_feature_presentation(&chaptered(100.0, &[])));
    // No runtime: nothing to span.
    assert!(!is_complete_feature_presentation(&chaptered(
        0.0,
        &[0.0, 0.0]
    )));
}

// Only primary tracks count as audio richness, and DTS-HD High Resolution is lossy: neither a
// PiP commentary nor a DTS-HD HR track lifts a title over its twin.
#[test]
fn audio_richness_ignores_secondary_tracks_and_ranks_dts_hd_hr_as_lossy() {
    use std::cmp::Ordering;
    const CAP: u64 = 50_000_000_000;
    let main = [(Codec::Ac3, AudioChannels::Surround51)];
    let plain = title_with_audio(&main);
    let mut with_pip = title_with_audio(&main);
    let mut pip = title_with_audio(&[(Codec::DtsHdMa, AudioChannels::Surround71)])
        .streams
        .remove(0);
    if let Stream::Audio(a) = &mut pip {
        a.secondary = true;
    }
    with_pip.streams.push(pip);
    assert_eq!(
        canonical_title_order(&with_pip, &plain, CAP),
        Ordering::Equal
    );

    let hr = title_with_audio(&[(Codec::DtsHdHr, AudioChannels::Surround51)]);
    assert_eq!(canonical_title_order(&hr, &plain, CAP), Ordering::Equal);
    let lossless = title_with_audio(&[(Codec::DtsHdMa, AudioChannels::Stereo)]);
    assert_eq!(canonical_title_order(&lossless, &hr, CAP), Ordering::Less);
}

#[test]
fn a_multichannel_track_of_unknown_layout_outranks_stereo() {
    use std::cmp::Ordering;
    const CAP: u64 = 50_000_000_000;
    let order = |a: Codec, b: Codec| {
        canonical_title_order(
            &title_with_audio(&[(a, AudioChannels::Unknown)]),
            &title_with_audio(&[(b, AudioChannels::Stereo)]),
            CAP,
        )
    };
    assert_eq!(order(Codec::DtsHdMa, Codec::DtsHdMa), Ordering::Less);
    assert_eq!(order(Codec::Ac3Plus, Codec::Ac3), Ordering::Less);
    assert_eq!(order(Codec::TrueHd, Codec::TrueHd), Ordering::Less);
    assert_eq!(order(Codec::Ac3, Codec::Ac3), Ordering::Greater);
}
