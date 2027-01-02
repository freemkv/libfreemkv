use super::*;
use crate::test_util::{audio_stream, clip, subtitle_stream, video_stream};
use crate::testlog::capture;
use crate::{Chapter, Stream, VideoStream};
use udf::fixture::{MemDisc, dir, file_with, mount};

const MB: u64 = 1_000_000;
const GB: u64 = 1000 * MB;

/// A title with one video stream that plays `clips`.
fn film(id: u16, secs: f64, mb: u64, clips: &[&str]) -> DiscTitle {
    DiscTitle {
        playlist: format!("{id:05}.mpls"),
        playlist_id: id,
        duration_secs: secs,
        size_bytes: mb * MB,
        clips: clips.iter().map(|id| clip(id, 0, 1)).collect(),
        streams: vec![Stream::Video(video_stream(0x1011, Codec::Hevc))],
        ..DiscTitle::empty()
    }
}

/// A [`film`] of `count` clips.
fn film_of(count: usize, id: u16, secs: f64, mb: u64) -> DiscTitle {
    let clips: Vec<String> = (0..count).map(|i| format!("{i:05}")).collect();
    let clips: Vec<&str> = clips.iter().map(String::as_str).collect();
    film(id, secs, mb, &clips)
}

fn with_marks(title: DiscTitle, marks: impl IntoIterator<Item = f64>) -> DiscTitle {
    let chapter = |time_secs| Chapter {
        time_secs,
        name: String::new(),
    };
    DiscTitle {
        chapters: marks.into_iter().map(chapter).collect(),
        ..title
    }
}

/// `title` with the chapter table of a whole film: `count` marks from its start to its end.
fn chaptered(count: u32, title: DiscTitle) -> DiscTitle {
    let step = title.duration_secs / f64::from(count - 1);
    with_marks(title, (0..count).map(|i| f64::from(i) * step))
}

/// `title` as the scan gives one whose first clip has no video.
fn streamless(title: DiscTitle) -> DiscTitle {
    DiscTitle {
        streams: Vec::new(),
        ..title
    }
}

fn hint(id: u16) -> FeaturePlaylistHint {
    FeaturePlaylistHint {
        playlist_id: Some(id),
        filename: None,
    }
}

/// The playlists in the order of [`sort_main_feature`].
fn sorted(
    mut titles: Vec<DiscTitle>,
    capacity: u64,
    hinted: Option<u16>,
    nav: Option<u16>,
) -> Vec<u16> {
    sort_main_feature(&mut titles, capacity, hinted.map(hint).as_ref(), nav);
    titles.iter().map(|t| t.playlist_id).collect()
}

fn composites(titles: &[DiscTitle]) -> Vec<bool> {
    let ranks = rank_titles(titles, None, None);
    ranks.iter().map(|r| r.composite).collect()
}

/// Every title of `best_first` comes before all that follow it, whichever way it is asked.
fn assert_canonical(capacity: u64, best_first: &[DiscTitle]) {
    for (i, a) in best_first.iter().enumerate() {
        for b in &best_first[i + 1..] {
            let (x, y) = (a.playlist_id, b.playlist_id);
            let order = |a, b| canonical_title_order(a, b, capacity);
            assert_eq!(order(a, b), Ordering::Less, "{x} before {y}");
            assert_eq!(order(b, a), Ordering::Greater, "{y} after {x}");
        }
    }
}

// Neither length nor the number of clips makes a film.
#[test]
fn the_largest_title_that_fits_the_disc_comes_first() {
    // A branching UHD disc: its play-all counts shared clips again and is bigger than the disc.
    let film_and_play_all = [
        film_of(1, 800, 7320.0, 57_200),
        film_of(253, 20, 15_180.0, 92_400),
    ];
    assert_canonical(58_500 * MB, &film_and_play_all);
    // A film, an extra and a menu, on a Blu-ray and on a DVD.
    let bluray = [
        film_of(1, 800, 7320.0, 55_000),
        film_of(1, 200, 1800.0, 2000),
        film_of(1, 100, 600.0, 500),
    ];
    assert_canonical(60 * GB, &bluray);
    let dvd = [
        film_of(1, 2, 6540.0, 6300),
        film_of(1, 3, 900.0, 800),
        film_of(1, 1, 120.0, 200),
    ];
    assert_canonical(7900 * MB, &dvd);
    // A decoy that plays small clips again and again, for an hour and a half.
    let with_decoy = [
        film_of(11, 3, 7860.0, 57_000),
        film_of(1, 2, 600.0, 1200),
        film_of(91, 1, 5460.0, 400),
    ];
    assert_canonical(66 * GB, &with_decoy);
    // Of one size, the longer.
    let same_size = [film_of(1, 2, 7200.5, 50_000), film_of(1, 1, 7200.0, 50_000)];
    assert_canonical(66 * GB, &same_size);
}

#[test]
fn a_title_that_exactly_fills_the_disc_fits_it() {
    let titles = [
        film_of(1, 800, 7200.0, 50_000),
        film_of(1, 200, 3600.0, 25_000),
        film_of(253, 20, 15_000.0, 100_000),
    ];
    assert_canonical(50 * GB, &titles);
}

// At capacity 0 no title is too big; above all a title without a size does not win.
#[test]
fn an_unknown_capacity_demotes_no_title() {
    let titles = [film_of(1, 800, 7320.0, 57_200), film_of(1, 1, 120.0, 0)];
    assert_canonical(0, &titles);
}

// Titles of one size, length and audio differ by a Dolby Vision layer or a subtitle, then by
// their number.
#[test]
fn of_equal_titles_the_one_with_more_streams_comes_first() {
    let plain = |id| film_of(1, id, 8000.0, 57_000);
    let mut more_video = plain(801);
    more_video.streams.push(Stream::Video(VideoStream {
        secondary: true,
        ..video_stream(0x1015, Codec::Hevc)
    }));
    let mut more_subtitles = plain(802);
    let subtitle = subtitle_stream(0x12A4, Codec::Pgs);
    more_subtitles.streams.push(Stream::Subtitle(subtitle));
    assert_canonical(
        100 * GB,
        &[more_video, more_subtitles, plain(40), plain(41)],
    );
    assert_eq!(
        CANONICAL_TITLE_ORDER_KEYS.last(),
        Some(&"lowest-playlist-id")
    );
}

/// A title with these audio tracks, in size and length like any other of these.
fn with_audio(id: u16, audio: &[(Codec, AudioChannels)]) -> DiscTitle {
    let track = |&(codec, channels)| {
        Stream::Audio(AudioStream {
            channels,
            ..audio_stream(0x1100, codec)
        })
    };
    DiscTitle {
        streams: audio.iter().map(track).collect(),
        ..film_of(1, id, 7200.0, 40_000)
    }
}

/// Lossless, then channels, then the number of tracks, and only then subtitles and the number.
#[test]
fn of_equal_titles_the_one_with_richer_audio_comes_first() {
    use AudioChannels::{Stereo, Surround51};
    let mut stereo = with_audio(1, &[(Codec::Ac3, Stereo)]);
    for pid in [0x1200, 0x1201] {
        let subtitle = subtitle_stream(pid, Codec::Pgs);
        stereo.streams.push(Stream::Subtitle(subtitle));
    }
    let titles = [
        with_audio(4, &[(Codec::DtsHdMa, Stereo)]),
        with_audio(3, &[(Codec::Ac3, Surround51)]),
        with_audio(2, &[(Codec::Ac3, Stereo); 2]),
        stereo,
    ];
    assert_canonical(50 * GB, &titles);
    let worst_first: Vec<_> = titles.into_iter().rev().collect();
    assert_eq!(sorted(worst_first, 50 * GB, None, None), [4, 3, 2, 1]);
}

// A secondary track adds nothing, and DTS-HD High Resolution is lossy: these are equal.
#[test]
fn audio_richness_ignores_secondary_tracks_and_ranks_dts_hd_hr_as_lossy() {
    use AudioChannels::{Surround51, Surround71};
    let plain = with_audio(1, &[(Codec::Ac3, Surround51)]);
    let mut with_pip = with_audio(1, &[(Codec::Ac3, Surround51), (Codec::DtsHdMa, Surround71)]);
    if let Some(Stream::Audio(pip)) = with_pip.streams.last_mut() {
        pip.secondary = true;
    }
    let hr = with_audio(1, &[(Codec::DtsHdHr, Surround51)]);
    for other in [&plain, &with_pip, &hr] {
        assert_eq!(canonical_title_order(other, &plain, 0), Ordering::Equal);
    }
}

#[test]
fn a_multichannel_track_of_unknown_layout_outranks_stereo() {
    for (codec, stereo, want) in [
        (Codec::DtsHdMa, Codec::DtsHdMa, Ordering::Less),
        (Codec::DtsHdHr, Codec::Ac3, Ordering::Less),
        (Codec::Ac3Plus, Codec::Ac3, Ordering::Less),
        (Codec::TrueHd, Codec::TrueHd, Ordering::Less),
        (Codec::Ac3, Codec::Ac3, Ordering::Greater),
    ] {
        let unknown = with_audio(1, &[(codec, AudioChannels::Unknown)]);
        let stereo = with_audio(1, &[(stereo, AudioChannels::Stereo)]);
        assert_eq!(canonical_title_order(&unknown, &stereo, 0), want, "{codec}");
        // Where it outranks stereo it counts as 5.1, no more and no less.
        let surround = with_audio(1, &[(codec, AudioChannels::Surround51)]);
        let order = canonical_title_order(&unknown, &surround, 0);
        let equal_or_less = if want.is_lt() {
            Ordering::Equal
        } else {
            Ordering::Greater
        };
        assert_eq!(order, equal_or_less, "{codec}");
    }
}

// A lossless stereo track comes before a lossy one with more channels.
#[test]
fn every_lossless_codec_outranks_more_channels() {
    for codec in [Codec::TrueHd, Codec::DtsHdMa, Codec::Lpcm, Codec::Flac] {
        let lossless = with_audio(2, &[(codec, AudioChannels::Stereo)]);
        let lossy = with_audio(1, &[(Codec::Ac3, AudioChannels::Surround51)]);
        assert_canonical(0, &[lossless, lossy]);
    }
}

// The rank flags outrank every physical key, in this order: the disc's own navigation, the
// authoring hint, then standalone before composite.
#[test]
fn main_feature_order_ranks_nav_then_authoring_then_standalone() {
    let (yes, no) = (true, false);
    let best_first = [
        (yes, yes, no),
        (yes, yes, yes),
        (yes, no, no),
        (yes, no, yes),
        (no, yes, no),
        (no, yes, yes),
        (no, no, no),
        (no, no, yes),
    ]
    .map(|(nav, authoring, composite)| TitleRank {
        nav,
        authoring,
        composite,
    });
    // Every later title is larger and longer, so size alone would reverse the order.
    let title = |i: usize| film_of(1, i as u16, i as f64 * 600.0, i as u64 * 1000);
    let order = |a: usize, b: usize| {
        let (ra, rb) = (&best_first[a], &best_first[b]);
        main_feature_order(&title(a + 1), &title(b + 1), 50 * GB, ra, rb)
    };
    for a in 0..best_first.len() {
        for b in a + 1..best_first.len() {
            assert_eq!(order(a, b), Ordering::Less, "{a} before {b}");
            assert_eq!(order(b, a), Ordering::Greater, "{b} after {a}");
        }
    }
}

// Where the disc's navigation, its menus and its sizes each name another title, and where the
// navigation names a title that wraps a shorter complete cut.
#[test]
fn the_navigated_title_wins_over_the_hint_and_over_being_a_composite() {
    let three = |hinted, nav| {
        let titles = vec![
            film(800, 7000.0, 40_000, &["00001"]),
            film(801, 7200.0, 50_000, &["00002"]),
            film(802, 7300.0, 60_000, &["00003"]),
        ];
        sorted(titles, 88 * GB, hinted, nav)
    };
    assert_eq!(three(None, None), [802, 801, 800]);
    assert_eq!(three(Some(801), None), [801, 802, 800]);
    assert_eq!(three(None, Some(800)), [800, 802, 801]);
    assert_eq!(three(Some(801), Some(800)), [800, 801, 802]);

    let wrapper_and_cut = |hinted, nav| {
        let titles = vec![
            film(245, 8350.3, 78_427, &["00001", "00336"]),
            chaptered(12, film(1, 8038.4, 76_525, &["00001"])),
        ];
        assert_eq!(composites(&titles), [true, false]);
        sorted(titles, 88 * GB, hinted, nav)
    };
    assert_eq!(wrapper_and_cut(None, None), [1, 245]);
    // A hint never promotes a composite; the disc's own navigation does.
    assert_eq!(wrapper_and_cut(Some(245), None), [1, 245]);
    assert_eq!(wrapper_and_cut(Some(1), Some(245)), [245, 1]);
}

// A title without video streams or with little of the film's data is no film, whoever names it. A
// short one may be where the navigation goes, which looks at the length itself; a hint is not
// followed to it.
#[test]
fn nav_and_hint_are_followed_only_to_a_plausible_film() {
    let wrapper = film(245, 8350.0, 78_000, &["00339", "00001", "00336"]);
    for (named, nav, authoring) in [
        (streamless(film(245, 9000.0, 90_000, &[])), false, false),
        (streamless(wrapper), false, false),
        (film(245, 7500.0, 400, &["b01", "b02", "b03"]), false, false),
        (film(245, 5000.0, 5000, &["00250"]), false, false),
        (film(245, 5000.0, 9000, &["00250"]), true, true),
        (film(245, 561.0, 9000, &["00250"]), true, false),
        // A tenth of the bytes, and for a hint half of the time.
        (film(245, 5000.0, 7599, &["00250"]), false, false),
        (film(245, 4019.2, 7601, &["00250"]), true, true),
        (film(245, 4019.1, 7601, &["00250"]), true, false),
    ] {
        let real = chaptered(12, film(1, 8038.4, 76_000, &["00001"]));
        let case = format!("{} s, {} bytes", named.duration_secs, named.size_bytes);
        let titles = vec![named, real];
        let rank = rank_titles(&titles, Some(&hint(245)), Some(245))[0];
        assert_eq!((rank.nav, rank.authoring), (nav, authoring), "{case}");
        let first = |hinted, nav| sorted(titles.clone(), 100 * GB, hinted, nav)[0];
        assert_eq!(first(None, Some(245)), if nav { 245 } else { 1 }, "{case}");
        assert_eq!(
            first(Some(245), None),
            if authoring { 245 } else { 1 },
            "{case}"
        );
    }
}

// The first clip of the film is a bumper, so the scan lists no video for it.
#[test]
fn a_film_that_opens_with_a_clip_without_video_is_still_the_film() {
    let opened = streamless(film(1, 8038.4, 76_000, &["00339", "00001"]));
    let bonus = film(50, 600.0, 5000, &["00050"]);
    assert!(!opened.has_video() && opened.has_probable_video());
    assert_eq!(sorted(vec![bonus, opened], 88 * GB, None, None), [1, 50]);
}

// The first title is a composite when it only wraps the second.
#[test]
fn a_title_that_wraps_another_is_a_composite() {
    let parts = ["00800", "00801", "00802", "00803"];
    let play_all = film(99, 15_180.0, 92_400, &parts);
    let part = film(800, 7320.0, 57_200, &["00800"]);
    let bumpers = streamless(film(245, 8350.3, 78_427, &["00339", "00001", "00336"]));
    let wrapped = chaptered(12, film(1, 8038.4, 76_525, &["00001"]));
    // A film of seamless branches, and its bare body with one chapter mark or none.
    let branches = ["00687", "00688", "00674", "00689"];
    let branched = chaptered(37, film(800, 7317.0, 58_610, &branches));
    let body = film(703, 6951.0, 56_880, &["00688"]);
    let marked_body = with_marks(body.clone(), [0.0]);
    // A trailer made from a clip of the film is too small to count.
    let two_clips = film(1, 7320.0, 57_200, &["00001", "00002"]);
    let trailer = film(2, 120.0, 5000, &["00001"]);
    // Two titles of the same clips: neither is a part.
    let twins = [
        film(800, 7200.0, 57_000, &["00001"]),
        film(801, 7200.0, 56_000, &["00001"]),
    ];
    // Without a size nothing tells that the one holds the other.
    let sizeless = [
        film(99, 15_180.0, 0, &parts),
        film(800, 7320.0, 0, &["00800"]),
    ];
    for (titles, composite, order) in [
        ([play_all, part], true, [800, 99]),
        ([bumpers, wrapped], true, [1, 245]),
        ([branched.clone(), marked_body], false, [800, 703]),
        ([branched, body], false, [800, 703]),
        ([two_clips, trailer], false, [1, 2]),
        (twins, false, [800, 801]),
        (sizeless, false, [99, 800]),
    ] {
        assert_eq!(composites(&titles), [composite, false], "{order:?}");
        // At an unknown capacity the size of a play-all does not give it away.
        assert_eq!(sorted(titles.to_vec(), 0, None, None), order);
    }
}

// The title lasts 10,000 s and has 10,000 MB; its part is at, or just past, each limit.
#[test]
fn a_wrapped_part_has_its_share_of_time_and_size() {
    for (secs, mb, whole_film, composite) in [
        // A much shorter part, with half of the bytes.
        (8499.0, 5000, false, true),
        (8499.0, 4999, false, false),
        (8500.0, 5000, false, false),
        // All but a bumper, and only when it is a film itself.
        (8500.0, 9000, true, true),
        (8500.0, 8999, true, false),
        (8500.0, 9000, false, false),
    ] {
        let part = film(1, secs, mb, &["00001"]);
        let part = if whole_film {
            chaptered(12, part)
        } else {
            part
        };
        let titles = [film(99, 10_000.0, 10_000, &["00001", "00002"]), part];
        assert_eq!(composites(&titles), [composite, false], "{secs} s, {mb} MB");
    }
}

// Without a video stream, 2 GB and 5 minutes of clips are taken for a film.
#[test]
fn a_title_may_be_a_film_by_its_streams_or_by_its_size_and_length() {
    let (clips, none): (&[&str], &[&str]) = (&["00001"], &[]);
    assert!(film(1, 0.0, 0, &[]).has_probable_video());
    for (secs, mb, clips, want) in [
        (300.0, 2000, clips, true),
        (299.0, 2000, clips, false),
        (300.0, 1999, clips, false),
        (300.0, 2000, none, false),
    ] {
        let title = streamless(film(1, secs, mb, clips));
        assert_eq!(title.has_probable_video(), want, "{secs} s, {mb} MB");
    }
}

/// A Blu-ray whose start-up program plays these playlists one after the other.
fn disc_that_plays(playlists: &[u8]) -> (MemDisc, UdfFs) {
    let mut index = b"INDX0200".to_vec();
    index.extend_from_slice(&40u32.to_be_bytes());
    index.resize(44, 0);
    index.push(0x40); // First Play is program 0.
    index.resize(56, 0);
    index.push(0x80); // The menu is a Java program.
    index.resize(70, 0);
    let mut programs = b"MOBJ0200".to_vec();
    programs.resize(48, 0);
    programs.extend_from_slice(&[0, 1, 0, 0, 0, playlists.len() as u8]);
    for &id in playlists {
        programs.extend_from_slice(&[0x22, 0x80, 0, 0, 0, 0, 0, id, 0, 0, 0, 0]);
    }
    let files = vec![
        file_with("index.bdmv", 14, 500, index, true),
        file_with("MovieObject.bdmv", 15, 600, programs, true),
    ];
    mount(&dir("", 10, vec![], vec![dir("BDMV", 12, files, vec![])]))
}

// What the disc plays before its film is shorter than half of the longest title, has no video, or
// is not in the list.
#[test]
fn the_start_up_navigation_leads_to_the_first_title_that_may_be_the_film() {
    let first = |titles: &[DiscTitle]| {
        let (mut disc, fs) = disc_that_plays(&[10, 11, 12, 13, 14]);
        first_play_bluray(&mut disc, &fs, titles)
    };
    let mut titles = vec![
        film(14, 7200.0, 50_000, &["00014"]),
        film(13, 3600.0, 25_000, &["00013"]),
        streamless(film(12, 7200.0, 50_000, &["00012"])),
        film(11, 3599.0, 25_000, &["00011"]),
    ];
    assert_eq!(first(&titles), Some(13));
    assert_eq!(first(&titles[2..3]), None);
    // No running time is known.
    for t in &mut titles {
        t.duration_secs = 0.0;
    }
    assert_eq!(first(&titles), Some(11));
}

// A loop of small clips outlasts twice the film, and a decoy is larger than it.
#[test]
fn a_film_is_not_measured_by_a_long_but_small_title() {
    let titles = [
        film(12, 14_404.0, 200, &["00012"]),
        film(10, 6454.0, 40_000, &["00010"]),
        film(13, 6800.0, 45_000, &["00013"]),
    ];
    for (hinted, nav, want) in [
        (None, None, 13),
        (None, Some(10), 10),
        (Some(10), None, 10),
        // The loop is no film, whoever names it.
        (Some(12), Some(12), 13),
    ] {
        let first = sorted(titles.to_vec(), 100 * GB, hinted, nav)[0];
        assert_eq!(first, want, "hint {hinted:?}, navigation {nav:?}");
    }
}

#[test]
fn the_start_up_navigation_passes_over_small_titles() {
    let long_loop = || film(12, 14_404.0, 200, &["00012"]);
    let film_of_57_gb = || film(10, 7860.0, 57_000, &["00010"]);
    for (what, played, titles) in [
        (
            "a decoy, then the film",
            &[11, 10][..],
            vec![
                long_loop(),
                film(11, 5460.0, 400, &["00011"]),
                film_of_57_gb(),
            ],
        ),
        (
            "the loop, then the film",
            &[12, 10],
            vec![long_loop(), film_of_57_gb()],
        ),
        (
            "a film of less than half the loop",
            &[10],
            vec![
                long_loop(),
                film(10, 6454.0, 40_000, &["00010"]),
                film(13, 6800.0, 45_000, &["00013"]),
            ],
        ),
    ] {
        let (mut disc, fs) = disc_that_plays(played);
        let first = first_play_bluray(&mut disc, &fs, &titles);
        assert_eq!(first, Some(10), "{what}");
    }
}

// A wrapper goes below even an unrelated short extra.
#[test]
fn a_composite_goes_to_the_back() {
    let titles = vec![
        film(245, 8350.3, 78_427, &["00339", "00001", "00336"]),
        chaptered(12, film(1, 8038.4, 76_525, &["00001"])),
        film(248, 794.2, 60_000, &["00248"]),
    ];
    assert_eq!(sorted(titles, 88 * GB, None, None), [1, 248, 245]);
}

// Nine variants of one film that differ in the opening logo, and the body they share.
#[test]
fn of_a_family_of_variants_the_lowest_number_comes_first() {
    let variant = |id: u16| {
        let logo = format!("logo{id}");
        chaptered(37, film(id, 7317.0, 58_610, &[&logo, "00688"]))
    };
    let mut titles: Vec<DiscTitle> = (800..809).rev().map(variant).collect();
    titles.push(with_marks(film(703, 6951.0, 56_880, &["00688"]), [0.0]));
    assert_eq!(composites(&titles), [false; 10]);
    let want: Vec<u16> = (800..809).chain([703]).collect();
    assert_eq!(sorted(titles, 88 * GB, None, None), want);
}

// Past the budget (6000 titles squared, times two clips) the search for composites is skipped, and
// the log says so.
#[test]
fn composite_scan_is_work_bounded() {
    let mut titles = vec![
        film(245, 8350.0, 78_000, &["dead", "00001"]),
        chaptered(12, film(1, 8000.0, 76_000, &["00001"])),
    ];
    let first = |titles: &[DiscTitle]| {
        let (composites, events) = capture(|| composites(titles));
        let warnings = events.iter().filter(|e| e.level == tracing::Level::WARN);
        (composites[0], warnings.count())
    };
    assert_eq!(first(&titles), (true, 0));
    titles.extend((2..6000).map(|i| film(i, 100.0, 1, &["x"])));
    assert_eq!(first(&titles), (false, 1));
}

#[test]
fn a_complete_feature_has_a_chapter_table_spanning_half_its_runtime() {
    let cases: [(f64, &[f64], bool); 8] = [
        (100.0, &[0.0, 50.0], true),
        (100.0, &[10.0, 60.0, 99.0], true),
        // Just under half the time.
        (100.0, &[0.0, 49.0], false),
        // Many marks, all in the first fifth.
        (1000.0, &[0.0, 50.0, 100.0, 150.0, 200.0], false),
        // Late marks close together span nothing, though their times are large.
        (100.0, &[40.0, 50.0], false),
        // One mark, or none, is no chapter table.
        (100.0, &[0.0], false),
        (100.0, &[], false),
        // No running time: nothing to span.
        (0.0, &[0.0, 0.0], false),
    ];
    for (secs, marks, want) in cases {
        let title = with_marks(film(800, secs, 1, &["00001"]), marks.iter().copied());
        assert_eq!(is_complete_feature_presentation(&title), want, "{marks:?}");
    }
}
