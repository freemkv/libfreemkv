//! Title order: the canonical physical order and the main-feature choice on top of it.

use crate::{AudioChannels, AudioStream, Codec, DiscTitle};
use std::cmp::{Ordering, Reverse};
use std::collections::{BTreeSet, HashSet};
use udf::{SectorRead, UdfFs};

/// The canonical title order, highest priority first (derived `Ord` compares fields top to
/// bottom): [`sort_canonical`] sorts by it and [`canonical_title_order`] compares it.
#[derive(PartialEq, Eq, PartialOrd, Ord)]
struct CanonicalKey {
    // A title bigger than the whole disc plays clips more than once: below every real title.
    oversize: bool,
    // The film is physically the largest. Duration and clip count are not robust: a decoy
    // runs long but is tiny.
    size: Reverse<u64>,
    duration: Reverse<i64>,
    // Of titles of one size and length, one with full audio comes before one with stereo only.
    richness: Reverse<(u8, u8, usize)>,
    // What the audio does not tell: a Dolby Vision layer, another subtitle.
    video: Reverse<usize>,
    subtitles: Reverse<usize>,
    // Of titles that differ only in a logo, the lowest number.
    playlist_id: u16,
}

/// The main-feature order [`sort_main_feature`] sorts by and [`main_feature_order`] compares: nav,
/// authoring (both preferred), composite (demoted), plausible video (preferred), then the
/// canonical order.
type MainFeatureKey = (
    Reverse<bool>,
    Reverse<bool>,
    bool,
    Reverse<bool>,
    CanonicalKey,
);

/// What sets a title apart from the others of its disc, from [`rank_titles`], for
/// [`main_feature_order`].
#[derive(Debug, Clone, Copy, Default)]
pub struct TitleRank {
    /// The disc's own navigation, followed like a player, plays this title as the film.
    pub nav: bool,
    /// The disc's menus name this title as the film.
    pub authoring: bool,
    /// The title wraps another substantial title: a play-all, or a film with a bumper.
    pub composite: bool,
}

/// The playlist the disc's own authoring names as its main film, from a file of its menus.
/// Size and length can be faked to hide the film; this is what the menu plays. An unknown field
/// is `None`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct FeaturePlaylistHint {
    /// Playlist number (e.g. 222 for `00222.mpls`) when the authoring id parses.
    pub playlist_id: Option<u16>,
    /// Playlist filename (e.g. "00222.mpls") when derivable.
    pub filename: Option<String>,
}

impl FeaturePlaylistHint {
    /// Whether this hint names the playlist of a title, by number or by filename (in any case).
    pub fn matches(&self, title_playlist_id: u16, title_playlist: &str) -> bool {
        let named = |f: &String| f.eq_ignore_ascii_case(title_playlist);
        self.playlist_id == Some(title_playlist_id) || self.filename.as_ref().is_some_and(named)
    }

    /// Whether the hint carries no usable identity.
    pub fn is_empty(&self) -> bool {
        self.playlist_id.is_none() && self.filename.is_none()
    }

    /// Hint naming playlist `id` by number and canonical `NNNNN.mpls` filename.
    pub fn for_playlist(id: u16) -> Self {
        Self {
            playlist_id: Some(id),
            filename: Some(format!("{id:05}.mpls")),
        }
    }
}

// Each of these gates a decision of its own: that some are equal is chance.

// A title the navigation may pick runs at least this share of the longest that may be a film.
const NAV_CANDIDATE_MIN_DURATION_FRAC: f64 = 0.5;
// The same for a title that the menus name.
const AUTHORING_MIN_DURATION_FRAC: f64 = 0.5;
// Each of these has at least this share of the bytes of the largest title with video. So a long
// loop of small clips does not set the length, and a short branch of a film still counts.
const FEATURE_PAYLOAD_MIN_SIZE_FRAC: f64 = 0.10;
// A part with less than this share of a title's bytes does not make that title a wrapper.
const WRAPPER_MIN_SIZE_FRAC: f64 = 0.5;
// A part shorter than this share of the title is one of several that the title joins.
const SEAMLESS_SHORTER_CUT_DURATION_FRAC: f64 = 0.85;
// A part with at least this share of the title's bytes is all of it but a bumper.
const SEAMLESS_BUMPER_SIZE_FRAC: f64 = 0.90;
// A film's chapter table has at least this many marks, over at least this share of its time.
const MIN_FEATURE_CHAPTERS: usize = 2;
const CHAPTER_SPAN_MIN_FRAC: f64 = 0.5;
// Most title pairs times clips compared in one ranking, since a crafted disc could stall it. Past
// it no title is called a composite.
const COMPOSITE_SCAN_MAX_WORK: usize = 50_000_000;

// Whether the title has the chapter table of a whole film. The bare body of a film, which the real
// title joins to its opening and credits, has one mark or none.
fn is_complete_feature_presentation(t: &DiscTitle) -> bool {
    let (Some(first), Some(last)) = (t.chapters.first(), t.chapters.last()) else {
        return false;
    };
    t.chapters.len() >= MIN_FEATURE_CHAPTERS
        && t.duration_secs > 0.0
        && last.time_secs - first.time_secs >= CHAPTER_SPAN_MIN_FRAC * t.duration_secs
}

// Whether `whole`, which has every clip of `part` and more, only wraps it: a play-all of several
// parts, or a film with a bumper. A film does not wrap its own bare body.
fn wraps(whole: &DiscTitle, part: &DiscTitle) -> bool {
    let holds = |share: f64| part.size_bytes as f64 >= share * whole.size_bytes as f64;
    part.has_probable_video()
        && holds(WRAPPER_MIN_SIZE_FRAC)
        && (part.duration_secs < SEAMLESS_SHORTER_CUT_DURATION_FRAC * whole.duration_secs
            || (holds(SEAMLESS_BUMPER_SIZE_FRAC) && is_complete_feature_presentation(part)))
}

/// The physical order of titles, highest priority first, as diagnostic tokens: titles that
/// fit the disc (skipped at capacity 0, unknown) before virtual play-alls, then larger size,
/// longer duration, richer audio, more video streams, more subtitles, lower playlist id.
/// The base of [`main_feature_order`], which puts [`MAIN_FEATURE_ORDER_KEYS`] above it.
pub const CANONICAL_TITLE_ORDER_KEYS: &[&str] = &[
    "fits-disc",
    "largest-size",
    "longest",
    "richest-audio",
    "more-video",
    "more-subs",
    "lowest-playlist-id",
];

/// Compare two titles by [`CANONICAL_TITLE_ORDER_KEYS`], the order the scan sorts by.
pub fn canonical_title_order(a: &DiscTitle, b: &DiscTitle, capacity_bytes: u64) -> Ordering {
    canonical_key(a, capacity_bytes).cmp(&canonical_key(b, capacity_bytes))
}

/// Sorts titles by [`canonical_title_order`], so that the likely film comes first from the
/// titles' contents alone. `capacity_bytes` is the size of the disc, 0 if unknown.
pub fn sort_canonical(titles: &mut [DiscTitle], capacity_bytes: u64) {
    titles.sort_by_cached_key(|t| canonical_key(t, capacity_bytes));
}

// The fewest bytes of a title that may be the film.
fn film_floor(titles: &[DiscTitle]) -> f64 {
    let films = titles.iter().filter(|t| t.has_probable_video());
    FEATURE_PAYLOAD_MIN_SIZE_FRAC * films.map(|t| t.size_bytes).max().unwrap_or(0) as f64
}

// The running time of the longest title of `floor` bytes or more that may be a film, else 0.
fn longest_film(titles: &[DiscTitle], floor: f64) -> f64 {
    let films = titles
        .iter()
        .filter(|t| t.has_probable_video() && t.size_bytes as f64 >= floor);
    films.map(|t| t.duration_secs).fold(0.0, f64::max)
}

/// Follows a Blu-ray's own start-up navigation like a player, to the playlist it plays as the
/// film: one of `titles` with a video stream, at least a tenth of the largest title's bytes, and at
/// least half the length of the longest title that large. `None` for a disc whose menu is a Java
/// program.
pub fn first_play_bluray<R: SectorRead + ?Sized>(
    mut reader: &mut R,
    fs: &UdfFs,
    titles: &[DiscTitle],
) -> Option<u16> {
    let floor = film_floor(titles);
    let shortest = NAV_CANDIDATE_MIN_DURATION_FRAC * longest_film(titles, floor);
    let may_be_film = |t: &&DiscTitle| {
        t.has_video() && t.size_bytes as f64 >= floor && t.duration_secs >= shortest
    };
    let candidates: HashSet<u16> = titles
        .iter()
        .filter(may_be_film)
        .map(|t| t.playlist_id)
        .collect();
    menus::bluray::first_play(&mut reader, fs, |id| candidates.contains(&id))
}

// A float as an integer with the order of `f64::total_cmp`.
fn total_order(secs: f64) -> i64 {
    let bits = secs.to_bits() as i64;
    bits ^ (((bits >> 63) as u64) >> 1) as i64
}

// Capacity 0 is unknown: nothing is oversize.
fn canonical_key(t: &DiscTitle, capacity_bytes: u64) -> CanonicalKey {
    CanonicalKey {
        oversize: capacity_bytes > 0 && t.size_bytes > capacity_bytes,
        size: Reverse(t.size_bytes),
        duration: Reverse(total_order(t.duration_secs)),
        richness: Reverse(audio_richness(t)),
        video: Reverse(t.video_streams().count()),
        subtitles: Reverse(t.subtitle_streams().count()),
        playlist_id: t.playlist_id,
    }
}

fn main_feature_key(t: &DiscTitle, r: &TitleRank, capacity_bytes: u64) -> MainFeatureKey {
    (
        Reverse(r.nav),
        Reverse(r.authoring),
        r.composite,
        Reverse(t.has_probable_video()),
        canonical_key(t, capacity_bytes),
    )
}

/// The keys [`main_feature_order`] puts on top of [`CANONICAL_TITLE_ORDER_KEYS`], highest priority
/// first, as diagnostic tokens: the title the disc's navigation plays, the one its menus name, a
/// title on its own before one that wraps another, and one with plausible video
/// ([`DiscTitle::has_probable_video`]) before one without.
pub const MAIN_FEATURE_ORDER_KEYS: &[&str] = &[
    "nav-feature",
    "authoring-feature",
    "standalone",
    "has-video",
];

/// The [`TitleRank`] of every title, in the same order.
///
/// `nav` and `authoring` are only for a title with a video stream and at least a tenth of the
/// largest title's bytes; `authoring` also not for a composite, nor for a title that runs less
/// than half as long as the longest title of that size.
///
/// Title `P` is a composite when another title `Q` with plausible video has a non-empty clip set
/// that is a proper subset of `P`'s, holds at least half `P`'s declared size, and is either a much
/// shorter cut, or nearly `P`'s size and a complete feature itself: two or more chapter marks that
/// span at least half its runtime. The disc's capacity plays no part. With too many titles and
/// clips to compare, none is called a composite.
pub fn rank_titles(
    titles: &[DiscTitle],
    hint: Option<&FeaturePlaylistHint>,
    first_play: Option<u16>,
) -> Vec<TitleRank> {
    let clip_sets: Vec<BTreeSet<&str>> = titles
        .iter()
        .map(|t| t.clips.iter().map(|c| c.clip_id.as_str()).collect())
        .collect();
    let max_clips = clip_sets.iter().map(BTreeSet::len).max().unwrap_or(0);
    let pairs = titles.len().saturating_mul(titles.len());
    let scan_composites = pairs.saturating_mul(max_clips.max(1)) <= COMPOSITE_SCAN_MAX_WORK;
    if !scan_composites {
        tracing::warn!(
            target: "titles",
            titles = titles.len(),
            max_clips,
            "too many titles and clips to compare; a play-all is not told from a film"
        );
    }

    let floor = film_floor(titles);
    let shortest = AUTHORING_MIN_DURATION_FRAC * longest_film(titles, floor);
    titles
        .iter()
        .zip(&clip_sets)
        .map(|(p, clips)| {
            // The cheap checks go before the walk over the clips.
            let composite = scan_composites
                && p.size_bytes > 0
                && titles.iter().zip(&clip_sets).any(|(q, part)| {
                    !part.is_empty()
                        && part.len() < clips.len()
                        && wraps(p, q)
                        && part.is_subset(clips)
                });
            let eligible = p.has_video() && p.size_bytes as f64 >= floor;
            TitleRank {
                nav: eligible && first_play == Some(p.playlist_id),
                authoring: eligible
                    && !composite
                    && p.duration_secs >= shortest
                    && hint.is_some_and(|h| h.matches(p.playlist_id, &p.playlist)),
                composite,
            }
        })
        .collect()
}

/// Compares two titles, each with its [`TitleRank`], by [`MAIN_FEATURE_ORDER_KEYS`] and then
/// [`CANONICAL_TITLE_ORDER_KEYS`]: the main film comes first.
pub fn main_feature_order(
    a: &DiscTitle,
    b: &DiscTitle,
    capacity_bytes: u64,
    ra: &TitleRank,
    rb: &TitleRank,
) -> Ordering {
    main_feature_key(a, ra, capacity_bytes).cmp(&main_feature_key(b, rb, capacity_bytes))
}

/// Puts the main film first, by [`main_feature_order`]. `hint` and `first_play` (the title the
/// disc's own navigation starts, see [`first_play_bluray`]) outweigh size and length.
/// `capacity_bytes` is the size of the disc, 0 if unknown.
pub fn sort_main_feature(
    titles: &mut Vec<DiscTitle>,
    capacity_bytes: u64,
    hint: Option<&FeaturePlaylistHint>,
    first_play: Option<u16>,
) {
    let ranks = rank_titles(titles, hint, first_play);
    let mut decorated: Vec<(TitleRank, DiscTitle)> =
        ranks.into_iter().zip(std::mem::take(titles)).collect();
    decorated.sort_by_cached_key(|(r, t)| main_feature_key(t, r, capacity_bytes));
    *titles = decorated.into_iter().map(|(_, t)| t).collect();
}

// Of the primary audio tracks: any lossless one, the most channels, how many.
fn audio_richness(t: &DiscTitle) -> (u8, u8, usize) {
    let (mut lossless, mut channels, mut count) = (0u8, 0u8, 0usize);
    for a in t.audio_streams().filter(|a| !a.secondary) {
        count += 1;
        lossless |= u8::from(matches!(
            a.codec,
            Codec::TrueHd | Codec::DtsHdMa | Codec::Lpcm | Codec::Flac
        ));
        channels = channels.max(ranked_channels(a));
    }
    (lossless, channels, count)
}

// Channels a track ranks with. A playlist's "multichannel" (or combo) entry is reported as
// Unknown for these codecs: at least 5.1.
fn ranked_channels(a: &AudioStream) -> u8 {
    match (a.channels, a.codec) {
        (
            AudioChannels::Unknown,
            Codec::DtsHdMa | Codec::DtsHdHr | Codec::Ac3Plus | Codec::TrueHd,
        ) => 6,
        _ => a.channels.count(),
    }
}

#[cfg(test)]
#[path = "ranking_tests.rs"]
mod tests;
