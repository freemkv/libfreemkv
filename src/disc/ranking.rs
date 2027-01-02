//! Title order: the canonical physical order and the main-feature choice on top of it.

use super::{AudioChannels, AudioStream, Codec, Disc, DiscTitle, Stream};

/// The canonical title order, highest priority first (derived `Ord` compares fields top to
/// bottom): the scan sorts by it and `Disc::canonical_title_order` compares it.
#[derive(PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct CanonicalKey {
    // A title bigger than the whole disc is a "play-all" composite (its size double-counts
    // shared clips): below every real title.
    oversize: bool,
    // The main feature is physically the largest. Duration and clip count are not robust: a
    // decoy play-all runs long but is tiny. Validated on 23 discs.
    size: std::cmp::Reverse<u64>,
    duration: std::cmp::Reverse<TotalF64>,
    // Equal-size twins: a full-audio main over a stereo-only one.
    richness: std::cmp::Reverse<(u8, u8, usize)>,
    // Issue #45: what audio richness misses (Dolby Vision EL, an extra subtitle).
    video: std::cmp::Reverse<usize>,
    subtitles: std::cmp::Reverse<usize>,
    // Issue #45: among seamless siblings (same body, another logo) the lowest number.
    playlist_id: u16,
}

/// The main-feature order the scan sorts by and `Disc::main_feature_order` compares: nav,
/// authoring (both preferred), composite (demoted), plausible video (preferred), then the
/// canonical order.
type MainFeatureKey = (
    std::cmp::Reverse<bool>,
    std::cmp::Reverse<bool>,
    bool,
    std::cmp::Reverse<bool>,
    CanonicalKey,
);

/// An `f64` ordered by `total_cmp`, as the title comparators order durations.
struct TotalF64(f64);

impl PartialEq for TotalF64 {
    fn eq(&self, other: &Self) -> bool {
        self.0.total_cmp(&other.0).is_eq()
    }
}

impl Eq for TotalF64 {}

impl PartialOrd for TotalF64 {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for TotalF64 {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.0.total_cmp(&other.0)
    }
}

/// Per-title classification for [`Disc::main_feature_order`]. All three fields
/// are GLOBAL properties (they depend on the whole title list, not on a pairwise
/// comparison), so they are precomputed once by [`Disc::rank_titles`] and
/// threaded into the comparator.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct TitleRank {
    /// The disc's own HDMV navigation (played like a real player by the
    /// `crate::bdnav` VM) reaches this video-bearing title as the feature —
    /// the authoritative `nav-feature` signal, above `authoring`.
    pub nav: bool,
    /// The disc's authoring names this (video-bearing, non-composite,
    /// duration-corroborated) title as the feature.
    pub authoring: bool,
    /// This title is a play-all / wrapper composite of another substantial
    /// video title (see the `standalone` key in [`Disc::MAIN_FEATURE_ORDER_KEYS`]).
    pub composite: bool,
}

// Title-ranking heuristic thresholds. Each gates a DISTINCT decision — several share a value
// (0.5) by coincidence, so they are named and tuned separately.
/// Nav candidate: a real-video title qualifies only if it runs at least this
/// fraction of the longest probable-video title's duration.
pub(super) const NAV_CANDIDATE_MIN_DURATION_FRAC: f64 = 0.5;
/// Payload floor: a promoted title must hold at least this fraction of the
/// largest video-bearing title's byte size, else a tiny playback-valid branch
/// could win nav/authoring.
const FEATURE_PAYLOAD_MIN_SIZE_FRAC: f64 = 0.10;
/// Composite/wrapper gate: candidate wrapper Q must be at least this fraction of
/// the outer title P's byte size to count as a plausible wrapper.
const WRAPPER_MIN_SIZE_FRAC: f64 = 0.5;
/// Composite scan: most title pairs times clips one ranking may compare. Past it no title is
/// called a composite, since a crafted title list could stall the scan.
const COMPOSITE_SCAN_MAX_WORK: usize = 50_000_000;
/// Seamless-branch guard (issue #45): Q is a wrapper if it is a much SHORTER cut,
/// i.e. its duration is below this fraction of P's duration.
const SEAMLESS_SHORTER_CUT_DURATION_FRAC: f64 = 0.85;
/// Seamless-branch guard (issue #45): Q is a wrapper if it is nearly P's SIZE, i.e.
/// its byte size is at least this fraction of P's (a bumper, not a real branch).
const SEAMLESS_BUMPER_SIZE_FRAC: f64 = 0.90;
/// Authoring hint: honoured only when the title runs at least this fraction of the
/// longest probable-video title's duration.
const AUTHORING_MIN_DURATION_FRAC: f64 = 0.5;
/// Seamless-branch guard (issue #45): the minimum number of chapter marks a title
/// must carry to look like a COMPLETE feature presentation (a real feature has a
/// full chapter table; a bare body/branch subset carries one mark or none).
const MIN_FEATURE_CHAPTERS: usize = 2;
/// Seamless-branch guard (issue #45): a complete feature's chapter marks span at
/// least this fraction of its own runtime (start-to-last), distinguishing a real
/// chapter table from a couple of clustered marks.
const CHAPTER_SPAN_MIN_FRAC: f64 = 0.5;

/// Issue #45: does `q` look like a COMPLETE feature presentation — a real chapter table (≥
/// [`MIN_FEATURE_CHAPTERS`] marks) spanning ≥ [`CHAPTER_SPAN_MIN_FRAC`] of its runtime? A bare
/// body subset (Alita's 00703 = one mark) fails; a genuine feature (Alita's 00800 = 37 marks)
/// passes. Gates the composite bumper limb so a chaptered feature is not demoted below its own
/// un-chaptered body subset. This is the ABSOLUTE-threshold form; to switch to the RELATIVE
/// form (only if a hoard sweep finds an SM3-style decoy whose chaptered member is the SUPERSET)
/// replace the call site with `p.chapters.len() <= q.chapters.len()`.
pub(super) fn is_complete_feature_presentation(q: &DiscTitle) -> bool {
    q.chapters.len() >= MIN_FEATURE_CHAPTERS
        && q.duration_secs > 0.0
        && (q.chapters.last().map(|c| c.time_secs).unwrap_or(0.0)
            - q.chapters.first().map(|c| c.time_secs).unwrap_or(0.0))
            >= CHAPTER_SPAN_MIN_FRAC * q.duration_secs
}

impl Disc {
    /// The physical order of titles, highest priority first, as diagnostic tokens: titles that
    /// fit the disc (skipped at capacity 0, unknown) before virtual play-alls, then larger size,
    /// longer duration, richer audio, more video streams, more subtitles, lower playlist id.
    /// The base of [`Self::main_feature_order`], which puts [`Self::MAIN_FEATURE_ORDER_KEYS`]
    /// above it and gives `Disc::titles` its final order. Not a plain duration sort: a branching
    /// disc's play-all can report more than the disc holds.
    pub(crate) const CANONICAL_TITLE_ORDER_KEYS: &'static [&'static str] = &[
        "fits-disc",
        "largest-size",
        "longest",
        "richest-audio",
        "more-video",
        "more-subs",
        "lowest-playlist-id",
    ];

    /// Compare two titles by [`Self::CANONICAL_TITLE_ORDER_KEYS`], the order the scan sorts by.
    pub(crate) fn canonical_title_order(
        a: &DiscTitle,
        b: &DiscTitle,
        capacity_bytes: u64,
    ) -> std::cmp::Ordering {
        Self::canonical_key(a, capacity_bytes).cmp(&Self::canonical_key(b, capacity_bytes))
    }

    // The one definition of the canonical order, as a sort key: a sort computes each title's
    // audio richness and stream counts once. Capacity 0 is UNKNOWN: nothing is oversize.
    pub(super) fn canonical_key(t: &DiscTitle, capacity_bytes: u64) -> CanonicalKey {
        use std::cmp::Reverse;
        CanonicalKey {
            oversize: capacity_bytes > 0 && t.size_bytes > capacity_bytes,
            size: Reverse(t.size_bytes),
            duration: Reverse(TotalF64(t.duration_secs)),
            richness: Reverse(Self::audio_richness(t)),
            video: Reverse(t.video_streams().count()),
            subtitles: Reverse(t.subtitle_streams().count()),
            playlist_id: t.playlist_id,
        }
    }

    // The one definition of the main-feature order, as a sort key: the rank flags, video
    // plausibility, then the canonical key, each computed once per title.
    fn main_feature_key(t: &DiscTitle, r: &TitleRank, capacity_bytes: u64) -> MainFeatureKey {
        use std::cmp::Reverse;
        (
            Reverse(r.nav),
            Reverse(r.authoring),
            r.composite,
            Reverse(t.has_probable_video()),
            Self::canonical_key(t, capacity_bytes),
        )
    }

    /// The keys [`Self::main_feature_order`] layers ON TOP of
    /// [`Self::CANONICAL_TITLE_ORDER_KEYS`], highest priority first, as diagnostic tokens:
    /// `nav-feature` (disc's own HDMV nav pick, authoritative), `authoring-feature` (disc's
    /// menu-designated feature), `standalone` (demotes a play-all/wrapper COMPOSITE below the
    /// real title it wraps), `has-video` (demotes titles with no plausible video, see
    /// [`DiscTitle::has_probable_video`]). Kept beside the comparator.
    pub(crate) const MAIN_FEATURE_ORDER_KEYS: &'static [&'static str] = &[
        "nav-feature",
        "authoring-feature",
        "standalone",
        "has-video",
    ];

    /// The [`TitleRank`] of every title, in the same order. Title `P` is a composite when another
    /// title `Q` with plausible video has a non-empty clip set that is a proper subset of `P`'s,
    /// holds at least half `P`'s declared size, and `P` looks like a wrapper (issue #45): `Q` is a
    /// much shorter cut, or `Q` is nearly `P`'s size and a complete feature itself (two or more
    /// chapter marks spanning at least half its runtime). The disc's capacity plays no part. With
    /// too many titles and clips to compare, none is called a composite.
    pub(crate) fn rank_titles(
        titles: &[DiscTitle],
        hint: Option<&crate::labels::FeaturePlaylistHint>,
        nav_feature: Option<u16>,
    ) -> Vec<TitleRank> {
        let clip_sets: Vec<std::collections::BTreeSet<&str>> = titles
            .iter()
            .map(|t| t.clips.iter().map(|c| c.clip_id.as_str()).collect())
            .collect();
        let longest_video_dur = titles
            .iter()
            .filter(|t| t.has_probable_video())
            .map(|t| t.duration_secs)
            .fold(0.0_f64, f64::max);
        // Largest video-bearing title's byte size, a plausibility floor: a promoted
        // title must hold a meaningful fraction of it, else a tiny but playback-valid
        // seamless-branch playlist could win nav/authoring and get ripped instead.
        let max_video_size = titles
            .iter()
            .filter(|t| t.has_probable_video())
            .map(|t| t.size_bytes)
            .max()
            .unwrap_or(0);
        let carries_feature_payload = |t: &DiscTitle| {
            max_video_size == 0
                || t.size_bytes as f64 >= FEATURE_PAYLOAD_MIN_SIZE_FRAC * max_video_size as f64
        };
        // The composite scan below is O(n^2 * clip-set-size); title/clip counts are
        // untrusted, so a crafted image could stall it. Bound the total pair work;
        // above budget, skip composite classification and use has-video/canonical order.
        let max_clips = clip_sets.iter().map(|s| s.len()).max().unwrap_or(0);
        let composite_scan_ok = titles
            .len()
            .saturating_mul(titles.len())
            .saturating_mul(max_clips.max(1))
            <= COMPOSITE_SCAN_MAX_WORK;
        titles
            .iter()
            .enumerate()
            .map(|(i, p)| {
                let pi = &clip_sets[i];
                let composite = composite_scan_ok
                    && !pi.is_empty()
                    && p.size_bytes > 0
                    && titles.iter().enumerate().any(|(j, q)| {
                        j != i && {
                            let qj = &clip_sets[j];
                            // Cheap gates (length, video, size) before the O(len)
                            // `is_subset` traversal, so the expensive check runs
                            // only on genuinely plausible wrapper candidates.
                            !qj.is_empty()
                                && qj.len() < pi.len()
                                && q.has_probable_video()
                                && q.size_bytes as f64 >= WRAPPER_MIN_SIZE_FRAC * p.size_bytes as f64
                                // Seamless-branch guard (issue #45): wrapper only if Q is
                                // a much SHORTER cut (concat) OR nearly P's SIZE AND a
                                // complete feature (bumper) — see is_complete_feature_presentation.
                                && (q.duration_secs
                                    < SEAMLESS_SHORTER_CUT_DURATION_FRAC * p.duration_secs
                                    || (q.size_bytes as f64
                                        >= SEAMLESS_BUMPER_SIZE_FRAC * p.size_bytes as f64
                                        && is_complete_feature_presentation(q)))
                                && qj.is_subset(pi)
                        }
                    });
                // Authoring hint honoured only when the title has REAL video
                // (strict `has_video`, not `has_probable_video`), is NOT itself a
                // composite, and runs at least half the longest title (audit R4).
                let authoring = !composite
                    && hint.is_some_and(|h| h.matches(p.playlist_id, &p.playlist))
                    && p.has_video()
                    && (longest_video_dur <= 0.0
                        || p.duration_secs >= AUTHORING_MIN_DURATION_FRAC * longest_video_dur)
                    && carries_feature_payload(p);
                // Nav result is video- and payload-gated like the authoring hint,
                // so a streamless or low-byte branch/DV presentation cannot win
                // even if the disc's own navigation resolves to it.
                let nav = nav_feature == Some(p.playlist_id)
                    && p.has_video()
                    && carries_feature_payload(p);
                TitleRank {
                    nav,
                    authoring,
                    composite,
                }
            })
            .collect()
    }

    /// Pairwise order over titles for MAIN-FEATURE selection, given each title's
    /// precomputed [`TitleRank`]: the disc's own nav pick first, then the
    /// authoring-designated feature, then a standalone title ahead of any composite that wraps
    /// it, then plausible video ahead of none, then the physical [`Self::canonical_title_order`]
    /// keys. [`Self::sort_titles_by_main_feature`] drives it so `titles[0]` is
    /// the selected main feature.
    pub(crate) fn main_feature_order(
        a: &DiscTitle,
        b: &DiscTitle,
        capacity_bytes: u64,
        ra: &TitleRank,
        rb: &TitleRank,
    ) -> std::cmp::Ordering {
        Self::main_feature_key(a, ra, capacity_bytes).cmp(&Self::main_feature_key(
            b,
            rb,
            capacity_bytes,
        ))
    }

    /// Sort `titles` so `titles[0]` is the main feature: precompute the global
    /// [`TitleRank`]s, then order by [`Self::main_feature_order`]. Used by
    /// the scan (after labels, so the authoring hint is available) and by the
    /// selection tests.
    pub(crate) fn sort_titles_by_main_feature(
        titles: &mut Vec<DiscTitle>,
        capacity_bytes: u64,
        hint: Option<&crate::labels::FeaturePlaylistHint>,
        nav_feature: Option<u16>,
    ) {
        let ranks = Self::rank_titles(titles, hint, nav_feature);
        let mut decorated: Vec<(TitleRank, DiscTitle)> =
            ranks.into_iter().zip(std::mem::take(titles)).collect();
        decorated.sort_by_cached_key(|(r, t)| Self::main_feature_key(t, r, capacity_bytes));
        *titles = decorated.into_iter().map(|(_, t)| t).collect();
    }

    /// Audio-richness rank for `canonical_title_order`'s same-length tiebreak.
    /// Higher is better: `(any lossless track, best channel count, audio count)`.
    fn audio_richness(t: &DiscTitle) -> (u8, u8, usize) {
        let mut lossless = 0u8;
        let mut max_ch = 0u8;
        let mut count = 0usize;
        for s in &t.streams {
            if let Stream::Audio(a) = s
                && !a.secondary
            {
                count += 1;
                if matches!(
                    a.codec,
                    Codec::TrueHd | Codec::DtsHdMa | Codec::Lpcm | Codec::Flac
                ) {
                    lossless = 1;
                }
                max_ch = max_ch.max(Self::ranked_channels(a));
            }
        }
        (lossless, max_ch, count)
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
}
