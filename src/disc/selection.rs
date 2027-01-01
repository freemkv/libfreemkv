//! Selection evidence (authored content segments and episode-roster membership)
//! survives sorting and copying individual titles.

/// Membership in a verified authored standalone-program roster for Episodes mode.
/// Producer: the play-all partition (the longest title plays other titles' clips one after
/// the other, in order; on Blu-ray an out-point may differ by up to one second), on DVD and
/// Blu-ray, not navigation code. This is not a semantic TV classification: movie chapter
/// titles can have the same structure. The caller must choose Episodes from user intent or
/// TV metadata. `Unknown` means no roster was proven: Episodes must hold for review, not guess.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum EpisodeEvidence {
    #[default]
    Unknown,
    /// A verified producer must annotate EVERY scanned title with the same roster
    /// and total title count, including nonmembers. Partial or conflicting records
    /// require review. `roster` identifies the producer and authored source/table.
    Authored {
        roster: std::sync::Arc<str>,
        title_count: usize,
        /// Zero-based authored program order; `None` outside the roster. Exact
        /// presentation aliases share one ordinal; distinct programs occupy
        /// contiguous ordinals starting at zero.
        ordinal: Option<usize>,
    },
}

/// One authored span a title plays: `[start, end)` within an opaque `unit`, weighing
/// `end - start`. Each format backend describes its titles this way at scan, so callers
/// compare content without knowing the format. Units and scales compare only within one disc.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ContentSegment {
    pub unit: super::ClipId,
    pub start: u64,
    pub end: u64,
}

impl ContentSegment {
    /// Playlist items in play order: the clip and its in/out ticks. Empty unless every
    /// clip has an id and a positive span.
    pub fn from_clips(clips: &[super::Clip]) -> Vec<Self> {
        clips
            .iter()
            .map(|clip| {
                (!clip.clip_id.is_empty() && clip.in_time < clip.out_time).then(|| Self {
                    unit: clip.clip_id.clone(),
                    start: clip.in_time.into(),
                    end: clip.out_time.into(),
                })
            })
            .collect::<Option<_>>()
            .unwrap_or_default()
    }

    /// Authored cell extents in play order, as sector ranges in the disc's single address
    /// space (one unit). Empty unless every extent has sectors.
    pub fn from_cell_extents(extents: &[super::Extent]) -> Vec<Self> {
        extents
            .iter()
            .map(|extent| {
                let start = u64::from(extent.start_lba);
                (extent.sector_count > 0).then(|| Self {
                    unit: Default::default(),
                    start,
                    end: start + u64::from(extent.sector_count),
                })
            })
            .collect::<Option<_>>()
            .unwrap_or_default()
    }
}

/// Authored content segments and episode-roster membership, attached to stable title identity,
/// and, for a container source, what its track table declares.
/// It may gain fields: outside this crate, start from `Default` and set them.
///
/// ```
/// let mut evidence = libfreemkv::disc::TitleSelectionEvidence::default();
/// evidence.segments.clear();
/// ```
///
/// ```compile_fail
/// let evidence = libfreemkv::disc::TitleSelectionEvidence {
///     segments: Vec::new(),
///     episodes: Default::default(),
/// };
/// ```
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct TitleSelectionEvidence {
    /// Authored content in play order; empty when the backend cannot describe it exactly.
    pub segments: Vec<ContentSegment>,
    pub episodes: EpisodeEvidence,
    /// PIDs of tracks stored in this title that its own DVD track table leaves out: another
    /// version of the same video lists them (say, the other language's). They come after
    /// the title's own tracks of the same kind (audio before any subtitle) and say nothing
    /// about which version this is.
    pub unlisted: Vec<u16>,
    /// What a source container's own track table declares, by PID, for a remux to carry on.
    /// Empty for a disc.
    pub(crate) declared: Vec<DeclaredTrack>,
}

/// Facts of one container track that no public stream field holds.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct DeclaredTrack {
    pub(crate) pid: u16,
    /// Whether the track is flagged as a default one.
    pub(crate) default: bool,
    /// Coded size, when it is not the one the stream's `Resolution` stands for.
    pub(crate) pixels: Option<(u32, u32)>,
    /// Matroska FieldOrder of an interlaced video track.
    pub(crate) field_order: Option<u8>,
    /// Sampling rate (Hz) of an audio track whose `SampleRate` is unknown.
    pub(crate) sample_rate_hz: Option<u32>,
    /// Channel count of an audio track whose `AudioChannels` is unknown.
    pub(crate) channels: Option<u8>,
    /// The reader lists the track but reads none of its samples.
    pub(crate) unread: bool,
}

#[cfg(test)]
#[path = "selection_tests.rs"]
mod tests;
