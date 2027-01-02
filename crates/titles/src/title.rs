//! A scanned title and the parts it is made of: clips, chapters and extents.

use crate::{AudioStream, ClipId, Stream, SubtitleStream, TitleSelectionEvidence, VideoStream};

/// Content format — determines how sectors are interpreted downstream.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum ContentFormat {
    /// Blu-ray BD Transport Stream (192-byte packets)
    BdTs,
    /// MPEG-2 Program Stream: HD-DVD (`.evo`) and plain program-stream files. For AACS
    /// content this selects the PS-aware encrypted-flag / structural checks.
    MpegPs,
    /// The program stream of a DVD-Video title (`.vob`), set only by the DVD scan: the same
    /// container as [`Self::MpegPs`], plus what is DVD's alone (CSS, DVD navigation packs,
    /// extents that are IFO cells). No other source gets the DVD-only stages.
    DvdPs,
}

impl ContentFormat {
    /// Whether the sectors hold an MPEG-2 program stream (DVD or not).
    pub fn is_program_stream(self) -> bool {
        matches!(self, Self::MpegPs | Self::DvdPs)
    }
}

/// A title: a Blu-ray playlist, a DVD title, or an HD DVD playlist title or clip.
#[derive(Debug, Clone)]
pub struct DiscTitle {
    /// Authored selection observations; unknown for synthetic or unsupported sources.
    pub selection_evidence: TitleSelectionEvidence,
    /// Playlist filename (e.g. "00800.mpls"), or the scan's name for a title without one
    pub playlist: String,
    /// Playlist number (e.g. 800), or the scan's own number for a title without one
    pub playlist_id: u16,
    /// Duration in seconds
    pub duration_secs: f64,
    /// Total size in bytes
    pub size_bytes: u64,
    /// Clip references in playback order
    pub clips: Vec<Clip>,
    /// All streams (video, audio, subtitle, etc.)
    pub streams: Vec<Stream>,
    /// Chapter points
    pub chapters: Vec<Chapter>,
    /// Sector extents for ripping (clip LBA ranges)
    pub extents: Vec<Extent>,
    /// Content format for this title
    pub content_format: ContentFormat,
    /// Codec initialization data per stream (SPS/PPS, etc).
    /// Index matches `streams`. None for streams without codec init data.
    pub codec_privates: Vec<Option<Vec<u8>>>,
}

/// A clip reference within a title.
#[derive(Debug, Clone)]
pub struct Clip {
    /// Clip filename without extension (e.g. "00001"), shared by every title naming it.
    pub clip_id: ClipId,
    /// In-time in 45kHz ticks
    pub in_time: u32,
    /// Out-time in 45kHz ticks
    pub out_time: u32,
    /// Duration in seconds
    pub duration_secs: f64,
    /// Source packet count (from CLPI, 0 if unavailable)
    pub source_packets: u32,
    /// Byte range this clip's stream occupies within the TITLE'S FEED — the
    /// concatenation of the title's extents, in the order the mux reads them.
    /// `None` when it could not be determined. This is PROVENANCE: during an
    /// overlap, two clips' mark ranges can share a timestamp, so a frame's
    /// source byte offset (`PesFrame::source`) — which falls in exactly one
    /// clip's span — is used for assignment instead of timestamps alone.
    pub feed_span: Option<(u64, u64)>,
    /// The in/out marks run on the clock the clip's PES timestamps run on, so a mux can cut
    /// at them. Only the Blu-ray scanner sets it (PlayItem marks share the 45 kHz PTS clock).
    pub marks_on_pes_clock: bool,
}

/// A chapter point within a title.
#[derive(Debug, Clone)]
pub struct Chapter {
    /// Chapter start time in seconds
    pub time_secs: f64,
    /// Chapter name — the disc's own name when it carries one (DVD text
    /// data), else a bare 1-based index ("1", "2", …). The library emits
    /// no localized prose; apps prepend any "Chapter " prefix to ordinals.
    pub name: String,
}

/// Default chapter name for the 0-based chapter index `i`: the bare
/// 1-based ordinal as a string. Keeps chapter labelling language-neutral
/// (apps localize) and gives BD and DVD a single source of truth.
pub(crate) fn chapter_name(i: usize) -> String {
    (i + 1).to_string()
}

// Chapters at `times` (seconds; before the start is at it), named by their ordinal.
pub(crate) fn numbered_chapters(times: impl Iterator<Item = f64>) -> Vec<Chapter> {
    let chapter = |(i, time_secs): (usize, f64)| Chapter {
        time_secs: time_secs.max(0.0),
        name: chapter_name(i),
    };
    times.enumerate().map(chapter).collect()
}

/// A contiguous range of sectors on disc.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Extent {
    pub start_lba: u32,
    pub sector_count: u32,
}

impl DiscTitle {
    /// Empty DiscTitle with no streams.
    pub fn empty() -> Self {
        Self {
            selection_evidence: TitleSelectionEvidence::default(),
            playlist: String::new(),
            playlist_id: 0,
            duration_secs: 0.0,
            size_bytes: 0,
            clips: Vec::new(),
            streams: Vec::new(),
            chapters: Vec::new(),
            extents: Vec::new(),
            content_format: ContentFormat::BdTs,
            codec_privates: Vec::new(),
        }
    }

    /// Duration formatted as "Xh Ym"
    pub fn duration_display(&self) -> String {
        let hrs = (self.duration_secs / 3600.0) as u32;
        let mins = ((self.duration_secs % 3600.0) / 60.0) as u32;
        format!("{hrs}h {mins:02}m")
    }

    /// Size in GiB (1024³ bytes), despite the name.
    pub fn size_gb(&self) -> f64 {
        self.size_bytes as f64 / (1024.0 * 1024.0 * 1024.0)
    }

    /// Total sectors across all extents
    pub fn total_sectors(&self) -> u64 {
        self.extents.iter().map(|e| e.sector_count as u64).sum()
    }

    /// The title's audio streams, in declared order. Cleaner than matching on
    /// the [`Stream`] enum for the common "iterate the audio tracks" case
    /// (stream selection, the desktop UI's info panel, disc-info listing).
    pub fn audio_streams(&self) -> impl Iterator<Item = &AudioStream> {
        self.streams.iter().filter_map(|s| match s {
            Stream::Audio(a) => Some(a),
            _ => None,
        })
    }

    /// The title's subtitle streams, in declared order.
    pub fn subtitle_streams(&self) -> impl Iterator<Item = &SubtitleStream> {
        self.streams.iter().filter_map(|s| match s {
            Stream::Subtitle(s) => Some(s),
            _ => None,
        })
    }

    /// The title's video streams, in declared order (usually one; two for a
    /// Blu-ray 3D MVC title — the base view plus the dependent view).
    pub fn video_streams(&self) -> impl Iterator<Item = &VideoStream> {
        self.streams.iter().filter_map(|s| match s {
            Stream::Video(v) => Some(v),
            _ => None,
        })
    }

    /// Whether this title carries at least one primary video stream. A title
    /// with no video can never mux a feature — a playlist-obfuscation "decoy"
    /// (long/large but streamless) is the canonical case — so main-feature
    /// selection demotes it below every title that has video.
    pub fn has_video(&self) -> bool {
        self.video_streams().next().is_some()
    }

    /// Whether this title PLAUSIBLY carries feature video content — a real
    /// primary video stream, OR a size/duration profile only video explains
    /// (at least 2 GB and 5 minutes). Deliberately MORE permissive than
    /// [`Self::has_video`] (only ever ADMITS a title the stricter gate would
    /// reject) so a bumper-led feature isn't wrongly disqualified, while a
    /// clip-less pure-metadata decoy is still rejected. It is the `has-video` key of
    /// main-feature selection.
    pub fn has_probable_video(&self) -> bool {
        self.has_video()
            || (!self.clips.is_empty()
                && self.size_bytes >= 2_000_000_000
                && self.duration_secs >= 300.0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// chapter_name emits a bare 1-based ordinal (no localized prose).
    #[test]
    fn chapter_name_is_bare_ordinal() {
        assert_eq!(chapter_name(0), "1");
        assert_eq!(chapter_name(41), "42");
    }
}
