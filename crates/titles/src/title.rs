//! A scanned title and the parts it is made of: clips, chapters and extents.

use crate::{AudioStream, ClipId, Stream, SubtitleStream, TitleSelectionEvidence, VideoStream};

/// What the sectors of a title hold.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum ContentFormat {
    /// Blu-ray BD Transport Stream (192-byte packets)
    BdTs,
    /// MPEG-2 Program Stream: HD DVD (`.evo`) and plain program-stream files.
    MpegPs,
    /// The program stream of a DVD-Video title (`.vob`), with what is DVD's alone: CSS, navigation
    /// packs, and extents that are IFO cells. Only the DVD scan sets it.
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
    /// The bytes of the title's feed (its extents one after the other) that are this clip's, if
    /// known. Where two clips overlap in time, they tell which one a frame is from.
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
    /// The name the disc gives it (DVD text data), else its number: "1", "2", …
    pub name: String,
}

// Chapters at `times` (seconds; before the start is at it). The name is only the number: applications
// add "Chapter" in their language.
pub(crate) fn numbered_chapters(times: impl Iterator<Item = f64>) -> Vec<Chapter> {
    let chapter = |(i, time_secs): (usize, f64)| Chapter {
        time_secs: time_secs.max(0.0),
        name: (i + 1).to_string(),
    };
    times.enumerate().map(chapter).collect()
}

/// A contiguous range of sectors on disc.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Extent {
    /// The first sector.
    pub start_lba: u32,
    /// How many sectors.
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

    /// The title's audio streams, in declared order.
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

    /// Whether this title has a video stream. One without is no film: some discs list long and large
    /// titles without streams as decoys.
    pub fn has_video(&self) -> bool {
        self.video_streams().next().is_some()
    }

    /// Whether this title has a video stream, or is so large and long (2 GB and 5 minutes, with
    /// clips) that it must have one: a film whose first clip is a bumper without video lists none.
    /// The `has-video` key of [`MAIN_FEATURE_ORDER_KEYS`](crate::MAIN_FEATURE_ORDER_KEYS).
    pub fn has_probable_video(&self) -> bool {
        self.has_video()
            || (!self.clips.is_empty()
                && self.size_bytes >= 2_000_000_000
                && self.duration_secs >= 300.0)
    }
}
