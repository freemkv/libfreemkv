//! What a container cannot hold of a title, and why.

use titles::{DiscTitle, Stream};

/// Why a stream is left out of a mux, for the never-silent note.
///
/// `#[non_exhaustive]`: reasons are added as sinks learn to tell more cases apart.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum SkipReason {
    /// A bitmap subtitle (PGS/VobSub) the container has no mapping for.
    BitmapSubtitle,
    /// A text subtitle (SRT/SSA) the container has no mapping for.
    UnmappableSubtitle,
    /// An audio codec (or LPCM layout/rate) the container has no mapping for.
    UnmappableAudio,
    /// A secondary/dependent video view, or a second primary video.
    SecondaryVideo,
    /// A primary video track whose codec the container cannot carry.
    UnmappableVideo,
    /// A DVD MPEG-2 multichannel extension track. Post-mux only: reported once its
    /// `0xD0|n` packets arrive, never from a declaration alone (J23).
    Mp2Extension,
    /// The container has no stream number left in this track's id range.
    NoStreamId,
    /// Planned, but the stream delivered no sample at all (post-mux).
    NoSamples,
    /// Planned, but no frame yielded a describable audio sample entry (post-mux).
    UndescribableAudio,
}

/// The pre-mux plan for muxing `title` to one destination.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FitReport {
    /// `title.streams` indices the destination will carry.
    pub included: Vec<usize>,
    /// Excluded `(stream index, reason)`, in stream order.
    pub skipped: Vec<(usize, SkipReason)>,
}

/// The base track `0xC0|n` of a DVD MPEG-2 multichannel extension track's PID `0xD0|n`.
pub fn mp2_base_pid(extension: u16) -> u16 {
    0x00C0 | (extension & 0x07)
}

/// The DVD MPEG-2 multichannel extension tracks of a title that a sink cannot store. IFO
/// coding mode 3 only declares them; the loss is reported (warned once, then listed by
/// `undelivered_streams`) only for a track whose `0xD0|n` packets actually arrived.
#[derive(Debug, Default)]
pub struct UnstoredExtensions {
    /// (`title.streams` index, PID, frames seen).
    tracks: Vec<(usize, u16, bool)>,
    container: &'static str,
}

impl UnstoredExtensions {
    /// Every extension track of `title`, for a sink writing `container`.
    pub fn new(title: &DiscTitle, container: &'static str) -> Self {
        let tracks = (title.streams.iter().enumerate())
            .filter_map(|(i, s)| match s {
                Stream::Audio(a) if a.is_mp2_extension() => Some((i, a.pid, false)),
                _ => None,
            })
            .collect();
        Self { tracks, container }
    }

    /// Whether `track` is an extension track (never written).
    pub fn contains(&self, track: usize) -> bool {
        self.tracks.iter().any(|&(i, _, _)| i == track)
    }

    /// Whether the title has no extension track at all.
    pub fn is_empty(&self) -> bool {
        self.tracks.is_empty()
    }

    /// Notes a frame for `track`; `true` when it is an extension track the sink must drop.
    /// The first frame of each one warns.
    pub fn drop_frame(&mut self, track: usize) -> bool {
        let Some(t) = self.tracks.iter_mut().find(|t| t.0 == track) else {
            return false;
        };
        if !t.2 {
            t.2 = true;
            tracing::warn!(
                target: "packetizer",
                track,
                "MPEG-2 multichannel extension {:#04x} has no {} mapping; left out (the stereo \
                 base is kept; an ISO copy keeps the surround)",
                t.1,
                self.container,
            );
        }
        true
    }

    /// Add extension track `track` (PID `pid`) as one this sink does not write.
    pub fn add(&mut self, track: usize, pid: u16) {
        if !self.contains(track) {
            self.tracks.push((track, pid, false));
        }
    }

    /// Keep only the extension tracks `unstored` says this sink does not write.
    pub fn retain(&mut self, unstored: impl Fn(usize) -> bool) {
        self.tracks.retain(|t| unstored(t.0));
    }

    /// Extension tracks whose packets arrived and were left out.
    pub fn seen(&self) -> Vec<usize> {
        (self.tracks.iter()).filter(|t| t.2).map(|t| t.0).collect()
    }
}
