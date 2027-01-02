//! MkvStream — Matroska container stream.
//!
//! Read: MKV container → demux EBML → PES frames out.
//! Write: PES frames in → MKV mux → Matroska container.

use crate::muxer::{MkvMuxer, MkvTrack, OWN_APP};
use crate::{WriteSeek, ebml};
use std::borrow::Cow;
use std::io::{self, Read};
use titles::*;

mod block;
mod content_encoding;
mod ebml_read;
mod header;
mod pcm_infer;
mod probe;
mod read;
mod read_state;
mod track;
mod video;
mod write;
mod write_setup;

pub use probe::{
    MkvProbe, MkvProbeTrack, MkvTrackKind, parse_freemkv_version, probe_mkv, probe_mkv_with_cues,
};

use ebml_read::{Counted, MAX_REFUSED_INFLATE, cut_short};
use header::{MkvHeader, parse_mkv_header};
use read_state::{ReadState, WarnedOnce, vfw_pts_for};
use track::{canonical_audio_lang, is_own_app};
use write_setup::{MvcMerge, PendingMux, apply_coded_size, apply_declared, declared};

// Most frames buffered while the first video frame is awaited; past it the muxer is built with a
// warning and nothing measured. Over 20 s of a UHD title's sound (TrueHD has 1200 a second).
// On read-back, most frames that wait for the time of their Cluster.
const MAX_PENDING_FRAMES: usize = 65_536;
// Companion byte cap: a frame count alone does not bound memory.
const MAX_PENDING_BYTES: usize = 64 << 20;

enum Mode {
    Write(WriteMode),
    Read(Box<ReadState>),
}

// MKV write state with DEFERRED muxer construction: the track header
// (carrying `FieldOrder`) is written only once the first coded picture is
// in hand, so field order is the parser's MEASURED value, never a guess.
enum WriteMode {
    /// Header not written yet: buffering frames until the first video frame.
    Pending(Box<PendingMux>),
    /// Header written; muxing live. Boxed (MkvMuxer is large) to keep the enum
    /// small (clippy::large_enum_variant).
    Active(Box<MkvMuxer<Box<dyn WriteSeek + Send>>>),
    /// Sentinel held while the muxer is being built (across the Pending → Active
    /// swap); also the terminal state after a successful `finish()`.
    Building,
    /// Header write or finalize failed: the file is truncated, so every later
    /// `write()` / `finish()` errors instead of reporting success.
    Failed,
}

// Error for writing into a muxer that is finished or whose output already failed.
fn muxer_unusable() -> io::Error {
    packetizer::Error::Closed.into()
}

/// Matroska container stream.
pub struct MkvStream {
    disc_title: DiscTitle,
    mode: Mode,
    /// Blu-ray 3D (MVC) merge state — present iff the title carries an MVC
    /// dependent (right-eye) view. Folds the dependent stream's frames into the
    /// base video track as per-frame `BlockAdditional`, paired by PTS, so the
    /// output is a single MVC track instead of two independent H.264 tracks.
    mvc: Option<MvcMerge>,
    /// `title.streams` index → muxer track index when a track is left out without an MVC fold
    /// (`None` = not written); `None` when every stream maps to its own index.
    remap: Option<Vec<Option<usize>>>,
    /// DVD MPEG-2 multichannel extension tracks Matroska cannot store (no registered codec or
    /// BlockAddIDType carries 13818-3 `ext_frame`s); reported once their packets arrive.
    excluded: packetizer::UnstoredExtensions,
    /// Per muxer track: a frame for it arrived to be written.
    arrived: Vec<bool>,
    /// `title.streams` indices of the tracks whose every frame was left out.
    emptied: Vec<usize>,
}

/// What a caller of [`MkvStream::create`] may choose.
#[derive(Debug, Clone, Copy, Default)]
pub struct WriteOptions<'a> {
    /// Name of the writing program, which the file states as `MuxingApp` and `WritingApp`. By
    /// default this crate. [`MkvStream::open`] knows a file of this writer by the default name
    /// or one of the form `freemkv 1.9.0`; under another it reads it as any other program's.
    pub app: Option<&'a str>,
    /// The language whose first primary audio track gets `FlagDefault=1`. When absent or
    /// unmatched, the first audio track the source container flags as default has it; for a
    /// disc, the first primary track, unless that is a commentary, descriptive or other track
    /// beside the main programme: then the first normal primary track, if the title has one.
    pub default_audio_language: Option<&'a str>,
    /// Path of the output. With it, a log of [`diag`](crate::diag) also captures the opening
    /// frames to `<output>.opening.bin`.
    pub output_path: Option<&'a std::path::Path>,
}

impl MkvStream {
    // The muxer track of stream `i`: `Some(None)` for one left out or folded into the 3D base.
    // `None` for a stream the title does not have, where a map shows that.
    fn track_of(&self, i: usize) -> Option<Option<usize>> {
        let mvc = self.mvc.as_ref().map(|m| &m.stream_to_track);
        match mvc.or(self.remap.as_ref()) {
            Some(map) => map.get(i).copied(),
            None => Some(Some(i)),
        }
    }

    /// Create for writing PES frames → MKV container. Codec privates come from
    /// `title.codec_privates` (populated by the input stream).
    pub fn create(
        writer: Box<dyn WriteSeek + Send>,
        title: &DiscTitle,
        options: &WriteOptions,
    ) -> io::Result<Self> {
        // Blu-ray 3D: the dependent view is no track of its own, its units go into the base
        // track as BlockAdditionals. A title whose only video is the dependent one has no base.
        let view = |dependent: bool| {
            (title.streams.iter())
                .position(|s| matches!(s, Stream::Video(v) if v.is_mvc_dependent() == dependent))
        };
        let views = view(true).zip(view(false));

        let mut tracks: Vec<MkvTrack> = Vec::new();
        let mut track_primary_normal = Vec::new();
        // `title.streams` index → muxer track index, `None` for one that gets no track.
        let mut stream_to_track: Vec<Option<usize>> = Vec::with_capacity(title.streams.len());
        let excluded = packetizer::UnstoredExtensions::new(title, "Matroska");
        let mut unmapped = false;
        for (idx, s) in title.streams.iter().enumerate() {
            if views.is_some_and(|(dep, _)| dep == idx) || excluded.contains(idx) {
                stream_to_track.push(None);
                continue;
            }
            // No Matroska CodecID: left out (see `fit_refusal`), never mislabelled.
            let Some(mut track) = MkvTrack::from_stream(s) else {
                tracing::warn!(target: "mkv", stream = idx, "codec has no Matroska mapping; left out");
                unmapped = true;
                stream_to_track.push(None);
                continue;
            };
            if let Some(d) = declared(title, s) {
                apply_declared(&mut track, s, d);
            }
            // Only the first video and the first audio track are default.
            let first = |t: &MkvTrack| t.is_default && t.track_type == track.track_type;
            track.is_default &= !tracks.iter().any(first);
            let private = title.codec_privates.get(idx).and_then(|c| c.as_deref());
            if let Some(private) = private {
                track.codec_private = Some(private.to_vec());
                apply_coded_size(&mut track, title, s, private);
            }
            let mut primary_normal = false;
            if let Stream::Audio(a) = s {
                primary_normal = !a.secondary && a.purpose == LabelPurpose::Normal;
                if a.codec == Codec::Lpcm {
                    track.bit_depth = packetizer::codec::lpcm::output_depth(private);
                }
            }
            stream_to_track.push(Some(tracks.len()));
            tracks.push(track);
            track_primary_normal.push(primary_normal);
        }

        let is_audio = |t: &MkvTrack| t.track_type == ebml::TRACK_TYPE_AUDIO;
        // The first normal main audio track that `wanted` takes.
        let main_audio = |wanted: &dyn Fn(&MkvTrack) -> bool| {
            (tracks.iter().zip(&track_primary_normal))
                .position(|(t, &normal)| normal && is_audio(t) && wanted(t))
        };
        let mut chosen_audio = options
            .default_audio_language
            .map(canonical_audio_lang)
            .filter(|s| !s.is_empty())
            .and_then(|pref| {
                let lang = |t: &MkvTrack| canonical_audio_lang(&t.language);
                // The code asked for wins; else its general language, or a member of it.
                main_audio(&|t| lang(t) == pref)
                    .or_else(|| main_audio(&|t| titles::language::same_language(&lang(t), &pref)))
            })
            // Else the first audio track the source container itself flags as default.
            .or_else(|| {
                let flagged = |s: &Stream| {
                    matches!(s, Stream::Audio(_)) && declared(title, s).is_some_and(|d| d.default)
                };
                (title.streams.iter().zip(&stream_to_track))
                    .find_map(|(s, t)| t.filter(|_| flagged(s)))
            });
        // Else a normal track before a commentary or descriptive one.
        if chosen_audio.is_none()
            && let Some(cur) = tracks.iter().position(|t| is_audio(t) && t.is_default)
            && !track_primary_normal[cur]
        {
            chosen_audio = main_audio(&|_| true);
        }
        if let Some(chosen) = chosen_audio {
            for (i, t) in tracks.iter_mut().enumerate().filter(|(_, t)| is_audio(t)) {
                t.is_default = i == chosen;
            }
        }

        // An unmapped stream forces the remap even under MVC.
        let remap = (unmapped || (views.is_none() && !excluded.is_empty()))
            .then(|| stream_to_track.clone());
        // An unmapped base yields no merge.
        let mvc = views.and_then(|(dep_stream_idx, base_stream_idx)| {
            Some(MvcMerge {
                base_stream_idx,
                dep_stream_idx,
                base_track_idx: stream_to_track[base_stream_idx]?,
                stream_to_track,
                ..Default::default()
            })
        });

        // Defer muxer construction until the first coded picture arrives, so the
        // primary video track's FieldOrder is set from the parser's MEASURED value
        // before the header is written — never a guess.
        let video_track = tracks
            .iter()
            .position(|t| t.track_type == ebml::TRACK_TYPE_VIDEO);

        Ok(Self {
            disc_title: title.clone(),
            mvc,
            remap,
            excluded,
            arrived: vec![false; title.streams.len()],
            emptied: Vec::new(),
            mode: Mode::Write(WriteMode::Pending(Box::new(PendingMux {
                timings: vec![packetizer::TrackTiming::default(); tracks.len()],
                writer,
                tracks,
                video_track,
                app: options.app.unwrap_or(OWN_APP).to_owned(),
                opening_capture_path: options.output_path.map(|p| p.to_path_buf()),
                buffered: Vec::new(),
                buffered_bytes: 0,
                origin_lead_ns: 0,
                dropped_pre_origin: 0,
                lost: None,
            }))),
        })
    }

    /// Open an MKV file for reading → PES frames.
    pub fn open(reader: impl Read + Send + 'static) -> io::Result<Self> {
        Self::open_with_stop(reader, |_| false)
    }

    /// [`Self::open`] for a reader that can be stopped: an error that `is_stop` knows ends a
    /// read at once. Any other waits until the frames read before it are out.
    pub fn open_with_stop(
        mut reader: impl Read + Send + 'static,
        is_stop: fn(&io::Error) -> bool,
    ) -> io::Result<Self> {
        let MkvHeader {
            title: disc_title,
            codec_privates,
            ts_scale_ns,
            tracks,
            probe,
            pos,
            declared_end,
            segment_end,
            cluster_end,
        } = parse_mkv_header(&mut reader, true).map_err(cut_short)?;
        let vfw_pts = vfw_pts_for(&disc_title, &codec_privates, &tracks, &probe);
        let own_names = probe.muxing_app.as_deref().is_some_and(is_own_app);
        let mut stream = Self {
            disc_title,
            mvc: None,
            remap: None,
            excluded: Default::default(),
            arrived: Vec::new(),
            emptied: Vec::new(),
            mode: Mode::Read(Box::new(ReadState {
                reader: Counted {
                    inner: Box::new(reader) as Box<dyn Read + Send>,
                    pos,
                    ended: false,
                },
                is_stop,
                declared_end,
                // A Segment size too small to hold the header is ignored.
                segment_end: segment_end.filter(|&e| pos <= e),
                cluster_end,
                past_segment: false,
                skipped_past_end: false,
                element: None,
                delivered: false,
                cluster_ts_ticks: None,
                timed: false,
                untimed: Vec::new(),
                untimed_load: (0, 0),
                ts_scale_ns,
                codec_privates,
                tracks,
                pending: std::collections::VecDeque::new(),
                lost_units: 0,
                lost_unit_bytes: 0,
                warned: WarnedOnce::default(),
                parsed: false,
                damaged: false,
                recheck: false,
                refused_left: MAX_REFUSED_INFLATE,
                held_fault: None,
                vfw_pts,
            })),
        };
        stream.resolve_pcm_depths()?;
        stream.resolve_dts_variants(own_names)?;
        Ok(stream)
    }
}

impl packetizer::FrameSource for MkvStream {
    fn read(&mut self) -> io::Result<Option<packetizer::Frame>> {
        let read = self.read_ordered()?;
        // A damaged file that gave no frame must not pass for an empty title.
        if read.is_none()
            && let Mode::Read(rs) = &mut self.mode
            && !rs.parsed
            && std::mem::take(&mut rs.damaged)
        {
            return Err(crate::Error::Invalid.into());
        }
        Ok(read)
    }

    fn info(&self) -> &titles::DiscTitle {
        &self.disc_title
    }

    fn track_timing(&self, track: usize) -> packetizer::TrackTiming {
        let Mode::Read(rs) = &self.mode else {
            return Default::default();
        };
        let row = rs.tracks.rows.get(track);
        row.map(|t| t.timing).unwrap_or_default()
    }

    fn codec_private(&self, track: usize) -> Option<Vec<u8>> {
        if let Mode::Read(ref rs) = self.mode {
            let track_num = rs.tracks.num_of(track)?;
            rs.codec_privates
                .iter()
                .find(|(tn, _)| *tn == track_num)
                .map(|(_, data)| data.clone())
        } else {
            None
        }
    }

    fn headers_ready(&self) -> bool {
        true // MKV has all headers upfront in the EBML header
    }

    // Units dropped on read-back: `BlockAdditions` of a known codec (e.g. a 3D dependent view),
    // Block-less BlockGroups, malformed, undeclared, undecodable or untimed blocks, frames that do
    // not inflate, a missing end of file. `0` for the write side / sources with none.
    fn errors(&self) -> u64 {
        match self.mode {
            Mode::Read(ref rs) => rs.lost_units,
            _ => 0,
        }
    }

    // Cumulative bytes of the units counted by `errors()`; counts the whole
    // skipped subtree (payload + EBML framing), an upper bound on the payload.
    fn lost_bytes(&self) -> u64 {
        match self.mode {
            Mode::Read(ref rs) => rs.lost_unit_bytes,
            _ => 0,
        }
    }
}

impl packetizer::FrameSink for MkvStream {
    fn write(&mut self, frame: &packetizer::Frame) -> io::Result<()> {
        self.write_frame(Cow::Borrowed(frame))
    }

    fn write_owned(&mut self, frame: packetizer::Frame) -> io::Result<()> {
        self.write_frame(Cow::Owned(frame))
    }

    fn finish(&mut self) -> io::Result<()> {
        // Blu-ray 3D: flush any base frames still awaiting a dependent (emitted
        // unpaired as plain Blocks) before finalizing.
        if let Some(mvc) = self.mvc.as_mut() {
            let tail = mvc.flush();
            let orphans = mvc.orphan_deps;
            if orphans > 0 || (mvc.unpaired > 0 && mvc.deps_seen > 0) {
                tracing::warn!(
                    target: "mkv",
                    orphans,
                    unpaired = mvc.unpaired,
                    paired = mvc.paired,
                    "3D: some access units of the two views did not pair; dependent-view units without a base frame are dropped, and base frames without one are 2D"
                );
            }
            for (f, additional) in tail {
                self.emit(f.track, Cow::Owned(f), additional.map(Cow::Owned))?;
            }
        }
        // Frames may still wait for a first video frame: write them now. Without any frame the
        // muxer's `finish` says `Error::Empty`.
        if matches!(self.mode, Mode::Write(WriteMode::Pending(_))) {
            // No video picture was ever measured for this title (it produced no
            // frames, or only buffered non-video ones): coding is legitimately
            // absent, not a parser defect — `video_picture_seen=false`.
            self.activate(None, false)?;
        }
        match std::mem::replace(&mut self.mode, Mode::Write(WriteMode::Building)) {
            Mode::Write(WriteMode::Active(m)) => match m.finish() {
                Ok(empty) => {
                    self.note_emptied(&empty);
                    Ok(())
                }
                Err(e) => {
                    self.mode = Mode::Write(WriteMode::Failed);
                    Err(e)
                }
            },
            Mode::Write(WriteMode::Failed) => {
                self.mode = Mode::Write(WriteMode::Failed);
                Err(muxer_unusable())
            }
            other => {
                self.mode = other;
                Ok(())
            }
        }
    }

    fn undelivered_streams(&self) -> Vec<usize> {
        // Tracks Matroska has no mapping for, once their packets arrived; a 3D dependent view of
        // which nothing was written; and sound or video tracks whose every frame was left out.
        let mut out = self.excluded.seen();
        if let Some(m) = &self.mvc
            && m.deps_seen > 0
            && (m.mapped == Some(false) || m.paired == 0)
        {
            out.push(m.dep_stream_idx);
        }
        out.extend(&self.emptied);
        out.sort_unstable();
        out.dedup();
        out
    }

    fn set_track_timing(
        &mut self,
        track: usize,
        timing: packetizer::TrackTiming,
    ) -> io::Result<()> {
        let mapped = self.track_of(track);
        let p = match &mut self.mode {
            Mode::Write(WriteMode::Pending(p)) => p,
            Mode::Read(_) => return Err(crate::Error::ReadOnly.into()),
            // The TrackEntry is already written: the timing can no longer be encoded.
            Mode::Write(_) => return Err(crate::Error::HeaderWritten.into()),
        };
        if mapped == Some(None) {
            return Ok(());
        }
        let Some(slot) = mapped.flatten().and_then(|t| p.timings.get_mut(t)) else {
            let tracks = self.disc_title.streams.len();
            return Err(crate::Error::TrackRange { track, tracks }.into());
        };
        *slot = timing;
        Ok(())
    }

    fn set_codec_private(&mut self, track: usize, data: &[u8]) -> io::Result<bool> {
        let stream = self.disc_title.streams.get(track);
        let Some(track) = self.track_of(track).flatten() else {
            return Ok(false);
        };
        match &mut self.mode {
            Mode::Write(WriteMode::Pending(p)) => match p.tracks.get_mut(track) {
                Some(t) if t.codec_private.is_none() => {
                    t.codec_private = Some(data.to_vec());
                    if let Some(s) = stream {
                        apply_coded_size(t, &self.disc_title, s, data);
                        if matches!(s, Stream::Audio(a) if a.codec == Codec::Lpcm) {
                            t.bit_depth = packetizer::codec::lpcm::output_depth(Some(data));
                        }
                    }
                    Ok(true)
                }
                _ => Ok(false),
            },
            Mode::Write(WriteMode::Active(m)) => {
                let r = m.set_codec_private(track, data);
                // The writer may be left inside the header: nothing more may be written.
                if r.is_err() {
                    self.mode = Mode::Write(WriteMode::Failed);
                }
                r
            }
            _ => Ok(false),
        }
    }
}

#[cfg(test)]
#[path = "stream_tests.rs"]
mod tests;

// Read-back of TrackEntry metadata that a remux must carry to its output.
#[cfg(test)]
#[path = "stream_readback_tests.rs"]
mod readback_tests;
