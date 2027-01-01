//! MkvStream — Matroska container stream.
//!
//! Read: MKV container → demux EBML → PES frames out.
//! Write: PES frames in → MKV mux → Matroska container.

use super::mkv::{MkvMuxer, MkvTrack};
use super::{WriteSeek, ebml};
use crate::disc::*;
use std::borrow::Cow;
#[cfg(test)]
use std::io::Seek as _;
use std::io::{self, Read};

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

#[cfg(test)]
pub(crate) use block::split_lacing;
pub use probe::{
    MkvProbe, MkvProbeTrack, MkvTrackKind, parse_freemkv_version, probe_mkv, probe_mkv_with_cues,
};
pub(super) use track::vfw_is_wmv3;
pub(super) use video::{color_space_from_primaries, hdr_from_transfer};

use ebml_read::{Counted, MAX_REFUSED_INFLATE, cut_short};
use header::{MkvHeader, parse_mkv_header};
use read_state::{ReadState, WarnedOnce, vfw_pts_for};
use track::canonical_audio_lang;
use write_setup::{MvcMerge, PendingMux, apply_coded_size, apply_declared};

// Names the test modules reach through `super::*`.
#[cfg(test)]
use block::{LACING_EBML, LACING_FIXED, block_vint, lace_svint, lace_vint};
#[cfg(test)]
use block::{parse_block, parse_block_counted};
#[cfg(test)]
use content_encoding::{
    CONTENT_ENCODING_ORDER, Decode, Encodings, INFLATED_BYTES, MAX_CONTENT_ENCODINGS,
    inflate_capped, parse_content_encodings,
};
#[cfg(test)]
use ebml_read::{
    MAX_BLOCK_SIZE, MAX_CODEC_PRIVATE, MAX_CODEC_PRIVATE_TOTAL, MAX_STRING_LEN, MAX_UINT_LEN,
    checked_size, read_string_bounded, read_uint_bounded,
};
#[cfg(test)]
use header::{MAX_CHAPTERS, MAX_CHAPTERS_BYTES, parse_chapters, read_chapters_buf};
#[cfg(test)]
use pcm_infer::{PCM_PROBE_BYTES, PROBE_MAX_FRAMES};
#[cfg(test)]
use track::{LANGUAGE_BCP47, MAX_TRACK_ENTRIES, TrackTable, parse_track, ts_pid_for_track};
#[cfg(test)]
use video::{
    DISPLAY_UNIT_UNKNOWN, PIXEL_CROP_BOTTOM, PIXEL_CROP_TOP, VideoMeta, frame_rate_from_ns,
};
#[cfg(test)]
use write_setup::{MVC_PAIR_WINDOW, apply_coding_to_track, extract_mvc_params};

// Most frames buffered before the first video frame builds the muxer: over 20 s of a UHD
// title's sound (TrueHD is 1200 frames a second). Past it the header is built with a warning,
// and with nothing measured from the video.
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
    crate::error::Error::StreamClosed.into()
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
    excluded: super::ps::UnstoredExtensions,
    /// Per muxer track: a frame for it arrived to be written.
    arrived: Vec<bool>,
    /// `title.streams` indices of the tracks whose every frame was left out.
    emptied: Vec<usize>,
}

impl MkvStream {
    /// Create for writing PES frames → MKV container. Codec privates come from
    /// `title.codec_privates` (populated by the input stream).
    ///
    /// `output_path` (when known) enables the `--log-level 3` opening-frame
    /// capture to `<output>.opening.bin`; `None` (e.g. an in-memory / stdio sink)
    /// silently skips the side-file capture — the per-track TrackEntry dump still
    /// fires either way.
    pub fn create(
        writer: Box<dyn WriteSeek + Send>,
        title: &DiscTitle,
        output_path: Option<&std::path::Path>,
    ) -> io::Result<Self> {
        Self::create_with_default_audio(writer, title, output_path, None)
    }

    /// Like [`Self::create`], with `FlagDefault=1` on the first primary audio track in
    /// `default_audio_language`. When absent or unmatched, the first audio track the source
    /// container flags as default has it; for a disc, the first primary track, unless that
    /// is a commentary, descriptive or other track beside the main programme: then the
    /// first normal primary track, if the title has one.
    pub(crate) fn create_with_default_audio(
        writer: Box<dyn WriteSeek + Send>,
        title: &DiscTitle,
        output_path: Option<&std::path::Path>,
        default_audio_language: Option<&str>,
    ) -> io::Result<Self> {
        // Blu-ray 3D (MVC): a dependent (right-eye) view is NOT its own track — it's
        // folded into the base track as per-frame BlockAdditional. Detect it here so
        // we skip building a track for it and set up the merge.
        let dep_stream_idx = title
            .streams
            .iter()
            .position(|s| matches!(s, crate::disc::Stream::Video(v) if v.is_mvc_dependent()));
        // Base is the first NON-dependent video; excluding the dependent means a
        // malformed title whose only video IS the dependent yields `None` (muxed
        // as an ordinary track) instead of `base == dep` and a panic on the skipped slot.
        let base_stream_idx = title
            .streams
            .iter()
            .position(|s| matches!(s, crate::disc::Stream::Video(v) if !v.is_mvc_dependent()));
        // The merge is only active when BOTH a dependent and a distinct base exist;
        // only then is the dependent's track skipped/folded.
        let mvc_active = dep_stream_idx.is_some() && base_stream_idx.is_some();
        let skip_stream_idx = if mvc_active { dep_stream_idx } else { None };

        let mut tracks = Vec::new();
        let mut track_primary_normal = Vec::new();
        let mut has_default_video = false;
        let mut has_default_audio = false;
        // `title.streams` index → muxer track index (`None` = the dependent view,
        // which has no track). Streams after the dependent shift down by one.
        let mut stream_to_track: Vec<Option<usize>> = Vec::with_capacity(title.streams.len());
        let excluded = super::ps::UnstoredExtensions::new(title, "Matroska");
        let mut unmapped = false;
        let declared = |s: &Stream| {
            let pid = super::m2ts::stream_pid(s);
            title
                .selection_evidence
                .declared
                .iter()
                .find(|d| d.pid == pid)
        };
        for (idx, s) in title.streams.iter().enumerate() {
            if Some(idx) == skip_stream_idx {
                stream_to_track.push(None);
                continue;
            }
            if excluded.contains(idx) {
                stream_to_track.push(None);
                continue;
            }
            // No Matroska CodecID: left out (fit_report plans it out), never mislabelled.
            let Some(mut track) = MkvTrack::from_stream(s) else {
                tracing::warn!(target: "mux", stream = idx, "codec has no Matroska mapping; left out");
                unmapped = true;
                stream_to_track.push(None);
                continue;
            };
            if let Some(d) = declared(s) {
                apply_declared(&mut track, s, d);
            }
            // Only first video and first audio are default
            if track.is_default {
                match track.track_type {
                    ebml::TRACK_TYPE_VIDEO if !has_default_video => has_default_video = true,
                    ebml::TRACK_TYPE_AUDIO if !has_default_audio => has_default_audio = true,
                    _ => track.is_default = false,
                }
            }
            if let Some(cp) = title.codec_privates.get(idx).and_then(|c| c.as_ref()) {
                track.codec_private = Some(cp.clone());
            }
            if let Stream::Video(v) = s
                && let Some(cp) = title.codec_privates.get(idx).and_then(|c| c.as_deref())
            {
                apply_coded_size(&mut track, title, s, v, cp);
            }
            if matches!(s, crate::disc::Stream::Audio(a) if a.codec == Codec::Lpcm) {
                let cp = title.codec_privates.get(idx).and_then(|c| c.as_deref());
                track.bit_depth = super::codec::lpcm::output_depth(cp);
            }
            let is_primary_normal = matches!(
                s,
                crate::disc::Stream::Audio(a)
                    if !a.secondary && a.purpose == crate::disc::LabelPurpose::Normal
            );
            stream_to_track.push(Some(tracks.len()));
            tracks.push(track);
            track_primary_normal.push(is_primary_normal);
        }

        // Prefer a normal main audio track over commentary/descriptive when choosing the
        // default audio track, and apply any caller-requested language override on top.
        let mut chosen_audio = default_audio_language
            .map(canonical_audio_lang)
            .filter(|s| !s.is_empty())
            .and_then(|pref| {
                let first = |matches: &dyn Fn(&str) -> bool| {
                    tracks.iter().enumerate().position(|(i, t)| {
                        t.track_type == ebml::TRACK_TYPE_AUDIO
                            && track_primary_normal[i]
                            && matches(&canonical_audio_lang(&t.language))
                    })
                };
                // The code asked for wins; else its general language, or a member of it.
                first(&|lang| lang == pref)
                    .or_else(|| first(&|lang| crate::labels::same_language(lang, &pref)))
            })
            // Else the first audio track the source container itself flags as default.
            .or_else(|| {
                title
                    .streams
                    .iter()
                    .zip(&stream_to_track)
                    .find_map(|(s, t)| {
                        let flagged =
                            matches!(s, Stream::Audio(_)) && declared(s).is_some_and(|d| d.default);
                        t.filter(|_| flagged)
                    })
            });
        if chosen_audio.is_none()
            && let Some(cur) = tracks
                .iter()
                .position(|t| t.track_type == ebml::TRACK_TYPE_AUDIO && t.is_default)
            && !track_primary_normal[cur]
        {
            chosen_audio = tracks.iter().enumerate().position(|(i, t)| {
                t.track_type == ebml::TRACK_TYPE_AUDIO && track_primary_normal[i]
            });
        }
        if let Some(chosen) = chosen_audio {
            for (i, t) in tracks.iter_mut().enumerate() {
                if t.track_type == ebml::TRACK_TYPE_AUDIO {
                    t.is_default = i == chosen;
                }
            }
        }

        // The MVC merge needs a dependent, a distinct base and a built base track (an unmapped
        // base yields no merge). An unmapped stream forces the remap even under MVC.
        let remap =
            (unmapped || (!mvc_active && !excluded.is_empty())).then(|| stream_to_track.clone());
        let mvc = match (mvc_active, dep_stream_idx, base_stream_idx) {
            (true, Some(dep_stream_idx), Some(base_stream_idx)) => stream_to_track
                .get(base_stream_idx)
                .copied()
                .flatten()
                .map(|base_track_idx| MvcMerge {
                    base_stream_idx,
                    dep_stream_idx,
                    base_track_idx,
                    stream_to_track,
                    pending_base: std::collections::VecDeque::new(),
                    dep_by_pts: std::collections::HashMap::new(),
                    captured_params: None,
                    orphan_deps: 0,
                    deps_seen: 0,
                    paired: 0,
                    unpaired: 0,
                    mapped: None,
                }),
            _ => None,
        };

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
                timings: vec![crate::pes::TrackTiming::default(); tracks.len()],
                writer,
                tracks,
                video_track,
                opening_capture_path: output_path.map(|p| p.to_path_buf()),
                buffered: Vec::new(),
                buffered_bytes: 0,
                origin_lead_ns: 0,
                dropped_pre_origin: 0,
                flush: None,
            }))),
        })
    }

    /// Open an MKV file for reading → PES frames.
    pub fn open(mut reader: impl Read + Send + 'static) -> io::Result<Self> {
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
        stream.resolve_dts_variants()?;
        Ok(stream)
    }
}

impl MkvStream {
    /// The title being read or written (both directions open this type).
    pub fn info(&self) -> &crate::disc::DiscTitle {
        &self.disc_title
    }
}

impl crate::pes::PesSource for MkvStream {
    fn read(&mut self) -> io::Result<Option<crate::pes::PesFrame>> {
        let read = self.read_ordered()?;
        // A damaged file that gave no frame must not pass for an empty title.
        if read.is_none()
            && let Mode::Read(rs) = &mut self.mode
            && !rs.parsed
            && std::mem::take(&mut rs.damaged)
        {
            return Err(crate::error::Error::MkvSourceInvalid.into());
        }
        Ok(read)
    }

    fn info(&self) -> &crate::disc::DiscTitle {
        &self.disc_title
    }

    fn track_timing(&self, track: usize) -> crate::pes::TrackTiming {
        match &self.mode {
            Mode::Read(rs) => rs.tracks.timings.get(track).copied().unwrap_or_default(),
            _ => Default::default(),
        }
    }

    fn codec_private(&self, track: usize) -> Option<Vec<u8>> {
        if let Mode::Read(ref rs) = self.mode {
            // `track` is a stream index but `codec_privates` is keyed by Matroska
            // TrackNumber (RFC 9559 §5.1.4.1.1 requires only non-zero) — translate
            // through the real map instead of assuming `track + 1`.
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

impl crate::pes::PesSink for MkvStream {
    fn write(&mut self, frame: &crate::pes::PesFrame) -> io::Result<()> {
        self.write_frame(Cow::Borrowed(frame))
    }

    fn write_owned(&mut self, frame: crate::pes::PesFrame) -> io::Result<()> {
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
                    target: "mux",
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
        // A title that produced no frames (or only buffered ones) is still
        // finalized into a valid MKV: activate now with no measured coding.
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

    fn info(&self) -> &crate::disc::DiscTitle {
        &self.disc_title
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
        timing: crate::pes::TrackTiming,
    ) -> io::Result<()> {
        let p = match &mut self.mode {
            Mode::Write(WriteMode::Pending(p)) => p,
            Mode::Read(_) => return Err(crate::error::Error::StreamReadOnly.into()),
            // The TrackEntry is already written: the timing can no longer be encoded.
            Mode::Write(_) => return Err(crate::error::Error::StreamHeaderWritten.into()),
        };
        let range = || -> io::Error {
            crate::error::Error::MuxTrackRange {
                track,
                tracks: self.disc_title.streams.len(),
            }
            .into()
        };
        let map = self
            .mvc
            .as_ref()
            .map(|m| &m.stream_to_track)
            .or(self.remap.as_ref());
        let mapped = match map {
            Some(m) => match m.get(track) {
                // Folded into the base (MVC) or left out: nothing to set.
                Some(None) => return Ok(()),
                Some(Some(t)) => *t,
                None => return Err(range()),
            },
            None => track,
        };
        *p.timings.get_mut(mapped).ok_or_else(range)? = timing;
        Ok(())
    }

    fn set_codec_private(&mut self, track: usize, data: &[u8]) -> io::Result<bool> {
        // The caller's stream index; `track` becomes the muxer's below.
        let stream = track;
        let map = self
            .mvc
            .as_ref()
            .map(|m| &m.stream_to_track)
            .or(self.remap.as_ref());
        let track = match map {
            Some(m) => match m.get(track).copied().flatten() {
                Some(t) => t,
                None => return Ok(false),
            },
            None => track,
        };
        match &mut self.mode {
            Mode::Write(WriteMode::Pending(p)) => match p.tracks.get_mut(track) {
                Some(t) if t.codec_private.is_none() => {
                    t.codec_private = Some(data.to_vec());
                    if let Some(s @ Stream::Video(v)) = self.disc_title.streams.get(stream) {
                        apply_coded_size(t, &self.disc_title, s, v, data);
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
#[path = "mkvstream_tests.rs"]
mod tests;

// Read-back of TrackEntry metadata that a remux must carry to its output.
#[cfg(test)]
#[path = "mkvstream_readback_tests.rs"]
mod readback_tests;
