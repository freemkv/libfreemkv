#![doc = include_str!("../README.md")]

use packetizer::hevc::{KeyLoss, cut_tail, nal_length_size};
use packetizer::timeline::{
    DISCONTINUITY_BACKSTEP_NS, FORWARD_JUMP_NS, JUMP_PICTURES, JUMP_RETURN_NS,
};
use packetizer::{FitReport, Frame, FrameSink, SkipReason};
use std::io::{self, Seek, SeekFrom, Write};
use titles::{Codec, DiscTitle, FrameRate, HdrFormat, Stream as DiscStream};

mod audio;
mod boxes;
mod bytes;
mod error;
mod read;
use boxes::{bx, counted, fullbox, one_entry};
pub use error::Error;
pub use read::Mp4Reader;

/// Nanoseconds per second — PTS is carried in ns, media timescales are Hz.
const NS: i64 = 1_000_000_000;

/// Movie (mvhd) timescale in Hz. `tkhd.duration` is expressed in THIS timescale
/// (ISO/IEC 14496-12 §8.3.2), not the track's own media timescale.
const MOVIE_TIMESCALE: u32 = 90_000;

// Faststart reserve sizing: reserve a `moov`-sized hole between `ftyp` and `mdat`
// so sample offsets are fixed up front (no rewrite/offset patch at finish).
// `moov` size scales with sample count (stsz/co64/ctts/stts/stss per sample).

/// Estimated `moov` bytes per sample: stsz 4, co64 8, and up to 8 of stts or ctts.
const BYTES_PER_SAMPLE: u64 = 20;
/// Safety buffer added on top of the rounded estimate.
const RESERVE_BUFFER: u64 = 4 << 20; // 4 MiB
/// Floor for the estimate, before `RESERVE_BUFFER` is added (short/unknown-duration titles).
const RESERVE_FLOOR: u64 = 8 << 20; // 8 MiB
/// Rounding granularity for the reserve.
const RESERVE_GRAIN: u64 = 4 << 20; // 4 MiB
/// Largest reserve: past it `finish()` writes `moov` at the end. The reader takes no larger
/// `moov`.
const RESERVE_CAP: u64 = read::MAX_ALLOC_BYTES;

/// Round up to `RESERVE_GRAIN`. Saturates: wrapping would turn an enormous estimate into a
/// tiny reserve.
fn round_up_grain(x: u64) -> u64 {
    x.div_ceil(RESERVE_GRAIN).saturating_mul(RESERVE_GRAIN)
}

// Whether what `moov` leaves of the hole can be closed: 1 to 7 bytes hold no `free` box.
fn faststart_fits(gap: u64) -> bool {
    gap == 0 || gap >= 8
}

/// Estimate the faststart hole: `round_up_4MB(bytes_per_sample × est_samples)`
/// floored at 8 MiB, plus a 4 MiB buffer (so at least 12 MiB). `est_samples` comes from the title
/// duration × each included track's frame rate.
fn estimate_reserve(title: &DiscTitle, included: &[usize]) -> u64 {
    let dur = title.duration_secs.max(1.0);
    let mut est_samples = 0f64;
    for &i in included {
        match &title.streams[i] {
            DiscStream::Video(v) => {
                let (n, d) = v.frame_rate.as_fraction();
                let fps = if n > 0 && d > 0 {
                    n as f64 / d as f64
                } else {
                    24.0
                };
                est_samples += dur * fps;
            }
            DiscStream::Audio(a) => {
                // An unknown rate is 0.0, which would count no samples at all.
                let hz = match a.sample_rate.hz() {
                    hz if hz > 0.0 => hz,
                    _ => 48_000.0,
                };
                let (rate, samples_per_frame) = match a.codec {
                    // The frame is counted in core samples, and the core is at most 48 kHz.
                    Codec::Dts | Codec::DtsHdMa | Codec::DtsHdHr => (hz.min(48_000.0), 512.0),
                    Codec::Aac => (hz, 1024.0),
                    Codec::Mp2 | Codec::Mp3 => (hz, 1152.0),
                    _ => (hz, 1536.0),
                };
                est_samples += dur * (rate / samples_per_frame);
            }
            DiscStream::Subtitle(_) => {}
        }
    }
    let est = (est_samples as u64).saturating_mul(BYTES_PER_SAMPLE);
    let reserve = round_up_grain(est)
        .max(RESERVE_FLOOR)
        .saturating_add(RESERVE_BUFFER);
    // The declared duration is untrusted; RESERVE_CAP bounds the hole it can ask for.
    reserve.min(RESERVE_CAP)
}

/// One accumulated sample's bookkeeping (the mdat bytes are already on disk).
struct Sample {
    /// Absolute file offset of the sample's first byte.
    offset: u64,
    /// Sample size in bytes.
    size: u32,
    /// Presentation timestamp in nanoseconds (composition time).
    pts_ns: i64,
    /// True for a sync sample (IDR / keyframe). Always true for audio.
    keyframe: bool,
}

/// Which media class a track carries (drives handler / header-box choice).
#[derive(Clone, Copy, PartialEq)]
enum Media {
    Video,
    Audio,
}

/// One output track: its identity, the inputs its sample entry needs, and its
/// accumulated samples.
struct Track {
    media: Media,
    /// 1-based MP4 track_ID.
    track_id: u32,
    /// `title.streams` index this track was built from — the identity
    /// `FitReport` speaks in, so a track dropped at `finish()` can be named
    /// in [`Mp4Sink::final_report`].
    stream_idx: usize,
    codec: Codec,
    /// Video: `hvcC`/`avcC`. Audio: AAC's ASC; other entries come from the first
    /// frame's bitstream (cached in `audio_entry`).
    codec_private: Vec<u8>,
    /// Video: the coded size when it is known and `aspect` is set, else the bucket's.
    width: u32,
    height: u32,
    /// Display shape, set only with a known coded size.
    aspect: Option<(u32, u32)>,
    colr: Option<(u16, u16, u16, bool)>,
    dolby_vision: bool,
    language: [u8; 2],
    /// Audio sample entry (`ac-3`, `ec-3`, `dtsc`/`dtsh` or `mp4a`, with its config), built
    /// from the first frame that parses.
    audio_entry: Option<Vec<u8>>,
    /// Audio media timescale (Hz): the title's rate, or the sample entry's when that is
    /// unknown (0).
    audio_timescale: u32,
    samples: Vec<Sample>,
}

/// Which streams of `title` an MP4 file can hold, and why the others are left out. Nothing is
/// opened or written.
///
/// Video: the first HEVC or H.264 track, a secondary one only when the title has no primary video.
/// Audio: Dolby Digital (Plus), DTS and DTS-HD, AAC and MPEG audio. Everything else is skipped with
/// a reason, except a DVD MPEG-2 multichannel extension track, which only [`Mp4Sink::final_report`]
/// lists, and only once its packets arrived.
pub fn fit_report(title: &DiscTitle) -> FitReport {
    let mut included = Vec::new();
    let mut skipped = Vec::new();
    let mut have_video = false;
    // A picture-in-picture stream is never the main video when a primary one exists.
    let has_primary = title
        .streams
        .iter()
        .any(|s| matches!(s, DiscStream::Video(v) if !v.secondary && !v.is_mvc_dependent()));
    for (i, s) in title.streams.iter().enumerate() {
        match s {
            DiscStream::Video(v) => {
                if v.is_mvc_dependent() || (v.secondary && has_primary) {
                    skipped.push((i, SkipReason::SecondaryVideo));
                } else if !have_video && matches!(v.codec, Codec::Hevc | Codec::H264) {
                    included.push(i);
                    have_video = true;
                } else if have_video {
                    // A second primary video (after one was already carried).
                    skipped.push((i, SkipReason::SecondaryVideo));
                } else {
                    // First primary video, but an unsupported codec (VC-1/MPEG-2/AV1).
                    skipped.push((i, SkipReason::UnmappableVideo));
                }
            }
            // Not planned either way: IFO coding mode 3 only declares it. The sink reports it
            // (Mp2Extension, post-mux) once its packets actually arrive.
            DiscStream::Audio(a) if a.is_mp2_extension() => {}
            DiscStream::Audio(a) => {
                let cp = title.codec_privates.get(i).and_then(|c| c.as_deref());
                let described = a.codec != Codec::Aac || cp.and_then(audio::aac_config).is_some();
                if audio::audio_fits(a.codec) && described {
                    included.push(i);
                } else {
                    skipped.push((i, SkipReason::UnmappableAudio));
                }
            }
            DiscStream::Subtitle(s) => skipped.push((
                i,
                match s.codec {
                    Codec::Pgs | Codec::DvdSub => SkipReason::BitmapSubtitle,
                    _ => SkipReason::UnmappableSubtitle,
                },
            )),
        }
    }
    FitReport { included, skipped }
}

// ISO 639-2 "und" in the packed `mdhd` form.
const LANG_UND: [u8; 2] = [0x55, 0xC4];

/// Pack an ISO 639-2 language ("eng"; a /B code as its /T form) into the 15-bit mdhd form
/// (bit 15 = 0, three 5-bit values of `char - 0x60`). Falls back to "und".
fn pack_language(lang: &str) -> [u8; 2] {
    let lang = titles::language::iso639_b_to_t(lang).unwrap_or(lang);
    let b = lang.as_bytes();
    if b.len() != 3 || !b.iter().all(|c| c.is_ascii_lowercase()) {
        return LANG_UND;
    }
    let v = (((b[0] - 0x60) as u16) << 10) | (((b[1] - 0x60) as u16) << 5) | ((b[2] - 0x60) as u16);
    v.to_be_bytes()
}

/// Writes one MP4 file: `create`, then the frames through [`FrameSink`], then `finish`. It seeks
/// back to fill in the index at the end. The writes are small: pass a buffered writer. After a
/// failed write the file is not whole, and every later call fails.
pub struct Mp4Sink<W: Write + Seek> {
    writer: W,
    tracks: Vec<Track>,
    /// `title.streams` index → position in `tracks`, or `None` if excluded.
    route: Vec<Option<usize>>,
    /// File offset of the `mdat` box header (for the 64-bit size patch). With
    /// faststart this is `ftyp_len + reserve` (the hole precedes `mdat`).
    mdat_start: u64,
    /// Running `mdat` payload size in bytes.
    mdat_payload: u64,
    /// File offset where the reserved faststart hole begins (right after `ftyp`).
    hole_start: u64,
    /// Reserved hole size in bytes (`moov` + trailing `free` padding go here).
    reserve: u64,
    /// Whether `finish()` succeeded, once it ran: a retry must not report success.
    ended: Option<bool>,
    /// The create-time (pre-mux) plan, kept so [`Self::final_report`] can hand
    /// back a report that matches the FILE rather than the prediction.
    plan: FitReport,
    /// Streams the plan promised that `finish()` actually dropped, with why, plus MPEG-2
    /// extension tracks whose packets arrived (the plan never lists those).
    dropped: Vec<(usize, SkipReason)>,
    /// MPEG-2 multichannel extension tracks (no MP4 mapping), reported once packets arrive.
    excluded: packetizer::UnstoredExtensions,
    /// Clip-join PTS correction, shared with the MKV muxer and the demux sink: a
    /// multi-clip playlist's source PTS resets or jumps at each join.
    timeline: packetizer::timeline::TimelineContinuity,
    /// The video stream that drives the timeline's epochs.
    ref_video: Option<usize>,
    /// Frames the timeline placed (the denominator for its drop count).
    frames_mapped: u64,
    // Video frames ahead of their track's first keyframe, which nothing can decode.
    dropped_pre_key: u64,
    // Per `tracks` slot: what a left-out keyframe takes along.
    key_loss: Vec<KeyLoss>,
    // Damaged video access units, and those left out behind a lost keyframe.
    damaged_units: u64,
    /// The run's counters, told what damaged timestamps cost at finish.
    lost: Option<packetizer::LostUnits>,
}

impl<W: Write + Seek> Mp4Sink<W> {
    /// Create the sink over an already-opened seekable `writer`: build the track
    /// plan (fit oracle) and write `ftyp` plus the `mdat` header (64-bit size,
    /// patched at `finish()`).
    pub fn create(mut writer: W, title: &DiscTitle) -> io::Result<Self> {
        let report = fit_report(title);
        let has_video = report
            .included
            .iter()
            .any(|&i| matches!(title.streams[i], DiscStream::Video(_)));
        if !has_video {
            return Err(Error::NoVideoTrack.into());
        }

        let mut tracks = Vec::new();
        let mut route = vec![None; title.streams.len()];
        let mut video_codec = Codec::Hevc;
        for (n, &i) in report.included.iter().enumerate() {
            let track_id = n as u32 + 1;
            route[i] = Some(tracks.len());
            let codec_private = title.codec_privates.get(i).cloned().flatten();
            let mut track = Track {
                media: Media::Audio,
                track_id,
                stream_idx: i,
                codec: Codec::Hevc,
                codec_private: Vec::new(),
                width: 0,
                height: 0,
                aspect: None,
                colr: video_colr(&title.streams[i]),
                dolby_vision: false,
                language: LANG_UND,
                audio_entry: None,
                audio_timescale: 0,
                samples: Vec::new(),
            };
            match &title.streams[i] {
                DiscStream::Video(v) => {
                    video_codec = v.codec;
                    let cp = codec_private.ok_or(Error::MissingCodecPrivate)?;
                    // ISO/IEC 14496-12 §8.3.2/§12.1.3 make width/height mandatory;
                    // writing 0x0 yields a structurally valid file no player can
                    // render, with no error anywhere, so refuse instead.
                    let (w, h) = v.resolution.pixels().ok_or(Error::UnknownResolution)?;
                    // The coded size replaces the bucket's where it can be read and the shape
                    // is known: a stated aspect, or the bucket's own shape (the same ratio, or
                    // squeezed in width only).
                    let coded = packetizer::picture::coded_picture_size(v.codec, &cp)
                        .filter(|&(w, h)| (1..=0xFFFF).contains(&w) && (1..=0xFFFF).contains(&h));
                    let lines = |(w, h)| (w, packetizer::picture::picture_lines(w, h));
                    let ((w, h), aspect) = match (coded, v.display_aspect) {
                        (Some((cw, ch)), Some(a)) => {
                            let shown = packetizer::picture::shown_lines(cw, ch, Some(a));
                            ((cw, shown), Some(a))
                        }
                        (Some(size), None) => {
                            let (cw, ch) = lines(size);
                            // 1088 is 1080 lines in whole macroblocks.
                            let ch = if ch == 1088 && h == 1080 { h } else { ch };
                            let same_shape =
                                u64::from(cw) * u64::from(h) == u64::from(w) * u64::from(ch);
                            if ch == h || same_shape {
                                ((cw, ch), Some((w, h)))
                            } else {
                                ((w, h), None)
                            }
                        }
                        (None, _) => ((w, h), None),
                    };
                    track.dolby_vision = v.hdr == HdrFormat::DolbyVision;
                    track.media = Media::Video;
                    track.codec = v.codec;
                    track.codec_private = cp;
                    (track.width, track.height) = (w, h);
                    track.aspect = aspect;
                }
                DiscStream::Audio(a) => {
                    track.codec = a.codec;
                    // AAC's AudioSpecificConfig; the other codecs describe in-band.
                    track.codec_private = codec_private.unwrap_or_default();
                    track.language = pack_language(&a.language);
                    track.audio_timescale = a.sample_rate.hz() as u32;
                }
                DiscStream::Subtitle(_) => unreachable!("fit_report never includes subtitles"),
            }
            tracks.push(track);
        }

        let ftyp = build_ftyp(video_codec);
        writer.write_all(&ftyp)?;
        let hole_start = ftyp.len() as u64;

        // Faststart: write only the 8-byte `free` header now; the body is left as a
        // hole, overwritten at finish() by moov + a smaller `free`. mdat therefore
        // starts at a fixed offset, so co64 offsets are correct as written.
        let reserve = estimate_reserve(title, &report.included);
        writer.write_all(&(reserve as u32).to_be_bytes())?;
        writer.write_all(b"free")?;

        let mdat_start = hole_start + reserve;
        writer.seek(SeekFrom::Start(mdat_start))?;
        // mdat with 64-bit largesize: size=1 signals "largesize follows"; the
        // 8-byte largesize placeholder is patched at finish() once known.
        writer.write_all(&1u32.to_be_bytes())?;
        writer.write_all(b"mdat")?;
        writer.write_all(&0u64.to_be_bytes())?;

        let ref_video = tracks
            .iter()
            .find(|t| t.media == Media::Video)
            .map(|t| t.stream_idx);
        let key_loss = vec![KeyLoss::default(); tracks.len()];
        Ok(Self {
            writer,
            tracks,
            route,
            mdat_start,
            mdat_payload: 0,
            hole_start,
            reserve,
            ended: None,
            plan: report,
            excluded: packetizer::UnstoredExtensions::new(title, "MP4"),
            timeline: packetizer::timeline::TimelineContinuity::with_clips(&title.clips),
            ref_video,
            frames_mapped: 0,
            dropped_pre_key: 0,
            key_loss,
            damaged_units: 0,
            lost: None,
            dropped: Vec::new(),
        })
    }

    /// What the file ACTUALLY contains, in the same shape as the pre-mux
    /// [`fit_report`] plan. Before `finish()` it equals that plan; after
    /// `finish()` every track the writer had to drop has moved from `included`
    /// into `skipped` with a post-mux reason ([`SkipReason::NoSamples`],
    /// [`SkipReason::UndescribableAudio`], [`SkipReason::Mp2Extension`]).
    ///
    /// Call this after `finish()`, not the pre-mux plan, before reporting what was written: the
    /// plan is only a prediction and can still list a stream `finish()` had to drop.
    pub fn final_report(&self) -> FitReport {
        let mut included = self.plan.included.clone();
        included.retain(|i| !self.dropped.iter().any(|(d, _)| d == i));
        let mut skipped = self.plan.skipped.clone();
        skipped.extend(self.dropped.iter().copied());
        skipped.sort_by_key(|&(i, _)| i);
        FitReport { included, skipped }
    }

    /// Assemble the `moov` box from every track's sample tables.
    fn build_moov(&self) -> Vec<u8> {
        // The movie is as long as its longest track.
        let mut movie_dur = 0u64;
        let mut traks: Vec<Vec<u8>> = Vec::new();
        let delays = start_delays_ns(&self.tracks);
        for (t, &delay) in self.tracks.iter().zip(&delays) {
            let (trak, secs) = build_trak_at(t, delay);
            traks.push(trak);
            movie_dur = movie_dur.max((secs * MOVIE_TIMESCALE as f64) as u64);
        }
        // Above every track_ID in use (ISO/IEC 14496-12 §8.2.2), also when a track between was
        // dropped.
        let next_id = self
            .tracks
            .iter()
            .map(|t| t.track_id)
            .max()
            .unwrap_or(0)
            .saturating_add(1);

        let mvhd = build_mvhd(MOVIE_TIMESCALE, movie_dur, next_id);
        bx(b"moov", &[mvhd, traks.concat()].concat())
    }

    /// Count in `lost`, at the end, the units that were left out.
    pub fn set_lost(&mut self, lost: packetizer::LostUnits) {
        self.lost = Some(lost);
    }

    fn finish_inner(&mut self) -> io::Result<()> {
        self.timeline.report_damaged(None, self.lost.as_ref());
        if self.damaged_units > 0 {
            tracing::warn!(
                target: "mp4",
                frames = self.damaged_units,
                "mp4: damaged video access units; what was not a whole NAL, and what predicted \
                 from a lost keyframe, was left out"
            );
            if let Some(lost) = &self.lost {
                lost.add(self.damaged_units);
            }
        }
        self.timeline
            .check_drops(self.timeline.dropped_total(), self.frames_mapped)?;
        if self.dropped_pre_key > 0 {
            tracing::warn!(
                target: "mp4",
                dropped = self.dropped_pre_key,
                "mp4: video frames before the first keyframe were left out"
            );
        }
        // A track without samples, or without a sample entry to describe them, makes no valid
        // `trak`. The bytes of the second kind stay in `mdat`, where nothing names them.
        let dropped = &mut self.dropped;
        self.tracks.retain(|t| {
            let (why, what) = if t.samples.is_empty() {
                (SkipReason::NoSamples, "track received no samples")
            } else if t.media == Media::Audio && t.audio_entry.is_none() {
                let what = "no audio frame yielded a parseable sample entry";
                (SkipReason::UndescribableAudio, what)
            } else {
                return true;
            };
            tracing::warn!(
                target: "mp4",
                stream = t.stream_idx,
                codec = ?t.codec,
                samples = t.samples.len(),
                "mp4: {what}, dropping it (see final_report)"
            );
            dropped.push((t.stream_idx, why));
            false
        });
        if self.tracks.is_empty() {
            return Err(Error::Empty.into());
        }
        for i in 0..self.tracks.len() {
            let t = &mut self.tracks[i];
            let mut repaired = match t.media {
                Media::Video => repair_far_pictures(&mut t.samples),
                Media::Audio => repair_audio_times(&mut t.samples),
            };
            if t.media == Media::Audio {
                repaired += repair_early_start(&mut self.tracks, i);
            }
            let t = &self.tracks[i];
            if t.dolby_vision {
                tracing::warn!(
                    target: "mp4",
                    stream = t.stream_idx,
                    "mp4: the track is not signalled as Dolby Vision"
                );
            }
            if repaired > 0 {
                tracing::warn!(
                    target: "mp4",
                    stream = t.stream_idx,
                    samples = repaired,
                    "mp4: damaged timestamps were replaced from the ones around them"
                );
            }
        }
        // Patch the mdat 64-bit largesize: header (16) + payload.
        let mdat_total = 16 + self.mdat_payload;
        self.writer.seek(SeekFrom::Start(self.mdat_start + 8))?;
        self.writer.write_all(&mdat_total.to_be_bytes())?;

        let moov = self.build_moov();
        let moov_len = moov.len() as u64;
        let gap = self.reserve.checked_sub(moov_len);
        match gap {
            Some(g) if faststart_fits(g) => {
                self.writer.seek(SeekFrom::Start(self.hole_start))?;
                self.writer.write_all(&moov)?;
                if g >= 8 {
                    // Only the header: the body is what is left of the hole.
                    self.writer.write_all(&(g as u32).to_be_bytes())?;
                    self.writer.write_all(b"free")?;
                }
            }
            _ => {
                // `moov` goes to the end, and the hole stays the `free` box it is.
                tracing::warn!(
                    target: "mp4",
                    bytes = moov_len,
                    reserved = self.reserve,
                    "mp4: the index does not fit the space kept for it at the front; it stands at \
                     the end, and a player needs the whole file before it can start"
                );
                self.writer.seek(SeekFrom::End(0))?;
                self.writer.write_all(&moov)?;
            }
        }
        self.writer.seek(SeekFrom::End(0))?;
        self.writer.flush()
    }
}

impl<W: Write + Seek + Send> FrameSink for Mp4Sink<W> {
    fn write(&mut self, frame: &Frame) -> io::Result<()> {
        if self.ended.is_some() {
            return Err(packetizer::Error::Closed.into());
        }
        if self.excluded.drop_frame(frame.track) {
            if !self.dropped.iter().any(|&(i, _)| i == frame.track) {
                self.dropped.push((frame.track, SkipReason::Mp2Extension));
            }
            return Ok(());
        }
        let Some(slot) = self.route.get(frame.track).copied().flatten() else {
            return Ok(()); // excluded track (or out of range)
        };
        let t = &mut self.tracks[slot];
        // Derive the audio sample entry opportunistically from whichever frame parses
        // first; it's only needed at finish(), which reports a track that got none.
        if t.media == Media::Audio
            && t.audio_entry.is_none()
            && let Some(entry) =
                audio::dolby_dts_sample_entry(t.codec, &frame.data, t.audio_timescale)
                    .or_else(|| audio::mpeg_sample_entry(t.codec, &frame.data, &t.codec_private))
        {
            // A rate the title could not name (e.g. 22.05 kHz MP3) comes from the entry.
            if t.audio_timescale == 0 {
                t.audio_timescale = audio::entry_sample_rate(&entry).unwrap_or(0);
            }
            t.audio_entry = Some(entry);
        }
        // Onto the continuous timeline first; `None` is material outside the clip marks.
        let is_video = t.media == Media::Video;
        let drives = Some(frame.track) == self.ref_video;
        let video = is_video.then_some(frame.keyframe);
        let Some(pts_ns) = self.timeline.map_frame(frame, drives, video) else {
            return Ok(());
        };
        self.frames_mapped += 1;
        // Same rule as the Annex B outputs: no whole NAL, or behind a lost keyframe, is left out.
        let n = is_video.then(|| nal_length_size(t.codec, Some(&t.codec_private)));
        let loss = &mut self.key_loss[slot];
        if let Some(n) = n
            && !loss.admit(t.codec, &frame.data, n, frame.keyframe, pts_ns)
        {
            self.damaged_units += 1;
            return Ok(());
        }
        // Nothing decodes before the first video keyframe: it is not stored.
        if is_video && !frame.keyframe && t.samples.is_empty() {
            self.dropped_pre_key += 1;
            return Ok(());
        }
        let tail = n.map_or(0, |n| cut_tail(&frame.data, n));
        self.damaged_units += u64::from(tail > 0);
        let data = &frame.data[..frame.data.len() - tail];
        let offset = self.mdat_start + 16 + self.mdat_payload;
        if let Err(e) = self.writer.write_all(data) {
            // Part of it may be written: nothing after it would be where the index says.
            self.ended = Some(false);
            return Err(e);
        }
        self.mdat_payload += data.len() as u64;
        t.samples.push(Sample {
            offset,
            size: data.len() as u32,
            pts_ns,
            keyframe: frame.keyframe,
        });
        Ok(())
    }

    fn finish(&mut self) -> io::Result<()> {
        // Not re-run on retry: the drops would be recorded twice.
        packetizer::finish_once(self, |s| &mut s.ended, Self::finish_inner)
    }

    // The streams finish() had to drop — see final_report() for reasons. Folded into
    // MuxOutcome::undelivered_streams so callers learn this programmatically.
    fn undelivered_streams(&self) -> Vec<usize> {
        self.dropped.iter().map(|&(i, _)| i).collect()
    }
}

// ── per-track box assembly ───────────────────────────────────────────────────

/// Per-track start delay: how far each track starts after the first one to start (the shared
/// t=0).
fn start_delays_ns(tracks: &[Track]) -> Vec<i64> {
    let starts: Vec<_> = tracks.iter().map(track_start_ns).collect();
    let origin = starts.iter().flatten().copied().min().unwrap_or(0);
    let delay = |start: Option<i64>| start.map_or(0, |s| s.saturating_sub(origin));
    starts.into_iter().map(delay).collect()
}

// Where a track starts: at its earliest sample, or at its first one where the durations count
// from that.
fn track_start_ns(t: &Track) -> Option<i64> {
    if t.media == Media::Audio {
        let ts = t.audio_timescale.max(1);
        if counts_from_first(&audio_ticks(&t.samples, ts), ts) {
            return t.samples.first().map(|s| s.pts_ns);
        }
    }
    t.samples.iter().map(|s| s.pts_ns).min()
}

/// `edts` with an empty edit of `delay_ns` followed by the whole media; empty when no delay.
fn build_edts(delay_ns: i64, media_secs: f64) -> Vec<u8> {
    if delay_ns <= 0 {
        return Vec::new();
    }
    let ticks = |ns: f64| (ns * MOVIE_TIMESCALE as f64 / NS as f64) as u64;
    let mut body = Vec::new();
    body.extend_from_slice(&2u32.to_be_bytes());
    for (dur, media_time) in [
        (ticks(delay_ns as f64), -1i64),
        ((media_secs * MOVIE_TIMESCALE as f64) as u64, 0),
    ] {
        body.extend_from_slice(&dur.to_be_bytes());
        body.extend_from_slice(&media_time.to_be_bytes());
        body.extend_from_slice(&1u16.to_be_bytes()); // media_rate_integer
        body.extend_from_slice(&0u16.to_be_bytes()); // media_rate_fraction
    }
    bx(b"edts", &fullbox(b"elst", 1, 0, &body))
}

/// Build a track's `trak` box and return `(bytes, duration_seconds)`.
fn build_trak_at(t: &Track, delay_ns: i64) -> (Vec<u8>, f64) {
    let (mdia, width, height, secs) = match t.media {
        Media::Video => build_video_mdia(t),
        Media::Audio => build_audio_mdia(t),
    };
    let end = secs + delay_ns.max(0) as f64 / NS as f64;
    // tkhd.duration is in the MOVIE timescale, not the track's media timescale.
    let tkhd_dur = (end * MOVIE_TIMESCALE as f64) as u64;
    let audio = t.media == Media::Audio;
    let tkhd = build_tkhd(t.track_id, width, height, tkhd_dur, audio);
    let trak = bx(b"trak", &[tkhd, build_edts(delay_ns, secs), mdia].concat());
    (trak, end)
}

/// tkhd display size and `pasp` for a coded `w` x `h` shown at `aspect`.
fn display_geometry(w: u32, h: u32, aspect: Option<(u32, u32)>) -> (u32, u32, Option<(u32, u32)>) {
    let plain = (w, h, None);
    let Some((an, ad)) = aspect else {
        return plain;
    };
    if w == 0 || h == 0 || an == 0 || ad == 0 {
        return plain;
    }
    let (an, ad) = (u64::from(an), u64::from(ad));
    let width = (u64::from(h) * an + ad / 2) / ad;
    if width == 0 || width > 0xFFFF {
        return plain;
    }
    let (hs, vs) = (an * u64::from(h), ad * u64::from(w));
    let pasp = packetizer::picture::lowest_terms(hs.into(), vs.into()).filter(|(hs, vs)| hs != vs);
    (width as u32, h, pasp)
}

// (`mdia`, displayed width and height, duration in seconds) of a video track.
fn build_video_mdia(t: &Track) -> (Vec<u8>, u32, u32, f64) {
    let timing = VideoTiming::derive(&t.samples);
    // Presentation, not decode, extent: lost frames leave CTS beyond the decode duration.
    let secs = timing.presentation_end() as f64 / timing.timescale as f64;

    let (display_width, display_height, pasp) = display_geometry(t.width, t.height, t.aspect);
    let stsd = build_visual_stsd(t.codec, &t.codec_private, t.width, t.height, t.colr, pasp);
    let stbl = build_video_stbl(stsd, &t.samples, &timing);
    let mdia = build_mdia(t, timing.timescale, timing.total_duration(), stbl);
    (mdia, display_width, display_height, secs)
}

// As `build_video_mdia`; an audio track has no size.
fn build_audio_mdia(t: &Track) -> (Vec<u8>, u32, u32, f64) {
    let ts = t.audio_timescale.max(1);
    let durs = audio_sample_durations(&t.samples, ts);
    let media_dur: u64 = durs.iter().map(|&d| d as u64).sum();

    // finish() dropped the audio tracks without one.
    let mut entry = t.audio_entry.clone().unwrap_or_default();
    if media_dur > 0 {
        let bytes: u128 = t.samples.iter().map(|s| s.size as u128).sum();
        let avg = bytes * 8 * ts as u128 / media_dur as u128;
        audio::set_dtsh_rates(&mut entry, avg.min(u32::MAX as u128) as u32);
    }
    let stbl = build_audio_stbl(entry, &t.samples, &durs);
    let mdia = build_mdia(t, ts, media_dur, stbl);
    (mdia, 0, 0, media_dur as f64 / ts as f64)
}

// ── damaged picture times ────────────────────────────────────────────────────

// Good pictures searched for the slot a damaged one left.
const SLOT_SEARCH: usize = 128;

/// Give each picture with a damaged far-off time the display slot the good ones left free,
/// searched from JUMP_RETURN_NS before the jump: a B picture belongs before the frontier.
/// Returns how many.
///
/// A picture over FORWARD_JUMP_NS away from the latest before it, when one of the next
/// JUMP_PICTURES is back within JUMP_RETURN_NS of where it left, had a damaged time. A seam plan
/// does not apply this rule of timeline.rs, so it is applied here.
fn repair_far_pictures(samples: &mut [Sample]) -> usize {
    let Some(mut high) = samples.first().map(|s| s.pts_ns) else {
        return 0;
    };
    // The last real gap: the frontier before it, and the picture that ends it.
    let mut gap: Option<(i64, usize)> = None;
    // (the frontier it left, its damaged time, sample index)
    let mut bad: Vec<(i64, i64, usize)> = Vec::new();
    let mut i = 1;
    while i < samples.len() {
        let p = samples[i].pts_ns;
        let far = |q: i64| {
            let off = q.saturating_sub(high);
            off.saturating_abs() > FORWARD_JUMP_NS && (off > 0) == (p > high)
        };
        // B pictures from before or inside a real gap may follow the picture that ends it.
        let across = gap.is_some_and(|(left, end)| {
            i - end <= JUMP_PICTURES as usize && p >= left.saturating_sub(JUMP_RETURN_NS)
        });
        if far(p) && (p > high || !across) {
            let end = samples.len().min(i + 1 + JUMP_PICTURES as usize);
            let back = (i + 1..end).find(|&j| {
                samples[j].pts_ns.saturating_sub(high).saturating_abs() <= JUMP_RETURN_NS
            });
            // After a real gap with B pictures across it the film goes on from the far time;
            // after damage it goes on from where it left.
            let goes_on = |back: usize| {
                let last = samples.len().min(back + 1 + JUMP_PICTURES as usize) - 1;
                far(samples[last].pts_ns)
            };
            // A step far back right before the end has nothing after it to return.
            let tail = back.is_none()
                && p < high
                && end == samples.len()
                && !far(samples[i - 1].pts_ns)
                && samples[i..].iter().all(|s| far(s.pts_ns));
            let back = back.filter(|&b| !goes_on(b));
            if let Some(back) = back.or(tail.then_some(end)) {
                bad.extend((i..back).map(|j| (high, samples[j].pts_ns, j)));
                i = back;
                continue;
            }
        }
        if far(p) && p > high {
            gap = Some((high, i));
        }
        high = high.max(p);
        i += 1;
    }
    if bad.is_empty() {
        return 0;
    }
    let skip: std::collections::HashSet<usize> = bad.iter().map(|b| b.2).collect();
    let mut good: Vec<i64> = (samples.iter().enumerate())
        .filter(|(i, _)| !skip.contains(i))
        .map(|(_, s)| s.pts_ns)
        .collect();
    good.sort_unstable();
    for &(high, _, i) in &bad {
        samples[i].pts_ns = high;
    }
    let (timescale, dur) = detect_rate(samples);
    let median = (i64::from(dur) * NS / i64::from(timescale)).max(1);
    // With 2- and 3-field pictures in turn the median is the 3-field step, and the short one
    // 2/3 of it. Half of it is another rate, not pulldown.
    let frame = short_step(&good)
        .filter(|s| (median / 5 * 3..median / 4 * 3).contains(s))
        .unwrap_or(median);
    let repaired = bad.len();
    bad.sort_unstable();
    let mut last = i64::MIN;
    for (high, _, i) in bad {
        let from = high.saturating_sub(JUMP_RETURN_NS).max(last);
        let k = good.partition_point(|&p| p <= from);
        // `good` is never empty: the first sample is never bad.
        let mut before = good[k.saturating_sub(1)].max(last);
        let mut slot = high.max(last).saturating_add(frame / 2);
        for n in k..k + SLOT_SEARCH {
            match good.get(n) {
                // A pulldown step is 1.5 short steps, a missing picture leaves at least 2.
                Some(&p) if p.saturating_sub(before) < frame + frame * 3 / 4 => before = p,
                // A real gap that the film had left behind is no free slot.
                Some(&p) if p <= high && p.saturating_sub(before) > FORWARD_JUMP_NS => before = p,
                _ => {
                    slot = before.saturating_add(frame);
                    break;
                }
            }
        }
        samples[i].pts_ns = slot;
        last = slot;
    }
    repaired
}

// The short step of `pts` (in display order): the lower quartile, so with 2- and 3-field
// pictures in turn it is the 2-field one.
fn short_step(pts: &[i64]) -> Option<i64> {
    let steps = sorted_steps(pts);
    steps.get(steps.len() / 4).copied()
}

// The steps between the times of `pts` (in display order) above zero, shortest first.
fn sorted_steps(pts: &[i64]) -> Vec<i64> {
    let steps = pts.windows(2).map(|w| w[1].saturating_sub(w[0]));
    let mut steps: Vec<i64> = steps.filter(|&d| d > 0).collect();
    steps.sort_unstable();
    steps
}

// ── timing ───────────────────────────────────────────────────────────────────

/// Video timing: composition times plus a decode clock, constant for constant-rate video.
struct VideoTiming {
    timescale: u32,
    sample_dur: u32,
    cts: Vec<i64>,
    /// Every frame sits within half a frame of `i * sample_dur`.
    constant: bool,
    /// Decode times: `i * sample_dur` at a constant rate, else the PTS in order.
    dts: Vec<i64>,
}

impl VideoTiming {
    fn derive(samples: &[Sample]) -> Self {
        let (timescale, sample_dur) = detect_rate(samples);
        let min_pts = samples.iter().map(|s| s.pts_ns).min().unwrap_or(0);
        let cts_at = |timescale: u32| -> Vec<i64> {
            samples
                .iter()
                .map(|s| {
                    // Round to nearest tick: truncation lands CFR PTS one tick low.
                    let num = (s.pts_ns as i128 - min_pts as i128) * timescale as i128;
                    ((num + NS as i128 / 2) / NS as i128) as i64
                })
                .collect()
        };
        let timing = Self::new(timescale, sample_dur, cts_at(timescale));
        // A whole-fps timescale cannot express any other frame duration.
        if timescale < 1000 && !timing.constant {
            let fine = timescale * 1000;
            return Self::new(fine, sample_dur.saturating_mul(1000), cts_at(fine));
        }
        timing
    }
    fn new(timescale: u32, sample_dur: u32, cts: Vec<i64>) -> Self {
        let d = i64::from(sample_dur);
        let mut dts = cts.clone();
        dts.sort_unstable();
        let constant = dts.iter().enumerate().all(|(i, &c)| {
            let off = c.saturating_sub((i as i64).saturating_mul(d));
            off.saturating_abs().saturating_mul(2) <= d
        });
        if constant {
            for (i, t) in dts.iter_mut().enumerate() {
                *t = (i as i64).saturating_mul(d);
            }
        }
        Self {
            timescale,
            sample_dur,
            cts,
            constant,
            dts,
        }
    }
    // Decode durations; the last frame lasts one nominal frame.
    fn durs(&self) -> Vec<u32> {
        let mut durs: Vec<u32> = self
            .dts
            .windows(2)
            .map(|w| w[1].saturating_sub(w[0]).clamp(0, i64::from(u32::MAX)) as u32)
            .collect();
        if !self.dts.is_empty() {
            durs.push(self.sample_dur);
        }
        durs
    }
    fn total_duration(&self) -> u64 {
        self.durs().iter().map(|&d| u64::from(d)).sum()
    }
    // Where the last frame to present ends; past `total_duration` when frames were lost.
    fn presentation_end(&self) -> u64 {
        let last = self.cts.iter().copied().max().unwrap_or(0).max(0) as u64;
        self.total_duration()
            .max(last.saturating_add(self.sample_dur as u64))
    }
    fn ctts(&self) -> Vec<i32> {
        self.cts
            .iter()
            .zip(&self.dts)
            .map(|(&c, &d)| {
                c.saturating_sub(d)
                    .clamp(i64::from(i32::MIN), i64::from(i32::MAX)) as i32
            })
            .collect()
    }
}

// Samples within which a damaged jump must come back; later it is a real gap or step.
const AUDIO_JUMP_SAMPLES: usize = 64;

// Times over DISCONTINUITY_BACKSTEP_NS from the one before, when one of the next
// AUDIO_JUMP_SAMPLES is back within it, were damaged: they are spread evenly between their
// good neighbours. Returns how many.
fn repair_audio_times(samples: &mut [Sample]) -> usize {
    const LIMIT: i64 = DISCONTINUITY_BACKSTEP_NS;
    let Some(mut good) = samples.first().map(|s| s.pts_ns) else {
        return 0;
    };
    let mut repaired = 0;
    let mut i = 1;
    while i < samples.len() {
        let off = samples[i].pts_ns.saturating_sub(good);
        if off.saturating_abs() > LIMIT {
            let end = samples.len().min(i + 1 + AUDIO_JUMP_SAMPLES);
            // A real step back climbs to where it left sample by sample; damage ends in a jump.
            let back = (i + 1..end).find(|&j| {
                let (p, before) = (samples[j].pts_ns, samples[j - 1].pts_ns);
                p.saturating_sub(good).saturating_abs() <= LIMIT
                    && (off > 0 || p.saturating_sub(before).saturating_abs() > LIMIT)
            });
            if let Some(back) = back {
                let span = samples[back].pts_ns.saturating_sub(good).max(0);
                let step = span / (back - i + 1) as i64;
                for (k, s) in samples[i..back].iter_mut().enumerate() {
                    s.pts_ns = good.saturating_add(step.saturating_mul(k as i64 + 1));
                }
                repaired += back - i;
                i = back;
            }
        }
        good = samples[i].pts_ns;
        i += 1;
    }
    repaired
}

// Most sound samples that one damaged first time takes along: those of one packet.
const EARLY_SAMPLES: usize = 4;

// The sample of a sound track after a gap over FORWARD_JUMP_NS right behind its start.
fn after_early_gap(t: &Track) -> Option<usize> {
    let gap = |k: usize| {
        let (before, after) = (t.samples[k - 1].pts_ns, t.samples[k].pts_ns);
        after.saturating_sub(before)
    };
    let near_start = t.samples.len().min(EARLY_SAMPLES + 1);
    (1..near_start).find(|&k| t.media == Media::Audio && gap(k) > FORWARD_JUMP_NS)
}

// Without clip marks a damaged first time leaves the sound of track `i` far ahead of all that
// follows. Where no other track has anything in that gap, what lies ahead of it goes right
// before the rest. Returns how many samples.
fn repair_early_start(tracks: &mut [Track], i: usize) -> usize {
    let Some(rest) = after_early_gap(&tracks[i]) else {
        return 0;
    };
    let samples = &tracks[i].samples;
    let resumes = samples[rest].pts_ns;
    // Another sound track may have the same damage.
    let starts = |t: &Track| match after_early_gap(t) {
        Some(k) => Some(t.samples[k].pts_ns),
        None => track_start_ns(t),
    };
    let others_later = (tracks.iter().enumerate()).all(|(k, t)| {
        k == i || starts(t).is_none_or(|s| s > resumes.saturating_sub(FORWARD_JUMP_NS))
    });
    if !others_later {
        return 0;
    }
    let after: Vec<i64> = samples[rest..].iter().map(|s| s.pts_ns).collect();
    let steps = sorted_steps(&after);
    let step = steps.get(steps.len() / 2).copied().unwrap_or(NS / 30);
    let gap = resumes.saturating_sub(samples[rest - 1].pts_ns);
    let shift = gap.saturating_sub(step);
    for s in &mut tracks[i].samples[..rest] {
        s.pts_ns = s.pts_ns.saturating_add(shift);
    }
    rest
}

// The times of `samples` in ticks.
fn audio_ticks(samples: &[Sample], timescale: u32) -> Vec<i64> {
    samples
        .iter()
        .map(|s| ns_to_ticks(s.pts_ns, timescale))
        .collect()
}

fn ns_to_ticks(ns: i64, timescale: u32) -> i64 {
    let num = i128::from(ns) * i128::from(timescale) + i128::from(NS) / 2;
    num.div_euclid(i128::from(NS)) as i64
}

// Whether a later sample lies so far back, before the first one, that it must not decide where
// the track starts. Past the timeline's own discontinuity limit no step back is real.
fn counts_from_first(at: &[i64], timescale: u32) -> bool {
    let slack = ns_to_ticks(DISCONTINUITY_BACKSTEP_NS, timescale);
    let (Some(&start), Some(&first)) = (at.iter().min(), at.first()) else {
        return false;
    };
    let mut placed = start;
    start < first
        && at[1..].iter().any(|&next| {
            let far = placed.saturating_sub(next) > slack;
            placed = placed.max(next);
            far
        })
}

/// Per-sample audio decode durations; a backward PTS step is recovered from the samples
/// after it. The last sample repeats the last non-zero duration, or the median one where that
/// is a gap.
fn audio_sample_durations(samples: &[Sample], timescale: u32) -> Vec<u32> {
    let at = audio_ticks(samples, timescale);
    let clamped = |d: i64| d.clamp(0, i64::from(u32::MAX));
    let mut durs: Vec<u32> = if counts_from_first(&at, timescale) {
        let steps = at.windows(2).map(|w| w[1].saturating_sub(w[0]));
        steps.map(|d| clamped(d) as u32).collect()
    } else {
        // An overshoot past the limit is not paid back.
        let slack = ns_to_ticks(DISCONTINUITY_BACKSTEP_NS, timescale);
        // Where the next sample starts in the written track.
        let mut placed = at.iter().copied().min().unwrap_or(0);
        let mut step = |next: i64| {
            if placed.saturating_sub(next) > slack {
                placed = next;
            }
            let d = clamped(next.saturating_sub(placed));
            placed = placed.saturating_add(d);
            d as u32
        };
        at.iter().skip(1).map(|&next| step(next)).collect()
    };
    if !samples.is_empty() {
        let last = durs.iter().rev().copied().find(|&d| d > 0);
        let mut steps: Vec<u32> = durs.iter().copied().filter(|&d| d > 0).collect();
        steps.sort_unstable();
        let slack = ns_to_ticks(DISCONTINUITY_BACKSTEP_NS, timescale);
        let usual = (steps.get(steps.len().saturating_sub(1) / 2).copied())
            .filter(|&d| i64::from(d) <= slack)
            .unwrap_or(timescale / 30);
        durs.push(last.filter(|&d| d / 2 <= usual).unwrap_or(usual));
    }
    durs
}

/// How far a measured rate may sit from a standard one and still be taken for it.
const RATE_TOLERANCE_FPS: f64 = 0.5;

/// The standard rate nearest to `fps`, if one is near. Nearest, not first: 24 fps is also
/// within the tolerance of 24000/1001.
pub(crate) fn nearest_std_rate(fps: f64) -> Option<FrameRate> {
    use FrameRate::*;
    let off = |rate: &FrameRate| {
        let (n, d) = rate.as_fraction();
        (fps - f64::from(n) / f64::from(d)).abs()
    };
    [F23_976, F24, F25, F29_97, F30, F50, F59_94, F60]
        .into_iter()
        .min_by(|a, b| off(a).total_cmp(&off(b)))
        .filter(|rate| off(rate) < RATE_TOLERANCE_FPS)
}

/// Detect the constant frame rate from the median presentation delta, snapping
/// to the nearest standard rate. Falls back to a 90 kHz timescale and the duration in whole
/// ticks when nothing matches (non-standard / too few samples).
fn detect_rate(samples: &[Sample]) -> (u32, u32) {
    let mut pts: Vec<i64> = samples.iter().map(|s| s.pts_ns).collect();
    pts.sort_unstable();
    let steps = sorted_steps(&pts);
    let Some(&median) = steps.get(steps.len() / 2) else {
        return (90_000, 3_003);
    };
    if let Some(rate) = nearest_std_rate(NS as f64 / median as f64) {
        return rate.as_fraction();
    }
    let dur = ((median as i128 * 90_000) / NS as i128).clamp(1, i128::from(u32::MAX)) as u32;
    (90_000, dur)
}

// ── box builders ─────────────────────────────────────────────────────────────

/// `ftyp` — major brand `isom`, compatible brands incl. the codec brand.
fn build_ftyp(codec: Codec) -> Vec<u8> {
    let brand: &[u8] = match codec {
        Codec::Hevc => b"hvc1",
        Codec::H264 => b"avc1",
        _ => b"",
    };
    let version = 0x200u32.to_be_bytes();
    bx(
        b"ftyp",
        &[&b"isom"[..], &version, b"isomiso2mp41", brand].concat(),
    )
}

// The unity `matrix` of `mvhd` and `tkhd`.
fn unity_matrix() -> Vec<u8> {
    [0x1_0000u32, 0, 0, 0, 0x1_0000, 0, 0, 0, 0x4000_0000]
        .map(u32::to_be_bytes)
        .concat()
}

fn build_mvhd(timescale: u32, duration: u64, next_track_id: u32) -> Vec<u8> {
    let body = [
        &[0u8; 16][..], // creation_time, modification_time
        &timescale.to_be_bytes(),
        &duration.to_be_bytes(),
        &0x0001_0000u32.to_be_bytes(), // rate 1.0
        &0x0100u16.to_be_bytes(),      // volume 1.0
        &[0u8; 10],
        &unity_matrix(),
        &[0u8; 24],
        &next_track_id.to_be_bytes(),
    ];
    fullbox(b"mvhd", 1, 0, &body.concat())
}

fn build_tkhd(track_id: u32, width: u32, height: u32, duration: u64, audio: bool) -> Vec<u8> {
    let volume = if audio { 0x0100u16 } else { 0 };
    let body = [
        &[0u8; 16][..], // creation, modification
        &track_id.to_be_bytes(),
        &[0u8; 4], // reserved
        &duration.to_be_bytes(),
        &[0u8; 10],                      // reserved, layer
        &u16::from(audio).to_be_bytes(), // alternate_group: one for all audio
        &volume.to_be_bytes(),
        &[0u8; 2],
        &unity_matrix(),
        &(width << 16).to_be_bytes(),
        &(height << 16).to_be_bytes(),
    ];
    fullbox(b"tkhd", 1, 0x07, &body.concat())
}

fn build_mdia(t: &Track, timescale: u32, duration: u64, stbl: Vec<u8>) -> Vec<u8> {
    // The media header is all zero: graphicsmode and opcolor, or balance.
    let (handler, name, header): (_, &[u8], _) = match t.media {
        Media::Video => (b"vide", b"VideoHandler\0", fullbox(b"vmhd", 0, 1, &[0; 8])),
        Media::Audio => (b"soun", b"SoundHandler\0", fullbox(b"smhd", 0, 0, &[0; 4])),
    };
    let mdhd = [
        &[0u8; 16][..], // creation_time, modification_time
        &timescale.to_be_bytes(),
        &duration.to_be_bytes(),
        &t.language,
        &[0u8; 2],
    ];
    let hdlr = [&[0u8; 4][..], handler, &[0u8; 12], name];
    let dref = one_entry(&fullbox(b"url ", 0, 1, &[]));
    let dinf = bx(b"dinf", &fullbox(b"dref", 0, 0, &dref));
    let body = [
        fullbox(b"mdhd", 1, 0, &mdhd.concat()),
        fullbox(b"hdlr", 0, 0, &hdlr.concat()),
        bx(b"minf", &[header, dinf, stbl].concat()),
    ];
    bx(b"mdia", &body.concat())
}

// Colour signalling for `colr` (nclx, ISO/IEC 14496-12 §12.1.5).
fn video_colr(stream: &DiscStream) -> Option<(u16, u16, u16, bool)> {
    let DiscStream::Video(v) = stream else {
        return None;
    };
    // Nothing usable to signal: the resolver returns CICP "unspecified" (2/2/2)
    // here, but an absent `colr` box already means that, so omit it instead.
    if v.measured_cicp.is_none() && v.color_space == titles::ColorSpace::Unknown {
        return None;
    }
    let (matrix, transfer, primaries, range) = titles::cicp::cicp_for_video(v);
    Some((
        primaries as u16,
        transfer as u16,
        matrix as u16,
        // MeasuredCicp/Matroska Range: 2 = full, 1 = limited (the disc norm).
        range == 2,
    ))
}

/// Video `stbl`: sample entry + `stts` + `stss` + `ctts` + `stsc` +
/// `stsz` + `co64`.
fn build_video_stbl(stsd: Vec<u8>, samples: &[Sample], timing: &VideoTiming) -> Vec<u8> {
    let sync = (1u32..).zip(samples).filter(|(_, s)| s.keyframe);
    let stss = counted(sync.map(|(n, _)| n.to_be_bytes()));
    let stss = fullbox(b"stss", 0, 0, &stss);
    let [stsc, stsz, co64] = build_sample_places(samples);
    let (stts, ctts) = (build_stts(&timing.durs()), build_ctts(&timing.ctts()));
    bx(
        b"stbl",
        &[stsd, stts, stss, ctts, stsc, stsz, co64].concat(),
    )
}

/// Audio `stbl`: sample entry + run-length `stts` (per-sample durations) +
/// `stsc` + `stsz` + `co64`. No `stss` (every audio sample is a sync sample) and
/// no `ctts` (no reorder).
fn build_audio_stbl(sample_entry: Vec<u8>, samples: &[Sample], durs: &[u32]) -> Vec<u8> {
    let stsd = fullbox(b"stsd", 0, 0, &one_entry(&sample_entry));
    let [stsc, stsz, co64] = build_sample_places(samples);
    bx(
        b"stbl",
        &[stsd, build_stts(durs), stsc, stsz, co64].concat(),
    )
}

// One `stts` / `ctts` row: a run length and its value.
fn run_row(count: usize, value: u32) -> [u8; 8] {
    (((count as u64) << 32) | u64::from(value)).to_be_bytes()
}

/// `stts`: decode durations, run-length coalesced.
fn build_stts(durs: &[u32]) -> Vec<u8> {
    let runs = durs.chunk_by(|a, b| a == b);
    let rows = counted(runs.map(|r| run_row(r.len(), r[0])));
    fullbox(b"stts", 0, 0, &rows)
}

/// `ctts` version 1 (signed composition offsets), run-length coalesced.
fn build_ctts(offsets: &[i32]) -> Vec<u8> {
    let runs = offsets.chunk_by(|a, b| a == b);
    let rows = counted(runs.map(|r| run_row(r.len(), r[0] as u32)));
    fullbox(b"ctts", 1, 0, &rows)
}

/// `stsc`, `stsz` and `co64`: one sample per chunk, its size and its offset.
fn build_sample_places(samples: &[Sample]) -> [Vec<u8>; 3] {
    // first_chunk, samples_per_chunk, sample_description_index
    let stsc = one_entry(&[1u32; 3].map(u32::to_be_bytes).concat());
    let sizes = counted(samples.iter().map(|s| s.size.to_be_bytes()));
    // A common size of 0: each sample has its own.
    let stsz = [&[0u8; 4][..], &sizes].concat();
    let co64 = counted(samples.iter().map(|s| s.offset.to_be_bytes()));
    [
        fullbox(b"stsc", 0, 0, &stsc),
        fullbox(b"stsz", 0, 0, &stsz),
        fullbox(b"co64", 0, 0, &co64),
    ]
}

/// Visual `stsd` with one `hvc1`/`avc1` sample entry carrying the config record
/// (`hvcC`/`avcC`) and, when present, `colr` and `pasp` boxes.
fn build_visual_stsd(
    codec: Codec,
    codec_private: &[u8],
    width: u32,
    height: u32,
    colr: Option<(u16, u16, u16, bool)>,
    pasp: Option<(u32, u32)>,
) -> Vec<u8> {
    let (fourcc, cfg_type): (&[u8; 4], &[u8; 4]) = match codec {
        Codec::Hevc => (b"hvc1", b"hvcC"),
        _ => (b"avc1", b"avcC"),
    };
    let colr = colr.map_or_else(Vec::new, |(p, t, m, full)| {
        let cicp = [p, t, m].map(u16::to_be_bytes).concat();
        let range = [if full { 0x80 } else { 0x00 }];
        bx(b"colr", &[&b"nclx"[..], &cicp, &range].concat())
    });
    // ISO/IEC 14496-12 12.1.4: hSpacing then vSpacing.
    let pasp = pasp.map_or_else(Vec::new, |(h, v)| {
        bx(b"pasp", &[h.to_be_bytes(), v.to_be_bytes()].concat())
    });
    let entry = [
        &[0u8; 6][..],
        &1u16.to_be_bytes(), // data_reference_index
        &[0u8; 16],          // pre_defined, reserved, pre_defined[3]
        &(width as u16).to_be_bytes(),
        &(height as u16).to_be_bytes(),
        &0x0048_0000u32.to_be_bytes(),
        &0x0048_0000u32.to_be_bytes(),
        &[0u8; 4],
        &1u16.to_be_bytes(),      // frame_count
        &[0u8; 32],               // compressorname
        &0x0018u16.to_be_bytes(), // depth
        &0xFFFFu16.to_be_bytes(),
        &bx(cfg_type, codec_private),
        &colr,
        &pasp,
    ];
    let entry = bx(fourcc, &entry.concat());
    fullbox(b"stsd", 0, 0, &one_entry(&entry))
}

#[cfg(test)]
#[path = "../../../tests/testlog.rs"]
mod testlog;
#[cfg(test)]
#[path = "write_tests.rs"]
mod tests;
