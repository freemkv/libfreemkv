//! Matroska (MKV) muxer.
//!
//! Writes EBML header, Segment with tracks, clusters, and cues.
//! Designed for streaming writes: clusters are written as data arrives,
//! cues and seek head are finalized at the end.

mod block;
mod color;
mod finish;
mod fixups;
mod header;
mod state;
mod track;

use super::ebml;
use packetizer::decode_ts::DtsDeriver;
use packetizer::timeline::TimelineContinuity;
use std::collections::VecDeque;
use std::io::{self, Seek, Write};
use titles::{Chapter, Codec};

use block::{BlockRef, ForwardJump, HeldBlock, NS_PER_SEC, VFW_DTS_BIAS_90K};
use color::{mvc_codec_private, mvc_decoder_config_record};
use fixups::{
    ChannelFixup, FlagInterlacedFixup, FrameRateFixup, PgsForcedFixup, is_generated_truehd_name,
    uint_len,
};
use header::{
    write_audio, write_byte_at, write_chapters, write_ebml_header, write_mapping, write_seekhead,
    write_video,
};
use state::{CuePoint, TrackMap, TrackTraits};
pub use track::{MkvTrack, fit_refusal};
pub(crate) use track::{display_width, is_mappable};

/// BlockAddIDType "dvcC": a Dolby Vision configuration record.
pub(super) const BLOCK_ADD_ID_TYPE_DVCC: u64 = 0x6476_6343;

/// ASCII "dvvC": the same record's type for Dolby Vision profiles above 7.
pub(super) const BLOCK_ADD_ID_TYPE_DVVC: u64 = 0x6476_7643;

/// "mvcC": an MVCDecoderConfigurationRecord.
pub(super) const BLOCK_ADD_ID_TYPE_MVCC: u64 = 0x6D76_6343;

/// BlockAddID of the dependent view's units. 1 means a plain BlockAdditional (RFC 9559).
const BLOCK_ADD_ID_VALUE_MVC: u64 = 2;

/// MKV muxer. Call `write_frame_at_with_padding` for each frame, then `finish` at the end. After
/// an error of either the file may be cut anywhere: drop the muxer, do not go on. Only
/// `Error::TrackRange` has written nothing.
pub struct MkvMuxer<W: Write + Seek> {
    writer: W,
    segment_start: u64,
    cluster_open: bool,
    cluster_pos: u64,
    cluster_size_pos: u64,
    /// Offset of the next byte written, kept by the frame path (every write goes through
    /// `Tally`) so it never asks the writer: on a `BufWriter<File>` that is a flush and
    /// an lseek. Patches seek back here.
    pos: u64,
    /// `(size field offset, body size)` of every closed Cluster, written by `finish()` or
    /// when the list is full. Until then a Cluster carries the EBML unknown size, so a
    /// cut-short file still parses.
    cluster_sizes: Vec<(u64, u64)>,
    cluster_ts_ticks: i64,
    /// Reusable scratch buffer for ONE BlockGroup's head and trailer, not its payloads: the
    /// frame and an MVC dependent AU are written from their own slices (`write_block_group`).
    /// Built in memory, the group's size is known before it reaches the file, so there is no
    /// back-patch seek. Kept on the muxer so the allocation is made once, not per frame.
    block_group_buf: Vec<u8>,
    base_pts_ticks: Option<i64>,
    /// Per track: the last block time written (ticks after `base_pts_ticks`). The next must be
    /// later: players reject a DTS that is not, and some sound PTS land on the same tick.
    last_pts_ticks: TrackMap<i64>,
    /// What each track is, by track index.
    traits: Vec<TrackTraits>,
    /// The first video track, which drives the clip-boundary epochs. Not always index 0: a
    /// PMT may list sound first.
    primary_video_track: Option<usize>,
    /// Cross-clip timeline-continuity corrector (clip-boundary PTS rebasing).
    continuity: TimelineContinuity,
    /// The run's counters, told what damaged timestamps cost at finish.
    lost: Option<packetizer::LostUnits>,
    cues: Vec<CuePoint>,
    /// Cues were dropped to bound memory; said once.
    cues_thinned: bool,
    frame_count: u64,
    /// Frames dropped because no cluster was open yet. With video only a keyframe of the primary
    /// track opens one; without, frames ahead of any held keyframe and held frames older than the
    /// one that opened the output count too. `finish()` fails on `frame_count == 0` and logs this
    /// count; a PARTIAL drop is only logged.
    dropped_pre_cluster: u64,
    /// Audio and subtitles from between a clip's IN and its first usable keyframe, held until
    /// that keyframe opens a cluster. Without video: everything before the first frame that can
    /// open the output.
    pre_key: VecDeque<HeldBlock>,
    /// Without video: the track whose keyframes open every cluster after the first.
    sound_driver: usize,
    pre_key_bytes: usize,
    // Without video: PTS of the first held keyframe that waits at most SOUND_WAIT_NS for the
    // sound driver: sound, or any frame where all tracks are subtitles.
    waits_since_ns: Option<i64>,
    /// Dependent-view units (BlockAdditional) dropped because the track declares no mapping.
    additionals_dropped: u64,
    /// Ticks the timeline origin sits before the first video keyframe.
    origin_lead_ticks: i64,
    /// Per subtitle track: file offset of an open-ended block's 3-byte
    /// BlockDuration value, and that block's timestamp in ticks.
    subtitle_open_end: TrackMap<(u64, i64)>,
    /// `(offset of the 3-byte value, duration in ticks)` of every open-ended block the next
    /// one on its track ended before the cap, written by `finish()` or when the
    /// list is full. Until then the block carries the cap: a seek back here would flush the
    /// write buffer for every subtitle.
    subtitle_ends: Vec<(u64, u64)>,
    /// Per SeekHead entry: the ID it points at and the absolute file offset of its 8-byte
    /// SeekPosition value.
    seek_fixups: Vec<(u32, u64)>,
    /// `(ID, offset in the Segment)` of each element written that the SeekHead can point
    /// at. `finish()` voids the entry of one that is missing: Cues without a cue point, Tags
    /// without a duration.
    element_offsets: Vec<(u32, u64)>,
    /// Per track: payload bytes written, for its `BPS` tag.
    track_bytes: Vec<u64>,
    /// Track UIDs in track order (parallels `track_bytes`), for the BPS Targets.
    track_uids: Vec<u64>,
    /// Segment duration in seconds (from `Info`), for the BPS denominator.
    duration_secs: f64,
    /// File offset of the 8-byte DURATION value where the source declares no duration (HD DVD):
    /// `finish()` takes it from the muxed timeline.
    duration_patch_pos: Option<u64>,
    /// Highest block end (TimestampScale ticks) per track, without those proved damaged;
    /// the largest is the muxed runtime, for the DURATION placeholder.
    max_block_ticks: Vec<i64>,
    /// Time of the last cue on a cluster-driving keyframe (ticks).
    last_key_cue_ticks: Option<i64>,
    /// Per video track: time (ticks) of its last keyframe, which the `ReferenceBlock` of a later
    /// frame in a BlockGroup names.
    last_video_keyframe_ticks: Vec<Option<i64>>,
    /// Per AC-3, E-AC-3, MP2, DTS and TrueHD track: what its bitstream says about the channel
    /// count the header states, which an IFO or a playlist may have wrong or not at all.
    /// See [`ChannelFixup`].
    channel_fixups: TrackMap<ChannelFixup>,
    /// Per PGS track: what its display sets say about `FlagForced`. `finish()` sets it where
    /// every one is forced, and clears a label's only as `packetizer::codec::pgs::demotable`
    /// allows.
    pgs_forced_fixups: TrackMap<PgsForcedFixup>,
    /// Per video track: the scan type of its pictures. The header has that of the first one,
    /// which may be a leader of another kind; `finish()` writes what most pictures have.
    flag_interlaced_fixups: TrackMap<FlagInterlacedFixup>,
    /// The opening frames for a log of [`diag`](crate::diag); `None` on normal runs.
    opening_capture: Option<crate::diag::OpeningCapture>,
    /// Per track: file offset of a Void reserved for a CodecPrivate that was not
    /// known at header time (AAC), filled by [`Self::set_codec_private`].
    codec_private_reserves: TrackMap<u64>,
    /// Per MPEG-2 video track: the DefaultDuration measured from the kept frames.
    frame_rate_fixups: TrackMap<FrameRateFixup>,
    /// Per track: the DTS deriver of a `V_MS/VFW/FOURCC` video track (VC-1), else `None`.
    /// A VfW-compatibility track stores decode-order timestamps, the AVI convention: muxers
    /// write and players read DTS there. A PTS in display order reads back as a DTS going
    /// backwards at every B-picture. Empty without such a track.
    vfw_dts: Vec<Option<DtsDeriver>>,
    /// Kept frames of every track, in arrival order, held while a VfW deriver's
    /// start-up window waits for the unit that resolves it.
    dts_hold: VecDeque<HeldBlock>,
    dts_hold_bytes: usize,
    /// Per track: damaged timestamps far ahead, in the PTS a VfW deriver takes (used on a
    /// VfW track only) and in the block timestamps written.
    jumps: Vec<(ForwardJump, ForwardJump)>,
    /// Smallest and largest PTS (ns) in `dts_hold`.
    dts_hold_span: Option<(i64, i64)>,
}

// Bytes reserved for a late AAC CodecPrivate, all in one Void so the Tracks size never
// changes: the most one Void covers. ID (2), size (1-2) and an ASC of up to 125 bytes; one
// that carries a channel layout and its comment (ADTS channel_configuration 0) needs over 13.
const CODEC_PRIVATE_RESERVE: usize = 128;

// TimestampScale: nanoseconds per Matroska timestamp tick. 0.1 ms (100_000 ns) avoids
// collisions the classic 1 ms scale causes for B-frame-reordered video and TrueHD's 0.833 ms
// AUs.
const TIMESTAMP_SCALE_NS: i64 = 100_000;

// The writing program of a file whose caller names none.
pub(super) const OWN_APP: &str = concat!("freemkv-mkv ", env!("CARGO_PKG_VERSION"));

impl<W: Write + Seek> MkvMuxer<W> {
    /// [`Self::new_with_timing`] without timings.
    #[cfg(any(test, feature = "test-util"))]
    pub fn new(
        writer: W,
        tracks: &[MkvTrack],
        title: Option<&str>,
        duration_secs: f64,
        chapters: &[Chapter],
    ) -> io::Result<Self> {
        Self::new_with_timing(writer, tracks, &[], title, duration_secs, chapters)
    }

    /// Create a new MKV muxer: writes EBML header, Segment start, Info, Tracks, Chapters.
    pub fn new_with_timing(
        writer: W,
        tracks: &[MkvTrack],
        timings: &[packetizer::TrackTiming],
        title: Option<&str>,
        duration_secs: f64,
        chapters: &[Chapter],
    ) -> io::Result<Self> {
        Self::new_with_app(
            writer,
            tracks,
            timings,
            title,
            duration_secs,
            chapters,
            OWN_APP,
        )
    }

    /// [`Self::new_with_timing`] with the name of the writing program.
    pub(crate) fn new_with_app(
        mut writer: W,
        tracks: &[MkvTrack],
        timings: &[packetizer::TrackTiming],
        title: Option<&str>,
        duration_secs: f64,
        chapters: &[Chapter],
        app: &str,
    ) -> io::Result<Self> {
        let w = &mut writer;
        write_ebml_header(w)?;
        // The unknown size stands until `finish` fills it in (a cut-short file keeps it).
        ebml::write_id(w, ebml::SEGMENT)?;
        ebml::write_unknown_size(w)?;
        let segment_start = w.stream_position()?;
        let seek_fixups = write_seekhead(w, !chapters.is_empty())?;
        let mut element_offsets = vec![(ebml::INFO, w.stream_position()? - segment_start)];
        let info_pos = ebml::start_master(w, ebml::INFO)?;
        ebml::write_uint(w, ebml::TIMESTAMP_SCALE, TIMESTAMP_SCALE_NS as u64)?;
        // An unknown duration (HD DVD) is filled in by `finish`: the last 8 bytes.
        let known = duration_secs > 0.0;
        let duration_ticks = duration_secs * 1_000_000_000.0 / TIMESTAMP_SCALE_NS as f64;
        ebml::write_float(w, ebml::DURATION, if known { duration_ticks } else { 0.0 })?;
        let duration_end = w.stream_position()?;
        let duration_patch_pos = (!known).then(|| duration_end - 8);
        ebml::write_string(w, ebml::MUXING_APP, app)?;
        ebml::write_string(w, ebml::WRITING_APP, app)?;
        if let Some(t) = title {
            ebml::write_string(w, ebml::TITLE, t)?;
        }
        ebml::end_master(w, info_pos)?;

        element_offsets.push((ebml::TRACKS, w.stream_position()? - segment_start));
        let tracks_pos = ebml::start_master(w, ebml::TRACKS)?;
        let mut track_uids: Vec<u64> = Vec::with_capacity(tracks.len());
        let mut channel_fixups: TrackMap<ChannelFixup> = TrackMap::new();
        let mut pgs_forced_fixups: TrackMap<PgsForcedFixup> = TrackMap::new();
        let mut codec_private_reserves: TrackMap<u64> = TrackMap::new();
        let mut flag_interlaced_fixups: TrackMap<FlagInterlacedFixup> = TrackMap::new();
        let mut frame_rate_fixups: TrackMap<FrameRateFixup> = TrackMap::new();
        let mut traits: Vec<TrackTraits> = Vec::with_capacity(tracks.len());
        for (i, track) in tracks.iter().enumerate() {
            let track_uid = (i + 1) as u64 | 0x100_0000;
            track_uids.push(track_uid);
            // `None` for a track that is not 3D, or with unusable parameter sets. It decides on
            // the CodecPrivate extension, the mapping and the BlockAdditionals alike.
            let mvc_record = (track.mvc_params.as_ref())
                .and_then(|(sps, pps)| mvc_decoder_config_record(sps, pps));
            let is_video = track.track_type == ebml::TRACK_TYPE_VIDEO;
            traits.push(TrackTraits {
                is_video,
                is_subtitle: track.track_type == ebml::TRACK_TYPE_SUBTITLE,
                is_vobsub: track.codec_id == ebml::CODEC_VOBSUB,
                has_mvc_mapping: mvc_record.is_some(),
                default_duration_ns: track.default_duration_ns,
            });
            let entry_pos = ebml::start_master(w, ebml::TRACK_ENTRY)?;
            ebml::write_uint(w, ebml::TRACK_NUMBER, (i + 1) as u64)?;
            ebml::write_uint(w, ebml::TRACK_UID, track_uid)?;
            ebml::write_uint(w, ebml::TRACK_TYPE, track.track_type)?;
            let timing = timings.get(i).copied().unwrap_or_default();
            if timing.codec_delay_ns > 0 {
                ebml::write_uint(w, ebml::CODEC_DELAY, timing.codec_delay_ns)?;
            }
            if timing.seek_preroll_ns > 0 {
                ebml::write_uint(w, ebml::SEEK_PRE_ROLL, timing.seek_preroll_ns)?;
            }
            if mvc_record.is_some() {
                ebml::write_uint(w, ebml::MAX_BLOCK_ADDITION_ID, BLOCK_ADD_ID_VALUE_MVC)?;
            }
            ebml::write_uint(w, ebml::FLAG_LACING, 0)?;
            ebml::write_string(w, ebml::CODEC_ID, track.codec_id)?;
            ebml::write_string(w, ebml::LANGUAGE, &track.language)?;
            let mut name_layout = None;
            if !track.name.is_empty() {
                ebml::write_string(w, ebml::TRACK_NAME, &track.name)?;
                if track.codec_id == ebml::CODEC_TRUEHD && is_generated_truehd_name(&track.name) {
                    name_layout = Some(w.stream_position()? - 3);
                }
            }
            if !track.is_default {
                ebml::write_uint(w, ebml::FLAG_DEFAULT, 0)?;
            }
            if track.codec_id == ebml::CODEC_PGS {
                let value_offset = write_byte_at(w, ebml::FLAG_FORCED, track.is_forced.into())?;
                let fixup = PgsForcedFixup {
                    value_offset,
                    initial_forced: track.is_forced,
                    tracker: packetizer::codec::pgs::ForcedTracker::new(),
                };
                pgs_forced_fixups.insert(i, fixup);
            } else if track.is_forced {
                ebml::write_uint(w, ebml::FLAG_FORCED, 1)?;
            }

            // A_PCM defines no CodecPrivate; the LPCM parser's is BD re-mux metadata.
            if let Some(cp) = &track.codec_private
                && track.codec_id != ebml::CODEC_PCM_BE
            {
                match &mvc_record {
                    Some(record) => {
                        let cp = mvc_codec_private(cp, record);
                        ebml::write_binary(w, ebml::CODEC_PRIVATE, &cp)?;
                    }
                    None => ebml::write_binary(w, ebml::CODEC_PRIVATE, cp)?,
                }
            } else if track.codec_id == ebml::CODEC_AAC {
                codec_private_reserves.insert(i, w.stream_position()?);
                w.write_all(&ebml::void_element(CODEC_PRIVATE_RESERVE)?)?;
            }

            let ns = track.default_duration_ns;
            if ns > 0 && is_video && track.codec_id == ebml::CODEC_MPEG2 {
                // Wide enough for any rate `finish` may find; an EBML uint may have leading
                // zeros.
                let value_len = uint_len(ns).max(4);
                ebml::write_binary(
                    w,
                    ebml::DEFAULT_DURATION,
                    &ns.to_be_bytes()[8 - value_len..],
                )?;
                let value_offset = w.stream_position()? - value_len as u64;
                let fixup = FrameRateFixup::new(value_offset, value_len, ns);
                frame_rate_fixups.insert(i, fixup);
            } else if ns > 0 {
                ebml::write_uint(w, ebml::DEFAULT_DURATION, ns)?;
            }

            if is_video && track.pixel_width > 0 {
                flag_interlaced_fixups.insert(i, write_video(w, track)?);
            } else if is_video {
                tracing::warn!(
                    target: "mkv",
                    track = i + 1,
                    "video track's size is unknown; the Video element is not written"
                );
            }

            if let Some(record) = &mvc_record {
                let value = Some(BLOCK_ADD_ID_VALUE_MVC);
                write_mapping(w, value, BLOCK_ADD_ID_TYPE_MVCC, record)?;
            } else if let Some((s, p)) = &track.mvc_params {
                tracing::warn!(
                    target: "mkv",
                    "MVC track: could not build MVCDecoderConfigurationRecord from the \
                     dependent view's parameter sets (subset_sps={} B, pps={} B); \
                     emitting no mvcC mapping — the 3D pairing will not be signalled.",
                    s.len(),
                    p.len(),
                );
            }
            if let Some(record) = &track.dv_config {
                write_mapping(w, None, BLOCK_ADD_ID_TYPE_DVCC, record)?;
            }
            if track.track_type == ebml::TRACK_TYPE_AUDIO
                && let Some(fixup) = write_audio(w, i + 1, track, name_layout)?
            {
                channel_fixups.insert(i, fixup);
            }
            ebml::end_master(w, entry_pos)?;
        }
        ebml::end_master(w, tracks_pos)?;

        if !chapters.is_empty() {
            element_offsets.push((ebml::CHAPTERS, w.stream_position()? - segment_start));
            write_chapters(w, chapters)?;
        }

        let pos = w.stream_position()?;
        let is_vfw =
            |t: &MkvTrack| t.track_type == ebml::TRACK_TYPE_VIDEO && t.codec_id == ebml::CODEC_VC1;
        let vfw_dts = if tracks.iter().any(is_vfw) {
            let deriver = |t: &MkvTrack| {
                is_vfw(t).then(|| DtsDeriver::for_codec(Codec::Vc1, t.codec_private.as_deref()))
            };
            tracks.iter().map(deriver).collect()
        } else {
            Vec::new()
        };
        Ok(Self {
            writer,
            segment_start,
            cluster_open: false,
            cluster_pos: 0,
            cluster_size_pos: 0,
            pos,
            cluster_sizes: Vec::new(),
            block_group_buf: Vec::new(),
            cluster_ts_ticks: 0,
            base_pts_ticks: None,
            last_pts_ticks: TrackMap::new(),
            primary_video_track: traits.iter().position(|t| t.is_video),
            continuity: TimelineContinuity::new(),
            lost: None,
            cues: Vec::new(),
            cues_thinned: false,
            frame_count: 0,
            dropped_pre_cluster: 0,
            pre_key: VecDeque::new(),
            pre_key_bytes: 0,
            waits_since_ns: None,
            sound_driver: (traits.iter())
                .position(|t| !t.is_video && !t.is_subtitle)
                .unwrap_or(0),
            traits,
            additionals_dropped: 0,
            origin_lead_ticks: 0,
            subtitle_open_end: TrackMap::new(),
            subtitle_ends: Vec::new(),
            seek_fixups,
            element_offsets,
            track_bytes: vec![0u64; tracks.len()],
            track_uids,
            duration_secs,
            duration_patch_pos,
            max_block_ticks: vec![0; tracks.len()],
            last_key_cue_ticks: None,
            last_video_keyframe_ticks: vec![None; tracks.len()],
            channel_fixups,
            pgs_forced_fixups,
            flag_interlaced_fixups,
            opening_capture: None,
            codec_private_reserves,
            frame_rate_fixups,
            vfw_dts,
            dts_hold: VecDeque::new(),
            dts_hold_bytes: 0,
            jumps: vec![Default::default(); tracks.len()],
            dts_hold_span: None,
        })
    }

    /// Fill a CodecPrivate reserved at header time. `Ok(false)` when the track
    /// had no reservation (already set, or not AAC) or `cp` does not fit.
    pub(crate) fn set_codec_private(&mut self, track: usize, cp: &[u8]) -> io::Result<bool> {
        let Some(&pos) = self.codec_private_reserves.get(track) else {
            return Ok(false);
        };
        let mut rest = match CODEC_PRIVATE_RESERVE.checked_sub(3 + cp.len()) {
            Some(r) => r,
            None => {
                tracing::warn!(
                    target: "mkv",
                    track = track + 1,
                    len = cp.len(),
                    "late AAC CodecPrivate does not fit the space reserved for it; the track has no decoder configuration"
                );
                return Ok(false);
            }
        };
        let mut el = Vec::with_capacity(CODEC_PRIVATE_RESERVE);
        ebml::write_id(&mut el, ebml::CODEC_PRIVATE)?;
        // A 1-byte remainder cannot hold a Void, so widen the size VINT instead.
        if rest == 1 {
            el.extend_from_slice(&[0x40, cp.len() as u8]);
            rest = 0;
        } else {
            ebml::write_size(&mut el, cp.len() as u64)?;
        }
        el.extend_from_slice(cp);
        if rest >= 2 {
            el.extend_from_slice(&ebml::void_element(rest)?);
        }
        self.writer.seek(std::io::SeekFrom::Start(pos))?;
        self.writer.write_all(&el)?;
        self.writer.seek(std::io::SeekFrom::Start(self.pos))?;
        self.codec_private_reserves.remove(track);
        Ok(true)
    }

    /// Whether the track declared the mapping its dependent-view units need.
    pub(crate) fn has_mvc_mapping(&self, track: usize) -> bool {
        self.traits.get(track).is_some_and(|t| t.has_mvc_mapping)
    }

    /// Put the timeline origin `lead_ns` before the first video keyframe (the
    /// earliest audio/video frame), and count `dropped` frames that lay before it.
    pub(crate) fn set_origin_lead_ns(&mut self, lead_ns: i64, dropped: u64) {
        self.origin_lead_ticks = lead_ns.max(0) / TIMESTAMP_SCALE_NS;
        self.dropped_pre_cluster += dropped;
    }

    pub(crate) fn set_opening_capture(&mut self, capture: Option<crate::diag::OpeningCapture>) {
        self.opening_capture = capture;
    }

    /// Drive seam correction from the title's PlayItem marks instead of inferring it from PTS
    /// jumps. Each clip is placed at the sum of the earlier clips' durations, so output runs
    /// exactly as long as the playlist says. A single clip is trimmed to its marks too. No-op
    /// without usable marks on the PES clock: DVD, HD-DVD and file sources keep the
    /// inference path.
    pub(crate) fn set_clips(&mut self, clips: &[titles::Clip]) {
        self.continuity = TimelineContinuity::with_clips(clips);
    }

    pub(crate) fn set_lost(&mut self, lost: packetizer::LostUnits) {
        self.lost = Some(lost);
    }

    /// [`Self::write_frame_at_with_padding`] without padding, source or coding.
    #[cfg(any(test, feature = "test-util"))]
    pub fn write_frame(
        &mut self,
        track_idx: usize,
        pts_ns: i64,
        keyframe: bool,
        data: &[u8],
        duration_ns: Option<u64>,
        block_additional: Option<&[u8]>,
    ) -> io::Result<()> {
        self.write_frame_at(
            track_idx,
            pts_ns,
            keyframe,
            data,
            duration_ns,
            block_additional,
            None,
            None,
        )
    }

    /// [`Self::write_frame_at_with_padding`] without padding, its coding made from `scan`.
    #[allow(clippy::too_many_arguments)]
    #[cfg(any(test, feature = "test-util"))]
    fn write_frame_at(
        &mut self,
        track_idx: usize,
        pts_ns: i64,
        keyframe: bool,
        data: &[u8],
        duration_ns: Option<u64>,
        block_additional: Option<&[u8]>,
        src_byte: Option<u64>,
        scan: Option<packetizer::codec::FieldOrder>,
    ) -> io::Result<()> {
        use packetizer::codec::{FieldOrder, PictureInfo, coding::CodingType, coding::Mpeg2Coding};
        // A P frame picture carrying `scan`.
        let coding = scan.map(|o| {
            PictureInfo::mpeg2(
                CodingType::P,
                Mpeg2Coding {
                    top_field_first: o == FieldOrder::Tff,
                    repeat_first_field: false,
                    progressive_frame: o == FieldOrder::Progressive,
                    progressive_sequence: false,
                    frame_picture: true,
                },
            )
        });
        self.write_frame_at_with_padding(
            track_idx,
            pts_ns,
            keyframe,
            data,
            duration_ns,
            block_additional,
            src_byte,
            coding,
            0,
        )
    }

    /// Write one frame. `src_byte` is its source byte offset, which names its clip under a
    /// seam plan. `coding` is the parser's picture info, for the scan type, the frame rate
    /// and the trims at a clip mark. `discard_padding_ns` becomes DiscardPadding.
    ///
    /// `block_additional` is the dependent view of a Blu-ray 3D frame (BlockAddID 2), always
    /// in a `BlockGroup`. `duration_ns` also selects a `BlockGroup`, else a `SimpleBlock`.
    #[allow(clippy::too_many_arguments)]
    pub fn write_frame_at_with_padding(
        &mut self,
        track_idx: usize,
        pts_ns: i64,
        keyframe: bool,
        data: &[u8],
        duration_ns: Option<u64>,
        block_additional: Option<&[u8]>,
        src_byte: Option<u64>,
        coding: Option<packetizer::codec::PictureInfo>,
        discard_padding_ns: i64,
    ) -> io::Result<()> {
        // This picture's measured scan type, tallied for the FlagInterlaced majority.
        let scan = coding.as_ref().and_then(|c| c.field_order());
        // With the parser's own PTS.
        if let Some(cap) = self.opening_capture.as_mut() {
            cap.record(track_idx, pts_ns, keyframe, data);
        }

        // A block for an undeclared TrackNumber would make the file inconsistent.
        let Some(&traits) = self.traits.get(track_idx) else {
            return Err(crate::Error::TrackRange {
                track: track_idx,
                tracks: self.traits.len(),
            }
            .into());
        };

        let is_video = traits.is_video;
        // Not by a Dolby Vision enhancement layer: its overlapping PTS would look like a clip
        // boundary in every GOP.
        let is_sound = !is_video && !traits.is_subtitle;
        let drives_epoch = self
            .continuity
            .drives(track_idx, self.primary_video_track, is_sound);

        // `None`: outside the clip's marks; kept, it would repeat content at a join.
        let Some(pts_ns) = self.continuity.map_picture(
            pts_ns,
            drives_epoch,
            track_idx,
            is_video,
            src_byte,
            is_video.then_some(packetizer::timeline::SeamPic { keyframe, coding }),
        ) else {
            // The lead is that of the first keyframe: left out by the marks, it has none.
            let first_key = keyframe
                && Some(track_idx) == self.primary_video_track
                && self.base_pts_ticks.is_none()
                && !(self.dts_hold.iter()).any(|h| h.keyframe && h.track_idx == track_idx);
            if first_key {
                self.origin_lead_ticks = 0;
            }
            return Ok(());
        };
        // The timeline took a jump of the primary video back: what was written above it does
        // not count for the runtime, nor as the last block a VfW track must rise from.
        let damaged = self.continuity.take_damaged_above();
        if let (Some(limit), Some(base)) = (damaged, self.base_pts_ticks) {
            let limit = (limit / TIMESTAMP_SCALE_NS).saturating_sub(base).max(0);
            if let Some(end) = self.max_block_ticks.get_mut(track_idx) {
                *end = (*end).min(limit);
            }
            if let Some(last) = self.last_pts_ticks.get_mut(track_idx) {
                *last = (*last).min(limit);
            }
            self.drop_damaged_cues(track_idx, limit);
        }
        // Only kept pictures count.
        if let Some(scan) = scan
            && let Some(fixup) = self.flag_interlaced_fixups.get_mut(track_idx)
        {
            use packetizer::codec::FieldOrder;
            match scan {
                FieldOrder::Progressive => fixup.progressive_pics += 1,
                FieldOrder::Tff => {
                    fixup.interlaced_pics += 1;
                    fixup.tff_pics += 1;
                }
                FieldOrder::Bff => {
                    fixup.interlaced_pics += 1;
                    fixup.bff_pics += 1;
                }
            }
        }
        if let Some(f) = self.frame_rate_fixups.get_mut(track_idx) {
            f.frames += 1;
            f.min_pts_ns = f.min_pts_ns.min(pts_ns);
            f.max_pts_ns = f.max_pts_ns.max(pts_ns);
            let lone_field = coding.is_some_and(|c| c.nb_fields() == 1);
            f.halves += if lone_field { 1 } else { 2 };
            if let Some(d) = duration_ns {
                f.timed += 1;
                f.shown_ns = f.shown_ns.saturating_add(d);
            }
        }

        // A VfW-compatibility track is stamped with DTS: its deriver takes every kept
        // frame in decode order, on the continuous timeline (so a clip join is one clock).
        if let Some(d) = self.vfw_dts.get_mut(track_idx).and_then(Option::as_mut) {
            let ticks = |ns| packetizer::codec::ns_to_ticks(ns) + VFW_DTS_BIAS_90K;
            let jumps = self.jumps.get_mut(track_idx);
            let jumped = jumps.and_then(|(pts, _)| pts.push(pts_ns, NS_PER_SEC));
            if let Some(limit) = damaged.or(jumped) {
                d.forget_above(ticks(limit));
            }
            d.push(ticks(pts_ns), data);
        }
        let block = BlockRef {
            track_idx,
            pts_ns,
            keyframe,
            data,
            duration_ns,
            block_additional,
            discard_padding_ns,
        };
        if self.dts_hold.is_empty() && !self.vfw_dts_pending() {
            return self.write_block(&block);
        }
        // A start-up window is open: hold every track's frames in arrival order until
        // it resolves, so the replay keeps the interleave the source had.
        self.hold_block(block.held());
        if self.dts_hold_over_cap() {
            for d in self.vfw_dts.iter_mut().flatten() {
                d.release_cap();
            }
        }
        if self.vfw_dts_pending() {
            return Ok(());
        }
        self.drain_dts_hold()
    }
}

#[cfg(test)]
#[path = "muxer_tests.rs"]
mod tests;
