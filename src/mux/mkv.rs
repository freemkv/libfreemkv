//! Matroska (MKV) muxer.
//!
//! Writes EBML header, Segment with tracks, clusters, and cues.
//! Designed for streaming writes: clusters are written as data arrives,
//! cues and seek head are finalized at the end.

mod block;
mod color;
mod finish;
mod fixups;
mod state;
mod track;

use super::decode_ts::DtsDeriver;
use super::ebml;
// Clip-boundary timeline-continuity corrector — shared verbatim with the
// `demux://` sink.
use super::timeline::TimelineContinuity;
// Named here so the `super::` paths in the child modules resolve.
use super::{codec, fit, mp4, timeline};
use crate::disc::{Chapter, Codec};
// Production code reaches resolutions only through `VideoStream::resolution`;
// the fixtures below name the variants directly.
#[cfg(test)]
use crate::disc::{AudioStream, ColorSpace, HdrFormat, Resolution, SubtitleStream, VideoStream};
use std::collections::VecDeque;
use std::io::{self, Seek, Write};

#[cfg(test)]
use block::{
    BlockExtras, MAX_BLOCK_REL, PGS_OPEN_END_TICKS, SPU_DELAY_NS, VOBSUB_OPEN_END_TICKS, block_ts,
    monotonic_ts, track_vint, vobsub_display_ns,
};
use block::{BlockRef, ForwardJump, HeldBlock, NS_PER_SEC, VFW_DTS_BIAS_90K};
#[cfg(test)]
use color::{
    CICP_MATRIX_BT709, CICP_MATRIX_BT2020NC, CICP_MATRIX_UNSPECIFIED, CICP_PRIMARIES_BT709,
    CICP_PRIMARIES_BT2020, CICP_PRIMARIES_UNSPECIFIED, CICP_TRANSFER_BT709,
    CICP_TRANSFER_BT2020_10, CICP_TRANSFER_HLG, CICP_TRANSFER_PQ, CICP_TRANSFER_UNSPECIFIED,
    COLOUR_RANGE_LIMITED, dolby_vision_config,
};
pub(crate) use color::{cicp_for_color_space, cicp_for_video};
use color::{mvc_codec_private, mvc_decoder_config_record, write_hdr10};
use fixups::{
    ChannelFixup, ChannelSource, ChannelTally, FlagInterlacedFixup, FrameRateFixup, PgsForcedFixup,
    is_generated_truehd_name, uint_len,
};
use state::{CuePoint, SeekPositionFixup, TrackMap};
pub use track::MkvTrack;
pub(crate) use track::{fit_refusal, is_mappable, language_or_und};

/// BlockAddIDType "dvcC" — the DOVIDecoderConfigurationRecord fourcc, big-endian
/// ASCII 'd''v''c''C'. Matroska BlockAdditionMapping/BlockAddIDType for a Dolby
/// Vision configuration record (RFC 9559 + Dolby Vision-in-Matroska spec).
pub(super) const BLOCK_ADD_ID_TYPE_DVCC: u64 = 0x6476_6343;

/// ASCII "dvvC": the same record's type for Dolby Vision profiles above 7.
pub(super) const BLOCK_ADD_ID_TYPE_DVVC: u64 = 0x6476_7643;

// BlockAddIDType "mvcC" — MVCDecoderConfigurationRecord fourcc, big-endian ASCII 'm''v''c''C'.
pub(super) const BLOCK_ADD_ID_TYPE_MVCC: u64 = 0x6D76_6343;

/// BlockAddIDValue for the MVC mapping — the value each per-frame `BlockAddID`
/// references (RFC 9559 requires ≥ 2; 1 is the default plain BlockAdditional).
const BLOCK_ADD_ID_VALUE_MVC: u64 = 2;

/// MKV muxer. Call `write_frame_at_with_padding` for each frame, then `finish` at the end.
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
    /// Last block timecode (TimestampScale ticks, relative to base_pts) written
    /// PER TRACK, to enforce strictly-monotonic per-track timestamps —
    /// players and decoders reject non-monotonic DTS, and some audio PES PTS land on
    /// the same tick (or tick back one from rounding).
    last_pts_ticks: TrackMap<i64>,
    /// Per-track-index flag: true if the track is video. The strictly-monotonic
    /// block-timestamp nudge must be skipped for EVERY video track stamped with PTS
    /// (all but a VfW one, see `vfw_dts`), not just track 0 — a title can carry a
    /// second video track (e.g. a Dolby Vision enhancement layer at index 1) whose
    /// B-frame PTS is just as legitimately non-monotonic. Keying the exemption on
    /// track type (not index) keeps that EL's true PTS instead of clobbering it.
    track_is_video: Vec<bool>,
    /// Per-track-index flag: true if the track is a subtitle track
    /// (`track_type == 17`). A subtitle block must NEVER be written as a bare
    /// `SimpleBlock`: subtitle tracks carry no `DefaultDuration`, so without a
    /// `BlockDuration` a demuxer has nothing to bound the cue and ffmpeg reports
    /// "Timestamps are unset in a packet for stream N" (issue #52). Keyed on
    /// track type (mirroring `track_is_video`) so the invariant holds for every
    /// subtitle track — including a sparse forced-narrative second track.
    track_is_subtitle: Vec<bool>,
    /// Per-track-index flag: true for an `S_VOBSUB` track, whose SPU carries its
    /// own display duration.
    track_is_vobsub: Vec<bool>,
    /// Index of the PRIMARY video track — the first track whose type is video.
    /// This (not the literal index 0) is the clip-boundary epoch driver: the
    /// M2TS/PMT path orders streams by PMT declaration order and may list an
    /// audio ES before the video ES, so `streams[0]` is not guaranteed to be
    /// the primary video. `None` when the title has no video track (no track
    /// drives epochs).
    primary_video_track: Option<usize>,
    /// Per-track: whether the track declared an `mvcC` BlockAdditionMapping (its
    /// `mvc_params` was set at activation). A `BlockAdditional` with BlockAddID=2
    /// is only conforming when the track carries the matching mapping, so
    /// `write_frame_at_with_padding`'s additional is dropped for a track without it (e.g.
    /// the dependent view's parameter sets were never captured before activation).
    track_has_mvc_mapping: Vec<bool>,
    /// Cross-clip timeline-continuity corrector (clip-boundary PTS rebasing).
    continuity: TimelineContinuity,
    /// The run's counters, told what damaged timestamps cost at finish.
    flush: Option<crate::io::FlushProgress>,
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
    /// Per track: DefaultDuration in ns (0 = none).
    default_durations: Vec<u64>,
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
    seek_fixups: Vec<SeekPositionFixup>,
    /// Absolute file offset of the CUES SeekHead entry (a fixed 21-byte Seek
    /// element). When `finish()` writes no Cues element (zero cue points), this
    /// entry is overwritten with a Void so the SeekHead carries no pointer to a
    /// non-existent / wrong element.
    cues_seek_entry_pos: Option<u64>,
    /// As `cues_seek_entry_pos`, for the Tags entry (no Tags without a duration).
    tags_seek_entry_pos: Option<u64>,
    info_offset: u64,
    tracks_offset: u64,
    chapters_offset: Option<u64>,
    /// Total payload bytes muxed PER TRACK (index = track_idx). Used to emit a
    /// per-track `BPS` statistics tag (bytes*8/duration) at finalize so Windows
    /// shows a bitrate for every track, not just CBR audio.
    track_bytes: Vec<u64>,
    /// Track UIDs in track order (parallels `track_bytes`), for the BPS Targets.
    track_uids: Vec<u64>,
    /// Segment duration in seconds (from `Info`), for the BPS denominator.
    duration_secs: f64,
    /// Byte offset of the DURATION element's 8-byte payload when it was written
    /// as a patch-later placeholder — the source supplied no duration (e.g.
    /// HD-DVD, whose `.MAP` timemaps are not parsed). `None` when a real duration
    /// was written up-front. Back-patched at `finish()` from the muxed timeline.
    duration_patch_pos: Option<u64>,
    /// Highest block end (TimestampScale ticks) per track, without those proved damaged;
    /// the largest is the muxed runtime, for the DURATION placeholder.
    max_block_ticks: Vec<i64>,
    /// Time of the last cue on a cluster-driving keyframe (ticks).
    last_key_cue_ticks: Option<i64>,
    /// Timestamp (TimestampScale ticks) of the last video keyframe written on the
    /// video track. A non-keyframe frame written as a BlockGroup needs a
    /// `ReferenceBlock` so players don't mistake it for a keyframe, and it must
    /// reference a keyframe on its OWN track.
    ///
    /// Per track, not global: the ReferenceBlock is emitted for ANY video track,
    /// so a single global value made a secondary video track's non-keyframe point
    /// at a keyframe on a different track (or at 0, a self-reference, when the
    /// primary had not produced one yet). Indexed by `track_idx`.
    last_video_keyframe_ticks: Vec<Option<i64>>,
    /// Per AC-3, E-AC-3, MP2, DTS and TrueHD track: what its bitstream says about the channel
    /// count the header states, which an IFO or a playlist may have wrong or not at all.
    /// See [`ChannelFixup`].
    channel_fixups: TrackMap<ChannelFixup>,
    /// Deferred PGS forced-subtitle detection. A PGS subtitle track reserves a
    /// 1-byte `FlagForced` value up-front; as its display sets are written, the
    /// track is judged forced iff it displayed at least one subtitle and EVERY
    /// display set carried the HDMV `forced_on_flag` (a dedicated forced/narrative
    /// track). At `finish()` the reserved byte is promoted to 1 for such tracks —
    /// so forced subs are flagged even on discs without vendor label metadata.
    /// A vendor forced flag is cleared only under the cross-track guard in
    /// `finish()` (see `super::codec::pgs::demotable`).
    pgs_forced_fixups: TrackMap<PgsForcedFixup>,
    /// Deferred `FlagInterlaced` correction. A video track's scan type is written
    /// up-front from the FIRST coded picture, but MPEG-2 `progressive_frame` is a
    /// PER-picture flag (§6.3.10): the first picture (a progressive leader/logo on
    /// an interlaced feature, or an interlaced leader on a progressive one) can
    /// misrepresent the whole title. Each entry records the `FlagInterlaced` byte
    /// offset and the `FieldOrder` element's span, then counts progressive vs
    /// interlaced pictures across the WHOLE track; at `finish()` the byte is
    /// rewritten to the MAJORITY scan (and a now-wrong FieldOrder Void'd).
    flag_interlaced_fixups: TrackMap<FlagInterlacedFixup>,
    /// `--log-level 3` opening-frame capture: the first ~100 coded frames per
    /// track are written (raw) to a `<output>.opening.bin` side file with a
    /// per-frame summary logged, so an opening-GOP / menu / mid-GOP-open issue is
    /// diagnosable from a future log without the disc. `None` on normal runs
    /// (diag off) — the muxer pays nothing.
    opening_capture: Option<crate::diag::OpeningCapture>,
    /// Per track: file offset of a Void reserved for a CodecPrivate that was not
    /// known at header time (AAC), filled by [`Self::set_codec_private`].
    codec_private_reserves: TrackMap<u64>,
    /// Per MPEG-2 video track: the DefaultDuration measured from the kept frames.
    frame_rate_fixups: TrackMap<FrameRateFixup>,
    /// Per track: the DTS deriver of a `V_MS/VFW/FOURCC` video track (VC-1), else `None`.
    /// A VfW-compatibility track stores decode-order timestamps, the AVI convention:
    /// FFmpeg (`matroskadec` `ms_compat`, `matroskaenc` `write_dts`), VLC (`b_dts_only`),
    /// GStreamer and mkvmerge (`m_use_dts` for VC-1) all write and read DTS there. A PTS
    /// in display order reads back as a DTS going backwards at every B-picture.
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

// Bytes of a FieldOrder element with a 1-byte value (ID 0x9D, size, value).
const FIELD_ORDER_LEN: usize = 3;

// TimestampScale: nanoseconds per Matroska timestamp tick. 0.1 ms (100_000 ns) avoids
// collisions the classic 1 ms scale causes for B-frame-reordered video and TrueHD's 0.833 ms
// AUs.
const TIMESTAMP_SCALE_NS: i64 = 100_000;

// Preserve the existing goldens' 24-byte masked stamp, including in consumers'
// dev-dependency builds. Writing the mask itself makes their normalizers inert.
#[cfg(any(test, feature = "test-util"))]
pub(super) const FIXTURE_MUX_APP: &str = "########################";

impl<W: Write + Seek> MkvMuxer<W> {
    /// Create a new MKV muxer: writes EBML header, Segment start, Info, Tracks, Chapters.
    #[cfg(test)]
    pub fn new(
        writer: W,
        tracks: &[MkvTrack],
        title: Option<&str>,
        duration_secs: f64,
        chapters: &[Chapter],
    ) -> io::Result<Self> {
        // Direct writer tests retain coverage of the actual production stamp.
        Self::new_with_app(
            writer,
            tracks,
            &[],
            title,
            duration_secs,
            chapters,
            crate::MUX_APP,
        )
    }

    pub(crate) fn new_with_timing(
        writer: W,
        tracks: &[MkvTrack],
        timings: &[crate::pes::TrackTiming],
        title: Option<&str>,
        duration_secs: f64,
        chapters: &[Chapter],
    ) -> io::Result<Self> {
        #[cfg(any(test, feature = "test-util"))]
        let app = FIXTURE_MUX_APP;
        #[cfg(not(any(test, feature = "test-util")))]
        let app = crate::MUX_APP;
        Self::new_with_app(writer, tracks, timings, title, duration_secs, chapters, app)
    }

    fn new_with_app(
        mut writer: W,
        tracks: &[MkvTrack],
        timings: &[crate::pes::TrackTiming],
        title: Option<&str>,
        duration_secs: f64,
        chapters: &[Chapter],
        app: &str,
    ) -> io::Result<Self> {
        // EBML Header
        let ebml_pos = ebml::start_master(&mut writer, ebml::EBML)?;
        ebml::write_uint(&mut writer, ebml::EBML_VERSION, 1)?;
        ebml::write_uint(&mut writer, ebml::EBML_READ_VERSION, 1)?;
        ebml::write_uint(&mut writer, ebml::EBML_MAX_ID_LENGTH, 4)?;
        ebml::write_uint(&mut writer, ebml::EBML_MAX_SIZE_LENGTH, 8)?;
        ebml::write_string(&mut writer, ebml::EBML_DOC_TYPE, "matroska")?;
        ebml::write_uint(&mut writer, ebml::EBML_DOC_TYPE_VERSION, 4)?;
        ebml::write_uint(&mut writer, ebml::EBML_DOC_TYPE_READ_VERSION, 2)?;
        ebml::end_master(&mut writer, ebml_pos)?;

        // Segment: the unknown size stands until `finish` fills it in (a cut-short file keeps it).
        ebml::write_id(&mut writer, ebml::SEGMENT)?;
        ebml::write_unknown_size(&mut writer)?;
        let segment_start = writer.stream_position()?;

        // SeekHead with fixed-width SeekPosition placeholders.
        // Order: Info, Tracks, [Chapters], Cues, Tags.
        let mut seek_fixups: Vec<SeekPositionFixup> = Vec::new();
        let seekhead_pos = ebml::start_master(&mut writer, ebml::SEEK_HEAD)?;
        let mut targets: Vec<u32> = vec![ebml::INFO, ebml::TRACKS];
        if !chapters.is_empty() {
            targets.push(ebml::CHAPTERS);
        }
        targets.push(ebml::CUES);
        targets.push(ebml::TAGS);
        let seek_id_be = (ebml::SEEK as u16).to_be_bytes();
        let seek_inner_id_be = (ebml::SEEK_ID as u16).to_be_bytes();
        let seek_pos_id_be = (ebml::SEEK_POSITION as u16).to_be_bytes();
        // Offset of the CUES Seek entry, so that if no Cues element is written (zero
        // cue points) it can be overwritten with a Void at finish() instead of a
        // SeekHead pointer resolving to whatever element happens to land there.
        let mut cues_seek_entry_pos: Option<u64> = None;
        let mut tags_seek_entry_pos: Option<u64> = None;
        for target_id in &targets {
            let entry_pos = writer.stream_position()?;
            if *target_id == ebml::CUES {
                cues_seek_entry_pos = Some(entry_pos);
            }
            if *target_id == ebml::TAGS {
                tags_seek_entry_pos = Some(entry_pos);
            }
            writer.write_all(&[seek_id_be[0], seek_id_be[1], 0x92])?;
            writer.write_all(&[seek_inner_id_be[0], seek_inner_id_be[1], 0x84])?;
            writer.write_all(&target_id.to_be_bytes())?;
            writer.write_all(&[seek_pos_id_be[0], seek_pos_id_be[1], 0x88])?;
            let value_offset = writer.stream_position()?;
            writer.write_all(&[0u8; 8])?;
            seek_fixups.push(SeekPositionFixup {
                target_id: *target_id,
                value_offset,
            });
        }
        ebml::end_master(&mut writer, seekhead_pos)?;

        // Info
        let info_start = writer.stream_position()?;
        let info_offset = info_start - segment_start;
        let info_pos = ebml::start_master(&mut writer, ebml::INFO)?;
        ebml::write_uint(
            &mut writer,
            ebml::TIMESTAMP_SCALE,
            TIMESTAMP_SCALE_NS as u64,
        )?;
        let duration_patch_pos = if duration_secs > 0.0 {
            // Duration is expressed in TimestampScale ticks (not ms).
            let duration_ticks = duration_secs * 1_000_000_000.0 / TIMESTAMP_SCALE_NS as f64;
            ebml::write_float(&mut writer, ebml::DURATION, duration_ticks)?;
            None
        } else {
            // No declared duration (e.g. HD-DVD `.MAP` timemaps aren't parsed): reserve
            // a DURATION placeholder and back-patch it at finish() from the muxed
            // timeline. Payload sits 3 bytes in (2-byte ID `0x4489` + 1-byte size).
            let pos = writer.stream_position()?;
            ebml::write_float(&mut writer, ebml::DURATION, 0.0)?;
            Some(pos + 3)
        };
        // Stamp the freemkv version so any muxed file is traceable to the build
        // that produced it (surfaced as a media analyzer's "Writing
        // application"/"library" field).
        ebml::write_string(&mut writer, ebml::MUXING_APP, app)?;
        ebml::write_string(&mut writer, ebml::WRITING_APP, app)?;
        if let Some(t) = title {
            ebml::write_string(&mut writer, ebml::TITLE, t)?;
        }
        ebml::end_master(&mut writer, info_pos)?;

        // Tracks
        let tracks_start = writer.stream_position()?;
        let tracks_offset = tracks_start - segment_start;
        let tracks_pos = ebml::start_master(&mut writer, ebml::TRACKS)?;
        let mut track_uids: Vec<u64> = Vec::with_capacity(tracks.len());
        let mut channel_fixups: TrackMap<ChannelFixup> = TrackMap::new();
        let mut pgs_forced_fixups: TrackMap<PgsForcedFixup> = TrackMap::new();
        let mut codec_private_reserves: TrackMap<u64> = TrackMap::new();
        let mut flag_interlaced_fixups: TrackMap<FlagInterlacedFixup> = TrackMap::new();
        let mut frame_rate_fixups: TrackMap<FrameRateFixup> = TrackMap::new();
        // Per track: whether it emitted a conforming `mvcC` BlockAdditionMapping.
        // Filled below from the SAME built record that drives the CodecPrivate
        // mvcC extension, so the three MVC signals never diverge.
        let mut track_has_mvc_mapping: Vec<bool> = Vec::with_capacity(tracks.len());
        for (i, track) in tracks.iter().enumerate() {
            let track_uid = (i + 1) as u64 | 0x100_0000;
            track_uids.push(track_uid);
            // Build the MVC (Blu-ray 3D) MVCDecoderConfigurationRecord ONCE per track;
            // `None` for non-3D or malformed params. Single source of truth for the
            // CodecPrivate mvcC extension, BlockAdditionMapping, and conformance flag.
            let mvc_record = track
                .mvc_params
                .as_ref()
                .and_then(|(sps, pps)| mvc_decoder_config_record(sps, pps));
            track_has_mvc_mapping.push(mvc_record.is_some());
            let entry_pos = ebml::start_master(&mut writer, ebml::TRACK_ENTRY)?;
            ebml::write_uint(&mut writer, ebml::TRACK_NUMBER, (i + 1) as u64)?;
            ebml::write_uint(&mut writer, ebml::TRACK_UID, track_uid)?;
            ebml::write_uint(&mut writer, ebml::TRACK_TYPE, track.track_type)?;
            if let Some(timing) = timings.get(i) {
                if timing.codec_delay_ns > 0 {
                    ebml::write_uint(&mut writer, ebml::CODEC_DELAY, timing.codec_delay_ns)?;
                }
                if timing.seek_preroll_ns > 0 {
                    ebml::write_uint(&mut writer, ebml::SEEK_PRE_ROLL, timing.seek_preroll_ns)?;
                }
            }

            if mvc_record.is_some() {
                ebml::write_uint(
                    &mut writer,
                    ebml::MAX_BLOCK_ADDITION_ID,
                    BLOCK_ADD_ID_VALUE_MVC,
                )?;
            }
            ebml::write_uint(&mut writer, ebml::FLAG_LACING, 0)?;
            ebml::write_string(&mut writer, ebml::CODEC_ID, track.codec_id)?;
            ebml::write_string(&mut writer, ebml::LANGUAGE, &track.language)?;
            let mut name_layout = None;
            if !track.name.is_empty() {
                ebml::write_string(&mut writer, ebml::TRACK_NAME, &track.name)?;
                if track.codec_id == ebml::CODEC_TRUEHD && is_generated_truehd_name(&track.name) {
                    name_layout = Some(writer.stream_position()? - 3);
                }
            }

            if !track.is_default {
                ebml::write_uint(&mut writer, ebml::FLAG_DEFAULT, 0)?;
            }
            if track.track_type == ebml::TRACK_TYPE_SUBTITLE && track.codec_id == ebml::CODEC_PGS {
                // Reserve a 1-byte FlagForced (initial = scan/vendor flag) and record
                // its offset, so PGS content can promote it to 1 at finish() if the
                // track proves forced narrative — same patchable-byte idiom as Channels.
                ebml::write_id(&mut writer, ebml::FLAG_FORCED)?;
                ebml::write_size(&mut writer, 1)?;
                let value_offset = writer.stream_position()?;
                writer.write_all(&[track.is_forced as u8])?;
                pgs_forced_fixups.insert(
                    i,
                    PgsForcedFixup {
                        value_offset,
                        initial_forced: track.is_forced,
                        tracker: super::codec::pgs::ForcedTracker::new(),
                    },
                );
            } else if track.is_forced {
                ebml::write_uint(&mut writer, ebml::FLAG_FORCED, 1)?;
            }

            // A_PCM defines no CodecPrivate; the LPCM parser's is BD re-mux metadata.
            if let Some(ref cp) = track.codec_private
                && track.codec_id != ebml::CODEC_PCM_BE
            {
                match mvc_record.as_ref() {
                    // MVC (Blu-ray 3D) base track: CodecPrivate = base-view avcC + `mvcC`
                    // extension, the track-level signal decoders read to recognise the
                    // stereoscopic track (dependent view rides in BlockAdditional below).
                    Some(record) => {
                        let cp_mvc = mvc_codec_private(cp, record);
                        ebml::write_binary(&mut writer, ebml::CODEC_PRIVATE, &cp_mvc)?;
                    }
                    // Non-MVC (2D/UHD/audio/…): write codec_private verbatim, unchanged.
                    None => ebml::write_binary(&mut writer, ebml::CODEC_PRIVATE, cp)?,
                }
            } else if track.codec_id == ebml::CODEC_AAC {
                codec_private_reserves.insert(i, writer.stream_position()?);
                writer.write_all(&ebml::void_element(CODEC_PRIVATE_RESERVE)?)?;
            }

            // DefaultDuration — frame duration in nanoseconds
            if track.default_duration_ns > 0 {
                let ns = track.default_duration_ns;
                if track.track_type == ebml::TRACK_TYPE_VIDEO && track.codec_id == ebml::CODEC_MPEG2
                {
                    // Wide enough for any rate `finish` may find; an EBML uint may have
                    // leading zeros.
                    let value_len = uint_len(ns).max(4);
                    ebml::write_id(&mut writer, ebml::DEFAULT_DURATION)?;
                    ebml::write_size(&mut writer, value_len as u64)?;
                    let value_offset = writer.stream_position()?;
                    writer.write_all(&ns.to_be_bytes()[8 - value_len..])?;
                    frame_rate_fixups.insert(
                        i,
                        FrameRateFixup {
                            value_offset,
                            value_len,
                            initial_ns: ns,
                            frames: 0,
                            min_pts_ns: i64::MAX,
                            max_pts_ns: i64::MIN,
                            timed: 0,
                            shown_ns: 0,
                            halves: 0,
                        },
                    );
                } else {
                    ebml::write_uint(&mut writer, ebml::DEFAULT_DURATION, ns)?;
                }
            }

            if track.track_type == ebml::TRACK_TYPE_VIDEO && track.pixel_width == 0 {
                tracing::warn!(
                    target: "mux",
                    track = i + 1,
                    "video track's size is unknown; the Video element is not written"
                );
            }

            // Video-specific
            if track.track_type == ebml::TRACK_TYPE_VIDEO && track.pixel_width > 0 {
                let vid_pos = ebml::start_master(&mut writer, ebml::VIDEO)?;
                ebml::write_uint(&mut writer, ebml::PIXEL_WIDTH, track.pixel_width as u64)?;
                ebml::write_uint(&mut writer, ebml::PIXEL_HEIGHT, track.pixel_height as u64)?;
                // FlagInterlaced (1=interlaced, 2=progressive) and FieldOrder are
                // written by hand (id+size+value) so their file offsets can be
                // captured for the whole-stream majority correction at finish().
                ebml::write_id(&mut writer, ebml::FLAG_INTERLACED)?;
                ebml::write_size(&mut writer, 1)?;
                let flag_offset = writer.stream_position()?;
                writer.write_all(&[if track.interlaced {
                    ebml::INTERLACED_INTERLACED as u8
                } else {
                    ebml::INTERLACED_PROGRESSIVE as u8
                }])?;
                let field_order_written =
                    track.interlaced && track.field_order != ebml::FIELD_ORDER_UNDETERMINED;
                let start = writer.stream_position()?;
                if field_order_written {
                    // `track.field_order` was set correctly before construction (the mux
                    // stream reads the first coded picture's measured field order).
                    ebml::write_uint(&mut writer, ebml::FIELD_ORDER, track.field_order as u64)?;
                } else if track.codec_id == ebml::CODEC_MPEG2 {
                    // Only MPEG-2 pictures measure a field order: reserve its size for finish().
                    writer.write_all(&ebml::void_element(FIELD_ORDER_LEN)?)?;
                }
                let end = writer.stream_position()?;
                let field_order_span = (end > start).then_some((start, end - start));
                flag_interlaced_fixups.insert(
                    i,
                    FlagInterlacedFixup {
                        value_offset: flag_offset,
                        field_order_span,
                        initial_field_order: field_order_written.then_some(track.field_order),
                        initial_interlaced: track.interlaced,
                        progressive_pics: 0,
                        interlaced_pics: 0,
                        tff_pics: 0,
                        bff_pics: 0,
                    },
                );
                if track.display_width > 0 && track.display_height > 0 {
                    ebml::write_uint(&mut writer, ebml::DISPLAY_WIDTH, track.display_width as u64)?;
                    ebml::write_uint(
                        &mut writer,
                        ebml::DISPLAY_HEIGHT,
                        track.display_height as u64,
                    )?;
                }
                // Colour metadata (HDR). Open the Colour master when the track
                // carries CICP signalling OR measured HDR10 static metadata.
                if track.colour_matrix > 0 || track.colour_transfer > 0 || track.hdr10.is_some() {
                    let col_pos = ebml::start_master(&mut writer, ebml::COLOUR)?;
                    ebml::write_uint(
                        &mut writer,
                        ebml::MATRIX_COEFFICIENTS,
                        track.colour_matrix as u64,
                    )?;
                    ebml::write_uint(
                        &mut writer,
                        ebml::TRANSFER_CHARACTERISTICS,
                        track.colour_transfer as u64,
                    )?;
                    ebml::write_uint(&mut writer, ebml::PRIMARIES, track.colour_primaries as u64)?;
                    ebml::write_uint(&mut writer, ebml::RANGE, track.colour_range as u64)?;
                    // HDR10 static metadata — emitted ONLY when measured from the
                    // bitstream SEI (never fabricated for SDR).
                    if let Some(h) = track.hdr10 {
                        write_hdr10(&mut writer, &h)?;
                    }
                    ebml::end_master(&mut writer, col_pos)?;
                }
                ebml::end_master(&mut writer, vid_pos)?;
            }

            // Blu-ray 3D (MVC) signaling: BlockAdditionMapping carries the mvcC record
            // so players recognise the dependent (right-eye) view riding as a
            // per-frame BlockAdditional under this mapping (BlockAddIDValue = 2).
            match (mvc_record.as_ref(), track.mvc_params.as_ref()) {
                (Some(record), _) => {
                    let map_pos = ebml::start_master(&mut writer, ebml::BLOCK_ADDITION_MAPPING)?;
                    ebml::write_uint(
                        &mut writer,
                        ebml::BLOCK_ADD_ID_VALUE,
                        BLOCK_ADD_ID_VALUE_MVC,
                    )?;
                    ebml::write_uint(&mut writer, ebml::BLOCK_ADD_ID_TYPE, BLOCK_ADD_ID_TYPE_MVCC)?;
                    ebml::write_binary(&mut writer, ebml::BLOCK_ADD_ID_EXTRA_DATA, record)?;
                    ebml::end_master(&mut writer, map_pos)?;
                }
                // `mvc_params` present but the record failed to build (malformed params):
                // no mapping, `track_has_mvc_mapping` is already `false`, so
                // BlockAdditionals are dropped — file stays conforming, no orphan BlockAddID.
                (None, Some((s, p))) => {
                    tracing::warn!(
                        target: "mux",
                        "MVC track: could not build MVCDecoderConfigurationRecord from the \
                         dependent view's parameter sets (subset_sps={} B, pps={} B); \
                         emitting no mvcC mapping — the 3D pairing will not be signalled.",
                        s.len(),
                        p.len(),
                    );
                }
                (None, None) => {}
            }

            // Dolby Vision signaling — BlockAdditionMapping is a child of the
            // TrackEntry (sibling of Video). Carries the dvcC so players /
            // analyzers recognise the track as Dolby Vision.
            if let Some(ref dvcc) = track.dv_config {
                let map_pos = ebml::start_master(&mut writer, ebml::BLOCK_ADDITION_MAPPING)?;
                // BlockAddIDType = "dvcC" fourcc (DOVIDecoderConfigurationRecord).
                ebml::write_uint(&mut writer, ebml::BLOCK_ADD_ID_TYPE, BLOCK_ADD_ID_TYPE_DVCC)?;
                ebml::write_binary(&mut writer, ebml::BLOCK_ADD_ID_EXTRA_DATA, dvcc)?;
                ebml::end_master(&mut writer, map_pos)?;
            }

            // Audio-specific
            if track.track_type == ebml::TRACK_TYPE_AUDIO {
                let source = match track.codec_id {
                    ebml::CODEC_AC3 => Some(ChannelSource::Ac3),
                    ebml::CODEC_MP2 => Some(ChannelSource::MpegLayerII(Default::default())),
                    ebml::CODEC_DTS => Some(ChannelSource::Dts),
                    ebml::CODEC_TRUEHD => Some(ChannelSource::TrueHd),
                    ebml::CODEC_EAC3 => Some(ChannelSource::Eac3),
                    _ => None,
                };
                // An unknown count (0) is left out, which Matroska reads as 1, rather than fabricated.
                // Where the bitstream states it, that 1 is written as a placeholder to correct.
                let channels = match (track.channels, &source) {
                    (0, Some(_)) => 1,
                    (n, _) => n,
                };
                let known_rate = track.sample_rate > 0.0;
                if channels == 0 {
                    tracing::warn!(
                        target: "mux",
                        track = i + 1,
                        "audio track's channel count is unknown; Channels is not written and players read it as 1"
                    );
                }
                if known_rate || channels > 0 || track.bit_depth > 0 {
                    let aud_pos = ebml::start_master(&mut writer, ebml::AUDIO)?;
                    if known_rate {
                        ebml::write_float(
                            &mut writer,
                            ebml::SAMPLING_FREQUENCY,
                            track.sample_rate,
                        )?;
                    } else {
                        tracing::warn!(
                            target: "mux",
                            track = i + 1,
                            "audio track's sample rate is unknown; SamplingFrequency is not written"
                        );
                    }
                    if channels > 0 {
                        // Capture the offset of the 1-byte Channels value so an AC-3, E-AC-3,
                        // MP2, DTS or TrueHD track can correct it from its bitstream.
                        ebml::write_id(&mut writer, ebml::CHANNELS)?;
                        ebml::write_size(&mut writer, 1)?;
                        let value_offset = writer.stream_position()?;
                        writer.write_all(&[channels])?;
                        if let Some(source) = source {
                            channel_fixups.insert(
                                i,
                                ChannelFixup {
                                    value_offset,
                                    claimed: track.channels,
                                    written: channels,
                                    settled: false,
                                    tally: ChannelTally::default(),
                                    core_tally: ChannelTally::default(),
                                    source,
                                    name_layout,
                                },
                            );
                        }
                    }
                    if track.bit_depth > 0 {
                        ebml::write_uint(&mut writer, ebml::BIT_DEPTH, track.bit_depth as u64)?;
                    }
                    ebml::end_master(&mut writer, aud_pos)?;
                }
            }

            ebml::end_master(&mut writer, entry_pos)?;
        }
        ebml::end_master(&mut writer, tracks_pos)?;

        // Chapters
        let mut chapters_offset: Option<u64> = None;
        if !chapters.is_empty() {
            let chapters_start = writer.stream_position()?;
            chapters_offset = Some(chapters_start - segment_start);
            let chapters_pos = ebml::start_master(&mut writer, ebml::CHAPTERS)?;
            let edition_pos = ebml::start_master(&mut writer, ebml::EDITION_ENTRY)?;
            for (i, ch) in chapters.iter().enumerate() {
                let atom_pos = ebml::start_master(&mut writer, ebml::CHAPTER_ATOM)?;
                ebml::write_uint(&mut writer, ebml::CHAPTER_UID, (i + 1) as u64)?;
                let time_ns = (ch.time_secs * 1_000_000_000.0) as u64;
                ebml::write_uint(&mut writer, ebml::CHAPTER_TIME_START, time_ns)?;
                let display_pos = ebml::start_master(&mut writer, ebml::CHAPTER_DISPLAY)?;
                ebml::write_string(&mut writer, ebml::CHAP_STRING, &ch.name)?;
                ebml::write_string(&mut writer, ebml::CHAP_LANGUAGE, "und")?;
                ebml::end_master(&mut writer, display_pos)?;
                ebml::end_master(&mut writer, atom_pos)?;
            }
            ebml::end_master(&mut writer, edition_pos)?;
            ebml::end_master(&mut writer, chapters_pos)?;
        }

        let pos = writer.stream_position()?;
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
            track_is_video: tracks
                .iter()
                .map(|t| t.track_type == ebml::TRACK_TYPE_VIDEO)
                .collect(),
            track_is_subtitle: tracks
                .iter()
                .map(|t| t.track_type == ebml::TRACK_TYPE_SUBTITLE)
                .collect(),
            track_is_vobsub: tracks
                .iter()
                .map(|t| t.codec_id == ebml::CODEC_VOBSUB)
                .collect(),
            primary_video_track: tracks
                .iter()
                .position(|t| t.track_type == ebml::TRACK_TYPE_VIDEO),
            track_has_mvc_mapping,
            continuity: TimelineContinuity::new(),
            flush: None,
            cues: Vec::new(),
            cues_thinned: false,
            frame_count: 0,
            dropped_pre_cluster: 0,
            pre_key: VecDeque::new(),
            pre_key_bytes: 0,
            waits_since_ns: None,
            sound_driver: tracks
                .iter()
                .position(|t| {
                    t.track_type != ebml::TRACK_TYPE_VIDEO
                        && t.track_type != ebml::TRACK_TYPE_SUBTITLE
                })
                .unwrap_or(0),
            default_durations: tracks.iter().map(|t| t.default_duration_ns).collect(),
            additionals_dropped: 0,
            origin_lead_ticks: 0,
            subtitle_open_end: TrackMap::new(),
            subtitle_ends: Vec::new(),
            seek_fixups,
            cues_seek_entry_pos,
            tags_seek_entry_pos,
            info_offset,
            tracks_offset,
            chapters_offset,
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
            vfw_dts: tracks
                .iter()
                .map(|t| {
                    (t.track_type == ebml::TRACK_TYPE_VIDEO && t.codec_id == ebml::CODEC_VC1)
                        .then(|| DtsDeriver::for_codec(Codec::Vc1, t.codec_private.as_deref()))
                })
                .collect(),
            dts_hold: VecDeque::new(),
            dts_hold_bytes: 0,
            jumps: vec![Default::default(); tracks.len()],
            dts_hold_span: None,
        })
    }

    /// Fill a CodecPrivate reserved at header time. `Ok(false)` when the track
    /// had no reservation (already set, or not AAC) or `cp` does not fit.
    pub(crate) fn set_codec_private(&mut self, track: usize, cp: &[u8]) -> io::Result<bool> {
        let Some(&pos) = self.codec_private_reserves.get(&track) else {
            return Ok(false);
        };
        let mut rest = match CODEC_PRIVATE_RESERVE.checked_sub(3 + cp.len()) {
            Some(r) => r,
            None => {
                tracing::warn!(
                    target: "mux",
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
        self.codec_private_reserves.remove(&track);
        Ok(true)
    }

    /// Whether the track declared the mapping its dependent-view units need.
    pub(crate) fn has_mvc_mapping(&self, track: usize) -> bool {
        self.track_has_mvc_mapping
            .get(track)
            .copied()
            .unwrap_or(false)
    }

    /// Put the timeline origin `lead_ns` before the first video keyframe (the
    /// earliest audio/video frame), and count `dropped` frames that lay before it.
    pub(crate) fn set_origin_lead_ns(&mut self, lead_ns: i64, dropped: u64) {
        self.origin_lead_ticks = lead_ns.max(0) / TIMESTAMP_SCALE_NS;
        self.dropped_pre_cluster += dropped;
    }

    /// Attach an opening-frame capture (`--log-level 3`). The capture writes the
    /// first ~100 coded frames per track to `<output>.opening.bin` and logs a
    /// per-frame summary, so opening-GOP / menu issues are diagnosable from a
    /// log + side file without the disc. `None` is a no-op (normal runs).
    pub(crate) fn set_opening_capture(&mut self, capture: Option<crate::diag::OpeningCapture>) {
        self.opening_capture = capture;
    }
    /// Drive seam correction from the title's PlayItem marks instead of inferring it from PTS
    /// jumps. Each clip is placed at the sum of the earlier clips' durations, so output runs
    /// exactly as long as the playlist says. A single clip is trimmed to its marks too. No-op
    /// without usable marks on the PES clock: DVD, HD-DVD and file sources keep the
    /// inference path.
    pub(crate) fn set_clips(&mut self, clips: &[crate::disc::Clip]) {
        self.continuity = TimelineContinuity::with_clips(clips);
    }

    pub(crate) fn set_flush(&mut self, flush: crate::io::FlushProgress) {
        self.flush = Some(flush);
    }

    /// Write a single frame. `duration_ns = Some` emits a `BlockGroup` with
    /// `BlockDuration` (e.g. PGS subtitles, so the on-screen bitmap is
    /// removed at the right time); otherwise a plain `SimpleBlock`.
    ///
    /// TEST-ONLY wrapper over [`MkvMuxer::write_frame_at`] — production
    /// calls `write_frame_at_with_padding` to preserve container trimming.
    #[cfg(test)]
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
    #[cfg(test)]
    pub fn write_frame_at(
        &mut self,
        track_idx: usize,
        pts_ns: i64,
        keyframe: bool,
        data: &[u8],
        duration_ns: Option<u64>,
        block_additional: Option<&[u8]>,
        src_byte: Option<u64>,
        scan: Option<super::codec::FieldOrder>,
    ) -> io::Result<()> {
        use super::codec::{FieldOrder, PictureInfo, coding::CodingType, coding::Mpeg2Coding};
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
    pub(crate) fn write_frame_at_with_padding(
        &mut self,
        track_idx: usize,
        pts_ns: i64,
        keyframe: bool,
        data: &[u8],
        duration_ns: Option<u64>,
        block_additional: Option<&[u8]>,
        src_byte: Option<u64>,
        coding: Option<super::codec::PictureInfo>,
        discard_padding_ns: i64,
    ) -> io::Result<()> {
        // This picture's measured scan type, tallied for the FlagInterlaced majority.
        let scan = coding.as_ref().and_then(|c| c.field_order());
        // --log-level 3: capture the first ~100 coded frames per track to the side file
        // BEFORE any timeline mangling, with the parser's own PTS, so an opening-GOP
        // issue is reconstructable offline. No-op/no alloc normally (capture = `None`).
        if let Some(cap) = self.opening_capture.as_mut() {
            cap.record(track_idx, pts_ns, keyframe, data);
        }

        // A block for an undeclared TrackNumber would make the file inconsistent.
        if track_idx >= self.track_uids.len() {
            return Err(crate::error::Error::MuxTrackRange {
                track: track_idx,
                tracks: self.track_uids.len(),
            }
            .into());
        }

        // Is this a video track? Used for the monotonic block-timestamp nudge
        // below, which must exempt EVERY video track (incl. a Dolby Vision EL).
        let is_video = self.track_is_video.get(track_idx).copied().unwrap_or(false);

        // Clip-boundary epochs are driven by the PRIMARY video track only (not literal
        // index 0 — M2TS/PMT can list audio first): a Dolby Vision EL's overlapping PTS
        // would false-trigger a reset every GOP, inflating a 1-clip title to ~7h.
        let is_sub = self.track_is_subtitle.get(track_idx).copied();
        let is_sound = !is_video && !is_sub.unwrap_or(false);
        let drives_epoch = self
            .continuity
            .drives(track_idx, self.primary_video_track, is_sound);

        // Map the raw PES PTS onto the continuous timeline FIRST: source PTS jumps
        // backward at a clip boundary, so rebasing avoids non-monotonic timestamps.
        // `None` = outside clip IN/OUT marks; dropping avoids duplicate content at a join.
        let Some(pts_ns) = self.continuity.map_picture(
            pts_ns,
            drives_epoch,
            track_idx,
            is_video,
            src_byte,
            is_video.then_some(super::timeline::SeamPic { keyframe, coding }),
        ) else {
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
            if let Some(last) = self.last_pts_ticks.get_mut(&track_idx) {
                *last = (*last).min(limit);
            }
            self.drop_damaged_cues(track_idx, limit);
        }
        // Tally this KEPT picture's measured scan type for the whole-stream
        // FlagInterlaced majority (dropped-by-mark frames must not count). A
        // picture with no scan signal (`None`) counts toward neither.
        if let Some(scan) = scan
            && let Some(fixup) = self.flag_interlaced_fixups.get_mut(&track_idx)
        {
            use super::codec::FieldOrder;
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
        if let Some(f) = self.frame_rate_fixups.get_mut(&track_idx) {
            f.frames += 1;
            f.min_pts_ns = f.min_pts_ns.min(pts_ns);
            f.max_pts_ns = f.max_pts_ns.max(pts_ns);
            f.halves += if coding.is_some_and(|c| c.nb_fields() == 1) {
                1
            } else {
                2
            };
            if let Some(d) = duration_ns {
                f.timed += 1;
                f.shown_ns = f.shown_ns.saturating_add(d);
            }
        }

        // A VfW-compatibility track is stamped with DTS: its deriver takes every kept
        // frame in decode order, on the continuous timeline (so a clip join is one clock).
        if let Some(d) = self.vfw_dts.get_mut(track_idx).and_then(Option::as_mut) {
            let ticks = |ns| super::codec::ns_to_ticks(ns) + VFW_DTS_BIAS_90K;
            let jumps = self.jumps.get_mut(track_idx);
            let jumped = jumps.and_then(|(pts, _)| pts.push(pts_ns, NS_PER_SEC));
            if let Some(limit) = damaged.or(jumped) {
                d.forget_above(ticks(limit));
            }
            d.push(ticks(pts_ns), data);
        }
        if self.dts_hold.is_empty() && !self.vfw_dts_pending() {
            return self.write_block(BlockRef {
                track_idx,
                pts_ns,
                keyframe,
                data,
                duration_ns,
                block_additional,
                discard_padding_ns,
            });
        }
        // A start-up window is open: hold every track's frames in arrival order until
        // it resolves, so the replay keeps the interleave the source had.
        self.hold_block(HeldBlock {
            track_idx,
            pts_ns,
            keyframe,
            data: data.to_vec(),
            duration_ns,
            block_additional: block_additional.map(<[u8]>::to_vec),
            discard_padding_ns,
        });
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
#[path = "mkv_tests.rs"]
mod tests;
