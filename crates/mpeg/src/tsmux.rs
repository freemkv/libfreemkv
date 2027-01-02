//! BD Transport Stream muxer — PES frames → 192-byte BD-TS packets.
//!
//! Takes PES frames and writes them as BD-TS (Blu-ray transport stream)
//! packets. Each frame is wrapped in a PES header, split into TS packets,
//! and prepended with the 4-byte TP_extra_header.

use super::mpg::pack::{push_times, ts_bytes};
use super::ps::EXTENDED_STREAM_ID;
use super::ts::append_payload;
use packetizer::codec::{ReassertCredit, ns_to_ticks};
use packetizer::decode_ts::{DtsCounters, DtsDeriver};
use packetizer::hevc::{
    KeyLoss, avcc_to_annex_b, carries_param_sets, cut_tail, has_nal, hvcc_to_annex_b,
    nal_length_size, prefixed_nals,
};
use std::borrow::Cow;
use std::collections::VecDeque;
use std::io::{self, Write};
use titles::Codec;

const SYNC_BYTE: u8 = 0x47;
use crate::consts::{BD_SOURCE_PACKET_BYTES, TS_PAYLOAD_BYTES};

/// PIDs written as video: a video stream_id, DTS, and RAI on keyframes. `stream_id` and `emit`
/// both consult it. Annex B conversion also needs an H.264/HEVC `video_codec`.
pub(crate) const VIDEO_PID_RANGE: std::ops::RangeInclusive<u16> = 0x1011..=0x101F;

// SMPTE RP 227: the stream_id_extension VC-1 has on the extended stream_id.
pub(super) const VC1_STREAM_ID_EXTENSION: u8 = 0x55;

// Audio stream_types whose PES carry an MPEG audio stream_id (13818-1 Table 2-22).
pub(super) const STREAM_TYPE_MPEG1_AUDIO: u8 = 0x03;
pub(super) const STREAM_TYPE_MPEG2_AUDIO: u8 = 0x04;
pub(super) const STREAM_TYPE_AAC_ADTS: u8 = 0x0F;

// Largest PES payload that fits a bounded `PES_packet_length` (u16) on a
// `0xBD` stream after the 8 PES-header bytes. Frames larger than this split
// into multiple PES (unbounded `0` length is video-only).
const MAX_BD_PES_PAYLOAD: usize = u16::MAX as usize - 8;

// Packets go to the writer in groups of ten: few calls, and a copy that stays in the L1 cache.
const OUT_BYTES: usize = 10 * BD_SOURCE_PACKET_BYTES;

pub(crate) fn is_video_pid(pid: u16) -> bool {
    VIDEO_PID_RANGE.contains(&pid)
}

// Headroom below the first frame's PTS for frames presented before it but emitted after it:
// ISO/IEC 13818-1 §2.4.2.6 caps T-STD buffer delay at 1 s. In 90 kHz ticks.
const ORIGIN_HEADROOM_TICKS: i64 = 90_000;
// A frame this far before the one that seeded the origin proves that one's time damaged.
const ORIGIN_DOUBT_TICKS: i64 = 10 * 90_000;

// Start-up hold cap (design §2.3): "1 s of IR timeline or 64 MiB", then release in
// arrival order and count `dts_hold_overflow`.
const HOLD_CAP_TICKS: u64 = 90_000;
const HOLD_CAP_BYTES: usize = 64 * 1024 * 1024;
// A held frame costs more than its payload, and empty ones can share one timestamp.
const HOLD_CAP_FRAMES: usize = 65_536;
// Units of a dependent view kept while its base view waits for a keyframe (HOLD_CAP_BYTES too).
const VIEW_WAIT_UNITS: usize = 256;

/// PID of the program_map_section (BD-ROM convention); no stream may use it.
pub(crate) const PMT_PID: u16 = 0x0100;
/// PID of the adaptation-field-only PCR packets (BD-ROM convention); no stream may use it.
pub(crate) const PCR_PID: u16 = 0x1001;
// System clock (27 MHz) of a declared program: a frame's packets arrive this far before its
// DTS, the T-STD delay cap (13818-1 §2.4.2.6), at most at 128 Mb/s (the UHD BD TS rate).
const STC_LEAD: u64 = 27_000_000;
const PACKET_STC: u64 = 188 * 8 * 27_000_000 / 128_000_000;
// PCR at most 100 ms apart (BD-ROM, 13818-1 §2.7.2); a timeline jump past 10 s restarts it.
const PCR_INTERVAL: u64 = 2_700_000;
const STC_RESET: u64 = 10 * 27_000_000;
// PCR packets that only fill clock steps, in bytes: this much and PCR_FILL_RATIO times the input.
// Past it a step restarts the clock. A real title needs 1920 B/s, so 120 B/s of input covers it.
const PCR_FILL_FLOOR: u64 = 256 * 1024;
const PCR_FILL_RATIO: u64 = 16;
// PAT/PMT repeat at the first frame 100 ms of PTS past the last ones: with reordered video, about
// once per anchor picture. A PTS this far below the highest seen restarts the schedule.
const PSI_INTERVAL_TICKS: u64 = 9_000;
const PSI_RESET_TICKS: u64 = 10 * 90_000;
// HDMV registration_descriptor (13818-1 §2.6.8): the program's 0x80-0xFF stream_types are
// BD-ROM's, e.g. 0x80 = BD LPCM.
const HDMV_REGISTRATION: [u8; 6] = [0x05, 0x04, b'H', b'D', b'M', b'V'];
// ES_info loop entries fit one 1024-byte section: 1021 - 13 fixed - 6 descriptor bytes.
const MAX_PMT_ENTRIES: usize = (1021 - 13 - HDMV_REGISTRATION.len()) / 5;

/// A frame held, in arrival order, while a video track's start-up window is open.
struct Held {
    track: usize,
    pts_90k: u64,
    keyframe: bool,
    data: Vec<u8>,
}

/// The pictures an MVC base view left out, by time: a unit of its dependent view after `kept`
/// and up to `lost` has no picture to predict from.
struct BaseGap {
    /// Highest time the base view wrote.
    top: i64,
    /// `top` when the gap began.
    kept: i64,
    lost: i64,
    /// The base view still waits for a keyframe.
    open: bool,
    /// A lost keyframe is the cause, not a start without one.
    damaged: bool,
    /// Units past `lost` of an open gap: (track, time, keyframe, data).
    waiting: VecDeque<(usize, i64, bool, Vec<u8>)>,
}

/// What the muxer keeps for one track.
struct Track {
    pid: u16,
    /// Continuity counter of the PID (0-15).
    continuity: u8,
    /// Holds the video parameter sets.
    codec_private: Option<Vec<u8>>,
    /// Have we written the parameter sets?
    params_written: bool,
    // Annex B form of codec_private, read at the track's first keyframe.
    param_sets: Vec<u8>,
    // The track's frames carry parameter sets themselves: none are repeated for it.
    in_band: bool,
    // What may be repeated of `param_sets`.
    credit: ReassertCredit,
    /// Video codec: decides how the ES is framed AND how its `codec_private`
    /// parameter-set record is parsed. HEVC/H.264 need Annex-B conversion (hvcC/avcC parameter
    /// sets); MPEG-2/VC-1 are already start-code ES and must NOT be converted. Defaults to
    /// [`Codec::Hevc`]; ignored for non-video tracks.
    codec: Codec,
    // Damaged video access units, and whether any frame was written.
    cut: u64,
    wrote: bool,
    /// A video frame has arrived past the pre-keyframe drop guard, which runs
    /// before the start-up hold (design §2.3 tick-domain rule 1).
    arrival_armed: bool,
    /// Frames the guard dropped.
    unkeyed: u64,
    /// What a left-out keyframe takes along.
    key_loss: KeyLoss,
    /// Video: the online DTS deriver, built at its first frame.
    dts: Option<DtsDeriver>,
    /// `Some(base)` for an MVC dependent view, whose deriver follows the base
    /// view's R and frame period.
    mvc_base: Option<usize>,
    /// For the base view of a dependent one.
    gap: Option<BaseGap>,
    /// Not video: the time of a frame that moved the clock over `STC_LEAD` ahead, until the
    /// track goes on past it or steps back.
    leapt: Option<u64>,
}

impl Track {
    fn new(pid: u16) -> Self {
        Self {
            pid,
            continuity: 0,
            codec_private: None,
            params_written: false,
            param_sets: Vec::new(),
            in_band: false,
            credit: ReassertCredit::default(),
            codec: Codec::Hevc,
            cut: 0,
            wrote: false,
            arrival_armed: false,
            unkeyed: 0,
            key_loss: KeyLoss::default(),
            dts: None,
            mvc_base: None,
            gap: None,
            leapt: None,
        }
    }

    /// True when this track's video ES arrives length-prefixed and must be
    /// converted to Annex B. HEVC and H.264 are the only NAL codecs carried.
    fn is_nal_video(&self) -> bool {
        is_video_pid(self.pid) && matches!(self.codec, Codec::Hevc | Codec::H264)
    }

    // Prefix width comes from the source's avcC/hvcC, not an assumed 4.
    fn nal_length_size(&self) -> usize {
        nal_length_size(self.codec, self.codec_private.as_deref())
    }

    fn deriver(&mut self) -> &mut DtsDeriver {
        let cp = self.codec_private.as_deref();
        (self.dts).get_or_insert_with(|| DtsDeriver::for_codec(self.codec, cp))
    }
}

/// BD-TS muxer: PES frames in, 192-byte BD-TS packets out.
///
/// Constructed over an output writer and a slice of per-track PIDs. The `track` index passed to
/// [`TsMuxer::write_frame`] and [`TsMuxer::set_codec_private`] is the position in that PID
/// slice.
pub struct TsMuxer<W: Write> {
    writer: W,
    // Packets on their way to the writer; empty between two frames.
    out: Vec<u8>,
    tracks: Vec<Track>,
    /// PTS origin in 90 kHz ticks, `ORIGIN_HEADROOM_TICKS` before the FIRST frame of any kind,
    /// so every track is rebased alike; only a frame earlier than that saturates to 0.
    origin_ticks: Option<i64>,
    /// The track whose frame seeded the origin, until another frame confirms it.
    origin_from: Option<usize>,
    /// PES frames emitted, without those dropped before the first keyframe and those of an MVC
    /// dependent view, which no player shows alone. Zero makes `finish()` return
    /// [`Error::Empty`](crate::Error::Empty).
    frame_count: u64,
    /// Pictures left out because the keyframe they follow was, and keyframes left without a slice.
    behind_cut: u64,
    /// Frames of every track held, in arrival order, while a start-up window is open.
    hold: VecDeque<Held>,
    hold_bytes: usize,
    /// Lowest and highest PTS in the hold (its span against `HOLD_CAP_TICKS`).
    hold_span: Option<(u64, u64)>,
    /// Warn once at `finish` when a DTS anomaly was counted.
    warned: bool,
    /// Per-track PMT stream_type; `None` writes no PAT/PMT.
    stream_types: Option<Vec<u8>>,
    /// Continuity counters of the PAT and PMT PIDs.
    psi_cc: [u8; 2],
    /// (PTS of the last PAT/PMT, highest PTS since): decode-order PTS jitter and
    /// interleaved tracks do not re-send them.
    last_psi: Option<(u64, u64)>,
    /// Arrival time of the next packet on the 27 MHz system clock; `None` before a
    /// declared program's first frame.
    stc: Option<u64>,
    /// The last PCR written, and whether the next one flags a discontinuity.
    last_pcr: Option<u64>,
    pcr_discontinuity: bool,
    /// Frames whose packets arrived after their DTS (input interleave beyond `STC_LEAD`).
    late_frames: u64,
    /// Bytes of the accepted frames, and the PCR packets that filled clock steps.
    fed_bytes: u64,
    pcr_fill: u64,
    /// Write no access unit delimiter, as the pinned historic digests did.
    #[cfg(test)]
    omit_aud: bool,
}

impl<W: Write> TsMuxer<W> {
    /// A muxer that writes one track for each of `pids` to `writer`.
    pub fn new(writer: W, pids: &[u16]) -> Self {
        Self {
            writer,
            out: Vec::with_capacity(OUT_BYTES + 2 * BD_SOURCE_PACKET_BYTES),
            tracks: pids.iter().copied().map(Track::new).collect(),
            origin_ticks: None,
            origin_from: None,
            frame_count: 0,
            behind_cut: 0,
            hold: VecDeque::new(),
            hold_bytes: 0,
            hold_span: None,
            warned: false,
            stream_types: None,
            psi_cc: [0; 2],
            last_psi: None,
            stc: None,
            last_pcr: None,
            pcr_discontinuity: false,
            late_frames: 0,
            fed_bytes: 0,
            pcr_fill: 0,
            #[cfg(test)]
            omit_aud: false,
        }
    }

    // The state of `track`, or `Error::TrackRange`.
    fn track_mut(&mut self, track: usize) -> io::Result<&mut Track> {
        let tracks = self.tracks.len();
        (self.tracks.get_mut(track))
            .ok_or_else(|| crate::Error::TrackRange { track, tracks }.into())
    }

    /// Declare each track's PMT stream_type, one per track: the output then carries a PAT and an
    /// HDMV PMT (PID [`PMT_PID`]) before the first PES and every 100 ms of PTS after it.
    pub(crate) fn set_program(&mut self, stream_types: Vec<u8>) {
        self.stream_types = Some(stream_types);
    }

    // PES stream_id: video, MPEG audio for 11172-3/13818-3/13818-7 stream_types
    // (13818-1 Table 2-22), else private_stream_1 as BD-ROM uses.
    fn stream_id(&self, track: usize) -> u8 {
        use crate::consts::pes_stream_id;
        let t = &self.tracks[track];
        if is_video_pid(t.pid) {
            if t.codec == Codec::Vc1 {
                return EXTENDED_STREAM_ID;
            }
            return pes_stream_id::VIDEO;
        }
        match self.stream_types.as_ref().map(|t| t[track]) {
            Some(STREAM_TYPE_MPEG1_AUDIO | STREAM_TYPE_MPEG2_AUDIO | STREAM_TYPE_AAC_ADTS) => {
                pes_stream_id::MPEG_AUDIO
            }
            _ => pes_stream_id::PRIVATE_STREAM_1,
        }
    }

    // PAT and PMT, when declared and due at `pts`.
    fn write_psi_if_due(&mut self, pts: u64) -> io::Result<()> {
        let Some(types) = &self.stream_types else {
            return Ok(());
        };
        if let Some((sent, hi)) = &mut self.last_psi {
            *hi = (*hi).max(pts);
            if pts < *sent + PSI_INTERVAL_TICKS && pts + PSI_RESET_TICKS >= *hi {
                return Ok(());
            }
        }
        if types.len() > MAX_PMT_ENTRIES && self.last_psi.is_none() {
            tracing::warn!(target: "mpeg", tracks = types.len(), "bd-ts: PMT lists the first {MAX_PMT_ENTRIES} tracks only");
        }
        self.last_psi = Some((pts, pts));
        let mut pat = vec![0x00, 0x01, 0xC1, 0x00, 0x00, 0x00, 0x01];
        pat.extend_from_slice(&(0xE000 | PMT_PID).to_be_bytes());
        let pat = psi_section(0x00, &pat);
        let mut pmt = vec![0x00, 0x01, 0xC1, 0x00, 0x00];
        pmt.extend_from_slice(&(0xE000 | PCR_PID).to_be_bytes());
        pmt.extend_from_slice(&(0xF000 | HDMV_REGISTRATION.len() as u16).to_be_bytes());
        pmt.extend_from_slice(&HDMV_REGISTRATION);
        for (&kind, t) in types.iter().zip(&self.tracks).take(MAX_PMT_ENTRIES) {
            pmt.push(kind);
            pmt.extend_from_slice(&(0xE000 | t.pid).to_be_bytes());
            pmt.extend_from_slice(&[0xF0, 0x00]);
        }
        let pmt = psi_section(0x02, &pmt);
        self.write_psi(0, 0, &pat)?;
        self.write_psi(1, PMT_PID, &pmt)
    }

    // One PSI section as TS packets: pointer_field 0, then the section, 0xFF-stuffed.
    fn write_psi(&mut self, slot: usize, pid: u16, section: &[u8]) -> io::Result<()> {
        let payload = [&[0u8][..], section].concat();
        for (i, chunk) in payload.chunks(TS_PAYLOAD_BYTES).enumerate() {
            let cc = self.psi_cc[slot];
            self.psi_cc[slot] = (cc + 1) & 0x0F;
            let pusi = if i == 0 { 0x40 } else { 0 };
            let mut pkt = [0xFFu8; BD_SOURCE_PACKET_BYTES];
            pkt[..4].copy_from_slice(&self.arrival());
            pkt[4..8].copy_from_slice(&[SYNC_BYTE, pusi | (pid >> 8) as u8, pid as u8, 0x10 | cc]);
            pkt[8..8 + chunk.len()].copy_from_slice(chunk);
            self.out.extend_from_slice(&pkt);
        }
        self.write_out()
    }

    fn write_out(&mut self) -> io::Result<()> {
        let written = self.writer.write_all(&self.out);
        self.out.clear();
        written
    }

    // Set the system clock for a frame decoded at `dts` (90 kHz): STC_LEAD before it, never
    // backwards; a jump past STC_RESET either way, or past the PCR fill budget, restarts it.
    fn clock_frame(&mut self, dts: u64) {
        if self.stream_types.is_none() {
            return;
        }
        let (dts, target) = (dts * 300, (dts * 300).saturating_sub(STC_LEAD));
        let stc = match self.stc {
            Some(stc) => {
                let fill = target.saturating_sub(stc) / PCR_INTERVAL;
                let over = fill > 0
                    && (self.pcr_fill + fill) * BD_SOURCE_PACKET_BYTES as u64
                        > PCR_FILL_FLOOR + PCR_FILL_RATIO * self.fed_bytes;
                if over || stc.abs_diff(target) > STC_RESET {
                    self.pcr_discontinuity = true;
                    self.last_pcr = None;
                    target
                } else {
                    self.pcr_fill += fill;
                    self.late_frames += u64::from(dts < stc);
                    stc.max(target)
                }
            }
            None => target,
        };
        self.stc = Some(stc);
    }

    // TP_extra_header of the next packet: its arrival_time_stamp (low 30 bits of the system
    // clock), after any PCR packet due by then. All zero without a declared program.
    fn arrival(&mut self) -> [u8; 4] {
        let Some(mut t) = self.stc else {
            return [0; 4];
        };
        loop {
            let at = match self.last_pcr {
                Some(p) if t < p + PCR_INTERVAL => break,
                Some(p) => t.min(p + PCR_INTERVAL),
                None => t,
            };
            self.push_pcr(at);
            if at == t {
                t += PACKET_STC;
            }
        }
        self.stc = Some(t + PACKET_STC);
        ((t & 0x3FFF_FFFF) as u32).to_be_bytes()
    }

    // An adaptation-field-only packet on PCR_PID carrying PCR `at` (13818-1 §2.4.3.4); its
    // continuity_counter does not advance (no payload).
    fn push_pcr(&mut self, at: u64) {
        let base = (at / 300) & 0x1_FFFF_FFFF;
        let ext = at % 300;
        let flags = 0x10 | if self.pcr_discontinuity { 0x80 } else { 0 };
        let mut pkt = [0xFFu8; BD_SOURCE_PACKET_BYTES];
        pkt[..4].copy_from_slice(&((at & 0x3FFF_FFFF) as u32).to_be_bytes());
        pkt[4..14].copy_from_slice(&[
            SYNC_BYTE,
            (PCR_PID >> 8) as u8,
            PCR_PID as u8,
            0x20,
            183,
            flags,
            (base >> 25) as u8,
            (base >> 17) as u8,
            (base >> 9) as u8,
            (base >> 1) as u8,
        ]);
        pkt[14] = ((base & 1) as u8) << 7 | 0x7E | (ext >> 8) as u8;
        pkt[15] = ext as u8;
        self.out.extend_from_slice(&pkt);
        self.last_pcr = Some(at);
        self.pcr_discontinuity = false;
    }

    /// Mark `track` as the MVC dependent view of `base` (design §2.3). Its own deriver
    /// takes the base's R and frame period; the PTS sequences match, so the DTS match
    /// whichever view arrives first (SSIF reads deliver the dependent first). Both are
    /// indexes of tracks.
    pub(crate) fn set_mvc_base(&mut self, track: usize, base: usize) {
        self.tracks[track].mvc_base = Some(base);
        self.tracks[base].gap = Some(BaseGap {
            top: i64::MIN,
            kept: i64::MIN,
            lost: i64::MIN,
            open: false,
            damaged: false,
            waiting: VecDeque::new(),
        });
    }

    /// Set codec_private data for a track: its VPS/SPS/PPS go out as Annex B NALs before the
    /// first keyframe, and before every later one while the track's own frames carry none. The
    /// sequence header of MPEG-2 and VC-1 goes before a first keyframe that has none.
    ///
    /// `track` is the index into the PID slice passed to [`TsMuxer::new`].
    /// Returns [`Error::TrackRange`](crate::Error::TrackRange)
    /// for an out-of-range index.
    pub fn set_codec_private(&mut self, track: usize, data: Vec<u8>) -> io::Result<()> {
        let t = self.track_mut(track)?;
        t.codec_private = Some(data);
        t.param_sets.clear();
        Ok(())
    }

    /// Declare a video track's codec. This selects both the ES framing (NAL
    /// length-prefixed vs. plain start-code) and the `codec_private`
    /// parameter-set parser (avcC for H.264, hvcC for HEVC) — see
    /// [`Track::codec`]. Ignored (harmlessly) for a non-video track.
    /// Returns [`Error::TrackRange`](crate::Error::TrackRange) for
    /// an out-of-range index.
    pub fn set_video_codec(&mut self, track: usize, codec: Codec) -> io::Result<()> {
        self.track_mut(track)?.codec = codec;
        Ok(())
    }

    /// Write a PES frame as BD-TS packets. HEVC and H.264 come as length-prefixed NALUs and
    /// are converted to Annex B; MPEG-2 and VC-1 are start-code streams and pass through.
    ///
    /// `track` is the index into the PID slice passed to [`TsMuxer::new`].
    /// Returns [`Error::TrackRange`](crate::Error::TrackRange)
    /// for an out-of-range index.
    pub fn write_frame(
        &mut self,
        track: usize,
        pts_ns: i64,
        keyframe: bool,
        data: &[u8],
    ) -> io::Result<()> {
        self.write_frame_data(track, pts_ns, keyframe, Cow::Borrowed(data))
    }

    /// [`write_frame`](Self::write_frame) for a frame the caller gives up: a frame the
    /// start-up hold keeps is moved into it instead of copied. Same output.
    pub(crate) fn write_frame_owned(
        &mut self,
        track: usize,
        pts_ns: i64,
        keyframe: bool,
        data: Vec<u8>,
    ) -> io::Result<()> {
        self.write_frame_data(track, pts_ns, keyframe, Cow::Owned(data))
    }

    fn write_frame_data(
        &mut self,
        track: usize,
        pts_ns: i64,
        keyframe: bool,
        mut data: Cow<'_, [u8]>,
    ) -> io::Result<()> {
        self.track_mut(track)?;
        let t = &mut self.tracks[track];
        let is_video = is_video_pid(t.pid);

        // A unit with bytes but no whole NAL is left out; a keyframe takes what predicts from it
        // along. Decided here, ahead of the deriver and the hold.
        if t.is_nal_video() && !data.is_empty() {
            let n = t.nal_length_size();
            let whole = has_nal(&data, n);
            // A dependent view has no keyframe of its own: only its own unit is judged.
            let admitted = if t.mvc_base.is_some() {
                whole
            } else {
                t.key_loss.admit(t.codec, &data, n, keyframe, pts_ns)
            };
            if !admitted {
                if whole {
                    self.behind_cut += 1;
                    t.unkeyed += u64::from(!t.arrival_armed);
                } else {
                    t.cut += 1;
                }
                self.base_left_out(track, pts_ns);
                return Ok(());
            }
        }
        if self.behind_base(track, pts_ns, keyframe, &mut data) {
            return Ok(());
        }
        let t = &mut self.tracks[track];

        // Arrival rules (design §2.3 rule 1) run before the hold, so a replay decides alike.
        // Non-key video before any keyframe is dropped (no parameter sets). A dependent
        // view never has a keyframe; its base view's anchors it.
        if is_video && !keyframe && !t.arrival_armed && t.mvc_base.is_none() {
            t.unkeyed += 1;
            self.base_left_out(track, pts_ns);
            return Ok(());
        }
        if is_video {
            t.arrival_armed = true;
            self.base_written(track, pts_ns)?;
        }

        // One integer-tick origin for every track (J16), seeded by the FIRST frame of any
        // kind and set 90 000 ticks below its tick, so a frame emitted later but presented
        // earlier (video behind its GOP) keeps its offset.
        let ticks = ns_to_ticks(pts_ns);
        let origin = match self.origin_ticks {
            Some(origin) if self.origin_from.is_none() => origin,
            _ => self.seed_origin(track, ticks),
        };
        let pts_90k = ticks.saturating_sub(origin).max(0) as u64;

        self.fed_bytes += data.len() as u64;

        // The deriver sees exactly the PTS the header carries (design §2.3 rule 3);
        // dropped frames never reach it (rule 2).
        if is_video {
            self.push_dts(track, pts_90k as i64, &data);
        }

        if self.hold.is_empty() && !self.dts_pending() {
            self.check_leap(track, pts_90k);
            return self.emit(track, pts_90k, keyframe, &data);
        }
        self.hold_push(track, pts_90k, keyframe, data.into_owned());
        if self.dts_pending() && self.hold_over_cap() {
            self.derivers().for_each(DtsDeriver::release_cap);
        }
        if self.dts_pending() {
            return Ok(());
        }
        self.drain_hold()
    }

    // The origin while it is in doubt: sound or a subtitle ahead of the video may have a damaged
    // time. The frames written for it stay where they are, at the start; the DTS, the clock and
    // the PAT/PMT schedule begin anew with the frame that seeds the origin again.
    fn seed_origin(&mut self, track: usize, ticks: i64) -> i64 {
        let first = (self.origin_ticks).map(|o| o.saturating_add(ORIGIN_HEADROOM_TICKS));
        let seeds = first.is_none_or(|f| ticks < f.saturating_sub(ORIGIN_DOUBT_TICKS));
        if seeds && first.is_some() {
            self.derivers().for_each(|d| d.forget_above(0));
            self.restart_clock_above(0);
        }
        let first = first.filter(|_| !seeds).unwrap_or(ticks);
        // The base video is never in doubt: the timeline places every later frame next to it. One
        // damaged PES time stamps several frames, so its track confirms it only after 1 s.
        let base = |t: &Track| is_video_pid(t.pid) && t.mvc_base.is_none();
        let doubt = (seeds || self.origin_from == Some(track))
            && ticks.saturating_sub(first) < 90_000
            && !base(&self.tracks[track])
            && self.tracks.iter().any(base);
        self.origin_from = doubt.then_some(track);
        *(self.origin_ticks).insert(first.saturating_sub(ORIGIN_HEADROOM_TICKS))
    }

    // A base view's picture was left out: the dependent view's units up to its time go too.
    fn base_left_out(&mut self, track: usize, pts: i64) {
        let t = &mut self.tracks[track];
        let damaged = matches!(t.key_loss, KeyLoss::Waiting);
        let waits = damaged || !t.arrival_armed;
        let Some(g) = t.gap.as_mut().filter(|_| waits) else {
            return;
        };
        if !g.open {
            (g.open, g.kept, g.lost, g.damaged) = (true, g.top, pts, false);
        }
        g.damaged |= damaged;
        g.lost = g.lost.max(pts);
        let (lost, damaged) = (g.lost, g.damaged);
        let mut gone = Vec::new();
        g.waiting.retain(|w| {
            if w.1 <= lost {
                gone.push(w.0);
            }
            w.1 > lost
        });
        self.count_behind_base(&gone, damaged);
    }

    // The base view writes a picture of time `pts`. After a gap it is the keyframe that ends it:
    // the units that waited and are not before it go ahead of it, as they arrived.
    fn base_written(&mut self, track: usize, pts: i64) -> io::Result<()> {
        let t = &mut self.tracks[track];
        let waits = matches!(t.key_loss, KeyLoss::Waiting);
        let Some(g) = &mut t.gap else {
            return Ok(());
        };
        g.top = g.top.max(pts);
        if !g.open || waits {
            return Ok(());
        }
        (g.open, g.lost) = (false, pts.saturating_sub(1));
        let damaged = g.damaged;
        for (dependent, at, keyframe, data) in std::mem::take(&mut g.waiting) {
            if at < pts {
                self.count_behind_base(&[dependent], damaged);
            } else {
                self.write_frame_data(dependent, at, keyframe, Cow::Owned(data))?;
            }
        }
        Ok(())
    }

    // Whether a dependent view's unit is not to be written now: its base picture was left out, or
    // is still to come while the base view waits for a keyframe (the unit is then kept).
    fn behind_base(
        &mut self,
        track: usize,
        pts: i64,
        keyframe: bool,
        data: &mut Cow<'_, [u8]>,
    ) -> bool {
        let base = self.tracks[track].mvc_base;
        let Some(g) = base.and_then(|b| self.tracks[b].gap.as_mut()) else {
            return false;
        };
        if pts <= g.kept || (!g.open && pts > g.lost) {
            return false;
        }
        let damaged = g.damaged;
        let mut gone = Vec::new();
        if pts > g.lost {
            let data = std::mem::take(data).into_owned();
            g.waiting.push_back((track, pts, keyframe, data));
            let mut bytes: usize = g.waiting.iter().map(|w| w.3.len()).sum();
            while g.waiting.len() > VIEW_WAIT_UNITS || bytes > HOLD_CAP_BYTES {
                let Some(w) = g.waiting.pop_front() else {
                    break;
                };
                bytes -= w.3.len();
                gone.push(w.0);
            }
        } else {
            gone.push(track);
        }
        self.count_behind_base(&gone, damaged);
        true
    }

    // Count units of a dependent view, by track, as their base pictures were counted.
    fn count_behind_base(&mut self, gone: &[usize], damaged: bool) {
        for &track in gone {
            let t = &mut self.tracks[track];
            self.behind_cut += u64::from(damaged);
            t.unkeyed += u64::from(!damaged || !t.arrival_armed);
        }
    }

    // A sound or subtitle time that moved the clock far ahead, and that its track then steps back
    // from by over 1 s, was damaged: the clock it moved restarts.
    fn check_leap(&mut self, track: usize, pts_90k: u64) {
        let Some(stc) = self.stc else {
            return;
        };
        let t = &mut self.tracks[track];
        match t.leapt {
            _ if is_video_pid(t.pid) => {}
            Some(at) if pts_90k + 90_000 < at => {
                t.leapt = None;
                // Low enough that this frame brings the PAT and PMT.
                self.restart_clock_above(pts_90k.saturating_sub(PSI_INTERVAL_TICKS));
            }
            Some(at) if pts_90k < at + 90_000 => {}
            _ => t.leapt = (pts_90k * 300 > stc + 2 * STC_LEAD).then_some(pts_90k),
        }
    }

    // Timestamps above `limit_ns` proved damaged: the next DTS need not pass them.
    pub(crate) fn forget_above(&mut self, limit_ns: i64) {
        let Some(origin) = self.origin_ticks else {
            return;
        };
        let limit = ns_to_ticks(limit_ns).saturating_sub(origin).max(0);
        for d in self.derivers() {
            d.forget_above(limit);
        }
        self.restart_clock_above(limit as u64);
    }

    // The clock and the PAT/PMT schedule, where damage moved them above `limit` (90 kHz), restart
    // at the next frame.
    fn restart_clock_above(&mut self, limit: u64) {
        if self.stc.is_some_and(|stc| stc > limit * 300) {
            self.stc = None;
            self.last_pcr = None;
            self.pcr_discontinuity = true;
        }
        if let Some((sent, hi)) = &mut self.last_psi {
            *sent = (*sent).min(limit);
            *hi = (*hi).min(limit);
        }
    }

    fn derivers(&mut self) -> impl Iterator<Item = &mut DtsDeriver> {
        self.tracks.iter_mut().filter_map(|t| t.dts.as_mut())
    }

    // Push to `track`'s deriver. An MVC dependent's NAL units carry no SPS, so its deriver
    // adopts the base view's parameters (from the base's codec_private if it has no frame yet).
    fn push_dts(&mut self, track: usize, pts: i64, data: &[u8]) {
        let Some(base) = self.tracks[track].mvc_base else {
            self.tracks[track].deriver().push(pts, data);
            return;
        };
        let params = self.tracks[base].deriver().params();
        let dep = (self.tracks[track].dts).get_or_insert_with(DtsDeriver::follower);
        dep.adopt(params);
        dep.push(pts, data);
    }

    fn dts_pending(&self) -> bool {
        (self.tracks.iter().filter_map(|t| t.dts.as_ref())).any(DtsDeriver::pending)
    }

    fn hold_push(&mut self, track: usize, pts_90k: u64, keyframe: bool, data: Vec<u8>) {
        self.hold_bytes += data.len();
        let (lo, hi) = self.hold_span.unwrap_or((pts_90k, pts_90k));
        self.hold_span = Some((lo.min(pts_90k), hi.max(pts_90k)));
        self.hold.push_back(Held {
            track,
            pts_90k,
            keyframe,
            data,
        });
    }

    fn hold_over_cap(&self) -> bool {
        let span = self.hold_span.map_or(0, |(lo, hi)| hi - lo);
        span > HOLD_CAP_TICKS
            || self.hold_bytes > HOLD_CAP_BYTES
            || self.hold.len() > HOLD_CAP_FRAMES
    }

    // Replay the hold through the unchanged write path, in arrival order.
    fn drain_hold(&mut self) -> io::Result<()> {
        self.hold_bytes = 0;
        self.hold_span = None;
        while let Some(h) = self.hold.pop_front() {
            self.check_leap(h.track, h.pts_90k);
            self.emit(h.track, h.pts_90k, h.keyframe, &h.data)?;
        }
        Ok(())
    }

    // The DTS to write for `track`'s next frame: its deriver's decision.
    fn next_dts(&mut self, track: usize) -> Option<u64> {
        let d = self.tracks[track].dts.as_mut()?.pop();
        debug_assert!(
            d.is_some(),
            "a frame is emitted only once its DTS is resolved"
        );
        d.flatten().map(|d| d as u64)
    }

    // Write one arrived, accepted frame (after the drop guard and origin seed).
    fn emit(&mut self, track: usize, pts_90k: u64, keyframe: bool, data: &[u8]) -> io::Result<()> {
        let is_video = is_video_pid(self.tracks[track].pid);
        let dts_90k = if is_video { self.next_dts(track) } else { None };
        let t = &mut self.tracks[track];
        let convert = t.is_nal_video();
        let length_size = t.nal_length_size();
        // A damaged access unit keeps its whole NALs; one with none is left out.
        if convert && cut_tail(data, length_size) > 0 {
            t.cut += 1;
            if !has_nal(data, length_size) {
                return Ok(());
            }
        }
        self.clock_frame(dts_90k.unwrap_or(pts_90k));
        self.write_psi_if_due(pts_90k)?;

        // NAL video (HEVC/H.264): convert length-prefixed NALUs to Annex B. The codec_private
        // parameter sets go before the first keyframe, and before each later one of a track
        // whose frames carry none. Others pass through. The packets are filled from the parts
        // where they lie, with no copy of the frame in between.
        let mut delimiter = None;
        // Taken out of `self` for the writes below.
        let mut param_sets = Vec::new();
        let mut parts: Vec<&[u8]> = Vec::with_capacity(16);
        let t = &mut self.tracks[track];
        let codec = t.codec;
        if convert {
            if !t.in_band {
                t.in_band = carries_param_sets(t.codec, data, length_size);
            }
            #[cfg(test)]
            let omit = self.omit_aud;
            #[cfg(not(test))]
            let omit = false;
            // An MVC dependent view opens with NAL type 24, not a delimiter.
            if !omit && t.mvc_base.is_none() {
                delimiter = aud(t.codec, data, length_size);
            }
            t.credit.refill(data.len());
            let mut lead = keyframe && !(t.params_written && t.in_band);
            if lead && t.params_written {
                lead = t.credit.take(t.param_sets.len());
            }
            if keyframe && !t.params_written {
                if let Some(cp) = &t.codec_private {
                    // avcC/hvcC are different box layouts; parsing one with the other's
                    // parser yields no params. Dispatch matches `demux_sink::annexb_param_sets`.
                    let params = match t.codec {
                        Codec::H264 => avcc_to_annex_b(cp),
                        _ => hvcc_to_annex_b(cp),
                    };
                    // A codec_private that exists but won't parse leaves the stream
                    // undecodable; still arm the flag (retrying can't succeed) but warn
                    // instead of silently reporting success on parameter-set-free video.
                    if params.is_none() {
                        tracing::warn!(
                            target: "mpeg",
                            track,
                            codec = ?t.codec,
                            codec_private_len = cp.len(),
                            "bd-ts: codec_private did not parse as an avcC/hvcC \
                             record; no parameter sets emitted and the video will \
                             not decode"
                        );
                    }
                    t.param_sets = params.unwrap_or_default();
                }
                t.params_written = true;
            }
            param_sets = std::mem::take(&mut t.param_sets);
            parts.extend(delimiter.as_deref());
            if lead {
                parts.push(&param_sets);
            }
            match &delimiter {
                Some(d) => push_access_unit(&mut parts, codec, data, length_size, d),
                None => push_annex_b(&mut parts, data, length_size),
            }
        } else {
            if is_video && !t.params_written {
                t.params_written = true;
                let private = t.codec_private.as_deref().unwrap_or_default();
                param_sets.extend_from_slice(missing_header(codec, data, private));
                parts.push(&param_sets);
            }
            parts.push(data);
        }

        // 0xBD private_stream_1 needs a bounded length, so oversized audio/sub units
        // split into multiple PES packets; only the first carries the PTS (§2.4.3.7) —
        // repeating it made a demuxer read one display set as two same-timestamp blocks.
        let res = if is_video || data.len() <= MAX_BD_PES_PAYLOAD {
            self.write_pes_chain(track, Some(pts_90k), dts_90k, keyframe, &parts)
        } else {
            let mut pes = data.chunks(MAX_BD_PES_PAYLOAD).enumerate();
            pes.try_for_each(|(i, chunk)| {
                let pts = (i == 0).then_some(pts_90k);
                self.write_pes_chain(track, pts, None, keyframe && i == 0, &[chunk])
            })
        };
        let t = &mut self.tracks[track];
        if convert {
            t.param_sets = param_sets;
        }
        res?;
        t.wrote = true;
        // Counts frames that reached the writer: `finish()` fails a zero-frame mux instead
        // of leaving a header-only "success". A dependent view alone does not count.
        if t.mvc_base.is_none() {
            self.frame_count += 1;
        }
        Ok(())
    }

    // Wrap the elementary stream `es`, in parts, in a PES header and split it into 192-byte
    // BD-TS packets. `keyframe` drives the RAI bit on the first video packet.
    fn write_pes_chain(
        &mut self,
        track: usize,
        pts: Option<u64>,
        dts: Option<u64>,
        keyframe: bool,
        es: &[&[u8]],
    ) -> io::Result<()> {
        let pid = self.tracks[track].pid;
        let es_len: usize = es.iter().map(|p| p.len()).sum();
        let pes_header = build_pes_header(self.stream_id(track), pts, dts, es_len);

        // The PES packet is the header and the parts, one after the other. `part` is what is
        // left of the current one.
        let pes_len = pes_header.len() + es_len;
        let mut part = &pes_header[..];
        let mut parts = es.iter();

        let mut offset = 0;
        let mut first = true;
        while offset < pes_len {
            let remaining = pes_len - offset;

            // Invariant: TP_extra(4) + TS_header(4) + AF(af_bytes) + payload(payload_len) = 192,
            // i.e. af_bytes + payload_len = TS_PAYLOAD_BYTES (184).
            // RAI on first packet of a keyframe video PES requires AF with flags=0x40.
            let want_rai = first && keyframe && is_video_pid(pid);

            // Pick payload_len and af_bytes per case.
            let (af_bytes, payload_len): (usize, usize) = if want_rai {
                // Minimum AF = 2 bytes (length=1, flags=0x40). Payload caps at 182.
                let max_payload = TS_PAYLOAD_BYTES - 2;
                let p = remaining.min(max_payload);
                (TS_PAYLOAD_BYTES - p, p)
            } else if remaining >= TS_PAYLOAD_BYTES {
                (0, TS_PAYLOAD_BYTES) // no AF, full payload
            } else {
                // Stuffing-only AF, payload = remaining.
                (TS_PAYLOAD_BYTES - remaining, remaining)
            };

            let tp_extra = self.arrival();

            // TS header (4 bytes)
            let t = &mut self.tracks[track];
            let cc = t.continuity;
            t.continuity = (cc + 1) & 0x0F;

            let mut ts_header = [0u8; 4];
            ts_header[0] = SYNC_BYTE;
            ts_header[1] = ((pid >> 8) as u8) & 0x1F;
            if first {
                ts_header[1] |= 0x40; // PUSI
            }
            ts_header[2] = pid as u8;
            ts_header[3] = if af_bytes > 0 {
                0x30 | cc // AF + payload
            } else {
                0x10 | cc // payload only
            };

            self.out.extend_from_slice(&tp_extra);
            self.out.extend_from_slice(&ts_header);
            let payload_at = self.out.len() + af_bytes;
            let end = payload_at + payload_len;
            if af_bytes > 0 {
                // RAI AF: length byte, flags 0x40, (af_bytes - 2) bytes of 0xFF stuffing.
                // Stuffing-only AF: af_bytes == 1 is a lone length 0; else flags 0 + 0xFF.
                self.out.push((af_bytes - 1) as u8);
                if af_bytes >= 2 {
                    self.out.push(if want_rai { 0x40 } else { 0x00 });
                }
                self.out.resize(payload_at, 0xFF);
            }
            while self.out.len() < end {
                if part.is_empty() {
                    // `pes_len` counts every part, so there is a next one.
                    let Some(next) = parts.next() else { break };
                    part = next;
                    continue;
                }
                let (now, later) = part.split_at(part.len().min(end - self.out.len()));
                append_payload(&mut self.out, now);
                part = later;
            }
            debug_assert_eq!(self.out.len(), end);
            if self.out.len() >= OUT_BYTES {
                self.write_out()?;
            }

            offset += payload_len;
            first = false;
        }

        self.write_out()
    }

    // Whether the parameter sets of `track` are still to be written.
    pub(crate) fn params_pending(&self, track: usize) -> bool {
        self.tracks.get(track).is_some_and(|t| !t.params_written)
    }

    // Damaged video access units over all tracks.
    pub(crate) fn cut_frames(&self) -> u64 {
        self.tracks.iter().map(|t| t.cut).sum::<u64>() + self.behind_cut
    }

    // Whether output track `out` lost units to damage and had none written.
    pub(crate) fn all_cut(&self, out: usize) -> bool {
        self.tracks[out].cut > 0 && !self.tracks[out].wrote
    }

    // Whether output track `out` had frames and never reached a keyframe.
    pub(crate) fn never_armed(&self, out: usize) -> bool {
        self.tracks[out].unkeyed > 0 && !self.tracks[out].arrival_armed
    }

    /// DTS anomalies counted so far, summed over the video tracks (design §2.3).
    pub(crate) fn dts_counters(&self) -> DtsCounters {
        let mut c = DtsCounters::default();
        for d in self.tracks.iter().filter_map(|t| t.dts.as_ref()) {
            c += d.counters();
        }
        c
    }

    /// End the stream: resolve the DTS start-up windows, drain the hold and flush the
    /// writer. BD-TS needs no stream trailer. Call once, after the last frame.
    ///
    /// Returns [`Error::Empty`](crate::Error::Empty) when not a single frame was emitted: a
    /// header-only file must not pass as a successful rip.
    pub fn finish(&mut self) -> io::Result<()> {
        // The base view never went on: what waited for it has no picture.
        for track in 0..self.tracks.len() {
            if let Some(g) = &mut self.tracks[track].gap {
                let gone: Vec<usize> = g.waiting.drain(..).map(|w| w.0).collect();
                let damaged = g.damaged;
                self.count_behind_base(&gone, damaged);
            }
        }
        // EOF (design §2.3): resolve open start-up windows over the units that arrived and
        // drain the hold BEFORE the check for an empty output, so a short input is written, not failed.
        self.derivers().for_each(DtsDeriver::finish);
        self.drain_hold()?;
        for (track, t) in (self.tracks.iter().enumerate()).filter(|(_, t)| t.cut > 0) {
            tracing::warn!(
                target: "mpeg",
                track,
                frames = t.cut,
                "bd-ts: damaged video access units; what was not a whole NAL was left out"
            );
        }
        if self.behind_cut > 0 {
            tracing::warn!(
                target: "mpeg",
                frames = self.behind_cut,
                "bd-ts: video frames lost with a damaged keyframe were left out"
            );
        }
        let c = self.dts_counters();
        if c != DtsCounters::default() && !self.warned {
            self.warned = true;
            tracing::warn!(
                target: "mpeg",
                dts_order_violations = c.order_violations,
                dts_hold_overflow = c.hold_overflow,
                "bd-ts: video DTS needed correction (PTS-only or guarded AUs)"
            );
        }
        if self.late_frames > 0 {
            tracing::warn!(
                target: "mpeg",
                late_frames = self.late_frames,
                "bd-ts: frames arrive after their DTS (source interleave over 1 s)"
            );
            self.late_frames = 0;
        }
        // A track that never armed has its own warning below.
        for (track, t) in self.tracks.iter().enumerate() {
            if t.unkeyed > 0 && t.arrival_armed {
                tracing::warn!(
                    target: "mpeg",
                    track,
                    dropped = t.unkeyed,
                    "bd-ts: video frames before the first keyframe were left out"
                );
            }
        }
        if self.frame_count == 0 {
            return Err(crate::Error::Empty.into());
        }
        for (track, t) in self.tracks.iter().enumerate() {
            if is_video_pid(t.pid) && !t.arrival_armed {
                tracing::warn!(
                    target: "mpeg",
                    track,
                    "bd-ts: video track never saw a keyframe; no video written"
                );
            }
        }
        self.writer.flush()
    }
}

// The sequence header in `private`, and what follows it, when `data` has none ahead of its
// picture; else nothing.
pub(super) fn missing_header<'a>(codec: Codec, data: &[u8], private: &'a [u8]) -> &'a [u8] {
    let (header, picture) = match codec {
        Codec::Vc1 => (0x0F, 0x0D),
        _ => (0xB3, 0x00),
    };
    let find = |d: &[u8], code| d.windows(4).position(|w| w == [0, 0, 1, code]);
    let lead = &data[..find(data, picture).unwrap_or(data.len())];
    match find(private, header) {
        Some(at) if find(lead, header).is_none() => &private[at..],
        _ => &[],
    }
}

// The Annex B access unit delimiter for `data` (H.264 7.4.2.4, H.265 7.4.3.5): any slice
// type, and for HEVC the temporal id of the first picture NAL.
fn aud(codec: Codec, data: &[u8], n: usize) -> Option<Vec<u8>> {
    prefixed_nals(data, n).next()?;
    if codec == Codec::H264 {
        return Some(vec![0, 0, 0, 1, 0x09, 0xF0]);
    }
    let tid = prefixed_nals(data, n)
        .find(|(_, nal)| nal.len() >= 2 && (nal[0] >> 1) & 0x3F < 32)
        .map_or(1, |(_, nal)| nal[1] & 7)
        .max(1);
    Some(vec![0, 0, 0, 1, 0x46, tid, 0x50])
}

// Where the second picture of an H.264 access unit (a field pair) starts: a later slice
// with first_mb_in_slice 0, or the non-VCL NALs that lead it.
fn second_picture_at(data: &[u8], n: usize) -> Option<usize> {
    let mut seen_slice = false;
    let mut lead = None;
    for (at, nal) in prefixed_nals(data, n) {
        match nal[0] & 0x1F {
            1 | 5 => {
                let first = nal.get(1).is_some_and(|b| b & 0x80 != 0);
                if first && seen_slice {
                    return Some(lead.unwrap_or(at));
                }
                if !first {
                    lead = None;
                }
                seen_slice = true;
            }
            6..=9 | 14..=18 if seen_slice => {
                lead.get_or_insert(at);
            }
            _ => {}
        }
    }
    None
}

const START_CODE: &[u8] = &[0, 0, 0, 1];

// The NALs of length-prefixed `data` as Annex B: a start code ahead of each.
fn push_annex_b<'a>(parts: &mut Vec<&'a [u8]>, data: &'a [u8], n: usize) {
    for (_, nal) in prefixed_nals(data, n) {
        parts.extend([START_CODE, nal]);
    }
}

// `data` as Annex B after its delimiter `aud`: a source delimiter at its head is dropped, and
// an H.264 field pair gets one ahead of its second picture.
fn push_access_unit<'a>(
    parts: &mut Vec<&'a [u8]>,
    codec: Codec,
    data: &'a [u8],
    n: usize,
    aud: &'a [u8],
) {
    let h264 = codec == Codec::H264;
    let is_aud = |nal: &[u8]| {
        if h264 {
            nal[0] & 0x1F == 9
        } else {
            (nal[0] >> 1) & 0x3F == 35
        }
    };
    let start = prefixed_nals(data, n)
        .next()
        .filter(|(_, nal)| is_aud(nal))
        .map_or(0, |(at, nal)| at + n + nal.len());
    // Nothing readable follows the source delimiter: the rest is not a NAL to copy.
    if start > 0 && prefixed_nals(&data[start..], n).next().is_none() {
        return;
    }
    let second = h264
        .then(|| second_picture_at(data, n))
        .flatten()
        .filter(|&at| at > start && data.get(at + n).is_some_and(|b| b & 0x1F != 9));
    match second {
        Some(at) => {
            push_annex_b(parts, &data[start..at], n);
            parts.push(aud);
            push_annex_b(parts, &data[at..], n);
        }
        None => push_annex_b(parts, &data[start..], n),
    }
}

// A long-form PSI section: table_id, section_length, `body` (from the 16-bit id on), CRC_32.
fn psi_section(table_id: u8, body: &[u8]) -> Vec<u8> {
    let len = (body.len() + 4) as u16;
    let mut s = vec![table_id, 0xB0 | (len >> 8) as u8, len as u8];
    s.extend_from_slice(body);
    let crc = super::mpg::pack::crc32(&s);
    s.extend_from_slice(&crc.to_be_bytes());
    s
}

// Build a PES packet header for a BD stream. `pts` is `None` in a continuation PES (rest of an
// oversized private_stream_1 access unit: only its first PES may carry one); `dts` is set only
// where it differs from the PTS (h222:6425-6429).
fn build_pes_header(stream_id: u8, pts: Option<u64>, dts: Option<u64>, data_len: usize) -> Vec<u8> {
    use crate::consts::pes_stream_id;
    let ext = stream_id == EXTENDED_STREAM_ID;
    // 3 optional-header bytes + the timestamps + the 3-byte PES extension naming an extended
    // stream id + data.
    let pes_data_len = data_len + 3 + ts_bytes(pts, dts) + if ext { 3 } else { 0 };
    // Unbounded length (0) is spec-legal only for video; `emit` splits
    // oversized 0xBD units so a private stream always fits a bounded u16 here.
    let unbounded = stream_id == pes_stream_id::VIDEO || ext;
    let length = u16::try_from(if unbounded { 0 } else { pes_data_len }).unwrap_or(0);

    let mut header = Vec::with_capacity(22);
    header.extend_from_slice(&[0x00, 0x00, 0x01, stream_id]);
    header.extend_from_slice(&length.to_be_bytes());
    header.push(0x80); // flags 10xx xxxx: MPEG-2 marker bits
    push_times(&mut header, pts, dts, ext);
    if ext {
        // PES_extension_flag_2, then a 1-byte field holding stream_id_extension.
        header.extend_from_slice(&[0x0F, 0x81, VC1_STREAM_ID_EXTENSION]);
    }
    header
}

#[cfg(test)]
#[path = "tsmux_tests.rs"]
mod tests;
