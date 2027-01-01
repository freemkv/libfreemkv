//! BD Transport Stream muxer — PES frames → 192-byte BD-TS packets.
//!
//! Takes PES frames and writes them as BD-TS (Blu-ray transport stream)
//! packets. Each frame is wrapped in a PES header, split into TS packets,
//! and prepended with the 4-byte TP_extra_header.

use super::codec::ns_to_ticks;
use super::decode_ts::{DtsCounters, DtsDeriver};
use super::hevc::{
    KeyLoss, append_length_prefixed_as_annex_b_sized, avcc_to_annex_b, carries_param_sets,
    cut_tail, has_nal, hvcc_to_annex_b, nal_length_size, prefixed_nals,
};
use super::ps::EXTENDED_STREAM_ID;
use crate::disc::Codec;
use std::borrow::Cow;
use std::collections::VecDeque;
use std::io::{self, Write};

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

pub(crate) fn is_video_pid(pid: u16) -> bool {
    VIDEO_PID_RANGE.contains(&pid)
}

// Headroom below the first frame's PTS for frames presented before it but emitted
// after it. ISO/IEC 13818-1 §2.4.2.6 caps T-STD buffer delay at 1 s.
#[cfg(test)]
pub(crate) const ORIGIN_HEADROOM_NS: i64 = 1_000_000_000;
// The same headroom in 90 kHz ticks: 1 s is exactly 90 000 ticks.
const ORIGIN_HEADROOM_TICKS: i64 = 90_000;

// Start-up hold cap (design §2.3): "1 s of IR timeline or 64 MiB", then release in
// arrival order and count `dts_hold_overflow`.
const HOLD_CAP_TICKS: u64 = 90_000;
const HOLD_CAP_BYTES: usize = 64 * 1024 * 1024;
// A held frame costs more than its payload, and empty ones can share one timestamp.
const HOLD_CAP_FRAMES: usize = 65_536;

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

/// BD-TS muxer: PES frames in, 192-byte BD-TS packets out.
///
/// Constructed over an output writer and a slice of per-track PIDs. The `track` index passed to
/// [`TsMuxer::write_frame`] and [`TsMuxer::set_codec_private`] is the position in that PID
/// slice; all per-track state vectors are sized to `pids.len()`.
pub struct TsMuxer<W: Write> {
    writer: W,
    pids: Vec<u16>,
    continuity: Vec<u8>,                  // per-PID continuity counter (0-15)
    codec_privates: Vec<Option<Vec<u8>>>, // per-track codec_private (for video parameter sets)
    params_written: Vec<bool>,            // per-track: have we written parameter sets?
    // Annex B form of codec_private, read at the track's first keyframe.
    param_sets: Vec<Vec<u8>>,
    // The track's frames carry parameter sets themselves: none are repeated for it.
    in_band: Vec<bool>,
    /// Per-track video codec: decides how the ES is framed AND how its `codec_private`
    /// parameter-set record is parsed. HEVC/H.264 need Annex-B conversion (hvcC/avcC parameter
    /// sets); MPEG-2/VC-1 are already start-code ES and must NOT be converted. Defaults to
    /// [`Codec::Hevc`]; ignored for non-video tracks.
    video_codec: Vec<Codec>,
    /// Global PTS origin in integer 90 kHz ticks, seeded by the FIRST frame of any
    /// kind (video or audio) so a single fixed origin rebases every frame and the
    /// audio/video offset is preserved. It lies `ORIGIN_HEADROOM_TICKS` (1 s, 90 000 ticks)
    /// before the seeding frame's tick; only a frame earlier than that saturates to 0.
    origin_ticks: Option<i64>,
    /// PES frames emitted, without those dropped before the first keyframe and those of an MVC
    /// dependent view, which no player shows alone. Zero makes `finish()` return
    /// [`Error::MuxEmpty`](crate::error::Error::MuxEmpty), as `MkvMuxer.frame_count` does.
    frame_count: u64,
    // Per track: damaged video access units, and whether any frame was written.
    cut: Vec<u64>,
    wrote: Vec<bool>,
    /// Reusable Annex-B conversion buffer for NAL video, kept across frames so
    /// the conversion does not allocate (and free) a whole-frame buffer per
    /// coded picture — the same reason `MkvMuxer` keeps its `block_group_buf`.
    /// A UHD frame is ~310 KB, i.e. an mmap + first-touch page faults + munmap
    /// per frame, ~200k times per feature. Cleared (never shrunk) per use, so it
    /// settles at the largest frame's size. Taken out of `self` while in use, so
    /// the borrow of the converted bytes does not conflict with the `&mut self`
    /// the writer needs.
    annex_b: Vec<u8>,
    /// Per-track: a video frame has arrived past the pre-keyframe drop guard, which runs
    /// before the start-up hold (design §2.3 tick-domain rule 1).
    arrival_armed: Vec<bool>,
    /// Per-track: frames the guard dropped.
    unkeyed: Vec<u64>,
    /// Pictures left out because the keyframe they follow was, and keyframes left without a slice.
    behind_cut: u64,
    /// Per-track: what a left-out keyframe takes along.
    key_loss: Vec<KeyLoss>,
    /// Per video track: the online DTS deriver, built at its first frame.
    dts: Vec<Option<DtsDeriver>>,
    /// Per track: `Some(base)` for an MVC dependent view, whose deriver follows the base
    /// view's R and frame period.
    mvc_base: Vec<Option<usize>>,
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
    /// Write no access unit delimiter, as the pinned historic digests did.
    #[cfg(test)]
    omit_aud: bool,
}

impl<W: Write> TsMuxer<W> {
    pub fn new(writer: W, pids: &[u16]) -> Self {
        let n = pids.len();
        Self {
            writer,
            pids: pids.to_vec(),
            continuity: vec![0u8; n],
            codec_privates: vec![None; n],
            params_written: vec![false; n],
            param_sets: vec![Vec::new(); n],
            in_band: vec![false; n],
            video_codec: vec![Codec::Hevc; n],
            origin_ticks: None,
            frame_count: 0,
            cut: vec![0; n],
            wrote: vec![false; n],
            annex_b: Vec::new(),
            arrival_armed: vec![false; n],
            unkeyed: vec![0; n],
            behind_cut: 0,
            key_loss: vec![KeyLoss::default(); n],
            dts: (0..n).map(|_| None).collect(),
            mvc_base: vec![None; n],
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
            #[cfg(test)]
            omit_aud: false,
        }
    }

    /// Declare each track's PMT stream_type: the output then carries a PAT and an HDMV
    /// PMT (PID [`PMT_PID`]) before the first PES and every 100 ms of PTS after it.
    pub(crate) fn set_program(&mut self, stream_types: Vec<u8>) -> io::Result<()> {
        if stream_types.len() != self.pids.len() {
            return Err(crate::error::Error::MuxTrackRange {
                track: stream_types.len(),
                tracks: self.pids.len(),
            }
            .into());
        }
        self.stream_types = Some(stream_types);
        Ok(())
    }

    // PES stream_id: video, MPEG audio for 11172-3/13818-3/13818-7 stream_types
    // (13818-1 Table 2-22), else private_stream_1 as BD-ROM uses.
    fn stream_id(&self, track: usize) -> u8 {
        use crate::consts::pes_stream_id;
        if is_video_pid(self.pids[track]) {
            if self.video_codec[track] == Codec::Vc1 {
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
            tracing::warn!(target: "mux", tracks = types.len(), "bd-ts: PMT lists the first {MAX_PMT_ENTRIES} tracks only");
        }
        self.last_psi = Some((pts, pts));
        let mut pat = vec![0x00, 0x01, 0xC1, 0x00, 0x00, 0x00, 0x01];
        pat.extend_from_slice(&(0xE000 | PMT_PID).to_be_bytes());
        let pat = psi_section(0x00, &pat);
        let mut pmt = vec![0x00, 0x01, 0xC1, 0x00, 0x00];
        pmt.extend_from_slice(&(0xE000 | PCR_PID).to_be_bytes());
        pmt.extend_from_slice(&(0xF000 | HDMV_REGISTRATION.len() as u16).to_be_bytes());
        pmt.extend_from_slice(&HDMV_REGISTRATION);
        for (&t, &pid) in types.iter().zip(&self.pids).take(MAX_PMT_ENTRIES) {
            pmt.push(t);
            pmt.extend_from_slice(&(0xE000 | pid).to_be_bytes());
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
            pkt[..4].copy_from_slice(&self.arrival()?);
            pkt[4..8].copy_from_slice(&[SYNC_BYTE, pusi | (pid >> 8) as u8, pid as u8, 0x10 | cc]);
            pkt[8..8 + chunk.len()].copy_from_slice(chunk);
            self.writer.write_all(&pkt)?;
        }
        Ok(())
    }

    // Set the system clock for a frame decoded at `dts` (90 kHz): STC_LEAD before it, never
    // backwards; a jump past STC_RESET either way restarts it.
    fn clock_frame(&mut self, dts: u64) {
        if self.stream_types.is_none() {
            return;
        }
        let (dts, target) = (dts * 300, (dts * 300).saturating_sub(STC_LEAD));
        let stc = match self.stc {
            Some(stc) if target <= stc + STC_RESET && stc <= target + STC_RESET => {
                self.late_frames += u64::from(dts < stc);
                stc.max(target)
            }
            Some(_) => {
                self.pcr_discontinuity = true;
                self.last_pcr = None;
                target
            }
            None => target,
        };
        self.stc = Some(stc);
    }

    // TP_extra_header of the next packet: its arrival_time_stamp (low 30 bits of the system
    // clock), after any PCR packet due by then. All zero without a declared program.
    fn arrival(&mut self) -> io::Result<[u8; 4]> {
        let Some(mut t) = self.stc else {
            return Ok([0; 4]);
        };
        loop {
            let at = match self.last_pcr {
                Some(p) if t < p + PCR_INTERVAL => break,
                Some(p) => t.min(p + PCR_INTERVAL),
                None => t,
            };
            self.write_pcr(at)?;
            if at == t {
                t += PACKET_STC;
            }
        }
        self.stc = Some(t + PACKET_STC);
        Ok(((t & 0x3FFF_FFFF) as u32).to_be_bytes())
    }

    // An adaptation-field-only packet on PCR_PID carrying PCR `at` (13818-1 §2.4.3.4); its
    // continuity_counter does not advance (no payload).
    fn write_pcr(&mut self, at: u64) -> io::Result<()> {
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
        self.writer.write_all(&pkt)?;
        self.last_pcr = Some(at);
        self.pcr_discontinuity = false;
        Ok(())
    }

    /// Mark `track` as the MVC dependent view of `base` (design §2.3). Its own deriver
    /// takes the base's R and frame period; the PTS sequences match, so the DTS match
    /// whichever view arrives first (SSIF reads deliver the dependent first). Returns
    /// [`Error::MuxTrackRange`](crate::error::Error::MuxTrackRange) for a bad index.
    pub(crate) fn set_mvc_base(&mut self, track: usize, base: usize) -> io::Result<()> {
        let tracks = self.pids.len();
        if track >= tracks || base >= tracks {
            return Err(crate::error::Error::MuxTrackRange {
                track: track.max(base),
                tracks,
            }
            .into());
        }
        self.mvc_base[track] = Some(base);
        Ok(())
    }

    /// Set codec_private data for a track: its VPS/SPS/PPS go out as Annex B NALs before the
    /// first keyframe, and before every later one while the track's own frames carry none.
    ///
    /// `track` is the index into the PID slice passed to [`TsMuxer::new`].
    /// Returns [`Error::MuxTrackRange`](crate::error::Error::MuxTrackRange)
    /// for an out-of-range index.
    pub fn set_codec_private(&mut self, track: usize, data: Vec<u8>) -> io::Result<()> {
        if track >= self.codec_privates.len() {
            return Err(crate::error::Error::MuxTrackRange {
                track,
                tracks: self.codec_privates.len(),
            }
            .into());
        }
        self.codec_privates[track] = Some(data);
        self.param_sets[track].clear();
        Ok(())
    }

    /// Declare a video track's codec. This selects both the ES framing (NAL
    /// length-prefixed vs. plain start-code) and the `codec_private`
    /// parameter-set parser (avcC for H.264, hvcC for HEVC) — see
    /// [`Self::video_codec`]. Ignored (harmlessly) for a non-video track.
    /// Returns [`Error::MuxTrackRange`](crate::error::Error::MuxTrackRange) for
    /// an out-of-range index.
    pub fn set_video_codec(&mut self, track: usize, codec: Codec) -> io::Result<()> {
        if track >= self.video_codec.len() {
            return Err(crate::error::Error::MuxTrackRange {
                track,
                tracks: self.video_codec.len(),
            }
            .into());
        }
        self.video_codec[track] = codec;
        Ok(())
    }

    /// True when this track's video ES arrives length-prefixed and must be
    /// converted to Annex B. HEVC and H.264 are the only NAL codecs carried.
    fn is_nal_video(&self, track: usize) -> bool {
        matches!(self.video_codec[track], Codec::Hevc | Codec::H264)
    }

    /// Write a PES frame as BD-TS packets. HEVC and H.264 come as length-prefixed NALUs and
    /// are converted to Annex B; MPEG-2 and VC-1 are start-code streams and pass through.
    ///
    /// `track` is the index into the PID slice passed to [`TsMuxer::new`].
    /// Returns [`Error::MuxTrackRange`](crate::error::Error::MuxTrackRange)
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
        data: Cow<'_, [u8]>,
    ) -> io::Result<()> {
        if track >= self.pids.len() {
            return Err(crate::error::Error::MuxTrackRange {
                track,
                tracks: self.pids.len(),
            }
            .into());
        }
        let is_video = is_video_pid(self.pids[track]);

        // A unit with bytes but no whole NAL is left out; a keyframe takes what predicts from it
        // along. Decided here, ahead of the deriver and the hold.
        if is_video && self.is_nal_video(track) && !data.is_empty() {
            let codec = self.video_codec[track];
            let n = nal_length_size(codec, self.codec_privates[track].as_deref());
            let whole = has_nal(&data, n);
            // A dependent view has no keyframe of its own: only its own unit is judged.
            let admitted = if self.mvc_base[track].is_some() {
                whole
            } else {
                self.key_loss[track].admit(codec, &data, n, keyframe, pts_ns)
            };
            if !admitted {
                if whole {
                    self.behind_cut += 1;
                    self.unkeyed[track] += u64::from(!self.arrival_armed[track]);
                } else {
                    self.cut[track] += 1;
                }
                return Ok(());
            }
        }

        // Arrival rules (design §2.3 rule 1) run before the hold, so a replay decides alike.
        // Non-key video before any keyframe is dropped (no parameter sets). A dependent
        // view never has a keyframe; its base view's anchors it.
        if is_video && !keyframe && !self.arrival_armed[track] && self.mvc_base[track].is_none() {
            self.unkeyed[track] += 1;
            return Ok(());
        }
        if is_video {
            self.arrival_armed[track] = true;
        }

        // One integer-tick origin for every track (J16), seeded by the FIRST frame of any
        // kind and set 90 000 ticks below its tick, so a frame emitted later but presented
        // earlier (video behind its GOP) keeps its offset.
        let ticks = ns_to_ticks(pts_ns);
        let origin = *self
            .origin_ticks
            .get_or_insert(ticks.saturating_sub(ORIGIN_HEADROOM_TICKS));
        let pts_90k = ticks.saturating_sub(origin).max(0) as u64;

        // The deriver sees exactly the PTS the header carries (design §2.3 rule 3);
        // dropped frames never reach it (rule 2).
        if is_video {
            self.push_dts(track, pts_90k as i64, &data);
        }

        if self.hold.is_empty() && !self.dts_pending() {
            return self.emit(track, pts_90k, keyframe, &data);
        }
        self.hold_push(track, pts_90k, keyframe, data.into_owned());
        if self.dts_pending() && self.hold_over_cap() {
            for d in self.dts.iter_mut().flatten() {
                d.release_cap();
            }
        }
        if self.dts_pending() {
            return Ok(());
        }
        self.drain_hold()
    }

    // Timestamps above `limit_ns` proved damaged: the next DTS need not pass them.
    pub(crate) fn forget_above(&mut self, limit_ns: i64) {
        let Some(origin) = self.origin_ticks else {
            return;
        };
        let limit = ns_to_ticks(limit_ns).saturating_sub(origin).max(0);
        for d in self.dts.iter_mut().flatten() {
            d.forget_above(limit);
        }
        let limit = limit as u64;
        // The clock and the PAT/PMT schedule that the damage moved ahead restart at the next frame.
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

    fn deriver(&mut self, track: usize) -> &mut DtsDeriver {
        let codec = self.video_codec[track];
        let cp = self.codec_privates[track].as_deref();
        self.dts[track].get_or_insert_with(|| DtsDeriver::for_codec(codec, cp))
    }

    // Push to `track`'s deriver. An MVC dependent's NAL units carry no SPS, so its deriver
    // adopts the base view's parameters (from the base's codec_private if it has no frame yet).
    fn push_dts(&mut self, track: usize, pts: i64, data: &[u8]) {
        let Some(base) = self.mvc_base[track] else {
            self.deriver(track).push(pts, data);
            return;
        };
        let params = self.deriver(base).params();
        let dep = self.dts[track].get_or_insert_with(DtsDeriver::follower);
        dep.adopt(params);
        dep.push(pts, data);
    }

    fn dts_pending(&self) -> bool {
        self.dts.iter().flatten().any(DtsDeriver::pending)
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
            self.emit(h.track, h.pts_90k, h.keyframe, &h.data)?;
        }
        Ok(())
    }

    // The DTS to write for `track`'s next frame: its deriver's decision.
    fn next_dts(&mut self, track: usize) -> Option<u64> {
        let d = self.dts[track].as_mut()?.pop();
        debug_assert!(
            d.is_some(),
            "a frame is emitted only once its DTS is resolved"
        );
        d.flatten().map(|d| d as u64)
    }

    // Write one arrived, accepted frame (after the drop guard and origin seed).
    fn emit(&mut self, track: usize, pts_90k: u64, keyframe: bool, data: &[u8]) -> io::Result<()> {
        let pid = self.pids[track];
        let is_video = is_video_pid(pid);
        let dts_90k = if is_video { self.next_dts(track) } else { None };
        let convert = is_video && self.is_nal_video(track);
        // Prefix width comes from the source's avcC/hvcC, not an assumed 4.
        let length_size = nal_length_size(
            self.video_codec[track],
            self.codec_privates[track].as_deref(),
        );
        // A damaged access unit keeps its whole NALs; one with none is left out.
        if convert && cut_tail(data, length_size) > 0 {
            self.cut[track] += 1;
            if !has_nal(data, length_size) {
                return Ok(());
            }
        }
        self.clock_frame(dts_90k.unwrap_or(pts_90k));
        self.write_psi_if_due(pts_90k)?;

        // NAL video (HEVC/H.264): convert length-prefixed NALUs to Annex B. The codec_private
        // parameter sets go before the first keyframe, and before each later one of a track
        // whose frames carry none. Others pass through.
        let mut annex_b = std::mem::take(&mut self.annex_b);
        if convert {
            if !self.in_band[track] {
                self.in_band[track] =
                    carries_param_sets(self.video_codec[track], data, length_size);
            }
            annex_b.clear();
            // Size once for the whole frame; the slack covers any prepended
            // parameter sets. `reserve` is a no-op once the buffer has settled at
            // the largest frame's size.
            annex_b.reserve(data.len() + 1024);
            #[cfg(test)]
            let omit = self.omit_aud;
            #[cfg(not(test))]
            let omit = false;
            // An MVC dependent view opens with NAL type 24, not a delimiter.
            let delimiter = if omit || self.mvc_base[track].is_some() {
                None
            } else {
                aud(self.video_codec[track], data, length_size)
            };
            if let Some(d) = &delimiter {
                annex_b.extend_from_slice(d);
            }
            if keyframe && !self.params_written[track] {
                if let Some(ref cp) = self.codec_privates[track] {
                    // avcC/hvcC are different box layouts; parsing one with the other's
                    // parser yields no params. Dispatch matches `demux_sink::annexb_param_sets`.
                    let params = match self.video_codec[track] {
                        Codec::H264 => avcc_to_annex_b(cp),
                        _ => hvcc_to_annex_b(cp),
                    };
                    // A codec_private that exists but won't parse leaves the stream
                    // undecodable; still arm the flag (retrying can't succeed) but warn
                    // instead of silently reporting success on parameter-set-free video.
                    if params.is_none() {
                        tracing::warn!(
                            target: "mux",
                            track,
                            codec = ?self.video_codec[track],
                            codec_private_len = cp.len(),
                            "bd-ts: codec_private did not parse as an avcC/hvcC \
                             record; no parameter sets emitted and the video will \
                             not decode"
                        );
                    }
                    self.param_sets[track] = params.unwrap_or_default();
                    annex_b.extend_from_slice(&self.param_sets[track]);
                }
                self.params_written[track] = true;
            } else if keyframe && !self.in_band[track] {
                annex_b.extend_from_slice(&self.param_sets[track]);
            }
            // Write straight into the destination (avoids ~124 GB of memcpy at UHD frame
            // rates).
            match &delimiter {
                Some(d) => {
                    let codec = self.video_codec[track];
                    append_access_unit(&mut annex_b, codec, data, length_size, d);
                }
                None => append_length_prefixed_as_annex_b_sized(&mut annex_b, data, length_size),
            }
        } else if is_video {
            self.params_written[track] = true;
        }
        // Borrowed from a LOCAL (the taken-out buffer), never from `self`, so the
        // `&mut self` writes below are free of it.
        let es_data: &[u8] = if convert { &annex_b } else { data };

        // 0xBD private_stream_1 needs a bounded length, so oversized audio/sub units
        // split into multiple PES packets; only the first carries the PTS (§2.4.3.7) —
        // repeating it made a demuxer read one display set as two same-timestamp blocks.
        let res = if is_video || es_data.len() <= MAX_BD_PES_PAYLOAD {
            let times = PesTimes::Pts {
                pts: pts_90k,
                dts: dts_90k,
            };
            self.write_pes_chain(track, times, is_video, keyframe, es_data)
        } else {
            let mut first_pes = true;
            let mut res = Ok(());
            for chunk in es_data.chunks(MAX_BD_PES_PAYLOAD) {
                let times = if first_pes {
                    PesTimes::Pts {
                        pts: pts_90k,
                        dts: None,
                    }
                } else {
                    PesTimes::None
                };
                res = self.write_pes_chain(track, times, is_video, keyframe && first_pes, chunk);
                if res.is_err() {
                    break;
                }
                first_pes = false;
            }
            res
        };
        self.annex_b = annex_b;
        res?;
        self.wrote[track] = true;
        // Counts frames that reached the writer: `finish()` fails a zero-frame mux instead
        // of leaving a header-only "success". A dependent view alone does not count.
        if self.mvc_base[track].is_none() {
            self.frame_count += 1;
        }
        Ok(())
    }

    // Wrap `es_data` in a PES header and split it into 192-byte BD-TS
    // packets. `keyframe` drives the RAI bit on the first video packet;
    // header and ES bytes are sliced in place (no second full-frame copy).
    fn write_pes_chain(
        &mut self,
        track: usize,
        times: PesTimes,
        is_video: bool,
        keyframe: bool,
        es_data: &[u8],
    ) -> io::Result<()> {
        let pid = self.pids[track];
        let pes_header = build_pes_header(self.stream_id(track), times, es_data.len());

        // Logical PES packet = header bytes followed by es_data. It is
        // indexed (and written) in place, without materializing the
        // concatenation, to avoid a second full-frame copy on the hot path.
        let pes_len = pes_header.len() + es_data.len();

        let mut offset = 0;
        let mut first = true;
        while offset < pes_len {
            let remaining = pes_len - offset;

            // Invariant: TP_extra(4) + TS_header(4) + AF(af_bytes) + payload(payload_len) = 192,
            // i.e. af_bytes + payload_len = TS_PAYLOAD_BYTES (184).
            // RAI on first packet of a keyframe video PES requires AF with flags=0x40.
            let want_rai = first && keyframe && is_video;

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

            let tp_extra = self.arrival()?;

            // TS header (4 bytes)
            let cc = self.continuity[track];
            self.continuity[track] = (cc + 1) & 0x0F;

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

            // The whole packet is built on the stack and written with one call.
            let mut pkt = [0xFFu8; BD_SOURCE_PACKET_BYTES];
            pkt[..4].copy_from_slice(&tp_extra);
            pkt[4..8].copy_from_slice(&ts_header);
            if af_bytes > 0 {
                // RAI AF: length byte, flags 0x40, (af_bytes - 2) bytes of 0xFF stuffing.
                // Stuffing-only AF: af_bytes == 1 is a lone length 0; else flags 0 + 0xFF.
                pkt[8] = (af_bytes - 1) as u8;
                if af_bytes >= 2 {
                    pkt[9] = if want_rai { 0x40 } else { 0x00 };
                }
            }
            let mut at = 8 + af_bytes;

            // The payload span [offset, offset+payload_len) may straddle the
            // header/es_data boundary: each side is copied in turn.
            let end = offset + payload_len;
            let hdr_len = pes_header.len();
            if offset < hdr_len {
                let hdr = &pes_header[offset..end.min(hdr_len)];
                pkt[at..at + hdr.len()].copy_from_slice(hdr);
                at += hdr.len();
            }
            if end > hdr_len {
                let es = &es_data[offset.max(hdr_len) - hdr_len..end - hdr_len];
                pkt[at..at + es.len()].copy_from_slice(es);
                at += es.len();
            }
            debug_assert_eq!(at, pkt.len());
            self.writer.write_all(&pkt)?;

            offset += payload_len;
            first = false;
        }

        Ok(())
    }

    // Whether the parameter sets of `track` are still to be written.
    pub(crate) fn params_pending(&self, track: usize) -> bool {
        self.params_written.get(track) == Some(&false)
    }

    // Damaged video access units over all tracks.
    pub(crate) fn cut_frames(&self) -> u64 {
        self.cut.iter().sum::<u64>() + self.behind_cut
    }

    // Whether output track `out` lost units to damage and had none written.
    pub(crate) fn all_cut(&self, out: usize) -> bool {
        self.cut[out] > 0 && !self.wrote[out]
    }

    // Whether output track `out` had frames and never reached a keyframe.
    pub(crate) fn never_armed(&self, out: usize) -> bool {
        self.unkeyed[out] > 0 && !self.arrival_armed[out]
    }

    /// DTS anomalies counted so far, summed over the video tracks (design §2.3).
    pub(crate) fn dts_counters(&self) -> DtsCounters {
        let mut c = DtsCounters::default();
        for d in self.dts.iter().flatten() {
            c += d.counters();
        }
        c
    }

    /// End the stream: resolve the DTS start-up windows, drain the hold and flush the
    /// writer. BD-TS needs no stream trailer. Call once, after the last frame.
    ///
    /// Returns [`Error::MuxEmpty`](crate::error::Error::MuxEmpty) when not a
    /// single frame was emitted: an `m2ts://` sink that wrote only the FMKV
    /// header (e.g. undecryptable ciphertext yielded no demuxable frames, or
    /// every frame was dropped before the first keyframe) would otherwise be a
    /// header-only file reported as a successful rip. Mirrors the zero-frame
    /// guard in `MkvMuxer::finish`.
    pub fn finish(&mut self) -> io::Result<()> {
        // EOF (design §2.3): resolve open start-up windows over the units that arrived and
        // drain the hold BEFORE the MuxEmpty check, so a short input is written, not failed.
        for d in self.dts.iter_mut().flatten() {
            d.finish();
        }
        self.drain_hold()?;
        for (track, &frames) in self.cut.iter().enumerate().filter(|&(_, &n)| n > 0) {
            tracing::warn!(
                target: "mux",
                track,
                frames,
                "bd-ts: damaged video access units; what was not a whole NAL was left out"
            );
        }
        if self.behind_cut > 0 {
            tracing::warn!(
                target: "mux",
                frames = self.behind_cut,
                "bd-ts: video frames lost with a damaged keyframe were left out"
            );
        }
        let c = self.dts_counters();
        if c != DtsCounters::default() && !self.warned {
            self.warned = true;
            tracing::warn!(
                target: "mux",
                dts_order_violations = c.order_violations,
                dts_hold_overflow = c.hold_overflow,
                "bd-ts: video DTS needed correction (PTS-only or guarded AUs)"
            );
        }
        if self.late_frames > 0 {
            tracing::warn!(
                target: "mux",
                late_frames = self.late_frames,
                "bd-ts: frames arrive after their DTS (source interleave over 1 s)"
            );
            self.late_frames = 0;
        }
        // A track that never armed has its own warning below.
        for (track, &dropped) in self.unkeyed.iter().enumerate().filter(|&(_, &n)| n > 0) {
            if self.arrival_armed[track] {
                tracing::warn!(
                    target: "mux",
                    track,
                    dropped,
                    "bd-ts: video frames before the first keyframe were left out"
                );
            }
        }
        if self.frame_count == 0 {
            return Err(crate::error::Error::MuxEmpty.into());
        }
        for (t, armed) in self.arrival_armed.iter().enumerate() {
            if is_video_pid(self.pids[t]) && !armed {
                tracing::warn!(
                    target: "mux",
                    track = t,
                    "bd-ts: video track never saw a keyframe; no video written"
                );
            }
        }
        self.writer.flush()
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

// Append `data` as Annex B after its delimiter `aud`: a source delimiter at its head is
// dropped, and an H.264 field pair gets one ahead of its second picture.
fn append_access_unit(out: &mut Vec<u8>, codec: Codec, data: &[u8], n: usize, aud: &[u8]) {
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
            append_length_prefixed_as_annex_b_sized(out, &data[start..at], n);
            out.extend_from_slice(aud);
            append_length_prefixed_as_annex_b_sized(out, &data[at..], n);
        }
        None => append_length_prefixed_as_annex_b_sized(out, &data[start..], n),
    }
}

/// Timestamps of one PES header.
#[derive(Clone, Copy)]
enum PesTimes {
    /// A continuation PES (rest of an oversized private_stream_1 access unit): only the
    /// first PES of an access unit may carry a PTS.
    None,
    /// PTS, plus a DTS only where it differs from the PTS (h222:6425-6429).
    Pts { pts: u64, dts: Option<u64> },
}

// A 33-bit timestamp with its 4-bit prefix and marker bits (h222 Table 2-17).
fn push_timestamp(header: &mut Vec<u8>, prefix: u8, ts: u64) {
    let ts = ts & 0x1_FFFF_FFFF;
    header.push((prefix << 4) | 0x01 | (((ts >> 29) & 0x0E) as u8));
    header.push(((ts >> 22) & 0xFF) as u8);
    header.push(0x01 | (((ts >> 14) & 0xFE) as u8));
    header.push(((ts >> 7) & 0xFF) as u8);
    header.push(0x01 | (((ts << 1) & 0xFE) as u8));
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

// Build a PES packet header for a BD stream.
fn build_pes_header(stream_id: u8, times: PesTimes, data_len: usize) -> Vec<u8> {
    use crate::consts::pes_stream_id;
    let ext = stream_id == EXTENDED_STREAM_ID;
    // PES_header_data_length: 5 PTS bytes, plus 5 DTS bytes when present, plus the
    // 3-byte PES extension naming an extended stream id.
    let header_data_len: usize = match times {
        PesTimes::None => 0,
        PesTimes::Pts { dts: None, .. } => 5,
        PesTimes::Pts { dts: Some(_), .. } => 10,
    } + if ext { 3 } else { 0 };

    // 3 optional-header bytes + the timestamps + data.
    let pes_data_len = data_len + 3 + header_data_len;
    let mut header = Vec::with_capacity(22);

    // Start code: 00 00 01 stream_id
    header.push(0x00);
    header.push(0x00);
    header.push(0x01);
    header.push(stream_id);

    // Unbounded length (0) is spec-legal only for video; `emit` splits
    // oversized 0xBD units so a private stream always fits a bounded u16 here.
    if stream_id == pes_stream_id::VIDEO || ext || pes_data_len > u16::MAX as usize {
        header.push(0x00);
        header.push(0x00);
    } else {
        let len = pes_data_len as u16;
        header.push((len >> 8) as u8);
        header.push(len as u8);
    }

    // Flags: 10xx xxxx — MPEG-2
    header.push(0x80); // marker bits
    let PesTimes::Pts { pts, dts } = times else {
        // Continuation packet: PTS_DTS_flags = 00, no optional fields.
        header.push(0x00);
        header.push(0);
        return header;
    };
    // "When the PTS_DTS_flags field is set to '11', both the PTS fields and DTS fields
    // shall be present" (h222:3237-3238); '10' = PTS only.
    let extension = u8::from(ext); // PES_extension_flag
    header.push(if dts.is_some() { 0xC0 } else { 0x80 } | extension);
    header.push(header_data_len as u8);
    match dts {
        // '0011' + PTS, then '0001' + DTS (h222 Table 2-17).
        Some(dts) => {
            push_timestamp(&mut header, 0b0011, pts);
            push_timestamp(&mut header, 0b0001, dts);
        }
        None => push_timestamp(&mut header, 0b0010, pts),
    }
    if ext {
        // PES_extension_flag_2, then a 1-byte field holding stream_id_extension.
        header.extend_from_slice(&[0x0F, 0x81, VC1_STREAM_ID_EXTENSION]);
    }

    header
}

#[cfg(test)]
#[path = "tsmux_tests.rs"]
mod tests;
