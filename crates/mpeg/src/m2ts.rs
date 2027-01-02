//! M2tsStream — BD transport stream write sink. [`TsDemuxer`](crate::ts::TsDemuxer) reads one.

use super::tsmux::{STREAM_TYPE_AAC_ADTS, STREAM_TYPE_MPEG1_AUDIO};
use std::io::{self, Write};
use titles::{DiscTitle, Stream as DiscStream};

/// The BD LPCM header an `m2ts://` sink re-packs an LPCM track with, or `None` when BD
/// LPCM cannot carry its layout/rate and `create` leaves the track out. Shared with
/// [`fit_refusal`] so the two cannot disagree.
fn lpcm_bd_header(a: &titles::AudioStream, cp: Option<&[u8]>) -> Option<[u8; 2]> {
    let src = cp.and_then(packetizer::codec::lpcm::layout_byte);
    let depth = packetizer::codec::lpcm::output_depth(cp);
    packetizer::codec::lpcm::bd_header(a.channels.count(), a.sample_rate.hz() as u32, src, depth)
}

/// Why [`M2tsStream`] leaves stream `i` of `title` out, if it does: an AAC or LPCM track that it
/// cannot re-frame, or VC-1 with no start codes. The sink itself also leaves out MPEG-2
/// extension tracks and tracks for which no PID is free, see [`M2tsStream::create`].
pub fn fit_refusal(title: &DiscTitle, i: usize) -> Option<packetizer::SkipReason> {
    let cp = title.codec_privates.get(i).and_then(|c| c.as_deref());
    match title.streams.get(i)? {
        DiscStream::Video(v)
            if v.codec == titles::Codec::Vc1 && packetizer::codec::vc1::vfw_is_wmv3(cp) =>
        {
            Some(packetizer::SkipReason::UnmappableVideo)
        }
        DiscStream::Audio(a) => {
            let carried = match a.codec {
                titles::Codec::Aac => cp
                    .and_then(packetizer::codec::adts::adts_template)
                    .is_some(),
                titles::Codec::Lpcm => lpcm_bd_header(a, cp).is_some(),
                _ => true,
            };
            (!carried).then_some(packetizer::SkipReason::UnmappableAudio)
        }
        _ => None,
    }
}

// PMT stream_type (13818-1 Table 2-34; BD-ROM HDMV types under the HDMV registration);
// codecs with no TS mapping are PES private data (0x06).
fn stream_type(s: &DiscStream) -> u8 {
    use titles::Codec as C;
    use titles::coding_type as c;
    match s {
        DiscStream::Video(v) => match v.codec {
            C::H264 if v.is_mvc_dependent() => c::H264_MVC,
            C::H264 => c::H264,
            C::Hevc => c::HEVC,
            C::Vc1 => c::VC1,
            C::Mpeg2 => c::MPEG2_VIDEO,
            C::Mpeg1 => 0x01,
            _ => 0x06,
        },
        DiscStream::Audio(a) => match a.codec {
            C::Lpcm => c::LPCM,
            C::Ac3 => c::AC3,
            C::Dts => c::DTS,
            C::TrueHd => c::TRUEHD,
            C::Ac3Plus if a.secondary => c::AC3_PLUS_SECONDARY,
            C::Ac3Plus => c::AC3_PLUS,
            C::DtsHdHr if a.secondary => c::DTS_HD_SECONDARY,
            C::DtsHdHr => c::DTS_HD_HR,
            C::DtsHdMa => c::DTS_HD_MA,
            C::Aac => STREAM_TYPE_AAC_ADTS,
            // As FFmpeg declares MPEG audio; its readers take 0x03 for either part.
            C::Mp2 | C::Mp3 => STREAM_TYPE_MPEG1_AUDIO,
            _ => 0x06,
        },
        DiscStream::Subtitle(t) => match t.codec {
            C::Pgs => c::PG,
            _ => 0x06,
        },
    }
}

/// How the sink re-frames a track's IR frames for BD-TS.
#[derive(Clone, Copy)]
enum Repack {
    Verbatim,
    /// IR PCM → BD LPCM under this header.
    Lpcm([u8; 2]),
    /// Raw AAC access units → ADTS under this header.
    Adts([u8; 7]),
}

// tsmux picks stream_id and NAL handling by PID, so video must sit in its video range and
// nothing else may; DVD ids (0xE0, 0xBD80) and the null PID are not carriable at all.
fn pid_fits(s: &DiscStream, pid: u16) -> bool {
    let video = matches!(s, DiscStream::Video(_));
    video == super::tsmux::is_video_pid(pid)
        && (0x0010..=0x1FFE).contains(&pid)
        && pid != super::tsmux::PMT_PID
        && pid != super::tsmux::PCR_PID
}

// Lowest free carriable PID for `s`, searched from its BD base.
fn free_pid(s: &DiscStream, used: &[bool]) -> Option<u16> {
    let base = match s {
        DiscStream::Video(_) => *super::tsmux::VIDEO_PID_RANGE.start(),
        DiscStream::Audio(_) => 0x1100,
        DiscStream::Subtitle(_) => 0x1200,
    };
    (base..=0x1FFE)
        .chain(0x0010..base)
        .find(|&p| pid_fits(s, p) && !used[p as usize])
}

/// BD transport stream write sink.
pub struct M2tsStream {
    disc_title: DiscTitle,
    muxer: super::tsmux::TsMuxer<Box<dyn Write + Send>>,
    /// Per input track: output track index (None = dropped at create) and its re-framing.
    route: Vec<Option<(usize, Repack)>>,
    /// MPEG-2 multichannel extension tracks: no PMT descriptor binds them to their base.
    excluded: packetizer::UnstoredExtensions,
    /// Clip-join PTS correction shared with the other sinks: a multi-clip playlist's
    /// source PTS resets or jumps at each join, and one TS carries one timeline.
    timeline: packetizer::timeline::TimelineContinuity,
    /// The input track (base-view video) that drives the timeline's epochs.
    ref_video: Option<usize>,
    /// Frames the timeline placed (the denominator for its drop count).
    frames_mapped: u64,
    // Per input track: AAC units too long for ADTS, and whether any unit went to the muxer.
    too_long: Vec<u64>,
    written: Vec<bool>,
    // The mux's counters, told at finish what was left out.
    lost: Option<packetizer::LostUnits>,
    // Whether `finish()` succeeded, once it ran; `Some(false)` from a failed write on.
    ended: Option<bool>,
}

impl M2tsStream {
    /// Create for writing PES frames → BD-TS output.
    /// Dropped from the output and listed by `undelivered_streams`: LPCM that BD LPCM can't carry
    /// (e.g. 44.1 kHz DVD), AAC whose config ADTS can't express, MPEG-2 extension tracks,
    /// VC-1 Simple/Main (WMV3) video, and tracks with no free PID.
    pub fn create(writer: impl Write + Send + 'static, title: &DiscTitle) -> io::Result<Self> {
        Self::create_after(writer, title, |_| Ok(Vec::new()))
    }

    /// [`create`](Self::create) with the bytes `header` gives in front of the stream. It is told
    /// the title as written: the streams that are carried, each with its final PID.
    pub fn create_after(
        mut writer: impl Write + Send + 'static,
        title: &DiscTitle,
        header: impl FnOnce(&DiscTitle) -> io::Result<Vec<u8>>,
    ) -> io::Result<Self> {
        let mut out = title.clone();
        // The output is BD-TS (LPCM repacked) whatever the source; the header says so.
        out.content_format = titles::ContentFormat::BdTs;
        out.streams.clear();
        out.codec_privates.clear();
        let mut route = Vec::with_capacity(title.streams.len());
        let excluded = packetizer::UnstoredExtensions::new(title, "M2TS");
        // Keep each carriable source PID (first use wins); the rest are remapped below and
        // the header records the PID actually written.
        let mut used = vec![false; 0x2000];
        let keep: Vec<bool> = title
            .streams
            .iter()
            .map(|s| {
                let pid = s.pid();
                let k = pid_fits(s, pid) && !used[pid as usize];
                if k {
                    used[pid as usize] = true;
                }
                k
            })
            .collect();
        for (i, s) in title.streams.iter().enumerate() {
            let mut cp = title.codec_privates.get(i).cloned().flatten();
            // No descriptor binds a 13818-3 extension PID to its base, so a player could not
            // re-pair it: left out, and reported like refused LPCM.
            if excluded.contains(i) {
                route.push(None);
                continue;
            }
            let repack = match s {
                DiscStream::Audio(a) if a.codec == titles::Codec::Aac => {
                    let template = cp
                        .as_deref()
                        .and_then(packetizer::codec::adts::adts_template);
                    if template.is_none() {
                        tracing::warn!(
                            target: "mpeg",
                            track = i,
                            "AAC config not representable as ADTS; track omitted from M2TS"
                        );
                    }
                    template.map(Repack::Adts)
                }
                DiscStream::Audio(a) if a.codec == titles::Codec::Lpcm => {
                    let header = lpcm_bd_header(a, cp.as_deref());
                    if let Some(h) = header {
                        // Advertise the layout actually packed, not a rejected source byte.
                        let depth = packetizer::codec::lpcm::output_depth(cp.as_deref());
                        cp = Some(packetizer::codec::lpcm::tagged_layout(h[0], depth));
                    } else {
                        tracing::warn!(
                            target: "mpeg",
                            track = i,
                            "LPCM layout/rate not representable as BD LPCM; track omitted from M2TS"
                        );
                    }
                    header.map(Repack::Lpcm)
                }
                DiscStream::Video(v)
                    if v.codec == titles::Codec::Vc1
                        && packetizer::codec::vc1::vfw_is_wmv3(cp.as_deref()) =>
                {
                    tracing::warn!(
                        target: "mpeg",
                        track = i,
                        "WMV3 video has no start codes or sequence header; track omitted from M2TS"
                    );
                    None
                }
                _ => Some(Repack::Verbatim),
            };
            let Some(repack) = repack else {
                route.push(None);
                continue;
            };
            let mut s = s.clone();
            if !keep[i] {
                let Some(pid) = free_pid(&s, &used) else {
                    tracing::warn!(target: "mpeg", track = i, "no free BD-TS PID; track omitted from M2TS");
                    route.push(None);
                    continue;
                };
                used[pid as usize] = true;
                match &mut s {
                    DiscStream::Video(v) => v.pid = pid,
                    DiscStream::Audio(a) => a.pid = pid,
                    DiscStream::Subtitle(t) => t.pid = pid,
                }
            }
            route.push(Some((out.streams.len(), repack)));
            out.streams.push(s);
            out.codec_privates.push(cp);
        }
        writer.write_all(&header(&out)?)?;
        let pids: Vec<u16> = out.streams.iter().map(DiscStream::pid).collect();
        let boxed: Box<dyn Write + Send> = Box::new(writer);
        let mut muxer = super::tsmux::TsMuxer::new(boxed, &pids);
        muxer.set_program(out.streams.iter().map(stream_type).collect());
        // Declaring the codec decides both ES framing (HEVC/H.264 are length-
        // prefixed → need Annex-B conversion; MPEG-2/VC-1 are already start-code
        // ES) and which param-set parser applies (avcC vs hvcC) — kept as one fact.
        for (i, s) in out.streams.iter().enumerate() {
            if let DiscStream::Video(v) = s {
                muxer.set_video_codec(i, v.codec)?;
            }
        }
        // The MVC dependent view copies the base view's DTS per AU (design §2.3).
        let base = out
            .streams
            .iter()
            .position(|s| matches!(s, DiscStream::Video(v) if !v.is_mvc_dependent()));
        for (i, s) in out.streams.iter().enumerate() {
            if let (DiscStream::Video(v), Some(base)) = (s, base)
                && v.is_mvc_dependent()
            {
                muxer.set_mvc_base(i, base);
            }
        }
        for (i, cp) in out.codec_privates.iter().enumerate() {
            if let Some(data) = cp {
                muxer.set_codec_private(i, data.clone())?;
            }
        }
        let ref_video = (0..title.streams.len()).find(|&i| {
            matches!(&title.streams[i], DiscStream::Video(v) if !v.is_mvc_dependent())
                && route[i].is_some()
        });
        Ok(Self {
            disc_title: title.clone(),
            muxer,
            route,
            excluded,
            timeline: packetizer::timeline::TimelineContinuity::with_clips(&title.clips),
            ref_video,
            frames_mapped: 0,
            too_long: vec![0; title.streams.len()],
            written: vec![false; title.streams.len()],
            lost: None,
            ended: None,
        })
    }

    /// Count in `lost`, at the end, the units that were left out.
    pub fn set_lost(&mut self, lost: packetizer::LostUnits) {
        self.lost = Some(lost);
    }
}

impl packetizer::FrameSink for M2tsStream {
    fn write(&mut self, frame: &packetizer::Frame) -> io::Result<()> {
        self.write_frame(frame, None)
    }

    fn write_owned(&mut self, mut frame: packetizer::Frame) -> io::Result<()> {
        let data = std::mem::take(&mut frame.data);
        self.write_frame(&frame, Some(data))
    }

    fn finish(&mut self) -> io::Result<()> {
        packetizer::finish_once(self, |s| &mut s.ended, Self::finish_inner)
    }

    // A video config that comes late still goes in ahead of the first keyframe.
    fn set_codec_private(&mut self, track: usize, data: &[u8]) -> io::Result<bool> {
        let video = matches!(
            self.disc_title.streams.get(track),
            Some(DiscStream::Video(_))
        );
        match self.route.get(track) {
            Some(Some((out, Repack::Verbatim))) if video && self.muxer.params_pending(*out) => {
                self.muxer.set_codec_private(*out, data.to_vec())?;
                Ok(true)
            }
            _ => Ok(false),
        }
    }

    fn undelivered_streams(&self) -> Vec<usize> {
        // LPCM/AAC BD-TS can't carry and VC-1 Simple/Main (known from create), MPEG-2 extension
        // tracks whose packets arrived, video that never reached a keyframe, and tracks whose
        // every frame fell outside the clip marks.
        let mut out: Vec<usize> = (0..self.route.len())
            .filter(|&i| {
                let cut = match self.route[i] {
                    None => !self.excluded.contains(i),
                    Some((out, _)) => self.muxer.never_armed(out) || self.muxer.all_cut(out),
                };
                let emptied = self.ended.is_some()
                    && !matches!(self.disc_title.streams[i], DiscStream::Subtitle(_))
                    && self.timeline.dropped_for(&[i]) > 0;
                cut || (!self.written[i] && (self.too_long[i] > 0 || emptied))
            })
            .chain(self.excluded.seen())
            .collect();
        out.sort_unstable();
        out.dedup();
        out
    }
}

impl M2tsStream {
    // `place_frame`. What a failed write cut short cannot be made whole by what follows.
    fn write_frame(&mut self, frame: &packetizer::Frame, owned: Option<Vec<u8>>) -> io::Result<()> {
        if self.ended.is_some() {
            return Err(packetizer::Error::Closed.into());
        }
        let r = self.place_frame(frame, owned);
        // A frame of no known track wrote nothing.
        if r.is_err() && frame.track < self.route.len() {
            self.ended = Some(false);
        }
        r
    }

    // One frame; `owned` is its payload when the caller gave it up (then `frame.data` is
    // empty and unread), so a frame the muxer's start-up hold keeps is moved, not copied.
    fn place_frame(&mut self, frame: &packetizer::Frame, owned: Option<Vec<u8>>) -> io::Result<()> {
        let data: &[u8] = owned.as_deref().unwrap_or(&frame.data);
        if self.excluded.drop_frame(frame.track) {
            return Ok(());
        }
        let route = self.route.get(frame.track).copied();
        let mut pts = frame.pts;
        if let Some(Some(_)) = route {
            // Onto the continuous timeline first; `None` is material outside the clip marks.
            let stream = self.disc_title.streams.get(frame.track);
            let video = match stream {
                Some(DiscStream::Video(v)) => {
                    let anchor =
                        || v.is_mvc_dependent() && packetizer::codec::h264::mvc_anchor(data);
                    Some(frame.keyframe || anchor())
                }
                _ => None,
            };
            let is_sound = matches!(stream, Some(DiscStream::Audio(_)));
            let drives = self.timeline.drives(frame.track, self.ref_video, is_sound);
            let Some(mapped) = self.timeline.map_frame(frame, drives, video) else {
                return Ok(());
            };
            pts = mapped;
            self.frames_mapped += 1;
            if let Some(limit) = self.timeline.take_damaged_above() {
                self.muxer.forget_above(limit);
            }
        }
        match route {
            // Dropped at create (already warned): nothing to write.
            Some(None) => Ok(()),
            // Parser output is plain PCM (16 or 24-bit); BD-TS needs the BD LPCM framing back.
            Some(Some((track, Repack::Lpcm(header)))) => {
                self.written[frame.track] = true;
                for (offset_ns, payload) in packetizer::codec::lpcm::bd_payloads(data, header) {
                    self.muxer.write_frame_owned(
                        track,
                        pts.saturating_add(offset_ns),
                        frame.keyframe,
                        payload,
                    )?;
                }
                Ok(())
            }
            Some(Some((track, Repack::Adts(header)))) => {
                let blocks = packetizer::codec::adts::raw_data_blocks(header, frame.duration_ns);
                let Some(adts) = packetizer::codec::adts::adts_frame(header, data, blocks) else {
                    self.too_long[frame.track] += 1;
                    return Ok(());
                };
                self.written[frame.track] = true;
                self.muxer
                    .write_frame_owned(track, pts, frame.keyframe, adts)
            }
            Some(Some((track, Repack::Verbatim))) => {
                self.written[frame.track] = true;
                match owned {
                    Some(data) => self
                        .muxer
                        .write_frame_owned(track, pts, frame.keyframe, data),
                    None => self
                        .muxer
                        .write_frame(track, pts, frame.keyframe, &frame.data),
                }
            }
            // Out of range: let the muxer report its usual error.
            None => self
                .muxer
                .write_frame(frame.track, frame.pts, frame.keyframe, data),
        }
    }

    fn finish_inner(&mut self) -> io::Result<()> {
        self.timeline.report_damaged(None, self.lost.as_ref());
        self.timeline
            .check_drops(self.timeline.dropped_total(), self.frames_mapped)?;
        // The muxer's start-up hold is written here, so its counts are whole only after it.
        let done = self.muxer.finish();
        for (track, &units) in self.too_long.iter().enumerate().filter(|&(_, &n)| n > 0) {
            tracing::warn!(
                target: "mpeg",
                track,
                units,
                "AAC access units too long for ADTS; left out"
            );
        }
        // Taken, so a second `finish` adds nothing.
        if let Some(lost) = self.lost.take() {
            lost.add(self.too_long.iter().sum::<u64>() + self.muxer.cut_frames());
        }
        done
    }
}

#[cfg(test)]
#[path = "m2ts_tests.rs"]
mod tests;
