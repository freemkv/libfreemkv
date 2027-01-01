//! `PipelinedPesStream` — the read-side of the freemkv mux highway.
//!
//! Given a `crate::mux::demux_thread::DemuxThread` and a set of codec
//! parsers, this struct implements [`crate::pes::PesSource`] by running codec
//! parse on the caller's thread and emitting `PesFrame`s one at a time.
//!
//! ```text
//! Thread A: read + decrypt   (PrefetchedSectorSource)
//! Thread B: TS or PS demux   (DemuxThread)
//! Thread C: codec parse      (this struct, on the caller's thread)
//! ```

use super::codec::CodecParser;
use super::demux_thread::{DemuxBatch, DemuxThread};
use super::ts::PesPacket;
use crate::disc::DiscTitle;
use crate::pes::{PesFrame, PesSource};
use crossbeam_channel::Receiver;
use std::io;

// Most video bytes on another `stream_id`, with none on the routed one, before it is followed.
const OTHER_VIDEO_RUN: usize = 1024 * 1024;

/// [`PesSource`] over pre-demuxed `PesPacket` batches from a `DemuxThread`, running codec
/// parse on the caller's thread.
pub struct PipelinedPesStream {
    title: DiscTitle,
    parsers: Vec<(u16, Box<dyn CodecParser>)>,
    pid_to_track: Vec<(u16, usize)>,

    /// Declared BEFORE `demux_thread`: dropped first, so a worker blocked on a
    /// full channel exits before `DemuxThread::drop` joins it.
    demux_rx: Receiver<DemuxBatch>,
    /// Kept alive so dropping this stream joins the demux + producer
    /// workers deterministically. Never poked directly after spawn.
    #[allow(dead_code)]
    demux_thread: DemuxThread,

    pending_frames: std::collections::VecDeque<PesFrame>,
    /// One PES's parsed frames, reused for every PES (`CodecParser::parse_into`).
    parsed: Vec<super::codec::Frame>,
    eof: bool,
    // The terminal read error (kind, rendered code), repeated by every later read.
    failed: Option<(io::ErrorKind, String)>,
    /// `ctx.diag.skip_parse`: bypass the codec parsers (profiling).
    skip_parse: bool,
    /// Count of dropped DVD navigation packets (private_stream_2, 0xBF). These
    /// are expected on every disc; instead of a per-packet WARN they're tallied
    /// and summarised once at EOF.
    dropped_nav_packets: u64,
    /// DVD: keeps each cell's own VOBUs and joins the VOBs' clocks into one timeline.
    vobu_nav: Option<super::ps::VobuNav>,
    /// Per track, the `VobuNav::skip_joins` its audio or subtitles have been told of.
    cut_skips: Vec<u64>,
    /// Packets of MPEG-2 audio extension streams (`0xD0|n`) with no declared extension track,
    /// reported once at EOF (see `ps::warn_undeclared_extensions`).
    mpeg_extension_packets: [u64; 8],
    dropped_ps: super::ps::DroppedPs,
    /// Showings of a clip that is read only once.
    lost_showings: u64,
    /// Per-track (by stream index) B1 drop-to-keyframe gate. After a TS gap on a
    /// video track, drop inter-coded frames until the next IRAP so the muxed
    /// stream stays decode-clean across an upstream concealed loss (P3/B1).
    resync: Vec<super::resync::ResyncGate>,
    /// Per-track "is inter-coded video" flag (only video has cross-frame
    /// references the gate must protect). Indexed by stream index.
    is_video: Vec<bool>,
    /// Per-track MVC dependent view, whose resync point is an anchor, not a keyframe.
    is_mvc: Vec<bool>,
    /// Per-track access-unit assembler. On the PS path a program-stream video AU
    /// is split across many fixed-size PES fragments; this reassembles them to the
    /// codec's AU boundary so the parser sees AU-complete PES — the same shape the
    /// TS demuxer already delivers via PUSI. Self-framing codecs (MPEG-2, audio)
    /// use passthrough, so every track runs through it uniformly. Indexed by
    /// stream index. (TS titles are AU-complete already, so this is a passthrough
    /// there too — `consume_ts` does not use it.)
    au_asm: Vec<super::au_assembly::AuAssembler>,
    /// Per-track PAFF second-field merge after the assembler (H.264 only, MPG2-7).
    field_merge: Vec<Option<super::au_assembly::SecondFieldMerge>>,
    /// Bounds the header pump's wait for in-band codec configs (AAC).
    header_gate: super::header_gate::HeaderGate,
    /// The op's stop token; a never-cancelled stand-in when there is none.
    halt: crate::halt::Halt,
    /// Damaged AACS units the decrypting reader blanked (reported as loss).
    blanked: crate::sector::deferred::Blanked,
    /// The one video `stream_id` routed, other video ids left out: `mpg://`'s, or an HD DVD
    /// title's own until the video moves to another.
    video_stream_id: Option<u8>,
    /// HD DVD: the title's own video `stream_id`. `None` keeps `video_stream_id` fixed.
    own_video_id: Option<u8>,
    // Fed by a program stream.
    from_ps: bool,
    // Video bytes on each other `stream_id` (0xE0-0xEF) since the routed one last sent any.
    other_video_run: [usize; 16],
    /// The video moved to another `stream_id` and its parser has not been told.
    video_moved: bool,
    /// Times the main video moved to another stream_id: each lost the video before the move
    /// was believed.
    video_moves: u64,
    /// The title's video PID, which a plain video packet (0xE0-0xEF) is routed to.
    video_pid: u16,
    // The tracks came from a scan of the head, so one appearing later is left out.
    head_scanned: bool,
    /// A second video stream was reported as left out.
    other_video_warned: bool,
    /// `mpg://` input with no video it can carry, and whether video packets then arrived.
    no_video: bool,
    video_left_out: bool,
    /// Read errors the Read stage skipped past (zero-filled), when it skips.
    read_loss: Option<std::sync::Arc<crate::sector::read_stage::ReadLoss>>,
    /// A program stream demuxer's lost packets; the demuxer runs on its own thread.
    demux_loss: Option<std::sync::Arc<std::sync::atomic::AtomicU64>>,
}

/// The `Codec` of a stream, for configuring its [`AuAssembler`](crate::mux::au_assembly::AuAssembler).
pub(super) fn stream_codec(s: &crate::disc::Stream) -> crate::disc::Codec {
    use crate::disc::Stream;
    match s {
        Stream::Video(v) => v.codec,
        Stream::Audio(a) => a.codec,
        Stream::Subtitle(sub) => sub.codec,
    }
}

fn au_to_pes(pid: u16, au: super::au_assembly::AssembledAu) -> PesPacket {
    PesPacket {
        source: au.source,
        pid,
        pts: au.pts,
        dts: au.dts,
        data: au.data,
        discontinuity: au.discontinuity,
    }
}

// B1: whether `frame` passes its track's gate; `anchor` marks a resync point the parser
// does not flag as a keyframe.
fn gate_admits(
    gate: Option<&mut super::resync::ResyncGate>,
    track: usize,
    pid: u16,
    is_video: bool,
    anchor: bool,
    frame: &super::codec::Frame,
) -> bool {
    let Some(gate) = gate else { return true };
    let (was_armed, dropped) = (gate.is_armed(), gate.dropped_in_run());
    let admit = gate.admit(is_video, frame.discontinuity, frame.keyframe || anchor);
    if admit && was_armed {
        tracing::warn!(
            target: "mux",
            track,
            pid,
            dropped,
            "B1: resynced at keyframe after concealed gap"
        );
    }
    admit
}

impl PipelinedPesStream {
    // Wire up the stream; takes ownership of DemuxThread so cleanup is bounded
    // on drop. pub(crate): external callers go through super::resolve::input /
    // build_iso_pipeline instead.
    pub(crate) fn new(
        demux_thread: DemuxThread,
        demux_rx: Receiver<DemuxBatch>,
        title: DiscTitle,
        parsers: Vec<(u16, Box<dyn CodecParser>)>,
        pid_to_track: Vec<(u16, usize)>,
    ) -> Self {
        let is_video: Vec<bool> = title
            .streams
            .iter()
            .map(|s| matches!(s, crate::disc::Stream::Video(_)))
            .collect();
        let is_mvc = title
            .streams
            .iter()
            .map(|s| matches!(s, crate::disc::Stream::Video(v) if v.is_mvc_dependent()))
            .collect();
        let resync = (0..title.streams.len())
            .map(|_| super::resync::ResyncGate::new())
            .collect();
        let cut_skips = vec![0; title.streams.len()];
        let au_asm = title
            .streams
            .iter()
            .map(|s| super::au_assembly::AuAssembler::for_codec(stream_codec(s)))
            .collect();
        let field_merge = title
            .streams
            .iter()
            .map(|s| {
                (stream_codec(s) == crate::disc::Codec::H264)
                    .then(super::au_assembly::SecondFieldMerge::default)
            })
            .collect();
        // DVD navigation is the DVD scan's decision (`DvdPs`): an HD DVD `.evo` has its own
        // pack layout, and an `mpg://` file is one extent, not a cell per extent.
        let vobu_nav = (title.content_format == crate::disc::ContentFormat::DvdPs
            && !title.extents.is_empty())
        .then(|| super::ps::VobuNav::new(&title.extents));
        // An HD DVD clip may carry a sub-video: the title's PID is the main one's stream_id.
        let own_video = title.streams.iter().find_map(|s| match s {
            crate::disc::Stream::Video(v) if (0xE0..=0xEF).contains(&v.pid) => Some(v.pid),
            _ => None,
        });
        let own_video_id = own_video
            .filter(|_| title.content_format == crate::disc::ContentFormat::MpegPs)
            .map(|pid| pid as u8);
        let video_pid = own_video.unwrap_or(super::ps::DVD_VIDEO_PID);
        let lost_showings = super::timeline::lost_showings(&title.clips);
        Self {
            title,
            parsers,
            pid_to_track,
            demux_rx,
            demux_thread,
            pending_frames: std::collections::VecDeque::new(),
            parsed: Vec::new(),
            eof: false,
            failed: None,
            skip_parse: false,
            dropped_nav_packets: 0,
            vobu_nav,
            cut_skips,
            mpeg_extension_packets: [0; 8],
            dropped_ps: Default::default(),
            lost_showings,
            resync,
            is_video,
            is_mvc,
            au_asm,
            field_merge,
            header_gate: super::header_gate::HeaderGate::default(),
            halt: crate::halt::Halt::new(),
            blanked: crate::sector::deferred::Blanked::default(),
            read_loss: None,
            demux_loss: None,
            video_stream_id: own_video_id,
            own_video_id,
            from_ps: false,
            other_video_run: [0; 16],
            video_moved: false,
            video_moves: 0,
            video_pid,
            head_scanned: false,
            other_video_warned: false,
            no_video: false,
            video_left_out: false,
        }
    }

    // `mpg://`, whose tracks a head scan chose: route only video `stream_id` `id`
    // (design §4: one video track).
    pub(crate) fn with_video_stream_id(mut self, id: Option<u8>) -> Self {
        self.head_scanned = true;
        self.video_stream_id = id;
        self.own_video_id = None;
        self.no_video = id.is_none();
        self
    }

    // The decrypting reader's blanked-unit counter, reported as `errors` / `lost_bytes`.
    pub(crate) fn with_blanked(mut self, blanked: crate::sector::deferred::Blanked) -> Self {
        self.blanked = blanked;
        self
    }

    // The packets a program stream demuxer lost to damage.
    pub(crate) fn with_demux_loss(
        mut self,
        loss: Option<std::sync::Arc<std::sync::atomic::AtomicU64>>,
    ) -> Self {
        self.demux_loss = loss;
        self
    }

    // The read loss the Read stage counts (a live drive's skipped units).
    pub(crate) fn with_read_loss(
        mut self,
        loss: std::sync::Arc<crate::sector::read_stage::ReadLoss>,
    ) -> Self {
        self.read_loss = Some(loss);
        self
    }

    // The run: its halt ends a blocked `read` with `Halted` (LP11), its stats count
    // resync drops, its diagnostics apply.
    pub(crate) fn with_ctx(mut self, ctx: &crate::ctx::Ctx) -> Self {
        self.halt = ctx.halt.clone();
        self.skip_parse = ctx.diag.skip_parse;
        for gate in &mut self.resync {
            *gate = super::resync::ResyncGate::counted(ctx.stats.clone());
        }
        self
    }

    // Pull one batch, parse it, enqueue frames on pending_frames. Ok(true) =
    // success, Ok(false) = clean EOF, Err = demuxer error.
    fn pump_one_batch(&mut self) -> io::Result<bool> {
        let batch = match self
            .halt
            .recv_timeout(&self.demux_rx, std::time::Duration::MAX)
        {
            Ok(crate::halt::Recv::Item(b)) => Ok(b),
            Ok(_) => Err(()),
            Err(halted) => return Err(halted.into()),
        };
        self.on_batch(batch)
    }

    // Act on one received batch; `Err(())` is a disconnected channel.
    fn on_batch(&mut self, batch: Result<DemuxBatch, ()>) -> io::Result<bool> {
        match batch {
            Ok(DemuxBatch::Ts(packets)) => {
                self.consume_ts(packets);
                Ok(true)
            }
            Ok(DemuxBatch::Ps(packets)) => {
                self.consume_ps(packets);
                Ok(true)
            }
            Ok(DemuxBatch::Err(e)) => Err(e),
            // Explicit clean-completion sentinel from the demux worker; a Stop that
            // raced it is still `Halted`, never a truncated clean end (LP11).
            Ok(DemuxBatch::Eof) if self.halt.is_cancelled() => {
                Err(crate::error::Error::Halted.into())
            }
            Ok(DemuxBatch::Eof) => Ok(false),
            // Channel disconnected WITHOUT an `Eof`/`Err` sentinel — the worker
            // panicked or was dropped mid-stream. Surface as an error so a parser/demux
            // panic is never reported as a clean end-of-stream (silent truncation).
            Err(_) => Err(crate::error::Error::DemuxThreadPanicked.into()),
        }
    }

    fn consume_ts(&mut self, packets: Vec<PesPacket>) {
        let skip_parse = self.skip_parse;
        for pes in packets {
            if let Some((_, track)) = self
                .pid_to_track
                .iter()
                .find(|(pid, _)| *pid == pes.pid)
                .copied()
            {
                if skip_parse {
                    // Profiling escape hatch — bypass codec parser.
                    self.pending_frames.push_back(PesFrame {
                        discard_padding_ns: 0,
                        coding: None,
                        source: None,
                        track,
                        pts: pes.pts.map(super::codec::pts_to_ns).unwrap_or(0),
                        keyframe: false,
                        data: pes.data,
                        duration_ns: None,
                    });
                } else if let Some((_, parser)) =
                    self.parsers.iter_mut().find(|(pid, _)| *pid == pes.pid)
                {
                    let is_video = self.is_video.get(track).copied().unwrap_or(false);
                    let pid = pes.pid;
                    let is_mvc = self.is_mvc.get(track).copied().unwrap_or(false);
                    let mut parsed = std::mem::take(&mut self.parsed);
                    parser.parse_into(pes, &mut parsed);
                    for frame in parsed.drain(..) {
                        // B1: after a concealed/lost gap, drop forward to the next video
                        // keyframe so no dangling-reference frame is emitted. Read PER-FRAME
                        // (post-gap picture); audio/subtitle admit, no-gate track emits as-is.
                        let gate = self.resync.get_mut(track);
                        let anchor = is_mvc && super::resync::mvc_anchor(&frame.data);
                        if gate_admits(gate, track, pid, is_video, anchor, &frame) {
                            self.pending_frames
                                .push_back(PesFrame::from_codec_frame(track, frame));
                        }
                    }
                    self.parsed = parsed;
                }
            }
        }
    }

    // Whether a plain video packet is on the routed `stream_id`, following the video first when
    // it moved. `mpg://` never follows.
    fn admit_video(&mut self, stream_id: u8, len: usize) -> bool {
        let Some(mut id) = self.video_stream_id else {
            return true;
        };
        if self.own_video_id == Some(stream_id) && stream_id != id {
            tracing::warn!(target: "mux", from = id, to = stream_id, "ps: the main video is back on its own stream_id");
            self.video_stream_id = Some(stream_id);
            self.video_moved = true;
            id = stream_id;
        }
        if stream_id == id {
            self.other_video_run = [0; 16];
            return true;
        }
        let run = &mut self.other_video_run[usize::from(stream_id & 0x0F)];
        *run = run.saturating_add(len);
        if self.own_video_id.is_some() && *run > OTHER_VIDEO_RUN {
            let left_out = run.saturating_sub(len);
            tracing::warn!(target: "mux", from = id, to = stream_id, left_out, "ps: the main video moved to another stream_id");
            self.video_moves += 1;
            self.video_stream_id = Some(stream_id);
            self.video_moved = true;
            self.other_video_run = [0; 16];
            return true;
        }
        if !self.other_video_warned {
            self.other_video_warned = true;
            tracing::warn!(target: "mux", stream_id, "ps: a second video stream is left out");
        }
        false
    }

    fn consume_ps(&mut self, packets: Vec<super::ps::PsPacket>) {
        self.from_ps = true;
        for mut ps in packets {
            if let Some(nav) = self.vobu_nav.as_mut()
                && !nav.admit(&mut ps)
            {
                continue;
            }
            if self.no_video && (0xE0..=0xEF).contains(&ps.stream_id) {
                self.video_left_out = true;
            }
            if (0xE0..=0xEF).contains(&ps.stream_id)
                && !self.admit_video(ps.stream_id, ps.data.len())
            {
                continue;
            }
            // Route by the REAL DVD PID (matching `scan_dvd_titles`) not a synthetic
            // track index. The old `(sub_id & 0x1F) + 1` heuristic collided subtitle
            // sub-id 0x20+j with audio track j+1, feeding VobSub PES into the AC-3 parser.
            let routed = ps.dvd_pid().map(|p| match p {
                super::ps::DVD_VIDEO_PID => self.video_pid,
                p => p,
            });
            let Some(pid) = routed else {
                if ps.is_nav() {
                    // Expected DVD navigation packet (PCI/DSI) — tally, no WARN.
                    self.dropped_nav_packets += 1;
                } else {
                    // Unexpected unmappable stream_id: warned once, then counted.
                    self.dropped_ps.drop_packet(&ps, None);
                }
                continue;
            };
            let Some((_, track)) = self.pid_to_track.iter().find(|(p, _)| *p == pid).copied()
            else {
                if let Some(base) = super::ps::dvd_mpeg_audio_extension_base(pid) {
                    // Counted and reported once at EOF: no extension track was declared.
                    self.mpeg_extension_packets[(base & 0x07) as usize] += 1;
                    continue;
                }
                self.dropped_ps.drop_packet(&ps, Some(pid));
                continue;
            };
            if self.skip_parse {
                // Profiling escape hatch — bypass codec parser.
                self.pending_frames.push_back(PesFrame {
                    discard_padding_ns: 0,
                    coding: None,
                    source: None,
                    track,
                    pts: ps
                        .pts
                        .map(|p| super::codec::pts_to_ns(p as i64))
                        .unwrap_or(0),
                    keyframe: false,
                    data: ps.data,
                    duration_ns: None,
                });
                continue;
            }
            // Carry the PS demuxer's byte-exact source stamp through to the codec parser
            // as the TS path does — provenance must survive the PsPacket → PesPacket seam
            // so the frame's `source` reaches the mux/index (FVI `src`), never rebuilt.
            let (pts_i64, dts_i64, src) = (
                ps.pts.map(|p| p as i64),
                ps.dts.map(|d| d as i64),
                ps.source,
            );
            // A DVD clock join is closed in time, and a video that moved to another stream_id
            // starts anywhere: pictures after either do not predict from the ones before it.
            let is_video = (0xE0..=0xEF).contains(&ps.stream_id);
            let moved = is_video && std::mem::take(&mut self.video_moved);
            let join = moved || (is_video && self.vobu_nav.as_mut().is_some_and(|n| n.take_join()));
            // An audio frame or subtitle cut where the title leaves cells out is not spliced onto
            // the next.
            let skips = self.vobu_nav.as_ref().map_or(0, |n| n.skip_joins);
            let cut = matches!(
                self.title.streams.get(track),
                Some(crate::disc::Stream::Audio(_) | crate::disc::Stream::Subtitle(_))
            ) && self
                .cut_skips
                .get_mut(track)
                .is_some_and(|s| std::mem::replace(s, skips) != skips);
            // Reassemble PS fragments into AU-complete PES (MPEG-2/audio pass through) so the parser
            // sees what a TS delivers; AU-start PTS/source survive, no assembler → passthrough.
            // A PS gap flag is a DVD join, a moved HD DVD video or the assembler's size cap.
            let pkts: Vec<PesPacket> = match self.au_asm.get_mut(track) {
                Some(asm) => asm
                    .push_owned(ps.data, pts_i64, dts_i64, src, join || cut)
                    .into_iter()
                    .map(|au| au_to_pes(pid, au))
                    .collect(),
                None => vec![PesPacket {
                    source: src,
                    pid,
                    pts: pts_i64,
                    dts: dts_i64,
                    data: ps.data,
                    discontinuity: join || cut,
                }],
            };
            let pkts = match self.field_merge.get_mut(track).and_then(Option::as_mut) {
                Some(m) => pkts.into_iter().flat_map(|p| m.push(p)).collect(),
                None => pkts,
            };
            // Only an HD DVD's video can resume in the middle of a GOP. A DVD join starts on an I
            // picture and keeps all its pictures.
            let gated = self.own_video_id.is_some();
            if let Some((_, parser)) = self.parsers.iter_mut().find(|(p, _)| *p == pid) {
                for pes in pkts {
                    parser.parse_into(pes, &mut self.parsed);
                    for frame in self.parsed.drain(..) {
                        let gate = if gated {
                            self.resync.get_mut(track)
                        } else {
                            None
                        };
                        if gate_admits(gate, track, pid, is_video, false, &frame) {
                            self.pending_frames
                                .push_back(PesFrame::from_codec_frame(track, frame));
                        }
                    }
                }
            }
        }
    }
}

impl PipelinedPesStream {
    fn read_frame(&mut self) -> io::Result<Option<PesFrame>> {
        if let Some(frame) = self.pending_frames.pop_front() {
            return Ok(Some(frame));
        }
        if self.eof {
            return Ok(None);
        }
        loop {
            match self.pump_one_batch()? {
                true => {
                    if let Some(frame) = self.pending_frames.pop_front() {
                        return Ok(Some(frame));
                    }
                    // Batch contained no trackable packets — pull again.
                }
                false => {
                    self.eof = true;
                    if self.dropped_nav_packets > 0 {
                        tracing::debug!(
                            target: "mux",
                            "dropped {} DVD navigation packets (private_stream_2/0xBF) — expected, carry no elementary stream",
                            self.dropped_nav_packets
                        );
                    }
                    if let Some(n) = self
                        .vobu_nav
                        .as_ref()
                        .map(|g| g.dropped_vobus)
                        .filter(|&n| n > 0)
                    {
                        tracing::info!(target: "mux", vobus = n, "left out VOBUs interleaved from another program");
                    }
                    super::ps::warn_undeclared_extensions(&self.mpeg_extension_packets);
                    self.dropped_ps.report(self.head_scanned);
                    // As the live packets: of the program streams only an HD DVD's video is gated.
                    let gated = !self.from_ps || self.own_video_id.is_some();

                    // Drain any AU a parser buffered past the last PES (DTS-HD tail, MPEG-2
                    // final GOP), routing through the SAME B1 gate — flush frames carry their
                    // own `discontinuity`, so a trailing dangling-ref frame must not bypass it.
                    let pid_to_track = &self.pid_to_track;
                    let pending = &mut self.pending_frames;
                    let resync = &mut self.resync;
                    let is_video = &self.is_video;
                    let is_mvc = &self.is_mvc;
                    let au_asm = &mut self.au_asm;
                    let field_merge = &mut self.field_merge;
                    for (pid, parser) in self.parsers.iter_mut() {
                        let Some(&(_, track)) = pid_to_track.iter().find(|(p, _)| p == pid) else {
                            continue;
                        };
                        // First the trailing AU(s) the PS assembler buffered past the
                        // final fragment (last AU has no following boundary); THEN drain
                        // the parser's own buffer (MPEG-2 final GOP, DTS-HD tail).
                        let mut frames = Vec::new();
                        let tail = au_asm.get_mut(track).map(|a| a.flush()).unwrap_or_default();
                        let mut tail: Vec<PesPacket> =
                            tail.into_iter().map(|au| au_to_pes(*pid, au)).collect();
                        if let Some(m) = field_merge.get_mut(track).and_then(Option::as_mut) {
                            tail = tail.into_iter().flat_map(|p| m.push(p)).collect();
                            tail.extend(m.flush());
                        }
                        for pes in tail {
                            parser.parse_into(pes, &mut frames);
                        }
                        parser.flush_into(&mut frames);
                        for frame in frames {
                            let gate = if gated { resync.get_mut(track) } else { None };
                            let video = is_video.get(track).copied().unwrap_or(false);
                            let anchor = is_mvc.get(track).copied().unwrap_or(false)
                                && super::resync::mvc_anchor(&frame.data);
                            if gate_admits(gate, track, *pid, video, anchor, &frame) {
                                pending.push_back(PesFrame::from_codec_frame(track, frame));
                            }
                        }
                    }
                    // A gate still armed at EOF dropped post-gap frames that never
                    // reached a keyframe (e.g. a concealed gap in the final GOP).
                    // Surface it once so the loss is visible, not silent.
                    for (track, gate) in self.resync.iter().enumerate() {
                        if gate.is_armed() {
                            tracing::warn!(
                                target: "mux",
                                track,
                                dropped = gate.dropped_in_run(),
                                "B1: stream ended while dropping to a keyframe after a concealed gap (no trailing keyframe)"
                            );
                        }
                    }
                    return Ok(self.pending_frames.pop_front());
                }
            }
        }
    }
}

impl PesSource for PipelinedPesStream {
    fn read(&mut self) -> io::Result<Option<PesFrame>> {
        if let Some((kind, code)) = &self.failed {
            return Err(io::Error::new(*kind, code.clone()));
        }
        let read = self.read_frame();
        match &read {
            Ok(Some(frame)) => self.header_gate.observe(frame),
            Ok(None) => self.header_gate.expire(),
            Err(e) => self.failed = Some((e.kind(), e.to_string())),
        }
        read
    }

    fn info(&self) -> &DiscTitle {
        &self.title
    }

    fn errors(&self) -> u64 {
        // Read errors, blanked units, B1 gate drops, what the parsers and the access-unit assembler
        // lost, a program stream's lost packets and uncarried video, HD DVD video moves, and
        // playlist showings of a clip that is read only once.
        let dropped: u64 = self.resync.iter().map(|g| g.dropped_total()).sum();
        let parsed: u64 = self.parsers.iter().map(|(_, p)| p.lost_units()).sum();
        let assembled: u64 = self.au_asm.iter().map(|a| a.lost_units()).sum();
        let skips = self.read_loss.as_ref().map_or(0, |l| l.skips());
        let left_out = u64::from(self.video_left_out) + self.video_moves;
        let packets =
            (self.demux_loss.as_ref()).map_or(0, |l| l.load(std::sync::atomic::Ordering::Relaxed));
        skips
            + self.blanked.units()
            + dropped
            + parsed
            + assembled
            + left_out
            + packets
            + self.lost_showings
    }

    fn lost_bytes(&self) -> u64 {
        // Zero-filled read errors, plus what the decrypting reader blanked.
        let skipped = self.read_loss.as_ref().map_or(0, |l| l.bytes());
        skipped + self.blanked.bytes()
    }

    fn config_changes(&self) -> Vec<(usize, u64)> {
        self.pid_to_track
            .iter()
            .filter_map(|&(pid, track)| {
                let (_, parser) = self.parsers.iter().find(|(p, _)| *p == pid)?;
                let n = parser.config_changes();
                (n > 0).then_some((track, n))
            })
            .collect()
    }

    fn headers_ready(&self) -> bool {
        // Video, AAC and LPCM tracks need codec_private before the
        // consumer can write the container header. `Diag::skip_parse` forces ready
        // (no parser populates codec_private in that mode).
        if self.skip_parse {
            return true;
        }
        self.header_gate
            .ready(&self.title, |idx| self.codec_private(idx))
    }

    fn codec_private(&self, track: usize) -> Option<Vec<u8>> {
        let pid = self
            .pid_to_track
            .iter()
            .find(|(_, idx)| *idx == track)
            .map(|(p, _)| *p)?;
        self.parsers
            .iter()
            .find(|(p, _)| *p == pid)
            .and_then(|(_, parser)| parser.codec_private())
            // FLAC/Opus ES carry no init data: keep what the source header supplied.
            .or_else(|| self.title.codec_privates.get(track).cloned().flatten())
    }
}

#[cfg(test)]
#[path = "pipelined_stream_tests.rs"]
mod tests;
