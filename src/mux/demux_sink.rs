//! `demux://` sink — write each track of a title as a separate elementary
//! stream file (per-codec ES, PGS `.sup`, VobSub `.idx`/`.sub`, LPCM raw PCM),
//! plus a chapters file and per-audio-track delay metadata.
//!
//! This is a write-only [`crate::pes::PesSink`] that routes each frame's payload to the file for
//! `frame.track`, post-processing where the codec's internal `Frame` form differs from the
//! on-disk ES form (HEVC/H.264 Annex-B, PGS `.sup`, VobSub `.idx`).

use crate::disc::{Chapter, Codec, DiscTitle, Stream as DiscStream};
use crate::io::WritebackFile;
use crate::mux::codec::adts::{adts_frame, adts_template, raw_data_blocks};
use crate::mux::codec::pgs::DEFAULT_PGS_DURATION_NS;
use crate::mux::hevc::{
    KeyLoss, append_length_prefixed_as_annex_b_sized, avcc_to_annex_b, carries_param_sets,
    cut_tail, hvcc_to_annex_b, nal_length_size,
};
use crate::mux::mpg::pack::{
    MIN_PADDING_PES, PACK_BYTES, PACK_HEADER_BYTES, PRIVATE_STREAM_1, PesFields, pack_header,
    padding_pes, pes_header, stuff_pes_header,
};
use crate::mux::timeline::TimelineContinuity;
use crate::pes::{PesFrame, PesSink};
use std::borrow::Cow;
use std::fs::File;
use std::io::{self, BufWriter, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

/// Filename-naming strategy for the per-track files.
// `allow(dead_code)`: the sink honours all variants, but only the `#[default]` is
// constructed today (`output()` builds `DemuxOptions::default()`). The alternates
// are a staged option surface awaiting the CLI `--naming` flag (not yet wired).
#[allow(dead_code)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Naming {
    /// `<base> <track> <lang> <codec> [DELAY <n>ms].<ext>` — human-readable.
    #[default]
    Friendly,
    /// `<base> <pid>.<ext>` — names by MPEG PID.
    Pid,
    /// `track<NN>.<ext>` — bare track index.
    Track,
}

/// How (and whether) to record audio sync delay.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum DelayMode {
    /// Embed `DELAY <n>ms` in each audio filename (the filename-delay
    /// convention downstream muxers parse).
    #[default]
    Filename,
    /// Write a `<base> delays.txt` sidecar instead.
    Sidecar,
    /// Record no delay information.
    None,
}

/// Chapter export format.
// `allow(dead_code)`: only the `#[default]` XML variant is constructed today (via
// `DemuxOptions::default()`); OGM/Both await the CLI `--chapters` flag.
#[allow(dead_code)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ChaptersFmt {
    /// Matroska chapter XML.
    #[default]
    Xml,
    /// OGM/simple `CHAPTERnn=`/`CHAPTERnnNAME=` text.
    Ogm,
    /// Both files.
    Both,
}

/// Options controlling `demux://` output, assembled from CLI flags.
#[derive(Debug, Clone)]
pub struct DemuxOptions {
    /// Filename stem (e.g. the playlist or disc label).
    pub base: String,
    /// Naming strategy.
    pub naming: Naming,
    /// Delay-metadata mode.
    pub delay_mode: DelayMode,
    /// Chapter export format.
    pub chapters_fmt: ChaptersFmt,
    /// Also export chapters (the `chapters` selection keyword / default on).
    pub export_chapters: bool,
    /// Selected track indices. `None` = all tracks.
    pub selection: Option<Vec<usize>>,
    /// Restrict output to one track class. `None` = every class (plain
    /// `demux://`). `Some(Audio)` is the `audio://` sink; `Some(Subtitle)` is
    /// `sub://`. Filtered tracks are skipped entirely (no file written).
    pub kind_filter: Option<TrackKind>,
}

impl Default for DemuxOptions {
    fn default() -> Self {
        Self {
            base: "title".to_string(),
            naming: Naming::default(),
            delay_mode: DelayMode::default(),
            chapters_fmt: ChaptersFmt::default(),
            export_chapters: true,
            selection: None,
            kind_filter: None,
        }
    }
}

/// Track class, used for delay attribution and naming — and, via
/// [`DemuxOptions::kind_filter`], to restrict a demux to one class (the
/// `audio://` / `sub://` sinks are a `demux://` filtered to Audio / Subtitle).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TrackKind {
    Video,
    Audio,
    Subtitle,
}

// ── Codec → on-disk extension ────────────────────────────────────────────────

/// File extension (without the dot) for a codec's standalone elementary stream.
/// Chosen to match the conventional elementary-stream extensions downstream
/// muxers and codec tools expect.
fn extension_for(codec: Codec) -> &'static str {
    match codec {
        Codec::Hevc => "hevc",
        Codec::H264 => "h264",
        Codec::Vc1 => "vc1",
        Codec::Mpeg2 => "m2v",
        Codec::Mpeg1 => "mpv",
        Codec::Av1 => "obu",
        Codec::TrueHd => "thd",
        Codec::DtsHdMa | Codec::DtsHdHr => "dtshd",
        Codec::Dts => "dts",
        Codec::Ac3 => "ac3",
        Codec::Ac3Plus => "eac3",
        Codec::Lpcm => "pcm",
        Codec::Aac => "aac",
        Codec::Mp2 => "mp2",
        Codec::Mp3 => "mp3",
        Codec::Flac => "flac",
        Codec::Opus => "opus",
        Codec::Pgs => "sup",
        Codec::DvdSub => "sub",
        Codec::Srt => "srt",
        Codec::Ssa => "ssa",
        Codec::Unknown(_) => "bin",
    }
}

/// Short codec label for friendly filenames.
pub(crate) fn codec_label(codec: Codec) -> &'static str {
    match codec {
        Codec::Hevc => "HEVC",
        Codec::H264 => "AVC",
        Codec::Vc1 => "VC1",
        Codec::Mpeg2 => "MPEG2",
        Codec::Mpeg1 => "MPEG1",
        Codec::Av1 => "AV1",
        Codec::TrueHd => "TrueHD",
        Codec::DtsHdMa => "DTS-HD-MA",
        Codec::DtsHdHr => "DTS-HD-HR",
        Codec::Dts => "DTS",
        Codec::Ac3 => "AC3",
        Codec::Ac3Plus => "EAC3",
        Codec::Lpcm => "LPCM",
        Codec::Aac => "AAC",
        Codec::Mp2 => "MP2",
        Codec::Mp3 => "MP3",
        Codec::Flac => "FLAC",
        Codec::Opus => "Opus",
        Codec::Pgs => "PGS",
        Codec::DvdSub => "VobSub",
        Codec::Srt => "SRT",
        Codec::Ssa => "SSA",
        Codec::Unknown(_) => "Unknown",
    }
}

// The mux's flush counters and Stop.
type Share = (crate::io::FlushProgress, crate::halt::Halt);

// A sidecar text file, settled like the tracks. Its byte counters are its own.
fn write_text(path: &Path, text: &str, share: Option<&Share>) -> io::Result<()> {
    if share.is_some_and(|(p, _)| p.gave_up()) {
        return Err(crate::error::Error::SyncTimeout.into());
    }
    let share = share.map(|(p, h)| (p.for_file(), h.clone()));
    let (mut f, _) = super::pes_output::TextFile::create(path, share)?;
    f.write_all(text.as_bytes())?;
    f.flush()
}

// ── Per-codec ES writers ─────────────────────────────────────────────────────

// Per-codec elementary-stream writer: most codecs pass through; HEVC/H.264
// re-frame to Annex-B, PGS re-frames to `.sup`, VobSub emits `.idx`.
trait EsWriter: Send {
    /// Write one frame's payload to `w`. Returns the number of bytes written to
    /// the main file.
    fn write_frame(&mut self, w: &mut dyn Write, f: &PesFrame, pts_ns: i64) -> io::Result<usize>;

    /// The export's shared time zero (ns on the timeline), set once before `finish`.
    fn set_zero(&mut self, _zero_ns: i64) {}

    /// After `finish`, with the buffer written out: rewrite the times in the track file at `path`
    /// as counted from `zero_ns`. Default: the file holds none.
    fn rebase(
        &mut self,
        _path: &Path,
        _out: &mut BufWriter<WritebackFile>,
        _zero_ns: i64,
    ) -> io::Result<()> {
        Ok(())
    }

    /// Finalize. Default: no-op. The VobSub writer serializes its `.idx` here.
    fn finish(&mut self, _w: &mut dyn Write) -> io::Result<()> {
        Ok(())
    }

    /// Take a configuration that arrived after creation; `true` when it was used.
    fn set_codec_private(&mut self, _cp: &[u8]) -> bool {
        false
    }

    /// Frames were written that no decoder can read without the missing configuration.
    fn unframed(&self) -> bool {
        false
    }

    /// Damaged units left out of the track file.
    fn lost(&self) -> u64 {
        0
    }

    /// The mux's flush counters and Stop, for a writer with a file of its own.
    fn set_share(&mut self, _share: Share) {}
}

/// Verbatim pass-through, for codecs whose frames are already a standalone ES.
struct PassthroughWriter;

impl EsWriter for PassthroughWriter {
    fn write_frame(&mut self, w: &mut dyn Write, f: &PesFrame, _pts: i64) -> io::Result<usize> {
        w.write_all(&f.data)?;
        Ok(f.data.len())
    }
}

/// AAC writer: puts the ADTS header the parser stripped back on each access unit.
struct AdtsWriter {
    template: Option<[u8; 7]>,
    unframed: bool,
    too_long: u64,
}

impl AdtsWriter {
    fn new(codec_private: Option<&[u8]>) -> Self {
        Self {
            template: codec_private.and_then(adts_template),
            unframed: false,
            too_long: 0,
        }
    }
}

impl EsWriter for AdtsWriter {
    fn write_frame(&mut self, w: &mut dyn Write, f: &PesFrame, _pts: i64) -> io::Result<usize> {
        let Some(template) = self.template else {
            if !self.unframed {
                tracing::warn!(
                    target: "mux",
                    "demux: AAC track has no configuration ADTS can carry; raw access units written"
                );
                self.unframed = true;
            }
            w.write_all(&f.data)?;
            return Ok(f.data.len());
        };
        let blocks = raw_data_blocks(template, f.duration_ns);
        let Some(framed) = adts_frame(template, &f.data, blocks) else {
            self.too_long += 1;
            return Ok(0);
        };
        w.write_all(&framed)?;
        Ok(framed.len())
    }

    fn finish(&mut self, _w: &mut dyn Write) -> io::Result<()> {
        if self.too_long > 0 {
            tracing::warn!(
                target: "mux",
                frames = self.too_long,
                "demux: AAC access units too long for ADTS were not written"
            );
        }
        Ok(())
    }

    fn set_codec_private(&mut self, cp: &[u8]) -> bool {
        let Some(template) = adts_template(cp) else {
            return false;
        };
        self.template = Some(template);
        true
    }

    fn unframed(&self) -> bool {
        self.unframed
    }

    fn lost(&self) -> u64 {
        self.too_long
    }
}

/// Packets verbatim, which no decoder can split without the framing `missing` names.
struct RawWriter {
    missing: &'static str,
    warned: bool,
}

impl EsWriter for RawWriter {
    fn write_frame(&mut self, w: &mut dyn Write, f: &PesFrame, _pts: i64) -> io::Result<usize> {
        if !self.warned {
            tracing::warn!(
                target: "mux",
                missing = self.missing,
                "demux: track written without framing its decoders need"
            );
            self.warned = true;
        }
        w.write_all(&f.data)?;
        Ok(f.data.len())
    }

    fn unframed(&self) -> bool {
        self.warned
    }
}

/// FLAC writer: the `fLaC` header once, then the frames.
struct PrefixedWriter {
    prefix: Vec<u8>,
}

impl EsWriter for PrefixedWriter {
    fn write_frame(&mut self, w: &mut dyn Write, f: &PesFrame, _pts: i64) -> io::Result<usize> {
        let prefix = std::mem::take(&mut self.prefix);
        w.write_all(&prefix)?;
        w.write_all(&f.data)?;
        Ok(prefix.len() + f.data.len())
    }
}

/// HEVC/H.264 writer: reframes length-prefixed NALs (the hvcC/avcC form the
/// parsers emit) into Annex-B, prepending the parameter sets once.
struct AnnexBWriter {
    codec: Codec,
    /// Annex-B-framed VPS/SPS/PPS (or SPS/PPS), parsed from the hvcC/avcC.
    params: Vec<u8>,
    wrote_params: bool,
    /// Octets per NAL length prefix, from the configuration record's
    /// `lengthSizeMinusOne` (ISO/IEC 14496-15). NOT assumed to be 4: a legal
    /// avcC/hvcC may declare 1 or 2, and reading those as u32-BE finds no NAL
    /// at all, so every access unit would be left out.
    length_size: usize,
    /// Reused length-prefixed -> Annex-B buffer, cleared per frame (avoids a per-frame alloc).
    scratch: Vec<u8>,
    // Damaged access units, and whether any was written.
    cut: u64,
    wrote: bool,
    // What a left-out keyframe takes along.
    key_loss: KeyLoss,
    // Parameter sets reached the file, from the configuration or in band.
    has_params: bool,
}

impl AnnexBWriter {
    fn new(codec: Codec, codec_private: Option<&[u8]>) -> Self {
        let params = codec_private
            .map(|rec| annexb_param_sets(codec, rec))
            .unwrap_or_default();
        Self {
            codec,
            params,
            wrote_params: false,
            length_size: nal_length_size(codec, codec_private),
            scratch: Vec::new(),
            key_loss: KeyLoss::default(),
            cut: 0,
            wrote: false,
            has_params: false,
        }
    }

    // Bytes of the access unit delimiter `data` starts with, its length prefix included; 0
    // without one. NAL type 9 in H.264, 35 in HEVC.
    fn leading_aud(&self, data: &[u8]) -> usize {
        let n = self.length_size;
        let (Some(prefix), Some(&b)) = (data.get(..n), data.get(n)) else {
            return 0;
        };
        let aud = match self.codec {
            Codec::Hevc => (b >> 1) & 0x3F == 35,
            _ => b & 0x1F == 9,
        };
        let len = prefix
            .iter()
            .fold(0usize, |a, &b| (a << 8) | usize::from(b));
        match n.checked_add(len) {
            Some(end) if aud && len > 0 && end <= data.len() => end,
            _ => 0,
        }
    }
}

impl EsWriter for AnnexBWriter {
    // Later frames get the parameter sets; a decoder starts there.
    fn set_codec_private(&mut self, cp: &[u8]) -> bool {
        let params = annexb_param_sets(self.codec, cp);
        if params.is_empty() || !self.params.is_empty() {
            return false;
        }
        self.params = params;
        self.length_size = nal_length_size(self.codec, Some(cp));
        self.wrote_params = false;
        true
    }

    fn write_frame(&mut self, w: &mut dyn Write, f: &PesFrame, pts: i64) -> io::Result<usize> {
        // No whole NAL: left out, and after a lost keyframe so is what predicts from it. The
        // converter (`crate::mux::hevc`) skips zero-length NALs and a truncated trailing NAL.
        let n = self.length_size;
        if !self.key_loss.admit(self.codec, &f.data, n, f.keyframe, pts) {
            self.cut += 1;
            return Ok(0);
        }
        if cut_tail(&f.data, n) > 0 {
            self.cut += 1;
        }
        if !self.has_params {
            self.has_params = carries_param_sets(self.codec, &f.data, self.length_size);
        }
        self.scratch.clear();
        self.scratch
            .reserve(self.params.len() + f.data.len() + (f.data.len() / 32) + 4);
        let mut scratch = std::mem::take(&mut self.scratch);
        append_length_prefixed_as_annex_b_sized(&mut scratch, &f.data, self.length_size);
        if !self.wrote_params {
            // A raw decoder has no hvcC/avcC: the parameter sets go in-band, once, after a
            // leading access unit delimiter, which must come first in its unit.
            let aud = self.leading_aud(&f.data);
            let at = if aud == 0 {
                0
            } else {
                aud - self.length_size + 4
            };
            scratch.splice(at..at, self.params.iter().copied());
            self.wrote_params = true;
            self.has_params |= !self.params.is_empty();
        }
        w.write_all(&scratch)?;
        let n = scratch.len();
        self.scratch = scratch;
        self.wrote = true;
        Ok(n)
    }

    // Video without parameter sets cannot be decoded, and every unit cut leaves an empty file.
    fn unframed(&self) -> bool {
        (self.wrote && !self.has_params) || (self.cut > 0 && !self.wrote)
    }

    fn lost(&self) -> u64 {
        self.cut
    }

    fn finish(&mut self, _w: &mut dyn Write) -> io::Result<()> {
        if self.wrote && !self.has_params {
            tracing::warn!(
                target: "mux",
                codec = ?self.codec,
                "demux: video track written without parameter sets; it will not decode"
            );
        }
        if self.cut > 0 {
            tracing::warn!(
                target: "mux",
                codec = ?self.codec,
                frames = self.cut,
                "demux: damaged video access units; what was not a whole NAL, and what predicted \
                 from a lost keyframe, was left out"
            );
        }
        Ok(())
    }
}

// Extract the parameter-set NALs from an hvcC (HEVC) or avcC (H.264) record
// as a single Annex-B blob; empty Vec if unparsable. Delegates to the
// canonical hvcC/avcC -> Annex-B converters in `crate::mux::hevc`.
fn annexb_param_sets(codec: Codec, record: &[u8]) -> Vec<u8> {
    let converted = match codec {
        Codec::Hevc => hvcc_to_annex_b(record),
        Codec::H264 => avcc_to_annex_b(record),
        _ => return Vec::new(),
    };
    converted.unwrap_or_else(|| {
        // A malformed hvcC/avcC record yields no parameter sets, so keyframes ship
        // without in-band SPS/PPS (breaks seek and hardware decoders); warn rather
        // than silently degrading.
        tracing::warn!(
            target: "mux",
            ?codec,
            "codec-private (hvcC/avcC) parse failed; keyframes will lack in-band SPS/PPS"
        );
        Vec::new()
    })
}

// PGS `.sup` writer: rebuilds the HDMV segment framing the parser stripped, prefixing each
// segment with a 10-byte `PG` header (PTS/DTS).
#[derive(Default)]
struct PgsSupWriter {
    // Delay a duration-derived clear until the next frame, so an original
    // clear (or replacement PCS) at that timestamp takes precedence.
    pending_clear: Option<(i64, u16, u16)>,
    // The clear for the set on screen when nothing has said yet when it ends. The next set
    // ends it, however late, so only `finish` writes this one.
    open_set: Option<(i64, u16, u16)>,
    // Bytes of truncated trailing segments not written (a partial segment would
    // desync the `.sup` framing); reported at finish.
    truncated_bytes: u64,
    // Frames that ended in one.
    cut_sets: u64,
}

// ── PGS / HDMV segment framing constants ─────────────────────────────────────
// HDMV Presentation Graphics Stream, per BD-ROM Part 3 graphics-stream spec
// (and public US 2009/0185789 A1, which documents the segment layout).

/// `.sup` per-segment magic: ASCII "PG" (0x50 0x47), the start of each segment's 10-byte
/// header (magic | PTS u32 BE | DTS u32 BE) in a PGStream `.sup` file.
const SUP_MAGIC: [u8; 2] = [0x50, 0x47];
/// Size in bytes of the `.sup` per-segment header (magic 2 + PTS 4 + DTS 4).
const SUP_HEADER_LEN: usize = SUP_MAGIC.len() + 4 + 4;
/// PGS segment type: Presentation Composition Segment (PCS).
const SEG_PCS: u8 = 0x16;
/// PGS segment type: END of display set.
const SEG_END: u8 = 0x80;
/// PCS `composition_state` value: Normal (an update to the current epoch).
const PCS_COMPOSITION_STATE_NORMAL: u8 = 0x00;
/// PGS segment header on the wire (inside `frame.data`): type(1) + size(2 BE).
const PGS_SEG_HEADER_LEN: usize = 3;
// Offset of number_of_composition_objects in a PCS segment, its 3-byte header included.
const PCS_OBJECT_COUNT_OFFSET: usize = 13;
/// Byte offset of `width`/`height` within a PCS segment (after type+size).
const PCS_WIDTH_OFFSET: usize = PGS_SEG_HEADER_LEN; // 3

// `.sup` clock value for 90 kHz `ticks`, clamped to the header's 32 bits (before 0 is 0).
fn sup_clock(ticks: i64) -> u32 {
    ticks.clamp(0, i64::from(u32::MAX)) as u32
}

// The header words of a set while the track is written: its absolute 90 kHz time as 64 bits,
// low half in PTS, high half in DTS. `rebase_sup` turns them into the real clock at finish.
fn sup_stamp(pts_ns: i64) -> (u32, u32) {
    let ticks = crate::mux::codec::ns_to_ticks(pts_ns);
    (ticks as u32, (ticks >> 32) as u32)
}

/// Rewrite the stamps of a finished `.sup` as PTS and DTS counted from `zero_ns`; a set
/// before it shows at 0. The file is rewritten front to back, so memory stays constant.
fn rebase_sup(path: &Path, out: &mut (impl Write + Seek), zero_ns: i64) -> io::Result<()> {
    const HEAD: usize = SUP_HEADER_LEN + PGS_SEG_HEADER_LEN;
    let zero = crate::mux::codec::ns_to_ticks(zero_ns);
    let mut r = io::BufReader::with_capacity(64 << 10, File::open(path)?);
    let mut left = r.get_ref().metadata()?.len();
    let mut seg = Vec::new();
    out.seek(SeekFrom::Start(0))?;
    while left >= HEAD as u64 {
        seg.resize(HEAD, 0);
        r.read_exact(&mut seg)?;
        let body = usize::from(u16::from_be_bytes([seg[11], seg[12]]));
        seg.resize(HEAD + body, 0);
        r.read_exact(&mut seg[HEAD..])?;
        let lo = u32::from_be_bytes([seg[2], seg[3], seg[4], seg[5]]);
        let hi = u32::from_be_bytes([seg[6], seg[7], seg[8], seg[9]]);
        let ticks = (i64::from(hi as i32) << 32) | i64::from(lo);
        let at = sup_clock(ticks.saturating_sub(zero)).to_be_bytes();
        seg[2..6].copy_from_slice(&at);
        seg[6..10].copy_from_slice(&at);
        out.write_all(&seg)?;
        left = left.saturating_sub(seg.len() as u64);
    }
    Ok(())
}

impl PgsSupWriter {
    /// Walk the concatenated segments in `data`, emitting each with a `PG`
    /// header carrying the two header words `pts90k`/`dts90k`. Returns `(bytes written, trailing
    /// bytes of a truncated segment left unwritten)`.
    fn emit_segments(
        data: &[u8],
        pts90k: u32,
        dts90k: u32,
        w: &mut dyn Write,
    ) -> io::Result<(usize, usize)> {
        let mut pos = 0;
        let mut written = 0;
        // Each PGS segment in the payload is: type(1) + size(2 BE) + size bytes.
        while pos + PGS_SEG_HEADER_LEN <= data.len() {
            let size = u16::from_be_bytes([data[pos + 1], data[pos + 2]]) as usize;
            let seg_end = pos + PGS_SEG_HEADER_LEN + size;
            if seg_end > data.len() {
                break;
            }
            w.write_all(&SUP_MAGIC)?;
            w.write_all(&pts90k.to_be_bytes())?;
            w.write_all(&dts90k.to_be_bytes())?;
            w.write_all(&data[pos..seg_end])?;
            written += SUP_HEADER_LEN + PGS_SEG_HEADER_LEN + size;
            pos = seg_end;
        }
        Ok((written, data.len() - pos))
    }

    // Synthetic "clear" display set (empty PCS + END) re-emitted at `display_pts + duration`;
    // without it every subtitle lingers to EOF.
    fn synthetic_clear_display_set(width: u16, height: u16) -> Vec<u8> {
        // Empty PCS payload (HDMV PGS, BD-ROM Part 3): width(2) height(2)
        // frame_rate(1) composition_number(2) composition_state(1)
        // palette_update_flag(1) palette_id(1) number_of_composition_objects(1).
        const PCS_FRAME_RATE: u8 = 0x10; // reserved high nibble | rate code
        const PCS_NO_OBJECTS: u8 = 0x00; // number_of_composition_objects = 0
        let [w_hi, w_lo] = width.to_be_bytes();
        let [h_hi, h_lo] = height.to_be_bytes();
        let pcs_payload = [
            w_hi,
            w_lo,
            h_hi,
            h_lo,
            PCS_FRAME_RATE,
            0x00,
            0x00, // composition_number
            PCS_COMPOSITION_STATE_NORMAL,
            0x00, // palette_update_flag
            0x00, // palette_id
            PCS_NO_OBJECTS,
        ];
        let mut out = Vec::with_capacity(PGS_SEG_HEADER_LEN * 2 + pcs_payload.len());
        out.push(SEG_PCS);
        out.extend_from_slice(&(pcs_payload.len() as u16).to_be_bytes());
        out.extend_from_slice(&pcs_payload);
        // END segment: type SEG_END, zero-length payload.
        out.push(SEG_END);
        out.extend_from_slice(&0u16.to_be_bytes());
        out
    }

    /// Read the (width, height) the display set's first PCS advertises, if the
    /// frame starts with a PCS carrying them; else `(0, 0)`.
    fn pcs_dimensions(data: &[u8]) -> (u16, u16) {
        // segment: type(1) size(2) payload; PCS payload begins width(2) height(2).
        if data.len() >= PCS_WIDTH_OFFSET + 4 && data[0] == SEG_PCS {
            let w = u16::from_be_bytes([data[PCS_WIDTH_OFFSET], data[PCS_WIDTH_OFFSET + 1]]);
            let h = u16::from_be_bytes([data[PCS_WIDTH_OFFSET + 2], data[PCS_WIDTH_OFFSET + 3]]);
            (w, h)
        } else {
            (0, 0)
        }
    }
}

impl EsWriter for PgsSupWriter {
    fn rebase(
        &mut self,
        path: &Path,
        out: &mut BufWriter<WritebackFile>,
        zero_ns: i64,
    ) -> io::Result<()> {
        rebase_sup(path, out, zero_ns)
    }

    fn lost(&self) -> u64 {
        self.cut_sets
    }

    fn write_frame(&mut self, w: &mut dyn Write, f: &PesFrame, pts_ns: i64) -> io::Result<usize> {
        let (lo, hi) = sup_stamp(pts_ns);
        let is_pcs = f.data.first() == Some(&SEG_PCS) && f.data.len() > PCS_OBJECT_COUNT_OFFSET;
        let mut written = 0;
        // An authored clear states the real end, even past a duration the parser capped.
        let is_clear = is_pcs && f.data[PCS_OBJECT_COUNT_OFFSET] == 0;
        if let Some((end, width, height)) = self.pending_clear {
            if (end < pts_ns && !is_clear) || (end == pts_ns && !is_pcs) {
                let clear = Self::synthetic_clear_display_set(width, height);
                let (lo, hi) = sup_stamp(end);
                written += Self::emit_segments(&clear, lo, hi, w)?.0;
                self.pending_clear = None;
            } else if is_pcs {
                // A real clear/replacement at or before the computed end wins.
                self.pending_clear = None;
            }
        }
        let (n, truncated) = Self::emit_segments(&f.data, lo, hi, w)?;
        written += n;
        self.truncated_bytes += truncated as u64;
        self.cut_sets += u64::from(truncated > 0);
        // A set with a duration (an MKV that only carries those, or a set whose END was lost)
        // ends there. One without, as the parser emits every complete set, stays up to the
        // next set. Never synthesize a clear OF a clear (nor of a WDS/END segment).
        if is_pcs {
            self.open_set = None;
        }
        if is_pcs && !is_clear {
            let dwell = f.duration_ns.unwrap_or(DEFAULT_PGS_DURATION_NS);
            let end = pts_ns.saturating_add(i64::try_from(dwell).unwrap_or(i64::MAX));
            let (w_px, h_px) = Self::pcs_dimensions(&f.data);
            let clear = Some((end, w_px, h_px));
            match f.duration_ns {
                Some(_) => self.pending_clear = clear,
                None => self.open_set = clear,
            }
        }
        Ok(written)
    }

    fn finish(&mut self, w: &mut dyn Write) -> io::Result<()> {
        let last = self.pending_clear.take().or(self.open_set.take());
        if let Some((end, width, height)) = last {
            let clear = Self::synthetic_clear_display_set(width, height);
            let (lo, hi) = sup_stamp(end);
            Self::emit_segments(&clear, lo, hi, w)?;
        }
        if self.truncated_bytes > 0 {
            tracing::warn!(
                target: "mux",
                bytes = self.truncated_bytes,
                "PGS .sup: truncated trailing segments were not written"
            );
        }
        Ok(())
    }
}

// Payload room of one pack: the pack header, 9-byte PES header and substream id taken out.
const PES_ROOM: usize = PACK_BYTES - PACK_HEADER_BYTES - 9 - 1;
// Bytes a PTS takes from the first pack of an SPU.
const PTS_BYTES: usize = 5;
// Offset of that PTS in the pack: header stuffing comes after it.
const PTS_OFFSET: usize = PACK_HEADER_BYTES + 9;
// 25 200 x 50 B/s is the DVD program stream rate (10.08 Mbit/s).
const DVD_MUX_RATE: u32 = 25_200;
// DVD sub-picture substream id of the one track a `.sub` holds.
const SPU_SUBSTREAM: u8 = 0x20;

// The `.idx` settings a CodecPrivate may hold. Entry lines (`id`, `timestamp`) are ours alone.
const IDX_SETTINGS: [&str; 11] = [
    "size",
    "org",
    "scale",
    "alpha",
    "smooth",
    "fadein/out",
    "align",
    "time offset",
    "forced subs",
    "palette",
    "custom colors",
];

// The settings lines of a VobSub CodecPrivate; `None` when it holds none.
fn idx_settings(text: &str) -> Option<String> {
    let lines: Vec<String> = text
        .split(['\n', '\r'])
        .map(|l| l.trim_matches(|c: char| c.is_whitespace() || c == '\0'))
        .filter(|l| {
            !l.contains('\u{FFFD}')
                && l.split_once(':').is_some_and(|(k, _)| {
                    IDX_SETTINGS.contains(&k.trim().to_ascii_lowercase().as_str())
                })
        })
        .map(|l| escape_controls(l, &[]))
        .collect();
    (!lines.is_empty()).then(|| lines.join("\n"))
}

/// VobSub writer: each SPU as 2048-byte program stream packs (private_stream_1, sub-stream
/// 0x20) in the `.sub`, and `(pts, filepos)` of its first pack for the `.idx` written at
/// finish.
struct VobSubWriter {
    idx_path: PathBuf,
    /// The `.idx` settings lines of the CodecPrivate (size, org, palette and others), if any.
    settings: Option<String>,
    /// Two-letter language id for the `.idx` `id:` line (empty = omit).
    lang2: String,
    entries: Vec<(i64, u64)>,
    pos: u64,
    // The export's time zero, taken off the `.idx` times.
    zero_ns: i64,
    share: Option<Share>,
}

impl VobSubWriter {
    fn new(idx_path: PathBuf, codec_private: Option<&[u8]>, lang: &str) -> Self {
        // codec_private for DvdSub is the `.idx` header text; only its settings lines are carried.
        let text = codec_private.map(String::from_utf8_lossy);
        if matches!(text, Some(Cow::Owned(_))) {
            tracing::warn!(
                target: "mux",
                "demux: the VobSub header is not all text; its damaged lines are left out"
            );
        }
        let settings = text.as_deref().and_then(idx_settings);
        // The `id:` line takes an ISO 639-1 code; a language without one is left empty.
        let t = crate::labels::iso639_b_to_t(lang).unwrap_or(lang);
        let lang2 = crate::labels::vocab::iso639_2_to_iso639_1(t)
            .or_else(|| {
                crate::labels::vocab::iso639_1_to_iso639_2(lang)
                    .is_some()
                    .then_some(lang)
            })
            .unwrap_or("")
            .to_ascii_lowercase();
        Self {
            idx_path,
            settings,
            lang2,
            entries: Vec::new(),
            pos: 0,
            zero_ns: 0,
            share: None,
        }
    }
}

impl EsWriter for VobSubWriter {
    fn set_share(&mut self, share: Share) {
        self.share = Some(share);
    }

    fn set_zero(&mut self, zero_ns: i64) {
        self.zero_ns = zero_ns;
    }

    fn write_frame(&mut self, w: &mut dyn Write, f: &PesFrame, pts_ns: i64) -> io::Result<usize> {
        if f.data.is_empty() {
            return Ok(0);
        }
        self.entries.push((pts_ns, self.pos));
        let pts = crate::mux::codec::ns_to_ticks(pts_ns.max(0)) as u64;
        let mut rest = f.data.as_slice();
        let mut first = true;
        while !rest.is_empty() {
            let fields = PesFields {
                pts: first.then_some(pts),
                ..Default::default()
            };
            let room = if first {
                PES_ROOM - PTS_BYTES
            } else {
                PES_ROOM
            };
            let (chunk, tail) = rest.split_at(rest.len().min(room));
            let mut pack = pack_header(pts * 300, DVD_MUX_RATE, 0);
            pack.extend(pes_header(PRIVATE_STREAM_1, &fields, 1 + chunk.len()));
            pack.push(SPU_SUBSTREAM);
            pack.extend_from_slice(chunk);
            // Fill the pack: too small a gap for a padding packet is header stuffing.
            match PACK_BYTES - pack.len() {
                0 => {}
                gap if gap < MIN_PADDING_PES => {
                    stuff_pes_header(&mut pack, PACK_HEADER_BYTES, gap);
                }
                gap => pack.extend(padding_pes(gap)),
            }
            w.write_all(&pack)?;
            self.pos += PACK_BYTES as u64;
            rest = tail;
            first = false;
        }
        Ok(f.data.len())
    }

    fn finish(&mut self, _w: &mut dyn Write) -> io::Result<()> {
        let mut idx = String::new();
        idx.push_str("# VobSub index file, v7\n");
        if let Some(p) = &self.settings {
            idx.push_str(p);
            idx.push('\n');
        }
        idx.push_str("langidx: 0\n\n");
        // The conventional `id: <lang2>, index: 0` line downstream muxers read
        // to assign the subtitle track's language. Omit the language token when
        // unknown but still emit the index so the entry list is well-formed.
        if self.lang2.is_empty() {
            idx.push_str("id: , index: 0\n");
        } else {
            idx.push_str(&format!("id: {}, index: 0\n", self.lang2));
        }
        for (pts_ns, filepos) in &self.entries {
            idx.push_str(&format!(
                "timestamp: {}, filepos: {:09x}\n",
                fmt_idx_timestamp(pts_ns.saturating_sub(self.zero_ns)),
                filepos
            ));
        }
        write_text(&self.idx_path, &idx, self.share.as_ref())
    }

    // SCR and PTS of every pack, as the `.idx` times: an SPU before the zero is at 0. Front to
    // back, so memory stays constant.
    fn rebase(
        &mut self,
        path: &Path,
        out: &mut BufWriter<WritebackFile>,
        zero_ns: i64,
    ) -> io::Result<()> {
        let zero = crate::mux::codec::ns_to_ticks(zero_ns);
        if zero == 0 || self.entries.is_empty() {
            return Ok(());
        }
        let mut r = io::BufReader::with_capacity(64 << 10, File::open(path)?);
        let mut pack = [0u8; PACK_BYTES];
        out.seek(SeekFrom::Start(0))?;
        for (i, &(pts_ns, at)) in self.entries.iter().enumerate() {
            let end = self.entries.get(i + 1).map_or(self.pos, |e| e.1);
            let ticks = crate::mux::codec::ns_to_ticks(pts_ns).saturating_sub(zero);
            let pts = ticks.max(0) as u64;
            let scr = pack_header(pts * 300, DVD_MUX_RATE, 0);
            let fields = PesFields {
                pts: Some(pts),
                ..Default::default()
            };
            let header = pes_header(PRIVATE_STREAM_1, &fields, 0);
            for n in 0..(end - at) / PACK_BYTES as u64 {
                r.read_exact(&mut pack)?;
                pack[..PACK_HEADER_BYTES].copy_from_slice(&scr);
                if n == 0 {
                    pack[PTS_OFFSET..PTS_OFFSET + PTS_BYTES].copy_from_slice(&header[9..]);
                }
                out.write_all(&pack)?;
            }
        }
        Ok(())
    }
}

/// VobSub `.idx` timestamp: `HH:MM:SS:mmm` (note colon before ms, per spec).
fn fmt_idx_timestamp(pts_ns: i64) -> String {
    let total_ms = (pts_ns.max(0) / 1_000_000) as u64;
    let ms = total_ms % 1000;
    let total_s = total_ms / 1000;
    let s = total_s % 60;
    let m = (total_s / 60) % 60;
    let h = total_s / 3600;
    format!("{h:02}:{m:02}:{s:02}:{ms:03}")
}

/// Pick the per-codec writer for a track.
fn es_writer_for(
    codec: Codec,
    codec_private: Option<&[u8]>,
    idx_path: Option<PathBuf>,
    lang: &str,
) -> Box<dyn EsWriter> {
    match (codec, idx_path) {
        (Codec::Hevc | Codec::H264, _) => Box::new(AnnexBWriter::new(codec, codec_private)),
        (Codec::Pgs, _) => Box::new(PgsSupWriter::default()),
        (Codec::DvdSub, Some(idx)) => Box::new(VobSubWriter::new(idx, codec_private, lang)),
        (Codec::Aac, _) => Box::new(AdtsWriter::new(codec_private)),
        (Codec::Opus, _) => Box::new(RawWriter {
            missing: "Ogg container",
            warned: false,
        }),
        (Codec::Av1, _) => Box::new(RawWriter {
            missing: "AV1 temporal delimiters",
            warned: false,
        }),
        (Codec::Vc1, _) if super::mkvstream::vfw_is_wmv3(codec_private) => Box::new(RawWriter {
            missing: "VC-1 start codes and a sequence header",
            warned: false,
        }),
        (Codec::Flac, _) => match codec_private.filter(|c| c.starts_with(b"fLaC")) {
            Some(header) => Box::new(PrefixedWriter {
                prefix: header.to_vec(),
            }),
            None => Box::new(RawWriter {
                missing: "fLaC header",
                warned: false,
            }),
        },
        _ => Box::new(PassthroughWriter),
    }
}

// ── Delay + chapter helpers ──────────────────────────────────────────────────

/// Delay in ms = round((audio_first_pts − ref_video_first_pts) / 1e6).
fn delay_ms(audio_first_pts_ns: i64, ref_video_first_pts_ns: i64) -> i64 {
    let diff = i128::from(audio_first_pts_ns) - i128::from(ref_video_first_pts_ns);
    // Round to nearest ms (ties away from zero). The quotient of any two i64 fits.
    let half = if diff >= 0 { 500_000 } else { -500_000 };
    ((diff + half) / 1_000_000) as i64
}

/// `DELAY <signed-int>ms` — matches the conventional case-insensitive
/// `delay\s+(-?\d+)` filename-delay convention downstream muxers parse.
fn delay_token(ms: i64) -> String {
    format!("DELAY {ms}ms")
}

/// Format a chapter time (seconds) as `HH:MM:SS.nnnnnnnnn` for chapter XML.
fn fmt_chapter_time_ns(time_secs: f64) -> String {
    let total_ns = (time_secs.max(0.0) * 1e9).round() as u64;
    let ns = total_ns % 1_000_000_000;
    let total_s = total_ns / 1_000_000_000;
    let s = total_s % 60;
    let m = (total_s / 60) % 60;
    let h = total_s / 3600;
    format!("{h:02}:{m:02}:{s:02}.{ns:09}")
}

/// Serialize chapters as Matroska chapter XML.
pub(crate) fn chapters_xml(chapters: &[Chapter]) -> String {
    let mut s = String::new();
    s.push_str("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n");
    s.push_str("<!DOCTYPE Chapters SYSTEM \"matroskachapters.dtd\">\n");
    s.push_str("<Chapters>\n  <EditionEntry>\n");
    for (i, c) in chapters.iter().enumerate() {
        s.push_str("    <ChapterAtom>\n");
        s.push_str(&format!(
            "      <ChapterTimeStart>{}</ChapterTimeStart>\n",
            fmt_chapter_time_ns(c.time_secs)
        ));
        s.push_str("      <ChapterDisplay>\n");
        let name = if c.name.is_empty() {
            (i + 1).to_string()
        } else {
            c.name.clone()
        };
        s.push_str(&format!(
            "        <ChapterString>{}</ChapterString>\n",
            xml_escape(&name)
        ));
        s.push_str("        <ChapterLanguage>und</ChapterLanguage>\n");
        s.push_str("      </ChapterDisplay>\n");
        s.push_str("    </ChapterAtom>\n");
    }
    s.push_str("  </EditionEntry>\n</Chapters>\n");
    s
}

/// Serialize chapters as OGM/simple chapter text.
pub(crate) fn chapters_ogm(chapters: &[Chapter]) -> String {
    let mut s = String::new();
    for (i, c) in chapters.iter().enumerate() {
        let n = i + 1;
        let name = if c.name.is_empty() {
            n.to_string()
        } else {
            escape_controls(&c.name, &[])
        };
        s.push_str(&format!(
            "CHAPTER{n:02}={}\n",
            super::meta_sink::vtt_time(c.time_secs)
        ));
        s.push_str(&format!("CHAPTER{n:02}NAME={name}\n"));
    }
    s
}

fn xml_escape(s: &str) -> String {
    // XML 1.0 forbids C0 controls other than tab / LF / CR.
    escape_controls(s, &['\t', '\n', '\r'])
        .replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
}

// Disc-derived text in a line-oriented or XML file: control chars (and U+FFFE / U+FFFF)
// outside `allow` are written in their `escape_debug()` form, as `Error::DirNameCollision`
// does, instead of raw.
pub(super) fn escape_controls(s: &str, allow: &[char]) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        if (c.is_control() && !allow.contains(&c)) || matches!(c, '\u{FFFE}' | '\u{FFFF}') {
            out.extend(c.escape_debug());
        } else {
            out.push(c);
        }
    }
    out
}

// Replace path-hostile characters (control chars incl. NUL) in a filename component;
// disc-derived text (e.g. STN language codes) is unvalidated.
fn sanitize(s: &str) -> String {
    s.chars()
        .map(|c| match c {
            '/' | '\\' | ':' | '*' | '?' | '"' | '<' | '>' | '|' => '_',
            c if c.is_control() => '_',
            _ => c,
        })
        .collect()
}

// Most bytes of the title in a file name. With the track number, language (at most
// `Lang::CAPACITY` bytes), codec, DELAY tag and extension a name stays under the 255 bytes
// file systems allow.
const BASE_MAX: usize = 170;

// ── The sink ─────────────────────────────────────────────────────────────────

/// One open output track.
struct TrackOut {
    /// Current on-disk path (audio is renamed to embed the delay at finish).
    path: PathBuf,
    w: BufWriter<WritebackFile>,
    kind: TrackKind,
    writer: Box<dyn EsWriter>,
    first_pts_ns: Option<i64>,
}

impl TrackOut {
    // The storage stopped answering: any further call on it can hang for good.
    fn gave_up(&self) -> bool {
        self.w.get_ref().flush_progress().gave_up()
    }

    // End the file: the codec writer's tail, then its times from `zero_ns`, then its flush.
    // After a Stop the bytes go to the OS and the flush is not waited for (`Halted`).
    fn settle(&mut self, zero_ns: i64) -> io::Result<()> {
        self.w.get_mut().finish_writes();
        self.writer.set_zero(zero_ns);
        // A failed tail or sidecar does not cost the track file its times.
        let tail = self.writer.finish(&mut self.w);
        if self.gave_up() {
            return tail.and(Err(crate::error::Error::SyncTimeout.into()));
        }
        let rest = self.settle_times(zero_ns);
        if let (Err(_), Err(later)) = (&tail, &rest)
            && !crate::error::is_halt(later)
        {
            tracing::warn!(target: "mux", error = %later, "demux sink: a track file failed again while it was finished");
        }
        tail.and(rest)
    }

    // The file's times from `zero_ns`, and its flush.
    fn settle_times(&mut self, zero_ns: i64) -> io::Result<()> {
        // A seek writes the buffer out, so `rebase` reads the whole file.
        self.w.stream_position()?;
        self.writer.rebase(&self.path, &mut self.w, zero_ns)?;
        self.w.stream_position()?;
        let w = self.w.get_mut();
        if w.stopped() {
            return Err(crate::error::Error::Halted.into());
        }
        // A committed close is not ended by a Stop; any other flush is.
        if w.flush_progress().is_closing() {
            w.flush()
        } else {
            w.flush_stoppable()
        }
    }
}

/// `demux://` sink: one file per selected track + chapters + delay metadata.
pub struct DemuxSink {
    dir: PathBuf,
    title: DiscTitle,
    opts: DemuxOptions,
    /// Index = track id; `None` for unselected tracks.
    tracks: Vec<Option<TrackOut>>,
    ref_video_track: Option<usize>,
    /// Every VIDEO track index, recorded before the kind filter drops slots.
    video_tracks: std::collections::HashSet<usize>,
    /// Earliest PTS seen on `ref_video_track`, even when that track has no `TrackOut`.
    /// `None` = no reference seen, so no delay is emitted (see `apply_delays`).
    ref_first_pts_ns: Option<i64>,
    timeline: TimelineContinuity,
    finished: bool,
    /// `finish()` ran and failed: a retry must not report success.
    failed: bool,
    /// Frames persisted to a track file (drop gate denominator); filtered-out tracks
    /// are not counted, matching `timeline.dropped_for(persisted_tracks)` in `finish()`.
    frames_mapped: u64,
    /// MPEG-2 multichannel extension tracks (no ES file form), reported once packets arrive.
    excluded: super::ps::UnstoredExtensions,
    /// The mux's flush counters, told each track's bytes at finish.
    flush: Option<crate::io::FlushProgress>,
    /// What the sidecar files share with the mux.
    share: Option<Share>,
}

impl DemuxSink {
    // The sink without a mux's flush counters.
    #[cfg(test)]
    pub(crate) fn create(dir: &Path, title: &DiscTitle, opts: &DemuxOptions) -> io::Result<Self> {
        Self::open(dir, title, opts, None)
    }

    /// Open the sink: make `dir`, and one file per selected track. `flush` is what the
    /// output shares with the mux.
    pub(crate) fn open(
        dir: &Path,
        title: &DiscTitle,
        opts: &DemuxOptions,
        flush: Option<&super::resolve::OutputFlush>,
    ) -> io::Result<Self> {
        let mut made = Vec::new();
        let sink = Self::open_tracks(dir, title, opts, flush, &mut made);
        if sink.is_err() {
            for (path, id) in made {
                // Only a file this open created, and only while the name is still that file.
                if super::pes_output::regular_identity(&path) == Some(id)
                    && let Err(e) = std::fs::remove_file(&path)
                {
                    tracing::warn!(target: "mux", error = %e, "a failed export's new file could not be removed");
                }
            }
        }
        sink
    }

    // `open`, naming in `made` each track file it created.
    fn open_tracks(
        dir: &Path,
        title: &DiscTitle,
        opts: &DemuxOptions,
        flush: Option<&super::resolve::OutputFlush>,
        made: &mut Vec<(PathBuf, (u64, u64))>,
    ) -> io::Result<Self> {
        let mut opts = opts.clone();
        opts.base = crate::labels::truncate_str(&opts.base, BASE_MAX).to_string();
        let opts = &opts;
        std::fs::create_dir_all(dir)?;
        let mut tracks: Vec<Option<TrackOut>> = Vec::with_capacity(title.streams.len());
        let mut ref_video_track = None;
        let mut video_tracks: std::collections::HashSet<usize> = std::collections::HashSet::new();
        let excluded = super::ps::UnstoredExtensions::new(title, "elementary-stream file");

        for (idx, stream) in title.streams.iter().enumerate() {
            let selected = opts
                .selection
                .as_ref()
                .map(|sel| sel.contains(&idx))
                .unwrap_or(true);
            if !selected {
                tracks.push(None);
                continue;
            }

            let (kind, codec, pid, lang) = match stream {
                DiscStream::Video(v) => (TrackKind::Video, v.codec, v.pid, String::new()),
                DiscStream::Audio(a) => (TrackKind::Audio, a.codec, a.pid, a.language.to_string()),
                DiscStream::Subtitle(s) => {
                    (TrackKind::Subtitle, s.codec, s.pid, s.language.to_string())
                }
            };
            // Before the kind filter: the video track drives multi-clip PTS-continuity
            // rebasing and the audio DELAY tag even on `audio://`/`sub://` outputs.
            if kind == TrackKind::Video && ref_video_track.is_none() {
                ref_video_track = Some(idx);
            }
            // Also before the kind filter: the seam-crossing rule differs for a
            // B-frame-reorder track; reading kind from the filtered slot would
            // misclassify a video track on an `audio://`/`sub://` export.
            if kind == TrackKind::Video {
                video_tracks.insert(idx);
            }
            // Kind filter: `audio://` / `sub://` keep only their class.
            if opts.kind_filter.is_some_and(|k| k != kind) {
                tracks.push(None);
                continue;
            }
            // A 13818-3 extension stream is not a decodable ES on its own: left out, reported.
            if excluded.contains(idx) {
                tracks.push(None);
                continue;
            }

            let ext = extension_for(codec);
            let stem = Self::stem_for(opts, idx, pid, &lang, codec);
            let path = dir.join(format!("{stem}.{ext}"));
            let new = std::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&path);
            let mut file = match new {
                Ok(f) => {
                    if let Ok(id) = crate::io::artifact_lock::file_identity_of(&f) {
                        made.push((path.clone(), id));
                    }
                    WritebackFile::new(f)?
                }
                Err(e) if e.kind() == io::ErrorKind::AlreadyExists => WritebackFile::create(&path)?,
                Err(e) => return Err(e),
            };
            if let Some(f) = flush {
                // Own byte counters: the output's count one file. Progress and close are shared.
                file.set_flush_progress(f.progress.for_file());
                file.set_halt(f.halt.clone());
            }

            // VobSub carries a sidecar `.idx`.
            let sidecar = if codec == Codec::DvdSub {
                Some(dir.join(format!("{stem}.idx")))
            } else {
                None
            };
            let codec_private = title.codec_privates.get(idx).and_then(|o| o.as_deref());
            let mut writer = es_writer_for(codec, codec_private, sidecar, &lang);
            if let Some(f) = flush {
                writer.set_share((f.progress.clone(), f.halt.clone()));
            }
            tracks.push(Some(TrackOut {
                path,
                // Multi-GB video ES files get 1 MiB writes; audio and subtitles 64 KiB.
                w: BufWriter::with_capacity(
                    if kind == TrackKind::Video {
                        1 << 20
                    } else {
                        64 << 10
                    },
                    file,
                ),
                kind,
                writer,
                first_pts_ns: None,
            }));
        }

        Ok(Self {
            dir: dir.to_path_buf(),
            title: title.clone(),
            opts: opts.clone(),
            tracks,
            ref_video_track,
            video_tracks,
            ref_first_pts_ns: None,
            timeline: TimelineContinuity::with_clips(&title.clips),
            finished: false,
            failed: false,
            frames_mapped: 0,
            excluded,
            flush: flush.map(|f| f.progress.clone()),
            share: flush.map(|f| (f.progress.clone(), f.halt.clone())),
        })
    }

    // The storage stopped answering: any further call on it can hang for good.
    fn gave_up(&self) -> bool {
        self.share.as_ref().is_some_and(|(p, _)| p.gave_up())
            || self.tracks.iter().flatten().any(TrackOut::gave_up)
    }

    /// Filename stem (without extension) for a track.
    fn stem_for(opts: &DemuxOptions, idx: usize, pid: u16, lang: &str, codec: Codec) -> String {
        match opts.naming {
            Naming::Track => format!("track{idx:02}"),
            Naming::Pid => format!("{} {:04x}", sanitize(&opts.base), pid),
            Naming::Friendly => {
                let mut parts = vec![sanitize(&opts.base), format!("t{idx:02}")];
                // The language is disc bytes too, and got none of the
                // treatment `opts.base` two lines up already had.
                let lang = sanitize(lang);
                if !lang.is_empty() {
                    parts.push(lang);
                }
                parts.push(codec_label(codec).to_string());
                parts.join(" ")
            }
        }
    }

    /// Apply audio delays (rename files) or write the `delays.txt` sidecar.
    fn apply_delays(&mut self) -> io::Result<()> {
        if self.opts.delay_mode == DelayMode::None {
            return Ok(());
        }
        // No reference PTS: omit the delay rather than default to zero. A filename
        // claiming `DELAY 600ms` when the offset is unknown is silently wrong; a
        // missing tag correctly says "no delay information".
        let Some(ref_pts) = self.ref_first_pts_ns else {
            tracing::warn!(
                target: "mux",
                "demux sink: no reference video PTS observed; omitting audio DELAY metadata"
            );
            return Ok(());
        };

        let mut sidecar_lines = String::new();
        // One track that cannot be renamed does not cost the others their delay.
        let mut failed: Option<io::Error> = None;

        for slot in self.tracks.iter_mut() {
            let Some(t) = slot.as_mut() else { continue };
            if t.kind != TrackKind::Audio {
                continue;
            }
            let Some(first) = t.first_pts_ns else {
                continue;
            };
            let ms = delay_ms(first, ref_pts);

            match self.opts.delay_mode {
                DelayMode::Filename => {
                    // Insert the delay token before the extension.
                    let ext = t.path.extension().and_then(|e| e.to_str()).unwrap_or("");
                    let stem = t
                        .path
                        .file_stem()
                        .and_then(|s| s.to_str())
                        .unwrap_or("audio");
                    let new_name = format!("{stem} {}.{ext}", delay_token(ms));
                    let new_path = self.dir.join(new_name);
                    if let Err(e) = std::fs::rename(&t.path, &new_path) {
                        failed.get_or_insert(e);
                        continue;
                    }
                    t.path = new_path;
                }
                DelayMode::Sidecar => {
                    let name = t
                        .path
                        .file_name()
                        .and_then(|s| s.to_str())
                        .unwrap_or("audio");
                    sidecar_lines.push_str(&format!("{name}\t{ms}\n"));
                }
                DelayMode::None => {}
            }
        }

        if self.opts.delay_mode == DelayMode::Sidecar && !sidecar_lines.is_empty() {
            let p = self
                .dir
                .join(format!("{} delays.txt", sanitize(&self.opts.base)));
            if let Err(e) = write_text(&p, &sidecar_lines, self.share.as_ref()) {
                failed.get_or_insert(e);
            }
        }
        failed.map_or(Ok(()), Err)
    }

    fn finish_inner(&mut self) -> io::Result<()> {
        // Same as the MKV muxer's finish: surface unexpected drop volume. Count
        // drops ONLY for persisted tracks (matches the `frames_mapped` denominator;
        // see its doc for why filtered exports must not fold non-persisted drops in).
        let persisted_tracks: Vec<usize> = self
            .tracks
            .iter()
            .enumerate()
            .filter_map(|(i, slot)| slot.as_ref().map(|_| i))
            .collect();
        self.timeline
            .report_damaged(Some(&persisted_tracks), self.flush.as_ref());
        let steady: Vec<usize> = (persisted_tracks.iter().copied())
            .filter(|&i| {
                let t = self.tracks[i].as_ref();
                t.is_some_and(|t| t.kind != TrackKind::Subtitle)
            })
            .collect();
        self.timeline
            .check_drops_of(&persisted_tracks, &steady, self.frames_mapped)?;
        // The zero of every file of this export, as the audio DELAY takes it.
        let zero = self.ref_first_pts_ns.unwrap_or(0);
        let timed = |t: &TrackOut| t.kind == TrackKind::Subtitle && t.first_pts_ns.is_some();
        if self.ref_first_pts_ns.is_none() && self.tracks.iter().flatten().any(timed) {
            tracing::warn!(
                target: "mux",
                "demux sink: no reference video PTS observed; subtitle times are the source's own"
            );
        }
        let pending =
            |t: &TrackOut| t.w.get_ref().flush_progress().bytes_total() + t.w.buffer().len() as u64;
        let total: u64 = self.tracks.iter().flatten().map(pending).sum();
        if let Some(f) = &self.flush {
            f.note_total(total);
        }
        // A Stop ends the wait for one slow file; the others are still settled and named.
        let mut stopped: Option<io::Error> = None;
        // One file that fails does not leave the others unsettled; the first failure is returned.
        let mut failed: Option<io::Error> = None;
        let mut done = 0u64;
        for t in self.tracks.iter_mut().flatten() {
            if t.gave_up() {
                break;
            }
            if let Err(e) = t.settle(zero) {
                if crate::error::is_halt(&e) {
                    stopped.get_or_insert(e);
                    continue;
                }
                tracing::warn!(target: "mux", error = %e, "demux sink: a track file could not be finished");
                if stopped.is_none() {
                    failed.get_or_insert(e);
                }
                continue;
            }
            done += t.w.get_ref().flush_progress().bytes_total();
            // After a Stop nothing was waited for, so nothing is known durable.
            if let Some(f) = self
                .flush
                .as_ref()
                .filter(|_| stopped.is_none() && failed.is_none())
            {
                f.note_total(done);
                f.durable_at_least(done);
            }
        }
        if let Some(f) = &self.flush {
            f.add_lost(self.tracks.iter().flatten().map(|t| t.writer.lost()).sum());
        }
        if self.gave_up() {
            return Err(failed
                .or(stopped)
                .unwrap_or_else(|| crate::error::Error::SyncTimeout.into()));
        }
        let delays = self.apply_delays();
        let chapters = self.write_chapters(zero);
        let named = delays.and(chapters);
        if let Some(e) = failed {
            if let Err(later) = named {
                tracing::warn!(
                    target: "mux",
                    error = %later,
                    "demux sink: delays or chapters could not be written either"
                );
            }
            return Err(e);
        }
        let Some(stop) = stopped else {
            return named;
        };
        // A halt here only ended the wait: the bytes are written.
        if let Err(e) = named
            && !crate::error::is_halt(&e)
        {
            tracing::warn!(
                target: "mux",
                error = %e,
                "demux sink: delays or chapters could not be written after the Stop"
            );
        }
        Err(stop)
    }

    /// Write the chapter file(s).
    fn write_chapters(&self, zero_ns: i64) -> io::Result<()> {
        if !self.opts.export_chapters || self.title.chapters.is_empty() {
            return Ok(());
        }
        // Under a seam plan `zero_ns` is a title time, as chapter times are. Without one it is on
        // the source's own clock and says nothing about them.
        let zero = if self.timeline.seams.is_some() {
            zero_ns as f64 / 1e9
        } else {
            0.0
        };
        let chapters: Vec<Chapter> = (self.title.chapters.iter())
            .map(|c| Chapter {
                time_secs: (c.time_secs - zero).max(0.0),
                ..c.clone()
            })
            .collect();
        let base = sanitize(&self.opts.base);
        let write = |ext: &str, text: String| {
            let path = self.dir.join(format!("{base} chapters.{ext}"));
            write_text(&path, &text, self.share.as_ref())
        };
        // Both formats are written before the first failure is returned.
        let mut xml = Ok(());
        if matches!(self.opts.chapters_fmt, ChaptersFmt::Xml | ChaptersFmt::Both) {
            xml = write("xml", chapters_xml(&chapters));
        }
        let mut ogm = Ok(());
        if matches!(self.opts.chapters_fmt, ChaptersFmt::Ogm | ChaptersFmt::Both) {
            ogm = write("txt", chapters_ogm(&chapters));
        }
        xml.and(ogm)
    }
}

impl Drop for DemuxSink {
    // Closing may hang after a give-up or a Stop: all files close on one thread, in one wait.
    fn drop(&mut self) {
        let stop = self.share.as_ref().is_some_and(|(_, h)| h.is_cancelled());
        if stop || self.gave_up() {
            let tracks = std::mem::take(&mut self.tracks);
            crate::io::bounded::close_aside(move || drop(tracks));
        }
    }
}

impl PesSink for DemuxSink {
    fn undelivered_streams(&self) -> Vec<usize> {
        let mut out = self.excluded.seen();
        out.extend(
            self.tracks
                .iter()
                .enumerate()
                .filter(|(_, t)| t.as_ref().is_some_and(|t| t.writer.unframed()))
                .map(|(i, _)| i),
        );
        // A sound or video track the clip marks emptied; an empty subtitle file is a normal result.
        if self.finished {
            let emptied = |i: usize, t: &TrackOut| {
                t.kind != TrackKind::Subtitle
                    && t.first_pts_ns.is_none()
                    && self.timeline.dropped_for(&[i]) > 0
            };
            out.extend(
                (self.tracks.iter().enumerate())
                    .filter(|&(i, t)| t.as_ref().is_some_and(|t| emptied(i, t)))
                    .map(|(i, _)| i),
            );
        }
        out.sort_unstable();
        out.dedup();
        out
    }

    fn set_codec_private(&mut self, track: usize, data: &[u8]) -> io::Result<bool> {
        Ok(self
            .tracks
            .get_mut(track)
            .and_then(Option::as_mut)
            .is_some_and(|t| t.writer.set_codec_private(data)))
    }

    fn write(&mut self, frame: &PesFrame) -> io::Result<()> {
        if self.excluded.drop_frame(frame.track) {
            return Ok(());
        }
        // Use the dynamically-resolved video reference, not literal stream index 0:
        // an M2TS/PMT title can list audio before video, so a non-video epoch
        // driver would ratchet the frontier on sparse/lagging PTS.
        let drives = Some(frame.track) == self.ref_video_track;
        // Keyed on track kind, not on driving epochs: a Dolby Vision enhancement
        // layer doesn't drive epochs but carries B-frame reorder, which is what
        // the seam-crossing rule keys on.
        let is_video = self.video_tracks.contains(&frame.track);
        // A dependent view is never flagged a keyframe; its anchors are its entry points.
        let dependent = matches!(self.title.streams.get(frame.track), Some(DiscStream::Video(v)) if v.is_mvc_dependent());
        // See `MkvMuxer::write_frame`: `None` is material outside the
        // playlist's clip marks and is dropped rather than emitted.
        let Some(pts) = self.timeline.map_picture(
            frame.pts,
            drives,
            frame.track,
            is_video,
            frame.source.map(|s| s.byte),
            is_video.then_some(crate::mux::timeline::SeamPic {
                keyframe: frame.keyframe || (dependent && super::resync::mvc_anchor(&frame.data)),
                coding: frame.coding,
            }),
        ) else {
            return Ok(());
        };
        // A picture left out is not a delay reference.
        let mut written = true;
        if let Some(Some(t)) = self.tracks.get_mut(frame.track) {
            // Denominator = persisted frames only. A kind-filtered frame (video
            // in an `audio://` export) maps but writes no file; counting it masks
            // a seam plan that dropped every *persisted* frame → zero-byte exit 0.
            self.frames_mapped = self.frames_mapped.saturating_add(1);
            // A Stop ends the wait for room, not the write: every track is still settled.
            t.w.get_mut().finish_writes();
            written = t.writer.write_frame(&mut t.w, frame, pts)? > 0 || frame.data.is_empty();
            // An audio unit left out does not start the file.
            if written || t.kind != TrackKind::Audio {
                t.first_pts_ns.get_or_insert(pts);
            }
        }
        if drives && written {
            // Delay reference: kept here, not in `TrackOut`, so the `audio://` kind filter
            // cannot drop it. Earliest, not first: leading pictures decode after the one
            // they precede.
            self.ref_first_pts_ns = Some(self.ref_first_pts_ns.map_or(pts, |p| p.min(pts)));
        }
        Ok(())
    }

    fn finish(&mut self) -> io::Result<()> {
        if self.finished {
            return match self.failed {
                true => Err(crate::error::Error::StreamClosed.into()),
                false => Ok(()),
            };
        }
        self.finished = true;
        // Not re-run on retry: DELAY files would be renamed twice.
        let r = self.finish_inner();
        self.failed = r.is_err();
        r
    }

    fn info(&self) -> &DiscTitle {
        &self.title
    }
}

#[cfg(test)]
#[path = "demux_sink_tests.rs"]
mod tests;
