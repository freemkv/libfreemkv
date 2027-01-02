//! Elementary stream codec parsers.
//!
//! Each parser takes PES packets and produces frames suitable for MKV muxing.
//! Responsibilities:
//! - Find frame boundaries
//! - Extract codec initialization data (SPS/PPS, etc.)
//! - Determine keyframe status
//! - Convert PTS from 90kHz to nanoseconds

/// AC-3 / E-AC-3 (Dolby Digital / Digital Plus) elementary-stream parser.
pub mod ac3;

pub mod adts;
mod audio_frames;
/// Codec-agnostic per-picture coding carrier (`PictureInfo` + accessors).
pub mod coding;
pub mod crc;
/// Which pictures decode from the pictures the output holds (start, join, gap).
pub(crate) mod decodable;
/// What a whole Dolby Digital (Plus) access unit says of itself.
pub mod dolby;
pub(crate) mod dropgate;
/// DTS / DTS-HD elementary-stream parser.
pub mod dts;
/// What the core header of a DTS access unit says of itself.
pub mod dts_core;
/// DVD bitmap subtitle (VobSub) parser.
pub mod dvdsub;

pub mod flac;
/// H.264 (AVC) Annex-B elementary-stream parser.
pub mod h264;
/// HEVC (H.265) Annex-B elementary-stream parser.
pub mod hevc;
/// BD/DVD LPCM (Linear PCM) audio parser.
pub mod lpcm;
/// MPEG-2 Video elementary-stream parser.
pub mod mpeg2;

pub mod mp2_channels;
pub mod mpegaudio;
/// HDMV PGS (Presentation Graphics Stream) subtitle parser.
pub mod pgs;

/// One accumulation buffer for parsers that assemble access units across PES
/// packets, so a unit's timestamp and its source offset always come from the
/// packet that carried its first byte -- and from the SAME packet.
pub(crate) mod pesbuf;
/// Display-order PTS reconstruction for sparse-PTS program-stream video.
pub(crate) mod reorder;
/// Shared MPEG/Annex-B start-code scanning helpers.
pub mod startcode;
/// Dolby TrueHD / Atmos elementary-stream parser.
pub mod truehd;
/// VC-1 (SMPTE 421M) elementary-stream parser.
pub mod vc1;

pub use coding::{FieldOrder, Hdr10Metadata, PictureInfo};

use crate::Packet;
use titles::Codec;

/// A single frame ready for MKV muxing.
#[derive(Default)]
pub struct AccessUnit {
    /// Presentation timestamp in nanoseconds.
    pub pts_ns: i64,
    /// Whether this is a keyframe (used for cue points).
    pub keyframe: bool,
    /// This frame is the FIRST coded picture after a concealed/lost gap: its data begins after
    /// packets the demuxer never received (a continuity break, a blanked damaged unit, or a
    /// join). Inter-coded video frames carrying this flag
    /// reference data that is gone, so a [`ResyncGate`](crate::resync::ResyncGate) arms here and drops forward
    /// to the next keyframe. Default `false`; only ever set on the degraded/conceal path.
    pub discontinuity: bool,
    /// Frame data (elementary stream bytes).
    pub data: Vec<u8>,
    /// Duration in nanoseconds, where the parser can tell one: the MKV muxer then writes a
    /// `BlockDuration`. A complete visible PGS set has `None` (the next set ends it), a clear 0,
    /// and a set whose END never came the time to the next set or a fallback.
    pub duration_ns: Option<u64>,
    /// Per-picture coding info from the video parsers (MPEG-2 fully; H.264/HEVC/VC-1
    /// coding type only), forwarded onto [`crate::Frame::coding`].
    pub coding: Option<PictureInfo>,
    /// Source position of this frame's first byte, carried from the demux seam
    /// (where each PES is stamped) through the parser. `None` for synthetic
    /// sources / parsers that don't track it. Forwarded onto
    /// [`crate::Frame::source`].
    pub source: Option<crate::SourcePos>,
}

/// Largest parameter set repeated in front of every keyframe. Real ones are under 1 KiB;
/// repeating a multi-MiB one would multiply a hostile stream thousands of times.
const MAX_REASSERT_BYTES: usize = 4 * 1024;

/// The part of a parameter set worth keeping: one byte more than a 16-bit length can carry, so a
/// longer one is still refused for codecPrivate and never equals the set it was cut from.
fn kept_set(nal: &[u8]) -> Vec<u8> {
    nal[..nal.len().min(0x1_0000)].to_vec()
}

/// Most bytes of parameter sets that may be repeated ahead of the stream's own bytes.
const MAX_REASSERT_CREDIT: usize = 64 * 1024;

/// Bytes of parameter sets that may still be repeated at keyframes: refilled by the stream's own
/// bytes, so crafted tiny keyframes cannot multiply it. Real pictures never use it up.
pub struct ReassertCredit {
    left: usize,
    warned: bool,
}

impl Default for ReassertCredit {
    fn default() -> Self {
        Self {
            left: MAX_REASSERT_CREDIT,
            warned: false,
        }
    }
}

impl ReassertCredit {
    /// Count `bytes` of the stream's own.
    pub fn refill(&mut self, bytes: usize) {
        self.left = self.left.saturating_add(bytes).min(MAX_REASSERT_CREDIT);
    }

    /// The active parameter sets to repeat at one keyframe: those of `sets` that are not too
    /// large, or none when the credit does not cover them together.
    pub(crate) fn take_all<'a, const N: usize>(
        &mut self,
        sets: [Option<&'a [u8]>; N],
    ) -> [Option<&'a [u8]>; N] {
        let sets = sets.map(|s| s.filter(|s| s.len() <= MAX_REASSERT_BYTES));
        if self.take(sets.iter().flatten().map(|s| s.len()).sum()) {
            sets
        } else {
            [None; N]
        }
    }

    /// Whether the credit covers `bytes` more, which are then taken from it.
    pub fn take(&mut self, bytes: usize) -> bool {
        let Some(left) = self.left.checked_sub(bytes) else {
            if !std::mem::replace(&mut self.warned, true) {
                tracing::warn!(target: "packetizer", bytes, "keyframes smaller than their parameter sets: the sets are not repeated at each one");
            }
            return false;
        };
        self.left = left;
        true
    }
}

/// The body that a parameter set id stands for now.
struct ActiveSet {
    /// `None` when the id cannot be read or is out of range: one such set is kept.
    id: Option<u32>,
    body: Vec<u8>,
    /// It goes in-band with the access unit in work.
    in_band: bool,
}

/// One kind of parameter set of a video stream: the H.264 or HEVC SPS, PPS or VPS, or the VC-1
/// sequence or entry-point headers.
#[derive(Default)]
pub(crate) struct ParamSet {
    /// First-seen body: it seeds the MKV codecPrivate, which a player re-applies at every
    /// keyframe, so a later body that differs must go in-band.
    first: Option<Vec<u8>>,
    /// The active body of each id, repeated in-band at every keyframe that does not carry it.
    active: Vec<ActiveSet>,
    /// Which of `active` came last.
    last: usize,
    /// Whether `first` can seed codecPrivate.
    first_ok: bool,
}

impl ParamSet {
    /// The set that came last.
    pub fn cur(&self) -> Option<&[u8]> {
        self.active.get(self.last).map(|s| s.body.as_slice())
    }

    /// Take in `nal`; true when it must go in-band, as the decoder does not have it. Decided
    /// against the ACTIVE body of its id, not the codecPrivate one, so a switch back to the
    /// first-seen body is still told to the decoder. `id` is asked only for a new body.
    pub fn handle(
        &mut self,
        codec: &'static str,
        nal: &[u8],
        id: fn(&[u8]) -> Option<u32>,
        usable: fn(&[u8]) -> bool,
        warned: &mut bool,
    ) -> bool {
        if let Some(at) = self.active.iter().position(|s| s.body == nal) {
            self.last = at;
            return false;
        }
        let is_first = self.first.is_none();
        // A first set that cannot be used gives way to the first one that can.
        if is_first || !self.first_ok {
            let ok = usable(nal);
            if is_first || ok {
                self.first = Some(kept_set(nal)); // seeds codecPrivate
                self.first_ok = ok;
            }
        }
        let oversized = nal.len() > MAX_REASSERT_BYTES;
        if oversized {
            let bytes = nal.len();
            // A warning the first time, debug after that, so a hostile stream cannot flood the log.
            if std::mem::replace(warned, true) {
                tracing::debug!(target: "packetizer", codec, bytes, "oversized parameter set: not repeated at keyframes");
            } else {
                tracing::warn!(target: "packetizer", codec, bytes, "oversized parameter set: not repeated at keyframes");
            }
        }
        // Strip the seeding occurrence: the decoder gets it from codecPrivate. An oversized first
        // set is not re-asserted later, so it goes out once here.
        let in_band = !is_first || oversized;
        let set = ActiveSet {
            id: id(nal),
            body: kept_set(nal),
            in_band,
        };
        let same_id = self.active.iter().position(|s| s.id == set.id);
        self.last = same_id.unwrap_or(self.active.len());
        match self.active.get_mut(self.last) {
            Some(old) => *old = set,
            None => self.active.push(set),
        }
        in_band
    }

    // The sets a keyframe repeats: those that do not go in-band with it anyway.
    fn repeated(&self) -> impl Iterator<Item = &[u8]> {
        let sets = self
            .active
            .iter()
            .filter(|s| !s.in_band && s.body.len() <= MAX_REASSERT_BYTES);
        sets.map(|s| s.body.as_slice())
    }
}

/// Append `nal` to `out` as a 4-byte big-endian length prefix + body. A NAL
/// longer than `u32::MAX` can't be length-prefixed in the 4-byte field, so it
/// is skipped rather than mis-framed. Unreachable in practice (no AU > 4 GiB).
#[inline]
pub(crate) fn push_length_prefixed(out: &mut Vec<u8>, nal: &[u8]) {
    let Ok(len) = u32::try_from(nal.len()) else {
        return;
    };
    out.extend_from_slice(&len.to_be_bytes());
    out.extend_from_slice(nal);
}

/// Append a parameter set to an avcC / hvcC record: a 16-bit big-endian length, then the body
/// (at most 0xFFFF bytes, which the callers check).
pub(crate) fn push_u16_prefixed(out: &mut Vec<u8>, nal: &[u8]) {
    out.extend_from_slice(&(nal.len() as u16).to_be_bytes());
    out.extend_from_slice(nal);
}

/// Bytes reserved at the front of every assembled access unit so [`lead_with_param_sets`] can
/// splice in without reallocating: the sets are typically well under 1 KiB on BD/UHD streams.
/// Oversized sets just reallocate once.
pub(crate) const PARAM_REASSERT_HEADROOM: usize = 1024;

// Per-thread count of keyframe re-asserts that had to reallocate. Test-only:
// proves the splice stays in-place rather than reasoning about it. See
// `keyframe_param_reassert_does_not_reallocate_the_frame`.
#[cfg(test)]
thread_local! {
    pub(crate) static PARAM_REASSERT_REALLOCS: std::cell::Cell<usize> =
        const { std::cell::Cell::new(0) };
}

/// Put parameter sets in front of an access unit, in the order of `sets`: for each kind what
/// the unit redefined in-band, then with `repeat` the active body of every other id, if `credit`
/// covers them all. The order matters: a PPS is parsed against the SPS before it.
pub(crate) fn lead_with_param_sets<const N: usize>(
    frame_data: &mut Vec<u8>,
    sets: [(&[u8], &mut ParamSet); N],
    repeat: bool,
    credit: &mut ReassertCredit,
) {
    let bytes = |set: &ParamSet| set.repeated().map(<[u8]>::len).sum::<usize>();
    let repeat = repeat && credit.take(sets.iter().map(|(_, set)| bytes(set)).sum());
    let mut prefix = Vec::new();
    for (inband, set) in sets {
        prefix.extend_from_slice(inband);
        if repeat {
            set.repeated()
                .for_each(|s| push_length_prefixed(&mut prefix, s));
        }
        if !inband.is_empty() {
            set.active.iter_mut().for_each(|s| s.in_band = false);
        }
    }
    if !prefix.is_empty() {
        // Spliced in place, sized via PARAM_REASSERT_HEADROOM: a second whole-frame alloc+copy
        // per keyframe would cost 14-28 GB over the ~7,200 keyframes of a 2h UHD title.
        #[cfg(test)]
        let cap_before = frame_data.capacity();
        insert_front(frame_data, &prefix);
        #[cfg(test)]
        if frame_data.capacity() != cap_before {
            PARAM_REASSERT_REALLOCS.with(|c| c.set(c.get() + 1));
        }
    }
}

/// Put `prefix` in front of `data`, which moves back in blocks by way of the stack: musl moves
/// overlapping data backwards eight bytes at a time, 2% to 4% of a Blu-ray rip.
fn insert_front(data: &mut Vec<u8>, prefix: &[u8]) {
    let mut block = [0; 4096];
    let (mut end, by) = (data.len(), prefix.len());
    data.resize(end + by, 0);
    while end > 0 {
        let start = end.saturating_sub(block.len());
        let held = &mut block[..end - start];
        held.copy_from_slice(&data[start..end]);
        data[start + by..end + by].copy_from_slice(held);
        end = start;
    }
    data[..by].copy_from_slice(prefix);
}

/// The PTS of a frame: its own, else the last one again. Time 0 would read as a jump back to
/// the start of the title. 0 only before any timestamp was seen.
pub(crate) fn pts_or_last(explicit: Option<i64>, last: &mut Option<i64>) -> i64 {
    if explicit.is_none() && last.is_some() {
        tracing::debug!(target: "packetizer", "a frame without a timestamp repeats the last one");
    }
    let pts = explicit.or(*last);
    *last = pts;
    pts.unwrap_or(0)
}

/// Convert 90kHz PTS to nanoseconds (round to nearest).
pub fn pts_to_ns(pts: i64) -> i64 {
    // pts * 1_000_000_000 / 90_000 = pts * 100_000 / 9
    // Add half-divisor for rounding: (pts * 100_000 + 4) / 9
    (pts * 100_000 + 4) / 9
}

/// Convert nanoseconds to 90 kHz ticks, rounding to nearest (half up, also below 0):
/// it gives back exactly what
/// [`pts_to_ns`] was given. Times near the ends of `i64` saturate.
pub fn ns_to_ticks(ns: i64) -> i64 {
    // |ns − p·100 000/9| ≤ 0.5 for a pts_to_ns value, a tick error ≤ 4.5·10⁻⁵ < 0.5.
    ns.saturating_mul(9)
        .saturating_add(50_000)
        .div_euclid(100_000)
}

/// Trait for codec-specific elementary stream parsers.
pub trait CodecParser: Send {
    /// Parse a PES packet into zero or more frames.
    /// Most codecs: one PES = one frame.
    /// Some (TrueHD): multiple access units per PES.
    fn parse(&mut self, pes: &Packet) -> Vec<AccessUnit>;

    /// [`parse`](Self::parse) for a PES the caller gives up, appending its frames to `out`
    /// (a list the caller reuses). Parsers whose frame is the PES payload override it to
    /// move the payload rather than copy it. Same frames as `parse`.
    fn parse_into(&mut self, pes: Packet, out: &mut Vec<AccessUnit>) {
        out.extend(self.parse(&pes));
    }

    /// [`flush`](Self::flush), appending to `out`.
    fn flush_into(&mut self, out: &mut Vec<AccessUnit>) {
        out.extend(self.flush());
    }

    /// Drain any access unit still buffered after the last PES.
    ///
    /// Parsers that buffer across PES boundaries to assemble a complete
    /// access unit (e.g. DTS-HD, whose extension substreams arrive in
    /// separate PES packets) hold the final unit until they can prove it's
    /// complete. At end-of-stream there is no following packet to prove it,
    /// so the demuxer calls `flush()` once after the last PES to emit it.
    /// Default: nothing buffered, no tail.
    fn flush(&mut self) -> Vec<AccessUnit> {
        Vec::new()
    }

    /// Get codec initialization data (e.g., SPS+PPS for H.264).
    /// Returns None until enough data has been seen. Default: the codec has none.
    fn codec_private(&self) -> Option<Vec<u8>> {
        None
    }

    /// Frames whose in-band config differs from the kept first config.
    fn config_changes(&self) -> u64 {
        0
    }

    /// Access units, pictures or display sets this parser left out, or kept only in part,
    /// because of damage or because the track cannot carry them. A unit cut by the start or end
    /// of a stream, or by a join, is not one.
    fn lost_units(&self) -> u64 {
        0
    }
}

/// `parse` for a parser whose real work is its owned `parse_into`: on a copy of `pes`.
pub(crate) fn parse_cloned(parser: &mut impl CodecParser, pes: &Packet) -> Vec<AccessUnit> {
    let mut out = Vec::new();
    parser.parse_into(pes.clone(), &mut out);
    out
}

/// Passthrough parser — treats each PES as one frame, no parsing.
///
/// Used for Opus and other codecs with no parser of their own, whose PES boundaries are frame
/// boundaries. Video codecs must NOT use its all-keyframe form — see `parser_for_codec`.
struct PassthroughParser {
    keyframe: bool,
    /// PTS (ns) of the last frame: a PES without a timestamp repeats it.
    last_pts_ns: Option<i64>,
}

impl PassthroughParser {
    /// Create a passthrough parser. Pass `true` for codecs where every PES is
    /// independently decodable (audio / subtitle keyframes), `false` for the
    /// video fallback where no frame-boundary or keyframe detection occurs.
    pub fn new(always_keyframe: bool) -> Self {
        Self {
            keyframe: always_keyframe,
            last_pts_ns: None,
        }
    }
}

impl CodecParser for PassthroughParser {
    fn parse(&mut self, pes: &Packet) -> Vec<AccessUnit> {
        parse_cloned(self, pes)
    }

    fn parse_into(&mut self, pes: Packet, out: &mut Vec<AccessUnit>) {
        let pts_ns = pts_or_last(pes.pts.or(pes.dts).map(pts_to_ns), &mut self.last_pts_ns);
        // Passthrough emits exactly one frame per PES with no cross-PES buffering,
        // so the PES's discontinuity maps directly onto this frame. (Buffering
        // parsers must instead defer the flag to the next emitted frame.)
        out.push(AccessUnit {
            source: pesbuf::PesFacts::of(&pes).source,
            pts_ns,
            keyframe: self.keyframe,
            discontinuity: pes.discontinuity,
            data: pes.data,
            ..AccessUnit::default()
        });
    }

    fn codec_private(&self) -> Option<Vec<u8>> {
        None
    }
}

/// Create the appropriate parser for a codec, with optional codec private
/// data.
///
/// For DvdSub, `codec_data` should be the pre-formatted VobSub .idx palette
/// header. `is_dvd_ps` selects the DVD program-stream variant where it
/// matters: DVD LPCM arrives with its private sub-header already stripped by
/// the `PsDemuxer`, so the LPCM parser must NOT strip the 4-byte BD LPCM
/// header again (that would drop one PCM sample pair per PES → progressive
/// drift).
pub fn parser_for_codec(
    codec: Codec,
    codec_data: Option<Vec<u8>>,
    is_dvd_ps: bool,
) -> Box<dyn CodecParser> {
    match codec {
        // `is_dvd_ps` marks a program-stream source (DVD VOB / HD-DVD EVO), whose
        // video is timestamped only at GOP granularity: H.264/HEVC/VC-1 reconstruct
        // a display-order PTS per frame there; on BD/UHD (per-frame PTS) they don't.
        Codec::H264 => Box::new(h264::H264Parser::new().with_ps_reorder(is_dvd_ps)),
        Codec::Hevc => Box::new(hevc::HevcParser::new().with_ps_reorder(is_dvd_ps)),
        // 11172-2 is the 13818-2 syntax without extension start codes (mpg-output-design v5
        // §4 step 1), so MPEG-1 video is framed per picture by the same parser.
        Codec::Mpeg2 | Codec::Mpeg1 => Box::new(mpeg2::Mpeg2Parser::new()),
        Codec::Vc1 => Box::new(vc1::Vc1Parser::new().with_ps_reorder(is_dvd_ps)),
        Codec::Ac3 | Codec::Ac3Plus => Box::new(ac3::Ac3Parser::new()),
        Codec::Flac => Box::new(flac::FlacParser::new()),
        Codec::Mp2 | Codec::Mp3 => Box::new(mpegaudio::MpegAudioParser::new()),
        Codec::Aac => Box::new(adts::AdtsParser::new()),
        Codec::DtsHdMa | Codec::DtsHdHr | Codec::Dts => Box::new(dts::DtsParser::new()),
        Codec::TrueHd => Box::new(truehd::TrueHdParser::new()),
        Codec::Pgs => Box::new(pgs::PgsParser::new()),
        Codec::Lpcm if is_dvd_ps => Box::new(lpcm::LpcmParser::new_dvd()),
        Codec::Lpcm => Box::new(lpcm::LpcmParser::new()),
        Codec::DvdSub => Box::new(dvdsub::DvdSubParser::new(codec_data)),
        // Video with no dedicated parser (AV1 is real, just unparsed): a multi-AU PES
        // becomes one oversized block. Non-keyframe passthrough, not all-keyframe (that
        // would explode Cues density); warn that framing is approximate.
        Codec::Av1 => {
            tracing::warn!(
                target: "packetizer",
                "no dedicated parser for video codec {codec:?}; using non-keyframe passthrough (frame boundaries/keyframes not detected)"
            );
            Box::new(PassthroughParser::new(false))
        }
        // Opus: PES = frame. Text subtitles and unknown codecs: the keyframe flag is irrelevant.
        Codec::Opus | Codec::Srt | Codec::Ssa | Codec::Unknown(_) => {
            Box::new(PassthroughParser::new(true))
        }
    }
}

/// Parser for a DVD MPEG-2 multichannel extension track
/// ([`titles::AudioStream::is_mp2_extension`]): one frame per PES, whole. Its payload is
/// ISO/IEC 13818-3 `ext_frame()`s ("ext_syncword - A 12 bit string '0111 1111 1111'",
/// §2.5.2.10), not Layer II frames, so the Layer II parser would split it at false syncs.
pub fn parser_for_mp2_extension() -> Box<dyn CodecParser> {
    Box::new(PassthroughParser::new(true))
}

/// Build the codec parser for a Blu-ray 3D **MVC dependent (right-eye)** video
/// stream. Same codec space as the base view (H.264), but in param-set
/// passthrough mode so each emitted frame is a self-contained dependent access
/// unit for a Matroska `BlockAdditional`. Non-H.264 (unexpected) falls back to
/// the ordinary parser.
pub fn parser_for_mvc_dependent(codec: Codec, is_dvd_ps: bool) -> Box<dyn CodecParser> {
    match codec {
        Codec::H264 => Box::new(
            h264::H264Parser::new()
                .with_ps_reorder(is_dvd_ps)
                .with_mvc_passthrough(true),
        ),
        _ => parser_for_codec(codec, None, is_dvd_ps),
    }
}

#[cfg(test)]
#[path = "mod_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "mod_provenance_guard_tests.rs"]
mod provenance_guard;
