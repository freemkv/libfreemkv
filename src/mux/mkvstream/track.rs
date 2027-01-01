//! TrackEntry parsing, the TrackNumber table, PIDs, language and codec-id helpers.

use super::block::block_vint;
use super::content_encoding::{
    CONTENT_ENCODINGS, Decode, Encodings, decode_content, parse_content_encodings,
};
use super::ebml_read::{
    MAX_CODEC_PRIVATE, MAX_STRING_LEN, checked_size, read_float_bounded, read_header_text,
    read_string_bounded, read_uint_bounded, read_uint_or, skip_bytes,
};
use super::pcm_infer::{PcmIn, PcmInfer};
use super::probe::{MkvProbeTrack, MkvTrackKind, parse_freemkv_version};
use super::video::{
    VideoMeta, color_space_from_primaries, dolby_vision_bl, frame_rate_from_ns, hdr_from_transfer,
    mapping_kind, parse_video,
};
use crate::disc::*;
use crate::mux::ebml;
use std::io::{self, Read};

// Normalize ISO 639-1 / 639-2/B / 639-2/T / BCP-47 tags to lowercase ISO 639-2/T
// so `"de"`, `"de-DE"`, `"ger"`, and `"deu"` all match identically. A code more specific
// than its general language (`"yue"`) stays itself.
pub(super) fn canonical_audio_lang(raw: &str) -> String {
    let trimmed = raw
        .trim()
        .split(['-', '_'])
        .next()
        .unwrap_or("")
        .to_ascii_lowercase();
    if trimmed.is_empty() || trimmed == "und" {
        return String::new();
    }
    let iso = crate::labels::vocab::iso639_1_to_iso639_2(&trimmed).unwrap_or(&trimmed);
    if crate::labels::is_specific_language(iso) {
        return iso.to_string();
    }
    // The table label matching uses, so both agree on what is one language.
    crate::labels::iso639_b_to_t(iso).unwrap_or(iso).to_string()
}

/// Largest valid 13-bit MPEG-TS PID.
const MAX_TS_PID: u32 = 0x1FFF;

// Most TrackEntry elements accepted from one (untrusted) file, all its Tracks elements together.
pub(super) const MAX_TRACK_ENTRIES: usize = 512;

// TrackEntry LanguageBCP47 (RFC 9559 5.1.4.1.20); when present, Language is ignored.
pub(super) const LANGUAGE_BCP47: u32 = 0x22_B59D;

// A stream whose TrackNumber has no PID of its own; `assign_free_pids` gives it one.
const UNASSIGNED_PID: u16 = 0;

// Map an MKV track number to a synthetic BD-TS PID: track 1 -> video PID (0x1011); others ->
// 0x1100+(tnum-2). A number past the 13-bit space gets `UNASSIGNED_PID`; 0 is rejected.
pub(super) fn ts_pid_for_track(tnum: u16) -> io::Result<u16> {
    // MKV track numbers are 1-based; 0 is invalid (and would underflow the
    // `tnum - 2` below).
    if tnum == 0 {
        return Err(crate::error::Error::MkvSourceInvalid.into());
    }
    let pid: u32 = if tnum == 1 {
        0x1011
    } else {
        0x1100u32 + (tnum as u32 - 2)
    };
    Ok(if pid > MAX_TS_PID {
        UNASSIGNED_PID
    } else {
        pid as u16
    })
}

// Give every stream without a PID the lowest free one of the audio/subtitle range.
pub(super) fn assign_free_pids(streams: &mut [crate::disc::Stream]) {
    use crate::disc::Stream;
    fn pid(s: &mut Stream) -> &mut u16 {
        match s {
            Stream::Video(v) => &mut v.pid,
            Stream::Audio(a) => &mut a.pid,
            Stream::Subtitle(t) => &mut t.pid,
        }
    }
    let mut used: Vec<u16> = streams.iter_mut().map(|s| *pid(s)).collect();
    for s in streams {
        let p = pid(s);
        if *p == UNASSIGNED_PID
            && let Some(free) = (0x1100..0x1FFFu16).find(|c| !used.contains(c))
        {
            *p = free;
            used.push(free);
        }
    }
}

// One decoded TrackEntry. `stream` is `None` for a TrackType this crate does not carry, in
// which case the TrackNumber gets no stream index at all.
pub(super) struct ParsedTrack {
    pub(super) stream: Option<crate::disc::Stream>,
    pub(super) number: u16,
    pub(super) codec_private: Option<Vec<u8>>,
    pub(super) default_duration_ns: Option<u64>,
    pub(super) timing: crate::pes::TrackTiming,
    pub(super) pcm: Option<PcmIn>,
    pub(super) pcm_infer: Option<PcmInfer>,
    pub(super) probe: MkvProbeTrack,
    // What a remux carries on beside the stream itself.
    pub(super) declared: DeclaredTrack,
    // A TrackEntry with no Channels element.
    pub(super) channels_unstated: bool,
    // ContentEncodings to undo on each frame.
    pub(super) decode: Vec<Decode>,
    // Encrypted / unsupported compression: carried as no stream, its blocks counted.
    pub(super) undecodable: bool,
}

// `A_DTS` is the whole DTS family; this crate names a DTS-HD track by its generated brand, any
// other name reads as DTS until `resolve_dts_variants` sees a frame. A regional variant in
// brackets may come first. The flag marks the secondary track, DTS Express.
fn dts_codec_from_name(name: &str) -> (Codec, bool) {
    let name = name
        .strip_prefix('(')
        .and_then(|r| r.split_once(") "))
        .map_or(name, |(_, rest)| rest);
    [
        (Codec::DtsHdMa, false),
        (Codec::DtsHdHr, false),
        (Codec::DtsHdHr, true),
    ]
    .into_iter()
    .find(|(c, secondary)| {
        let brand = crate::labels::generate_audio_label(c, &AudioChannels::Unknown, *secondary);
        name.strip_prefix(&*brand)
            .is_some_and(|rest| rest.is_empty() || rest.starts_with(' '))
    })
    .unwrap_or((Codec::Dts, false))
}

// `V_MS/VFW/FOURCC` carries any VFW codec; a BITMAPINFOHEADER whose `biCompression`
// names a non-VC-1 FourCC (DivX, XviD, ...) is not ours. A short or absent blob stays VC-1.
fn vfw_fourcc_is_foreign(codec_private: Option<&[u8]>) -> bool {
    match codec_private.and_then(|cp| cp.get(16..20)) {
        Some(fcc) => !matches!(
            fcc.to_ascii_uppercase().as_slice(),
            b"WVC1" | b"WMVA" | b"WMV3"
        ),
        None => false,
    }
}

// WMV3 is VC-1 Simple/Main profile: no start codes and no sequence header (SMPTE 421M), so only
// a container that carries the BITMAPINFOHEADER can hold it. A private with a header is not it.
pub(in crate::mux) fn vfw_is_wmv3(codec_private: Option<&[u8]>) -> bool {
    codec_private.is_some_and(|cp| {
        cp.get(16..20)
            .is_some_and(|f| f.eq_ignore_ascii_case(b"WMV3"))
            && super::super::codec::vc1::seq_header_in(cp).is_none()
    })
}

// ISO 639-2 code for a BCP 47 tag's primary language subtag ("und" when unmappable).
fn iso639_2_from_bcp47(tag: &str) -> String {
    let primary = tag.split('-').next().unwrap_or_default();
    match primary.len() {
        2 => crate::labels::vocab::iso639_1_to_iso639_2(primary).map(str::to_string),
        3 if primary.bytes().all(|b| b.is_ascii_alphabetic()) => Some(primary.to_ascii_lowercase()),
        _ => None,
    }
    .unwrap_or_else(|| "und".into())
}

// Whether a MuxingApp names this crate's writer, in any release.
pub(super) fn is_own_app(app: &str) -> bool {
    app.trim() == "freemkv" || parse_freemkv_version(app).is_some()
}

// The avcC of a 3D track without the `mvcC` block behind it: a dependent view in BlockAdditions
// is not read.
fn base_view_private(mut cp: Vec<u8>) -> Vec<u8> {
    let at = memchr::memmem::find_iter(&cp, b"mvcC").find_map(|m| {
        let at = m.checked_sub(4).filter(|&at| at >= 7)?;
        let size = cp[at..m]
            .iter()
            .fold(0usize, |n, &b| (n << 8) | usize::from(b));
        (size == cp.len() - m).then_some(at)
    });
    if let Some(at) = at {
        cp.truncate(at);
    }
    cp
}

// Decode one TrackEntry body. `inflate_left` is what the file's tracks may still inflate.
pub(super) fn parse_track(
    r: &mut impl Read,
    size: u64,
    inflate_left: &mut usize,
) -> io::Result<ParsedTrack> {
    let (mut ttype, mut tnum) = (0u64, 0u16);
    /// RFC 9559 §5.1.4.1.13 gives DefaultDuration as nanoseconds per frame with
    /// "range: not 0". A value this large is nonsense for a frame period and
    /// would only skew laced-frame spacing, so treat it as absent.
    const MAX_DEFAULT_DURATION_NS: u64 = 60 * 1_000_000_000;
    let mut default_dur: Option<u64> = None;
    let mut timing = crate::pes::TrackTiming::default();
    // RFC 9559 5.1.4.1.19: Language defaults to "eng".
    let (mut codec_id, mut lang, mut name) = (String::new(), String::from("eng"), String::new());
    let mut bcp47: Option<Option<String>> = None;
    let mut stated = false;
    let mut video = VideoMeta::default();
    let mut sr: Option<f64> = None;
    // RFC 9559 5.1.4.1.29.3: Channels defaults to 1.
    let (mut ch, mut forced) = (1u8, false);
    let mut channels_unstated = true;
    let mut bit_depth = 0u64;
    let mut flag_default = true; // RFC 9559: FlagDefault defaults to 1.
    let mut codec_priv: Option<Vec<u8>> = None;
    let mut enc = Encodings::default();
    let mut dv_bl: Option<bool> = None;
    let mut mvc_mapped = false;

    let mut remaining = size;
    while remaining > 0 {
        let (cid, cs, hlen) = ebml::read_element_header(r)?;
        if cs == u64::MAX {
            return Err(crate::error::Error::MkvSourceInvalid.into());
        }
        // Reject a child that overruns the TrackEntry body rather than
        // saturating `remaining` to 0 (same guard as BLOCK_GROUP).
        let consumed = (hlen as u64).saturating_add(cs);
        if consumed > remaining {
            return Err(crate::error::Error::MkvSourceInvalid.into());
        }
        remaining -= consumed;
        match cid {
            ebml::TRACK_NUMBER => {
                // Reject a TRACK_NUMBER above u16::MAX rather than truncating
                // with `as u16` (which would alias 65536→0, 65537→1, … onto
                // existing small track numbers and corrupt PID/codec lookup).
                let n = read_uint_bounded(r, cs)?;
                if n > u16::MAX as u64 {
                    return Err(crate::error::Error::MkvSourceInvalid.into());
                }
                tnum = n as u16;
            }
            ebml::TRACK_TYPE => ttype = read_uint_bounded(r, cs)?,
            ebml::DEFAULT_DURATION => {
                let ns = read_uint_bounded(r, cs)?;
                default_dur = (ns > 0 && ns <= MAX_DEFAULT_DURATION_NS).then_some(ns);
            }
            ebml::CODEC_DELAY => timing.codec_delay_ns = read_uint_bounded(r, cs)?,
            ebml::SEEK_PRE_ROLL => timing.seek_preroll_ns = read_uint_bounded(r, cs)?,
            ebml::CODEC_ID => codec_id = read_string_bounded(r, cs)?,
            ebml::CODEC_PRIVATE => {
                codec_priv = Some(ebml::read_binary_val(
                    r,
                    checked_size(cs, MAX_CODEC_PRIVATE)?,
                )?)
            }
            // An empty one keeps the default.
            ebml::LANGUAGE if cs > 0 => {
                let text = read_header_text(r, cs)?.unwrap_or_else(|| "und".into());
                // RFC 9559 12: an ISO 639-2 code may carry a country, as in "fre-ca".
                lang = match text.split_once('-') {
                    Some((code, _))
                        if code.len() == 3 && code.bytes().all(|b| b.is_ascii_alphabetic()) =>
                    {
                        code.to_string()
                    }
                    _ => text,
                };
                stated = true;
            }
            LANGUAGE_BCP47 => bcp47 = Some(read_header_text(r, cs)?),
            ebml::TRACK_NAME => name = read_header_text(r, cs)?.unwrap_or_default(),
            ebml::FLAG_FORCED => forced = read_uint_bounded(r, cs)? != 0,
            ebml::FLAG_DEFAULT => flag_default = read_uint_or(r, cs, 1)? != 0,
            ebml::VIDEO => video = parse_video(r, cs)?,
            // Optional metadata: a mapping that does not parse is ignored, not fatal.
            ebml::BLOCK_ADDITION_MAPPING if cs <= MAX_STRING_LEN => {
                let body = ebml::read_binary_val(r, checked_size(cs, MAX_STRING_LEN)?)?;
                dv_bl = dv_bl.or(dolby_vision_bl(&body));
                mvc_mapped |=
                    mapping_kind(&body) == Some(super::super::mkv::BLOCK_ADD_ID_TYPE_MVCC);
            }
            CONTENT_ENCODINGS => enc = parse_content_encodings(r, cs)?,
            ebml::AUDIO => {
                let mut arem = cs;
                while arem > 0 {
                    let (aid, as_, ahlen) = ebml::read_element_header(r)?;
                    if as_ == u64::MAX {
                        return Err(crate::error::Error::MkvSourceInvalid.into());
                    }
                    // Reject a child overrunning the Audio body (same guard as
                    // BLOCK_GROUP) rather than saturating `arem` to 0.
                    let consumed = (ahlen as u64).saturating_add(as_);
                    if consumed > arem {
                        return Err(crate::error::Error::MkvSourceInvalid.into());
                    }
                    arem -= consumed;
                    match aid {
                        ebml::SAMPLING_FREQUENCY => {
                            sr = (as_ > 0).then(|| read_float_bounded(r, as_)).transpose()?;
                        }
                        // Clamp instead of `as u8`: a CHANNELS value that's a multiple of
                        // 256 would truncate to 0 (invalid) on a bare cast; saturate to
                        // u8::MAX so an absurd count degrades to "many", never to 0.
                        ebml::CHANNELS => {
                            channels_unstated = false;
                            ch = read_uint_or(r, as_, 1)?.min(u8::MAX as u64) as u8;
                        }
                        ebml::BIT_DEPTH => bit_depth = read_uint_bounded(r, as_)?,
                        _ => {
                            skip_bytes(r, as_)?;
                        }
                    }
                }
            }
            _ => {
                skip_bytes(r, cs)?;
            }
        }
    }

    match bcp47 {
        Some(Some(tag)) => lang = iso639_2_from_bcp47(&tag),
        // A tag was given but cannot be read: not the "eng" of a track without one.
        Some(None) if !stated => lang = "und".into(),
        _ => {}
    }
    if enc.undecodable {
        tracing::warn!(
            target: "mux",
            code = crate::error::E_MKV_SOURCE_INVALID,
            track_number = tnum,
            "mkv read-back: track is encrypted or uses an unsupported compression; \
             dropped, its blocks counted in lost_bytes/errors"
        );
        codec_priv = None;
    }
    // A CodecPrivate that cannot be undone makes the track undecodable, not the file.
    let cap = (MAX_CODEC_PRIVATE as usize).min(*inflate_left);
    let codec_priv = match codec_priv.map(|cp| decode_content(&enc.private, cp, cap)) {
        Some(Ok((cp, work))) => {
            *inflate_left = inflate_left.saturating_sub(work);
            Some(cp)
        }
        Some(Err(work)) => {
            *inflate_left = inflate_left.saturating_sub(work);
            tracing::warn!(
                target: "mux",
                code = crate::error::E_MKV_SOURCE_INVALID,
                track_number = tnum,
                "mkv read-back: compressed CodecPrivate could not be inflated; track dropped"
            );
            enc.undecodable = true;
            None
        }
        None => None,
    };
    // The PCM arms bind layout state, so the ladder is chained `if`s; the CodecIDs
    // stay the `ebml::CODEC_*` consts shared with the muxer. Keep each ID in one arm.
    let cid = codec_id.as_str();
    // Both views in one Block are handed on whole, and so is their record.
    let codec_priv = if cid == ebml::CODEC_H264 && mvc_mapped {
        codec_priv.map(base_view_private)
    } else {
        codec_priv
    };
    let (mut pcm, mut infer) = (None, None);
    let is_pcm = cid == ebml::CODEC_PCM_BE || cid == ebml::CODEC_PCM_LE;
    // An absent rate is 8000 Hz. Only PCM depends on it: other codecs state theirs in the
    // bitstream, and this crate's writer leaves out a rate it does not know.
    let sr = sr.unwrap_or(if is_pcm { 8000.0 } else { 0.0 });
    let mut secondary = false;
    let codec = if is_pcm && bit_depth == 0 {
        infer = Some(PcmInfer {
            le: cid == ebml::CODEC_PCM_LE,
            rate: sr,
            channels: ch,
        });
        Codec::Lpcm
    } else if is_pcm {
        match PcmIn::for_track(cid == ebml::CODEC_PCM_LE, bit_depth) {
            Ok(layout) => {
                pcm = layout;
                Codec::Lpcm
            }
            Err(()) => Codec::Unknown(0),
        }
    } else if cid == ebml::CODEC_HEVC {
        Codec::Hevc
    } else if cid == ebml::CODEC_H264 {
        Codec::H264
    } else if cid == ebml::CODEC_VC1 && !vfw_fourcc_is_foreign(codec_priv.as_deref()) {
        Codec::Vc1
    } else if cid == ebml::CODEC_MPEG2 {
        Codec::Mpeg2
    } else if cid == ebml::CODEC_MPEG1 {
        Codec::Mpeg1
    } else if cid == ebml::CODEC_AV1 {
        Codec::Av1
    } else if cid == ebml::CODEC_AC3 {
        Codec::Ac3
    } else if cid == ebml::CODEC_EAC3 {
        Codec::Ac3Plus
    } else if cid == ebml::CODEC_TRUEHD {
        Codec::TrueHd
    } else if cid == ebml::CODEC_DTS {
        let (codec, express) = dts_codec_from_name(&name);
        secondary = express;
        codec
    } else if cid == ebml::CODEC_AAC {
        Codec::Aac
    } else if cid == ebml::CODEC_MP2 {
        Codec::Mp2
    } else if cid == ebml::CODEC_MP3 {
        Codec::Mp3
    } else if cid == ebml::CODEC_FLAC {
        Codec::Flac
    } else if cid == ebml::CODEC_OPUS {
        Codec::Opus
    } else if cid == ebml::CODEC_PGS {
        Codec::Pgs
    } else if cid == ebml::CODEC_VOBSUB {
        Codec::DvdSub
    } else {
        Codec::Unknown(0)
    };
    let res = video.resolution();
    let pixels = if ttype == ebml::TRACK_TYPE_VIDEO {
        video.off_bucket_size(res)
    } else {
        None
    };
    let field_order = video
        .field_order
        .filter(|_| ttype == ebml::TRACK_TYPE_VIDEO && res.is_interlaced());
    let chs = AudioChannels::from_count(ch);
    // The standard rate within 0.1% of SamplingFrequency; any other rate is Unknown, never a
    // neighbouring bucket.
    let srs = [44100u32, 48000, 88200, 96000, 176400, 192000]
        .into_iter()
        .find(|&hz| (sr - f64::from(hz)).abs() <= f64::from(hz) * 1e-3)
        .map_or(SampleRate::Unknown, SampleRate::from_hz);
    let audio = ttype == ebml::TRACK_TYPE_AUDIO;
    let sample_rate_hz =
        (audio && srs == SampleRate::Unknown && (1.0..=f64::from(u32::MAX)).contains(&sr))
            .then(|| sr.round() as u32);
    // 255 stands for "255 or more".
    let channels =
        (audio && chs == AudioChannels::Unknown && (1..u8::MAX).contains(&ch)).then_some(ch);

    // Map MKV track numbers to BD-TS PIDs, computed in u32 so `0x1100 + (tnum - 2)`
    // can't wrap u16 (a 13-bit PID tops out at 0x1FFF). Only carried track types need one:
    // a dropped type never fails the file.
    let ts_pid = match ttype {
        ebml::TRACK_TYPE_VIDEO | ebml::TRACK_TYPE_AUDIO | ebml::TRACK_TYPE_SUBTITLE => {
            ts_pid_for_track(tnum)?
        }
        _ => 0,
    };

    let probe = MkvProbeTrack {
        number: tnum,
        kind: MkvTrackKind::from_track_type(ttype),
        codec_id: super::super::demux_sink::escape_controls(&codec_id, &[]),
        language: lang.clone(),
    };
    let cicp = video.cicp();
    let stream = match ttype {
        ebml::TRACK_TYPE_VIDEO => {
            if video.pixel_height == 0 {
                tracing::warn!(
                    target: "mux",
                    track_number = tnum,
                    "the MKV video track declares no PixelHeight; it is read as 480 lines"
                );
            }
            if video.static_hdr {
                tracing::debug!(
                    target: "mux",
                    track_number = tnum,
                    "mkv read-back: the container's HDR10 mastering and light-level values are not carried to the output; the copy in the video stream is kept"
                );
            }
            let is_secondary =
                name.contains("Dolby Vision EL") || name.contains("DV EL") || dv_bl == Some(false);
            Some(crate::disc::Stream::Video(VideoStream {
                pid: ts_pid,
                codec,
                resolution: res,
                frame_rate: default_dur.map_or(FrameRate::Unknown, frame_rate_from_ns),
                hdr: if dv_bl.is_some() {
                    HdrFormat::DolbyVision
                } else {
                    cicp.map_or(HdrFormat::Sdr, |c| hdr_from_transfer(c.transfer))
                },
                color_space: cicp.map_or(ColorSpace::Unknown, |c| {
                    color_space_from_primaries(c.primaries)
                }),
                // The shape travels as a ratio; the coded size, where the bucket is not it, as
                // `DeclaredTrack::pixels`.
                display_aspect: video.display_aspect(res),
                secondary: is_secondary,
                label: name.into(),
                measured_cicp: cicp,
            }))
        }
        ebml::TRACK_TYPE_AUDIO => Some(crate::disc::Stream::Audio(AudioStream {
            pid: ts_pid,
            codec,
            channels: chs,
            language: lang.as_str().into(),
            sample_rate: srs,
            secondary,
            purpose: crate::disc::LabelPurpose::Normal,
            label: name.into(),
        })),
        ebml::TRACK_TYPE_SUBTITLE => Some(crate::disc::Stream::Subtitle(SubtitleStream {
            pid: ts_pid,
            codec,
            language: lang.as_str().into(),
            forced,
            qualifier: crate::disc::LabelQualifier::None,
            // The VobSub `.idx` header, palette included: `mpg://` reads it from here.
            codec_data: codec_priv
                .as_deref()
                .filter(|_| codec == Codec::DvdSub)
                .map(Into::into),
        })),
        _ => None,
    };
    let stream = stream.filter(|_| !enc.undecodable);
    Ok(ParsedTrack {
        stream,
        number: tnum,
        codec_private: codec_priv,
        default_duration_ns: default_dur,
        timing,
        pcm,
        pcm_infer: infer,
        probe,
        channels_unstated,
        declared: DeclaredTrack {
            pid: ts_pid,
            default: flag_default,
            pixels,
            field_order,
            sample_rate_hz,
            channels,
            unread: false,
        },
        decode: enc.frames,
        undecodable: enc.undecodable,
    })
}

// Read-side map from Matroska TrackNumber to the index of the corresponding entry in
// `DiscTitle::streams` (TrackNumber is NOT guaranteed `1..=N`).
#[derive(Default)]
pub(super) struct TrackTable {
    /// Matroska TrackNumber of `DiscTitle::streams[i]`, indexed by `i`.
    pub(super) nums: Vec<u16>,
    /// TrackEntry `DefaultDuration` (RFC 9559 §5.1.4.1.13 — nanoseconds per
    /// frame, already in Matroska Ticks = ns), per stream index, when declared.
    /// Used to space the frames of a LACED Block, whose second and later frames
    /// carry an "underdetermined" timestamp per RFC 9559 §10.3.5.
    pub(super) default_durations: Vec<Option<u64>>,
    pub(super) timings: Vec<crate::pes::TrackTiming>,
    /// PCM tracks whose samples are rewritten to 24-bit big-endian on read.
    pub(super) pcm: Vec<Option<PcmIn>>,
    /// PCM tracks whose depth is still to be inferred from their blocks.
    pub(super) pcm_infer: Vec<Option<PcmInfer>>,
    /// ContentEncodings undone on each frame, per stream index.
    pub(super) decode: Vec<Vec<Decode>>,
    /// Declared TrackNumbers of a type this reader does not carry; their blocks are skipped.
    pub(super) ignored: Vec<u16>,
}

impl TrackTable {
    pub(super) fn push(
        &mut self,
        num: u16,
        default_duration_ns: Option<u64>,
        timing: crate::pes::TrackTiming,
        pcm: Option<PcmIn>,
        infer: Option<PcmInfer>,
        decode: Vec<Decode>,
    ) {
        self.decode.push(decode);
        self.nums.push(num);
        self.timings.push(timing);
        self.default_durations.push(default_duration_ns);
        self.pcm.push(pcm);
        self.pcm_infer.push(infer);
    }

    /// Stream index carrying blocks with this TrackNumber, or `None` when the
    /// file has no such (retained) track.
    pub(super) fn index_of(&self, num: u64) -> Option<usize> {
        if num == 0 || num > u16::MAX as u64 {
            return None;
        }
        let num = num as u16;
        self.nums.iter().position(|&n| n == num)
    }

    /// Whether a (Simple)Block is content this reader loses: its track was dropped as
    /// undecodable, or its number is one no TrackEntry declares.
    pub(super) fn is_lost(&self, block: &[u8]) -> bool {
        let (num, _) = block_vint(block);
        let ignored = u16::try_from(num).is_ok_and(|n| self.ignored.contains(&n));
        num != 0 && self.index_of(num).is_none() && !ignored
    }

    /// TrackNumber of a stream index (the inverse of `index_of`).
    pub(super) fn num_of(&self, idx: usize) -> Option<u16> {
        self.nums.get(idx).copied()
    }

    /// TrackNumbers `1..=n` in stream order — the layout this crate's own writer
    /// emits, and the shape the unit tests exercise.
    #[cfg(test)]
    pub(super) fn contiguous(n: usize) -> Self {
        Self {
            nums: (1..=n as u16).collect(),
            default_durations: vec![None; n],
            timings: vec![Default::default(); n],
            pcm: vec![None; n],
            pcm_infer: vec![None; n],
            decode: vec![Vec::new(); n],
            ignored: Vec::new(),
        }
    }
}
