//! Track definitions built from disc stream metadata, and which codecs Matroska carries.

use super::color::{cicp_for_video, dolby_vision_config, dv_level_2160p};
use super::ebml;
use crate::disc::{AudioStream, Codec, CodecKind, HdrFormat, SubtitleStream, VideoStream};

/// MKV track definition (built from disc stream metadata).
pub struct MkvTrack {
    pub track_type: u64, // 1=video, 2=audio, 17=subtitle
    pub codec_id: &'static str,
    pub language: String,
    pub name: String, // Track name / label (e.g. "English (Lossless)")
    pub codec_private: Option<Vec<u8>>,
    pub is_default: bool,
    pub is_forced: bool,
    // Video-specific
    pub pixel_width: u32,
    pub pixel_height: u32,
    pub default_duration_ns: u64, // nanoseconds per frame (0 = unknown)
    pub display_width: u32,       // display aspect ratio width (0 = same as pixel)
    pub display_height: u32,      // display aspect ratio height (0 = same as pixel)
    // HDR colour metadata
    pub colour_matrix: u8,    // MatrixCoefficients (9=bt2020nc)
    pub colour_transfer: u8,  // TransferCharacteristics (16=smpte2084/PQ)
    pub colour_primaries: u8, // Primaries (9=bt2020)
    pub colour_range: u8,     // Range (1=tv/limited)
    // Scan type. `interlaced` drives FlagInterlaced (0x9A): true → 1
    // (interlaced), false → 2 (progressive). `field_order` (0x9D) is only
    // meaningful when interlaced; `FIELD_ORDER_UNDETERMINED` omits it.
    pub interlaced: bool,
    pub field_order: u8,
    // Audio-specific
    pub sample_rate: f64,
    pub channels: u8,
    pub bit_depth: u8,
    // Dolby Vision: the dvcC (DOVIDecoderConfigurationRecord) for the DV layer,
    // emitted as a BlockAdditionMapping. `None` for non-DV tracks.
    pub dv_config: Option<Vec<u8>>,
    /// HDR10 static metadata measured from the bitstream (HEVC SEI), or `None`
    /// when the stream carried no HDR10 SEI. Set from the first coded picture's
    /// `PictureInfo` at muxer activation (the same deferred path FieldOrder
    /// uses), NOT at construction — the SEI is only known once the elementary
    /// stream is parsed. When `Some`, the serializer emits MasteringMetadata +
    /// MaxCLL/MaxFALL inside Colour; when `None` they are omitted entirely.
    pub hdr10: Option<crate::mux::codec::Hdr10Metadata>,
    /// Blu-ray 3D (MVC): the dependent (right-eye) view's `(subset_sps, pps)`
    /// NAL units, from which the serializer builds the `mvcC`
    /// MVCDecoderConfigurationRecord (ISO/IEC 14496-15 §7.6.2) for the track's
    /// BlockAdditionMapping. `None` for non-3D tracks. Set at muxer activation
    /// from the dependent stream's parameter sets, never at construction. When
    /// `Some`, the per-frame dependent view rides as a `BlockAdditional`. (No
    /// `StereoMode`: RFC 9559 assigns none to MVC-in-BlockAdditional.)
    pub mvc_params: Option<(Vec<u8>, Vec<u8>)>,
}

// RFC 9559 §12 Language is ISO 639-2; empty means "no language stated" → `und`. Single decision
// point so every scanner doesn't repeat the default.
pub(crate) fn language_or_und(lang: &str) -> String {
    if lang.is_empty() {
        "und".to_string()
    } else {
        lang.to_string()
    }
}

/// Matroska CodecID for `codec` carried as a `kind` track, or `None` when Matroska has no ID
/// for it here (text subtitles, whose payload is not in Matroska block form; `Unknown`; a codec
/// of another kind). Exhaustive, so a new `Codec` variant must be mapped or refused here.
fn codec_id(codec: Codec, kind: CodecKind) -> Option<&'static str> {
    // `A_DTS` is the sole registered ID for the whole DTS family; players tell core/HD-HRA/
    // HD-MA apart from the bitstream. Unregistered `A_DTS/MA`/`A_DTS/HR` break strict parsers.
    let id = match codec {
        Codec::H264 => ebml::CODEC_H264,
        Codec::Hevc => ebml::CODEC_HEVC,
        Codec::Vc1 => ebml::CODEC_VC1,
        Codec::Mpeg2 => ebml::CODEC_MPEG2,
        Codec::Mpeg1 => ebml::CODEC_MPEG1,
        Codec::Av1 => ebml::CODEC_AV1,
        Codec::Ac3 => ebml::CODEC_AC3,
        Codec::Ac3Plus => ebml::CODEC_EAC3,
        Codec::TrueHd => ebml::CODEC_TRUEHD,
        Codec::DtsHdMa | Codec::DtsHdHr | Codec::Dts => ebml::CODEC_DTS,
        Codec::Lpcm => ebml::CODEC_PCM_BE,
        Codec::Aac => ebml::CODEC_AAC,
        Codec::Mp2 => ebml::CODEC_MP2,
        Codec::Mp3 => ebml::CODEC_MP3,
        Codec::Flac => ebml::CODEC_FLAC,
        Codec::Opus => ebml::CODEC_OPUS,
        Codec::Pgs => ebml::CODEC_PGS,
        Codec::DvdSub => ebml::CODEC_VOBSUB,
        Codec::Srt | Codec::Ssa | Codec::Unknown(_) => return None,
    };
    (codec.kind() == kind).then_some(id)
}

/// Whether `s` has a Matroska CodecID, i.e. whether `mkv://` carries it.
pub(crate) fn is_mappable(s: &crate::disc::Stream) -> bool {
    match s {
        crate::disc::Stream::Video(v) => codec_id(v.codec, CodecKind::Video).is_some(),
        crate::disc::Stream::Audio(a) => codec_id(a.codec, CodecKind::Audio).is_some(),
        crate::disc::Stream::Subtitle(t) => codec_id(t.codec, CodecKind::Subtitle).is_some(),
    }
}

// The pre-mux plan's reason `mkv://` leaves stream `s` out: no Matroska CodecID.
pub(crate) fn fit_refusal(s: &crate::disc::Stream) -> Option<super::fit::SkipReason> {
    use super::fit::SkipReason;
    (!is_mappable(s)).then_some(match s {
        crate::disc::Stream::Video(_) => SkipReason::UnmappableVideo,
        crate::disc::Stream::Audio(_) => SkipReason::UnmappableAudio,
        crate::disc::Stream::Subtitle(_) => SkipReason::UnmappableSubtitle,
    })
}

// Test shorthands for [`MkvTrack::from_stream`] on a stream known to be mappable.
#[cfg(test)]
impl MkvTrack {
    pub fn video(v: &VideoStream) -> Self {
        Self::try_video(v).expect("mappable video codec")
    }
    pub fn audio(a: &AudioStream) -> Self {
        Self::try_audio(a).expect("mappable audio codec")
    }
    pub fn subtitle(s: &SubtitleStream) -> Self {
        Self::try_subtitle(s).expect("mappable subtitle codec")
    }
}

impl MkvTrack {
    /// Build the track for a title stream, or `None` when its codec has no Matroska CodecID
    /// (the stream is then left out rather than declared under another codec's ID).
    pub(crate) fn from_stream(s: &crate::disc::Stream) -> Option<Self> {
        match s {
            crate::disc::Stream::Video(v) => Self::try_video(v),
            crate::disc::Stream::Audio(a) => Self::try_audio(a),
            crate::disc::Stream::Subtitle(t) => Self::try_subtitle(t),
        }
    }

    // Video track: language `und`, colour from `cicp_for_video`, and, for a disc's Dolby
    // Vision enhancement layer, a dvcC BlockAdditionMapping.
    fn try_video(v: &VideoStream) -> Option<Self> {
        let codec_id = codec_id(v.codec, CodecKind::Video)?;
        // Unknown resolution: (0, 0), nothing is fabricated. PixelWidth and PixelHeight are
        // mandatory in a Video element (RFC 9559), so the writer then leaves out the whole
        // element, and the colour and scan type in it.
        let (w, h) = v.resolution.pixels().unwrap_or((0, 0));
        let (num, den) = v.frame_rate.as_fraction();
        let default_duration_ns = if num > 0 {
            (1_000_000_000u64 * den as u64) / num as u64
        } else {
            0
        };
        // CICP (matrix, transfer, primaries, range) — ITU-T H.273 code points.
        // Derived by the single shared resolver so every sink (this muxer, the
        // FVI sidecar in `videomap.rs`) reports identical code points.
        let (matrix, transfer, primaries, range) = cicp_for_video(v);
        // HD/UHD/BD is square-pixel so display == pixel. DVD (720x480/576) is
        // anamorphic — coded pixels aren't square, so derive width from the DAR
        // (e.g. 720x576 16:9 -> 1024x576) or players show 5:4/3:2 instead of 16:9.
        let (display_width, display_height) = match v.display_aspect {
            // u64: a caller-supplied ratio must not overflow; an unrepresentable width keeps (w, h).
            Some((an, ad)) if an > 0 && ad > 0 && h > 0 => {
                let dw = (u64::from(h) * u64::from(an) + u64::from(ad) / 2) / u64::from(ad);
                u32::try_from(dw).map_or((w, h), |dw| (dw, h))
            }
            _ => (w, h),
        };
        if v.hdr == HdrFormat::DolbyVision && !v.secondary {
            tracing::warn!(
                target: "mux",
                pid = v.pid,
                "Dolby Vision profile of the source track is unknown; the MKV track is not signalled as Dolby Vision"
            );
        }
        Some(Self {
            track_type: ebml::TRACK_TYPE_VIDEO,
            codec_id,
            language: "und".into(),
            name: v.label.to_string(),
            codec_private: None,
            is_default: !v.secondary,
            is_forced: false,
            pixel_width: w,
            pixel_height: h,
            default_duration_ns,
            display_width,
            display_height,
            colour_matrix: matrix,
            colour_transfer: transfer,
            colour_primaries: primaries,
            colour_range: range,
            interlaced: v.resolution.is_interlaced(),
            // FieldOrder is a bitstream property the IFO/MPLS scan can't know, so it
            // defaults to UNDETERMINED here; `MkvStream` sets the MEASURED value from
            // the first coded picture. Still UNDETERMINED at mux time = logged, never faked.
            field_order: ebml::FIELD_ORDER_UNDETERMINED,
            // DefaultDecodedFieldDuration is not written: with it, Windows Explorer reported half the
            // frame rate, or "Variable". The elementary stream already signals interlace.
            sample_rate: 0.0,
            channels: 0,
            bit_depth: 0,
            // The disc's DV track is its EL + RPU stream beside the HDR10 base track: no BL, and
            // the BL's compatibility id (6, UHD BD HDR10 base), as Dolby TS §7.2.2 gives. A
            // primary DV track's profile is not carried on the stream, so none is claimed.
            dv_config: (v.hdr == HdrFormat::DolbyVision && v.secondary)
                .then(|| dolby_vision_config(7, dv_level_2160p(num, den), false, 6)),
            // HDR10 static metadata is measured from the HEVC SEI at mux time, not known
            // at construction; the mux stream sets it before the header is written
            // (same deferred path FieldOrder uses). `None` here -> omitted unless seen.
            hdr10: None,
            mvc_params: None,
        })
    }

    // Audio track; every DTS family member maps to the single registered `A_DTS`.
    fn try_audio(a: &AudioStream) -> Option<Self> {
        let codec_id = codec_id(a.codec, CodecKind::Audio)?;
        // Unknown sample rate/channels -> accessors return 0, so the serializer omits
        // SamplingFrequency/Channels rather than writing a fabricated 48kHz/6ch value.
        let sr = a.sample_rate.hz();
        let ch = a.channels.count();

        let name = a.label.to_string();

        Some(Self {
            track_type: ebml::TRACK_TYPE_AUDIO,
            codec_id,
            language: language_or_und(&a.language),
            name,
            codec_private: None,
            is_default: !a.secondary,
            is_forced: false,
            pixel_width: 0,
            pixel_height: 0,
            default_duration_ns: 0,
            display_width: 0,
            display_height: 0,
            colour_matrix: 0,
            colour_transfer: 0,
            colour_primaries: 0,
            colour_range: 0,
            interlaced: false,
            field_order: ebml::FIELD_ORDER_UNDETERMINED,
            sample_rate: sr,
            channels: ch,
            // Matroska requires BitDepth for `A_PCM/INT/*`. 24 unless the parser's
            // codec_private says the source was 16-bit (set by `MkvStream`).
            bit_depth: if a.codec == Codec::Lpcm { 24 } else { 0 },
            dv_config: None,
            hdr10: None,
            mvc_params: None,
        })
    }

    // Subtitle track (PGS or VobSub); `codec_data` (the VobSub `.idx` palette header) becomes
    // the CodecPrivate and the forced flag is propagated.
    fn try_subtitle(s: &SubtitleStream) -> Option<Self> {
        let codec_id = codec_id(s.codec, CodecKind::Subtitle)?;
        Some(Self {
            track_type: ebml::TRACK_TYPE_SUBTITLE,
            codec_id,
            language: language_or_und(&s.language),
            name: String::new(),
            codec_private: s.codec_data.as_deref().map(<[u8]>::to_vec),
            is_default: false,
            is_forced: s.forced,
            pixel_width: 0,
            pixel_height: 0,
            default_duration_ns: 0,
            display_width: 0,
            display_height: 0,
            colour_matrix: 0,
            colour_transfer: 0,
            colour_primaries: 0,
            colour_range: 0,
            interlaced: false,
            field_order: ebml::FIELD_ORDER_UNDETERMINED,
            sample_rate: 0.0,
            channels: 0,
            bit_depth: 0,
            dv_config: None,
            hdr10: None,
            mvc_params: None,
        })
    }
}
