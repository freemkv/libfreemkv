//! Track definitions built from disc stream metadata, and which codecs Matroska carries.

use super::color::{dolby_vision_config, dv_level_2160p};
use super::ebml;
use titles::cicp::cicp_for_video;
use titles::language::language_or_und;
use titles::{AudioStream, Codec, CodecKind, HdrFormat, SubtitleStream, VideoStream};

/// What the file states of one track. [`MkvTrack::from_stream`] makes it from a stream of a title.
/// A rate, a duration, a bit depth or a picture width of 0 is not known and left out.
pub struct MkvTrack {
    /// TrackType: 1 video, 2 audio, 17 subtitle.
    pub track_type: u64,
    /// Matroska CodecID, such as `V_MPEGH/ISO/HEVC`.
    pub codec_id: &'static str,
    /// ISO 639-2 code, or `und`.
    pub language: String,
    /// Name that a player shows, such as "English (Lossless)". Left out when empty.
    pub name: String,
    /// What a decoder needs before the first frame, in the form Matroska gives the codec.
    pub codec_private: Option<Vec<u8>>,
    /// Whether a player picks it when the viewer chose nothing.
    pub is_default: bool,
    /// Whether it is a subtitle for what even viewers of the original language need.
    pub is_forced: bool,
    /// Width of the coded picture.
    pub pixel_width: u32,
    /// Height of the coded picture.
    pub pixel_height: u32,
    /// Nanoseconds per frame.
    pub default_duration_ns: u64,
    /// Width at which the picture has its shape.
    pub display_width: u32,
    /// Height that goes with `display_width`.
    pub display_height: u32,
    /// MatrixCoefficients of ITU-T H.273 (9 = BT.2020).
    pub colour_matrix: u8,
    /// TransferCharacteristics of ITU-T H.273 (16 = PQ).
    pub colour_transfer: u8,
    /// Primaries of ITU-T H.273 (9 = BT.2020).
    pub colour_primaries: u8,
    /// Range: 1 limited, 2 full.
    pub colour_range: u8,
    /// Whether the pictures are two fields.
    pub interlaced: bool,
    /// FieldOrder of an interlaced track: 1 top field first, 6 bottom field first, 255 not known.
    pub field_order: u8,
    /// Samples a second.
    pub sample_rate: f64,
    /// Channels, the LFE included.
    pub channels: u8,
    /// Bits of a PCM sample.
    pub bit_depth: u8,
    /// The Dolby Vision configuration record (`dvcC`) of a Dolby Vision layer.
    pub dv_config: Option<Vec<u8>>,
    /// HDR10 static metadata measured from the bitstream (HEVC SEI), or `None`
    /// when the stream carried no HDR10 SEI. Set from the first coded picture's
    /// `PictureInfo` at muxer activation (the same deferred path FieldOrder
    /// uses), NOT at construction — the SEI is only known once the elementary
    /// stream is parsed. When `Some`, the serializer emits MasteringMetadata +
    /// MaxCLL/MaxFALL inside Colour; when `None` they are omitted entirely.
    pub hdr10: Option<packetizer::codec::Hdr10Metadata>,
    /// Blu-ray 3D (MVC): the dependent (right-eye) view's `(subset_sps, pps)`
    /// NAL units, from which the serializer builds the `mvcC`
    /// MVCDecoderConfigurationRecord (ISO/IEC 14496-15 §7.6.2) for the track's
    /// BlockAdditionMapping. `None` for non-3D tracks. Set at muxer activation
    /// from the dependent stream's parameter sets, never at construction. When
    /// `Some`, the per-frame dependent view rides as a `BlockAdditional`. (No
    /// `StereoMode`: RFC 9559 assigns none to MVC-in-BlockAdditional.)
    pub mvc_params: Option<(Vec<u8>, Vec<u8>)>,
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

// The width at which a picture of `w`x`h` has the shape `an:ad`. In u64, for a ratio of any
// size; `w` where the result has no u32.
pub(crate) fn display_width((w, h): (u32, u32), (an, ad): (u32, u32)) -> u32 {
    let dw = (u64::from(h) * u64::from(an) + u64::from(ad) / 2) / u64::from(ad);
    u32::try_from(dw).unwrap_or(w)
}

// Whether `s` has a Matroska CodecID.
pub(crate) fn is_mappable(s: &titles::Stream) -> bool {
    match s {
        titles::Stream::Video(v) => codec_id(v.codec, CodecKind::Video).is_some(),
        titles::Stream::Audio(a) => codec_id(a.codec, CodecKind::Audio).is_some(),
        titles::Stream::Subtitle(t) => codec_id(t.codec, CodecKind::Subtitle).is_some(),
    }
}

/// Why Matroska cannot carry stream `s`, which is then left out: it has no CodecID for it.
pub fn fit_refusal(s: &titles::Stream) -> Option<packetizer::SkipReason> {
    use packetizer::SkipReason;
    (!is_mappable(s)).then_some(match s {
        titles::Stream::Video(_) => SkipReason::UnmappableVideo,
        titles::Stream::Audio(_) => SkipReason::UnmappableAudio,
        titles::Stream::Subtitle(_) => SkipReason::UnmappableSubtitle,
    })
}

// Test shorthands for [`MkvTrack::from_stream`] on a stream known to be mappable.
#[cfg(any(test, feature = "test-util"))]
impl MkvTrack {
    /// The track of a video stream.
    pub fn video(v: &VideoStream) -> Self {
        Self::try_video(v).expect("mappable video codec")
    }
    /// The track of an audio stream.
    pub fn audio(a: &AudioStream) -> Self {
        Self::try_audio(a).expect("mappable audio codec")
    }
    /// The track of a subtitle stream.
    pub fn subtitle(s: &SubtitleStream) -> Self {
        Self::try_subtitle(s).expect("mappable subtitle codec")
    }
}

impl MkvTrack {
    /// Build the track for a title stream, or `None` when its codec has no Matroska CodecID
    /// (the stream is then left out rather than declared under another codec's ID).
    pub fn from_stream(s: &titles::Stream) -> Option<Self> {
        match s {
            titles::Stream::Video(v) => Self::try_video(v),
            titles::Stream::Audio(a) => Self::try_audio(a),
            titles::Stream::Subtitle(t) => Self::try_subtitle(t),
        }
    }

    // A track of which only the type and codec are known: language `und`, the rest off or 0.
    fn blank(track_type: u64, codec_id: &'static str) -> Self {
        Self {
            track_type,
            codec_id,
            language: language_or_und(""),
            name: String::new(),
            codec_private: None,
            is_default: false,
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
            // FieldOrder is a bitstream property the IFO/MPLS scan can't know, so it
            // defaults to UNDETERMINED here; `MkvStream` sets the MEASURED value from
            // the first coded picture. Still UNDETERMINED at mux time = logged, never faked.
            field_order: ebml::FIELD_ORDER_UNDETERMINED,
            sample_rate: 0.0,
            channels: 0,
            bit_depth: 0,
            dv_config: None,
            // HDR10 static metadata is measured from the HEVC SEI at mux time, not known
            // at construction; the mux stream sets it before the header is written
            // (same deferred path FieldOrder uses). `None` here -> omitted unless seen.
            hdr10: None,
            mvc_params: None,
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
        let display_width = match v.display_aspect {
            Some((an, ad)) if an > 0 && ad > 0 && h > 0 => display_width((w, h), (an, ad)),
            _ => w,
        };
        if v.hdr == HdrFormat::DolbyVision && !v.secondary {
            tracing::warn!(
                target: "mkv",
                pid = v.pid,
                "Dolby Vision profile of the source track is unknown; the MKV track is not signalled as Dolby Vision"
            );
        }
        Some(Self {
            name: v.label.to_string(),
            is_default: !v.secondary,
            pixel_width: w,
            pixel_height: h,
            // DefaultDecodedFieldDuration is not written: with it, Windows Explorer reported half the
            // frame rate, or "Variable". The elementary stream already signals interlace.
            default_duration_ns,
            display_width,
            display_height: h,
            colour_matrix: matrix,
            colour_transfer: transfer,
            colour_primaries: primaries,
            colour_range: range,
            interlaced: v.resolution.is_interlaced(),
            // The disc's DV track is its EL + RPU stream beside the HDR10 base track: no BL, and
            // the BL's compatibility id (6, UHD BD HDR10 base), as Dolby TS §7.2.2 gives. A
            // primary DV track's profile is not carried on the stream, so none is claimed.
            dv_config: (v.hdr == HdrFormat::DolbyVision && v.secondary)
                .then(|| dolby_vision_config(7, dv_level_2160p(num, den), false, 6)),
            ..Self::blank(ebml::TRACK_TYPE_VIDEO, codec_id)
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
            language: language_or_und(&a.language),
            name,
            is_default: !a.secondary,
            sample_rate: sr,
            channels: ch,
            // Matroska requires BitDepth for `A_PCM/INT/*`. 24 unless the parser's
            // codec_private says the source was 16-bit (set by `MkvStream`).
            bit_depth: if a.codec == Codec::Lpcm { 24 } else { 0 },
            ..Self::blank(ebml::TRACK_TYPE_AUDIO, codec_id)
        })
    }

    // Subtitle track (PGS or VobSub); `codec_data` (the VobSub `.idx` palette header) becomes
    // the CodecPrivate and the forced flag is propagated.
    fn try_subtitle(s: &SubtitleStream) -> Option<Self> {
        let codec_id = codec_id(s.codec, CodecKind::Subtitle)?;
        Some(Self {
            language: language_or_und(&s.language),
            codec_private: s.codec_data.as_deref().map(<[u8]>::to_vec),
            is_forced: s.forced,
            ..Self::blank(ebml::TRACK_TYPE_SUBTITLE, codec_id)
        })
    }
}
