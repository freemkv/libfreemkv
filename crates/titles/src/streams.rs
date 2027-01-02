//! The streams of a title: video, audio and subtitle tracks and their codec properties.

use crate::Lang;

/// What an audio track is for.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum LabelPurpose {
    /// The programme's own sound.
    Normal,
    /// People talk about the film.
    Commentary,
    /// A voice describes the picture, for those who do not see it.
    Descriptive,
    /// The film's music alone.
    Score,
    /// Another music track, such as that of other end credits.
    Ime,
}

/// What a subtitle track adds to the dialogue.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum LabelQualifier {
    /// The dialogue alone, or nothing is known.
    None,
    /// Sounds and speakers too, for those who do not hear them.
    Sdh,
    /// The text of a descriptive service.
    DescriptiveService,
    /// Only what has to be shown to everybody, such as signs and foreign speech.
    Forced,
}

/// A stream within a title.
#[derive(Debug, Clone)]
pub enum Stream {
    /// A picture.
    Video(VideoStream),
    /// An audio track.
    Audio(AudioStream),
    /// A subtitle track.
    Subtitle(SubtitleStream),
}

impl Stream {
    /// The stream's PID in the title's numbering.
    pub fn pid(&self) -> u16 {
        match self {
            Stream::Video(v) => v.pid,
            Stream::Audio(a) => a.pid,
            Stream::Subtitle(s) => s.pid,
        }
    }
}

/// A video stream.
#[derive(Debug, Clone)]
pub struct VideoStream {
    /// MPEG-TS packet ID
    pub pid: u16,
    /// Codec (HEVC, H.264, VC-1, MPEG-2)
    pub codec: Codec,
    /// Resolution
    pub resolution: Resolution,
    /// Frame rate
    pub frame_rate: FrameRate,
    /// HDR format
    pub hdr: HdrFormat,
    /// Color space
    pub color_space: ColorSpace,
    /// The shape the picture is shown in, as `(num, den)`, where the coded pixels are not square:
    /// `Some((16, 9))` for a 720x576 DVD shown as 16:9. `None` is square pixels for HD and UHD,
    /// and unknown for SD on a Blu-ray, whose playlist does not give it.
    pub display_aspect: Option<(u32, u32)>,
    /// Whether this is a secondary stream (PiP, Dolby Vision EL)
    pub secondary: bool,
    /// Extra label (e.g. "Dolby Vision EL")
    pub label: std::borrow::Cow<'static, str>,
    /// The colour the bitstream itself states, where it does. It comes before `color_space`,
    /// which is only what the playlist or the TV system suggests.
    pub measured_cicp: Option<MeasuredCicp>,
}

/// The label that marks a video stream as the dependent (right-eye) MVC view of a Blu-ray 3D,
/// which goes with the AVC base view.
pub const MVC_DEPENDENT_LABEL: &str = "MVC dependent view (3D right eye)";

impl VideoStream {
    /// Whether this is the dependent (right-eye) MVC view, which a muxer puts into the base track
    /// instead of a track of its own.
    pub fn is_mvc_dependent(&self) -> bool {
        self.label == MVC_DEPENDENT_LABEL
    }
}

/// Colour as a video elementary stream states it, in the numbers of ITU-T H.273.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MeasuredCicp {
    /// MatrixCoefficients (ITU-T H.273 Table 4).
    pub matrix: u8,
    /// TransferCharacteristics (ITU-T H.273 Table 3).
    pub transfer: u8,
    /// ColourPrimaries (ITU-T H.273 Table 2).
    pub primaries: u8,
    /// Range: 1 = limited (studio/TV), 2 = full. Matroska Colour/Range values.
    pub range: u8,
}

/// An audio stream.
#[derive(Debug, Clone)]
pub struct AudioStream {
    /// MPEG-TS packet ID
    pub pid: u16,
    /// Codec (TrueHD, DTS-HD MA, DD, LPCM, etc.)
    pub codec: Codec,
    /// Channel layout
    pub channels: AudioChannels,
    /// ISO 639-2 language code (e.g. "eng", "fra")
    pub language: Lang,
    /// Sample rate
    pub sample_rate: SampleRate,
    /// Whether the playlist lists it as secondary audio
    pub secondary: bool,
    /// Stream purpose (commentary / descriptive / score / IME / normal).
    /// Callers translate this to display text in their own locale.
    pub purpose: LabelPurpose,
    /// Codec / variant text (e.g. "Dolby TrueHD 5.1", "(US)").
    /// NEVER contains English purpose words — see `purpose` for that.
    pub label: std::borrow::Cow<'static, str>,
}

/// Label marking an [`AudioStream`] as a DVD MPEG-2 multichannel extension bit stream (PES
/// `0xD0|n`): the ISO/IEC 13818-3 remainder of the surround that only means something next to
/// its base MPEG audio track (`0xC0|n`). A marker like [`MVC_DEPENDENT_LABEL`], not display text.
pub const MP2_EXTENSION_LABEL: &str = "MPEG-2 multichannel extension";

impl AudioStream {
    /// Whether this is a DVD MPEG-2 multichannel extension track ([`MP2_EXTENSION_LABEL`] on
    /// PID `0xD0..=0xD7`), which a sink either writes next to its base or lists as excluded.
    /// Its base is PID `0xC0 | (pid & 7)`.
    pub fn is_mp2_extension(&self) -> bool {
        self.label == MP2_EXTENSION_LABEL && matches!(self.pid, 0xD0..=0xD7)
    }
}

/// A subtitle stream.
#[derive(Debug, Clone)]
pub struct SubtitleStream {
    /// MPEG-TS packet ID
    pub pid: u16,
    /// Codec (PGS on Blu-ray, `DvdSub` on DVD; a file source may carry SRT or SSA)
    pub codec: Codec,
    /// ISO 639-2 language code (e.g. "eng", "fra")
    pub language: Lang,
    /// Whether this is a forced subtitle
    pub forced: bool,
    /// Subtitle qualifier (SDH / descriptive service / forced / none).
    /// Callers translate this to display text in their own locale.
    pub qualifier: LabelQualifier,
    /// Pre-formatted codec private data (e.g. VobSub .idx palette header)
    pub codec_data: Option<std::sync::Arc<[u8]>>,
}

/// Video/audio codec.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Codec {
    // Video
    /// H.265.
    Hevc,
    /// H.264, and the MVC of a 3D disc.
    H264,
    /// SMPTE VC-1.
    Vc1,
    /// MPEG-2 video.
    Mpeg2,
    /// MPEG-1 video.
    Mpeg1,
    /// AV1.
    Av1,
    // Audio
    /// Dolby TrueHD, lossless.
    TrueHd,
    /// DTS-HD Master Audio, lossless.
    DtsHdMa,
    /// DTS-HD High Resolution.
    DtsHdHr,
    /// DTS.
    Dts,
    /// Dolby Digital.
    Ac3,
    /// Dolby Digital Plus (E-AC-3).
    Ac3Plus,
    /// Sound that is not compressed.
    Lpcm,
    /// AAC.
    Aac,
    /// MPEG audio, layer II.
    Mp2,
    /// MPEG audio, layer III.
    Mp3,
    /// FLAC, lossless.
    Flac,
    /// Opus.
    Opus,
    // Subtitle
    /// The pictures of Blu-ray subtitles.
    Pgs,
    /// The pictures of DVD subtitles (VobSub).
    DvdSub,
    /// SubRip text.
    Srt,
    /// SubStation Alpha text.
    Ssa,
    // Unknown
    /// The disc's own code of anything else.
    Unknown(u8),
}

/// Video resolution.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Resolution {
    /// 480i (720x480 interlaced) — NTSC DVD
    R480i,
    /// 480p (720x480 progressive)
    R480p,
    /// 576i (720x576 interlaced) — PAL DVD
    R576i,
    /// 576p (720x576 progressive)
    R576p,
    /// 720p (1280x720 progressive) — some Blu-rays
    R720p,
    /// 1080i (1920x1080 interlaced) — broadcast, some BD
    R1080i,
    /// 1080p (1920x1080 progressive) — standard Blu-ray
    R1080p,
    /// 2160p (3840x2160 progressive) — 4K UHD Blu-ray
    R2160p,
    /// 4320p (7680x4320 progressive) — 8K, future-proof
    R4320p,
    /// Unknown resolution
    Unknown,
}

/// Video frame rate.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum FrameRate {
    /// 23.976 fps — film-based BD/UHD (NTSC pulldown)
    F23_976,
    /// 24.000 fps — true film rate
    F24,
    /// 25.000 fps — PAL standard
    F25,
    /// 29.970 fps — NTSC standard
    F29_97,
    /// 30.000 fps
    F30,
    /// 50.000 fps — PAL high frame rate
    F50,
    /// 59.940 fps — NTSC high frame rate
    F59_94,
    /// 60.000 fps
    F60,
    /// Unknown frame rate
    Unknown,
}

/// Audio channel layout.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AudioChannels {
    /// 1.0 mono
    Mono,
    /// 2.0 stereo
    Stereo,
    /// 2.1 (stereo + LFE)
    Stereo21,
    /// 3.0 (L C R, or L R S), no LFE
    Surround30,
    /// 3.1 (3.0 + LFE)
    Surround31,
    /// 4.0 quadraphonic
    Quad,
    /// 4.1 (4.0 + LFE)
    Surround41,
    /// 5.0 surround (no LFE)
    Surround50,
    /// 5.1 surround — standard BD/DVD surround
    Surround51,
    /// 6.0 surround (no LFE)
    Surround60,
    /// 6.1 surround (DTS-ES, Dolby EX)
    Surround61,
    /// 7.0 surround (no LFE)
    Surround70,
    /// 7.1 surround — UHD Atmos beds, DTS:X
    Surround71,
    /// Unknown channel layout
    Unknown,
}

/// Audio sample rate.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SampleRate {
    /// 44.1 kHz — CD audio (rare on disc)
    S44_1,
    /// 48 kHz — standard BD/DVD/UHD audio
    S48,
    /// 88.2 kHz — 44.1 kHz-family high-res TrueHD (music BD)
    S88_2,
    /// 96 kHz — high-res BD audio
    S96,
    /// 176.4 kHz — 44.1 kHz-family high-res TrueHD (music BD)
    S176_4,
    /// 192 kHz — highest BD audio (LPCM)
    S192,
    /// 48/96 kHz combo: a 48 kHz core and a 96 kHz extension in one stream
    S48_96,
    /// 48/192 kHz combo: a 48 kHz core and a 192 kHz extension in one stream
    S48_192,
    /// Unknown sample rate
    Unknown,
}

/// HDR format.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum HdrFormat {
    /// Standard dynamic range.
    Sdr,
    /// HDR10: one brightness range for the whole film.
    Hdr10,
    /// HDR10+: a brightness range for each scene.
    Hdr10Plus,
    /// Dolby Vision.
    DolbyVision,
    /// Hybrid Log-Gamma.
    Hlg,
}

/// Color space.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum ColorSpace {
    /// HD (ITU-R BT.709).
    Bt709,
    /// UHD (ITU-R BT.2020).
    Bt2020,
    /// 576-line SD (ITU-R BT.470 System B/G)
    Bt470bg,
    /// 480-line SD (SMPTE 170M, BT.601-525)
    Smpte170m,
    /// The disc does not say.
    Unknown,
}

// The text of each variant, and after a `/` its compact id. `Display` writes the text, `FromStr`
// reads either and makes `$other` of anything else. A variant left out does not compile.
macro_rules! texts {
    ($type:ident, $other:expr; $($variant:ident $text:literal $(/ $id:literal)?),+ $(,)?) => {
        impl $type {
            pub(crate) const ALL: &[$type] = &[$($type::$variant),+];

            pub(crate) fn texts(&self) -> &'static [&'static str] {
                match self {
                    $($type::$variant => &[$text $(, $id)?],)+
                }
            }
        }
        impl std::fmt::Display for $type {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str(self.texts()[0])
            }
        }
        impl std::str::FromStr for $type {
            type Err = ();
            fn from_str(s: &str) -> std::result::Result<Self, ()> {
                let known = Self::ALL.iter().find(|v| v.texts().contains(&s));
                known.map_or($other, |v| Ok(*v))
            }
        }
    };
}

texts! {
    Resolution, Ok(Resolution::Unknown);
    R480i "480i", R480p "480p", R576i "576i", R576p "576p", R720p "720p", R1080i "1080i",
    R1080p "1080p", R2160p "2160p", R4320p "4320p", Unknown "unknown",
}

texts! {
    FrameRate, Ok(FrameRate::Unknown);
    F23_976 "23.976", F24 "24", F25 "25", F29_97 "29.97", F30 "30", F50 "50", F59_94 "59.94",
    F60 "60", Unknown "unknown",
}

texts! {
    AudioChannels, Ok(AudioChannels::Unknown);
    Mono "mono", Stereo "stereo", Stereo21 "2.1", Surround30 "3.0", Surround31 "3.1", Quad "4.0",
    Surround41 "4.1", Surround50 "5.0", Surround51 "5.1", Surround60 "6.0", Surround61 "6.1",
    Surround70 "7.0", Surround71 "7.1", Unknown "unknown",
}

texts! {
    SampleRate, Ok(SampleRate::Unknown);
    S44_1 "44.1kHz", S48 "48kHz", S88_2 "88.2kHz", S96 "96kHz", S176_4 "176.4kHz", S192 "192kHz",
    S48_96 "48/96kHz", S48_192 "48/192kHz", Unknown "unknown",
}

// No variant is "unknown", so a text that is none of these is an error, never silently SDR.
texts! {
    HdrFormat, Err(());
    Sdr "SDR" / "sdr", Hdr10 "HDR10" / "hdr10", Hdr10Plus "HDR10+" / "hdr10+",
    DolbyVision "Dolby Vision" / "dv", Hlg "HLG" / "hlg",
}

texts! {
    ColorSpace, Ok(ColorSpace::Unknown);
    Bt709 "BT.709" / "bt709", Bt2020 "BT.2020" / "bt2020", Bt470bg "BT.470BG" / "bt470bg",
    Smpte170m "SMPTE 170M" / "smpte170m", Unknown "" / "unknown",
}

impl HdrFormat {
    /// Human-readable display name.
    pub fn name(&self) -> &'static str {
        self.texts()[0]
    }

    /// Compact identifier for serialization.
    pub fn id(&self) -> &'static str {
        self.texts()[1]
    }
}

impl ColorSpace {
    /// Human-readable display name; empty for `Unknown`.
    pub fn name(&self) -> &'static str {
        self.texts()[0]
    }

    /// Compact identifier for serialization.
    pub fn id(&self) -> &'static str {
        self.texts()[1]
    }
}

impl Codec {
    // Display name, compact identifier and category.
    fn row(&self) -> (&'static str, &'static str, CodecKind) {
        use CodecKind::{Audio, Subtitle, Video};
        match self {
            Codec::Hevc => ("HEVC", "hevc", Video),
            Codec::H264 => ("H.264", "h264", Video),
            Codec::Vc1 => ("VC-1", "vc1", Video),
            Codec::Mpeg2 => ("MPEG-2", "mpeg2", Video),
            Codec::Mpeg1 => ("MPEG-1", "mpeg1", Video),
            Codec::Av1 => ("AV1", "av1", Video),
            Codec::TrueHd => ("TrueHD", "truehd", Audio),
            Codec::DtsHdMa => ("DTS-HD MA", "dtshd_ma", Audio),
            Codec::DtsHdHr => ("DTS-HD HR", "dtshd_hr", Audio),
            Codec::Dts => ("DTS", "dts", Audio),
            Codec::Ac3 => ("AC-3", "ac3", Audio),
            Codec::Ac3Plus => ("EAC-3", "eac3", Audio),
            Codec::Lpcm => ("LPCM", "lpcm", Audio),
            Codec::Aac => ("AAC", "aac", Audio),
            Codec::Mp2 => ("MP2", "mp2", Audio),
            Codec::Mp3 => ("MP3", "mp3", Audio),
            Codec::Flac => ("FLAC", "flac", Audio),
            Codec::Opus => ("Opus", "opus", Audio),
            Codec::Pgs => ("PGS", "pgs", Subtitle),
            Codec::DvdSub => ("DVD Subtitle", "dvdsub", Subtitle),
            Codec::Srt => ("SRT", "srt", Subtitle),
            Codec::Ssa => ("SSA", "ssa", Subtitle),
            Codec::Unknown(_) => ("Unknown", "unknown", CodecKind::Unknown),
        }
    }

    /// Human-readable display name.
    pub fn name(&self) -> &'static str {
        self.row().0
    }

    /// Compact identifier for serialization (lowercase, no spaces).
    pub fn id(&self) -> &'static str {
        self.row().1
    }

    // Every variant but `Unknown`, which `FromStr` falls back to. Add a new one here too: the
    // compiler does not check this list.
    #[doc(hidden)]
    pub const ALL_CODECS: &[Codec] = {
        use Codec::*;
        &[
            Hevc, H264, Vc1, Mpeg2, Mpeg1, Av1, TrueHd, DtsHdMa, DtsHdHr, Dts, Ac3, Ac3Plus, Lpcm,
            Aac, Mp2, Mp3, Flac, Opus, Pgs, DvdSub, Srt, Ssa,
        ]
    };

    #[doc(hidden)]
    pub fn from_coding_type(ct: u8) -> Self {
        use crate::coding_type as c;
        match ct {
            c::HEVC => Codec::Hevc,
            // The dependent view of a Blu-ray 3D (0x20) is H.264 too, and a stream of its own.
            c::H264 | c::H264_MVC => Codec::H264,
            c::VC1 => Codec::Vc1,
            c::MPEG2_VIDEO => Codec::Mpeg2,
            c::TRUEHD => Codec::TrueHd,
            c::DTS_HD_MA => Codec::DtsHdMa,
            c::DTS_HD_HR => Codec::DtsHdHr,
            c::DTS => Codec::Dts,
            c::AC3 => Codec::Ac3,
            c::AC3_PLUS | c::AC3_PLUS_SECONDARY => Codec::Ac3Plus,
            c::LPCM => Codec::Lpcm,
            // Secondary DTS-HD is DTS Express, which is lossy: never Master Audio.
            c::DTS_HD_SECONDARY => Codec::DtsHdHr,
            // Menus (0x91) and text subtitles (0x92) are no PGS track: they stay unknown.
            c::PG => Codec::Pgs,
            ct => Codec::Unknown(ct),
        }
    }

    /// Whether the codec is one of video, audio or subtitles.
    pub fn kind(&self) -> CodecKind {
        self.row().2
    }
}

/// Broad category of a [`Codec`] — video / audio / subtitle / unknown.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CodecKind {
    /// A picture.
    Video,
    /// Sound.
    Audio,
    /// Subtitles.
    Subtitle,
    /// A codec that is not known.
    Unknown,
}

impl std::fmt::Display for Codec {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.name())
    }
}

impl std::str::FromStr for Codec {
    type Err = ();
    fn from_str(s: &str) -> std::result::Result<Self, ()> {
        let known = Self::ALL_CODECS
            .iter()
            .find(|c| c.id() == s || c.name() == s);
        Ok(known.copied().unwrap_or(Codec::Unknown(0)))
    }
}

impl Resolution {
    /// Parse from MPLS video_format byte.
    pub fn from_video_format(vf: u8) -> Self {
        match vf {
            1 => Resolution::R480i,
            2 => Resolution::R576i,
            3 => Resolution::R480p,
            4 => Resolution::R1080i,
            5 => Resolution::R720p,
            6 => Resolution::R1080p,
            7 => Resolution::R576p,
            8 => Resolution::R2160p,
            other => {
                tracing::warn!(video_format = other, "unknown MPLS video_format byte");
                Resolution::Unknown
            }
        }
    }

    /// Width and height of the coded picture. `None` for [`Resolution::Unknown`]: never a
    /// plausible guess, nor a zero size that reads as one.
    pub fn pixels(&self) -> Option<(u32, u32)> {
        match self {
            Resolution::R480i | Resolution::R480p => Some((720, 480)),
            Resolution::R576i | Resolution::R576p => Some((720, 576)),
            Resolution::R720p => Some((1280, 720)),
            Resolution::R1080i | Resolution::R1080p => Some((1920, 1080)),
            Resolution::R2160p => Some((3840, 2160)),
            Resolution::R4320p => Some((7680, 4320)),
            Resolution::Unknown => None,
        }
    }

    /// True if this is a UHD (4K+) resolution.
    pub fn is_uhd(&self) -> bool {
        matches!(self, Resolution::R2160p | Resolution::R4320p)
    }

    /// True if this is an interlaced resolution (the `R*i` variants).
    pub fn is_interlaced(&self) -> bool {
        matches!(
            self,
            Resolution::R480i | Resolution::R576i | Resolution::R1080i
        )
    }

    /// True if this is an HD (720p+) resolution.
    pub fn is_hd(&self) -> bool {
        !self.is_sd() && *self != Resolution::Unknown
    }

    /// True if this is an SD (480/576) resolution.
    pub fn is_sd(&self) -> bool {
        matches!(
            self,
            Resolution::R480i | Resolution::R480p | Resolution::R576i | Resolution::R576p
        )
    }

    /// The progressive resolution of a picture this high, as displayed or as coded.
    pub fn from_height(h: u32) -> Self {
        match h {
            0..=480 => Resolution::R480p,
            481..=576 => Resolution::R576p,
            577..=720 => Resolution::R720p,
            // Coded heights are whole macroblocks: 1080 lines are coded as 1088, 2160 as 2176.
            721..=1088 => Resolution::R1080p,
            1089..=2176 => Resolution::R2160p,
            _ => Resolution::R4320p,
        }
    }
}

impl FrameRate {
    /// Parse from MPLS video_rate byte.
    pub fn from_video_rate(vr: u8) -> Self {
        match vr {
            1 => FrameRate::F23_976,
            2 => FrameRate::F24,
            3 => FrameRate::F25,
            4 => FrameRate::F29_97,
            6 => FrameRate::F50,
            7 => FrameRate::F59_94,
            // 5 and 8 are unassigned. The menu clip of a UHD disc carries 8, which is not 60 fps.
            other => {
                tracing::warn!(video_rate = other, "unknown MPLS video_rate byte");
                FrameRate::Unknown
            }
        }
    }

    /// Frame rate as (numerator, denominator) for precise representation.
    pub fn as_fraction(&self) -> (u32, u32) {
        match self {
            FrameRate::F23_976 => (24000, 1001),
            FrameRate::F24 => (24, 1),
            FrameRate::F25 => (25, 1),
            FrameRate::F29_97 => (30000, 1001),
            FrameRate::F30 => (30, 1),
            FrameRate::F50 => (50, 1),
            FrameRate::F59_94 => (60000, 1001),
            FrameRate::F60 => (60, 1),
            FrameRate::Unknown => (0, 1),
        }
    }
}

impl AudioChannels {
    /// Parse from MPLS audio_format byte.
    pub fn from_audio_format(af: u8) -> Self {
        match af {
            1 => AudioChannels::Mono,
            3 => AudioChannels::Stereo,
            6 => AudioChannels::Surround51,
            // 12 is the stereo + multichannel combo; the layout is not knowable here.
            12 => AudioChannels::Unknown,
            other => {
                tracing::warn!(audio_format = other, "unknown MPLS audio_format byte");
                AudioChannels::Unknown
            }
        }
    }

    // Full-range and LFE channels, the `N.M` of a layout. None for `Unknown`: a plausible guess
    // could not be told from a real layout.
    pub(crate) fn layout(&self) -> (u8, u8) {
        match self {
            AudioChannels::Mono => (1, 0),
            AudioChannels::Stereo => (2, 0),
            AudioChannels::Stereo21 => (2, 1),
            AudioChannels::Surround30 => (3, 0),
            AudioChannels::Surround31 => (3, 1),
            AudioChannels::Quad => (4, 0),
            AudioChannels::Surround41 => (4, 1),
            AudioChannels::Surround50 => (5, 0),
            AudioChannels::Surround51 => (5, 1),
            AudioChannels::Surround60 => (6, 0),
            AudioChannels::Surround61 => (6, 1),
            AudioChannels::Surround70 => (7, 0),
            AudioChannels::Surround71 => (7, 1),
            AudioChannels::Unknown => (0, 0),
        }
    }

    /// Channel count as a number, 0 if unknown.
    pub fn count(&self) -> u8 {
        let (full, lfe) = self.layout();
        full + lfe
    }

    /// Parse from channel count number.
    pub fn from_count(n: u8) -> Self {
        match n {
            1 => AudioChannels::Mono,
            2 => AudioChannels::Stereo,
            3 => AudioChannels::Stereo21,
            4 => AudioChannels::Quad,
            5 => AudioChannels::Surround50,
            6 => AudioChannels::Surround51,
            7 => AudioChannels::Surround61,
            8 => AudioChannels::Surround71,
            _ => AudioChannels::Unknown,
        }
    }

    /// The layout with this many full-range (heights included) and LFE channels; `Unknown` when
    /// no variant names it.
    #[doc(hidden)]
    pub fn from_layout(full: u8, lfe: u8) -> Self {
        let named = Self::ALL.iter().find(|c| c.layout() == (full, lfe));
        named.copied().unwrap_or(AudioChannels::Unknown)
    }
}

impl SampleRate {
    /// Parse from MPLS audio_rate byte.
    pub fn from_audio_rate(ar: u8) -> Self {
        match ar {
            1 => SampleRate::S48,
            4 => SampleRate::S96,
            5 => SampleRate::S192,
            12 => SampleRate::S48_192,
            14 => SampleRate::S48_96,
            other => {
                tracing::warn!(audio_rate = other, "unknown MPLS audio_rate byte");
                SampleRate::Unknown
            }
        }
    }

    /// Sample rate in Hz, 0 if unknown. For a combo, the extension's: the rate the whole stream
    /// plays at.
    pub fn hz(&self) -> f64 {
        match self {
            SampleRate::S44_1 => 44100.0,
            SampleRate::S48 => 48000.0,
            SampleRate::S88_2 => 88200.0,
            SampleRate::S96 | SampleRate::S48_96 => 96000.0,
            SampleRate::S176_4 => 176400.0,
            SampleRate::S192 | SampleRate::S48_192 => 192000.0,
            SampleRate::Unknown => 0.0,
        }
    }

    /// Parse from Hz value.
    pub fn from_hz(hz: u32) -> Self {
        match hz {
            44100 => SampleRate::S44_1,
            48000 => SampleRate::S48,
            88200 => SampleRate::S88_2,
            96000 => SampleRate::S96,
            176400 => SampleRate::S176_4,
            192000 => SampleRate::S192,
            _ => SampleRate::Unknown,
        }
    }
}
