//! The streams of a title: video, audio and subtitle tracks and their codec properties.

use super::{LabelPurpose, LabelQualifier, Lang};

/// A stream within a title.
#[derive(Debug, Clone)]
pub enum Stream {
    Video(VideoStream),
    Audio(AudioStream),
    Subtitle(SubtitleStream),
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
    /// Intended display aspect ratio as `(num, den)` when the coded pixels are
    /// **anamorphic** (display shape ≠ pixel grid) — e.g. DVD 720x576 shown as
    /// 16:9 → `Some((16, 9))`. `None` means square pixels for HD/UHD, and unknown for
    /// Blu-ray SD, whose aspect the playlist does not give; the coded size is then
    /// used. Consumed by the MKV muxer to write DisplayWidth/DisplayHeight;
    /// passthrough muxers (TS/M2TS) ignore it: the elementary stream carries it.
    pub display_aspect: Option<(u32, u32)>,
    /// Whether this is a secondary stream (PiP, Dolby Vision EL)
    pub secondary: bool,
    /// Extra label (e.g. "Dolby Vision EL")
    pub label: std::borrow::Cow<'static, str>,
    /// CICP colour signalling (matrix, transfer, primaries, full_range) MEASURED
    /// from the bitstream — HEVC/H.264 VUI `colour_description` or MPEG-2
    /// `sequence_display_extension`. `Some(...)` takes precedence over the
    /// coarse `color_space` enum (a playlist nibble / PAL-NTSC guess); `None`
    /// means the bitstream did not state it, so the enum-derived triplet is used.
    /// Codes are ITU-T H.273 (CICP); `range` is 1 = limited/TV, 2 = full.
    pub measured_cicp: Option<MeasuredCicp>,
}

/// Label marking a video stream as the Blu-ray 3D **MVC dependent (right-eye)
/// view** — the paired substream of the AVC base view. Set by the BD scan
/// (`bluray.rs`) and recognised by the mux path (`resolve.rs` builds its parser
/// in param-set-preserving mode; `mkvstream.rs` folds it into the base track as
/// per-frame `BlockAdditional`). Single source of truth for the contract.
pub const MVC_DEPENDENT_LABEL: &str = "MVC dependent view (3D right eye)";

impl VideoStream {
    /// The label text (empty when none).
    pub fn label_str(&self) -> &str {
        &self.label
    }

    /// Whether this video stream is the MVC dependent (right-eye) view — the
    /// 3D substream that the muxer merges into the base track as a per-frame
    /// `BlockAdditional` rather than emitting as an independent track.
    pub fn is_mvc_dependent(&self) -> bool {
        self.label == MVC_DEPENDENT_LABEL
    }
}

/// Measured CICP colour signalling read directly from a video elementary stream
/// (ITU-T H.273). Preferred over the coarse [`ColorSpace`] enum when present.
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
    /// Whether this is a secondary stream (commentary)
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
    /// The label text (empty when none).
    pub fn label_str(&self) -> &str {
        &self.label
    }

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
    Hevc,
    H264,
    Vc1,
    Mpeg2,
    Mpeg1,
    Av1,
    // Audio
    TrueHd,
    DtsHdMa,
    DtsHdHr,
    Dts,
    Ac3,
    Ac3Plus,
    Lpcm,
    Aac,
    Mp2,
    Mp3,
    Flac,
    Opus,
    // Subtitle
    Pgs,
    DvdSub,
    Srt,
    Ssa,
    // Unknown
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
    Sdr,
    Hdr10,
    Hdr10Plus,
    DolbyVision,
    Hlg,
}

/// Color space.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum ColorSpace {
    Bt709,
    Bt2020,
    /// SD PAL/576-line colorimetry (ITU-R BT.470 System B/G — primaries 5,
    /// transfer 5, matrix 5). DVDs are SD, not HD: stamping BT.709 mis-tags
    /// their colour.
    Bt470bg,
    /// SD NTSC/480-line colorimetry (SMPTE 170M / BT.601-525 — primaries 6,
    /// transfer 6, matrix 6).
    Smpte170m,
    Unknown,
}

// ─── Display helpers ────────────────────────────────────────────────────────

impl Codec {
    /// Human-readable display name.
    pub fn name(&self) -> &'static str {
        match self {
            Codec::Hevc => "HEVC",
            Codec::H264 => "H.264",
            Codec::Vc1 => "VC-1",
            Codec::Mpeg2 => "MPEG-2",
            Codec::Mpeg1 => "MPEG-1",
            Codec::Av1 => "AV1",
            Codec::TrueHd => "TrueHD",
            Codec::DtsHdMa => "DTS-HD MA",
            Codec::DtsHdHr => "DTS-HD HR",
            Codec::Dts => "DTS",
            Codec::Ac3 => "AC-3",
            Codec::Ac3Plus => "EAC-3",
            Codec::Lpcm => "LPCM",
            Codec::Aac => "AAC",
            Codec::Mp2 => "MP2",
            Codec::Mp3 => "MP3",
            Codec::Flac => "FLAC",
            Codec::Opus => "Opus",
            Codec::Pgs => "PGS",
            Codec::DvdSub => "DVD Subtitle",
            Codec::Srt => "SRT",
            Codec::Ssa => "SSA",
            Codec::Unknown(_) => "Unknown",
        }
    }

    /// Compact identifier for serialization (lowercase, no spaces).
    pub fn id(&self) -> &'static str {
        match self {
            Codec::Hevc => "hevc",
            Codec::H264 => "h264",
            Codec::Vc1 => "vc1",
            Codec::Mpeg2 => "mpeg2",
            Codec::Mpeg1 => "mpeg1",
            Codec::Av1 => "av1",
            Codec::TrueHd => "truehd",
            Codec::DtsHdMa => "dtshd_ma",
            Codec::DtsHdHr => "dtshd_hr",
            Codec::Dts => "dts",
            Codec::Ac3 => "ac3",
            Codec::Ac3Plus => "eac3",
            Codec::Lpcm => "lpcm",
            Codec::Aac => "aac",
            Codec::Mp2 => "mp2",
            Codec::Mp3 => "mp3",
            Codec::Flac => "flac",
            Codec::Opus => "opus",
            Codec::Pgs => "pgs",
            Codec::DvdSub => "dvdsub",
            Codec::Srt => "srt",
            Codec::Ssa => "ssa",
            Codec::Unknown(_) => "unknown",
        }
    }

    // Every variant but `Unknown`, which `FromStr` falls back to. Add a new one here too: the
    // compiler does not check this list.
    pub(super) const ALL_CODECS: &[Codec] = &[
        Codec::Hevc,
        Codec::H264,
        Codec::Vc1,
        Codec::Mpeg2,
        Codec::Mpeg1,
        Codec::Av1,
        Codec::TrueHd,
        Codec::DtsHdMa,
        Codec::DtsHdHr,
        Codec::Dts,
        Codec::Ac3,
        Codec::Ac3Plus,
        Codec::Lpcm,
        Codec::Aac,
        Codec::Mp2,
        Codec::Mp3,
        Codec::Flac,
        Codec::Opus,
        Codec::Pgs,
        Codec::DvdSub,
        Codec::Srt,
        Codec::Ssa,
    ];

    pub(crate) fn from_coding_type(ct: u8) -> Self {
        use crate::consts::coding_type as c;
        match ct {
            c::HEVC => Codec::Hevc,
            // 0x1B base-view AVC and 0x20 MVC dependent-view (Blu-ray 3D right
            // eye) are both H.264; mapping 0x20 to video lets the PMT scan
            // enumerate the dependent view as its own SSIF stream — the basis of 3D.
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
            // 0xA2 is the SECONDARY DTS-HD stream: DTS Express / DTS-HD LBR, a
            // LOSSY low-bitrate extension (parallel to 0xA1 secondary E-AC-3), NOT
            // DTS-HD MA (0x86); mapping it as lossless would misreport quality.
            c::DTS_HD_SECONDARY => Codec::DtsHdHr,
            // PG (0x90) = Presentation Graphics (subtitles). IG (0x91, menus) and
            // TEXT_SUBTITLE (0x92) are distinct types and fall through to Unknown
            // so the PMT/STN walker drops them instead of faking a PGS track.
            c::PG => Codec::Pgs,
            ct => Codec::Unknown(ct),
        }
    }

    /// Broad stream category for a codec. Used by demuxers to decide
    /// whether a PMT/STN entry becomes a video, audio, or subtitle
    /// `Stream` without duplicating per-codec knowledge.
    pub fn kind(&self) -> CodecKind {
        match self {
            Codec::Hevc | Codec::H264 | Codec::Vc1 | Codec::Mpeg2 | Codec::Mpeg1 | Codec::Av1 => {
                CodecKind::Video
            }
            Codec::TrueHd
            | Codec::DtsHdMa
            | Codec::DtsHdHr
            | Codec::Dts
            | Codec::Ac3
            | Codec::Ac3Plus
            | Codec::Lpcm
            | Codec::Aac
            | Codec::Mp2
            | Codec::Mp3
            | Codec::Flac
            | Codec::Opus => CodecKind::Audio,
            Codec::Pgs | Codec::DvdSub | Codec::Srt | Codec::Ssa => CodecKind::Subtitle,
            Codec::Unknown(_) => CodecKind::Unknown,
        }
    }
}

/// Broad category of a [`Codec`] — video / audio / subtitle / unknown.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CodecKind {
    Video,
    Audio,
    Subtitle,
    Unknown,
}

impl std::fmt::Display for Codec {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.name())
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

    /// Pixel dimensions (width, height). `None` when the resolution is
    /// [`Resolution::Unknown`] — "no dimensions", not a guess. SD frames are
    /// the DVD-Video coded pictures (BT.601 525/60, 625/50 active area); HD
    /// frames are the BD-ROM part 3 video formats; 3840x2160 is UHD BD.
    /// `Unknown` deliberately does NOT fabricate a plausible 1920x1080 or
    /// `(0, 0)`: every caller must positively check the variant, and each
    /// makes a DIFFERENT decision on `None` (Matroska/VobSub omit the field,
    /// MP4 must refuse per ISO/IEC 14496-12's mandatory width/height).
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
        !matches!(
            self,
            Resolution::R480i
                | Resolution::R480p
                | Resolution::R576i
                | Resolution::R576p
                | Resolution::Unknown
        )
    }

    /// True if this is an SD (480/576) resolution.
    pub fn is_sd(&self) -> bool {
        matches!(
            self,
            Resolution::R480i | Resolution::R480p | Resolution::R576i | Resolution::R576p
        )
    }

    /// Parse from pixel height, displayed or coded (e.g. from an MKV track or a sequence
    /// header).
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

// Display for Resolution is generated by enum_str! macro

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
            // 5 and 8 are unassigned (libbluray, MediaInfo, tsMuxer); a UHD menu clip
            // carries 8, which is not a statement of 60 fps.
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

// Display for FrameRate is generated by enum_str! macro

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

    /// Channel count as a number.
    pub fn count(&self) -> u8 {
        match self {
            AudioChannels::Mono => 1,
            AudioChannels::Stereo => 2,
            AudioChannels::Stereo21 | AudioChannels::Surround30 => 3,
            AudioChannels::Quad | AudioChannels::Surround31 => 4,
            AudioChannels::Surround50 | AudioChannels::Surround41 => 5,
            AudioChannels::Surround51 | AudioChannels::Surround60 => 6,
            AudioChannels::Surround61 | AudioChannels::Surround70 => 7,
            AudioChannels::Surround71 => 8,
            // 0, not a plausible guess like 6 — a fake count once let the json://
            // sink report a confident 5.1 for audio its own fields called "unknown".
            // 0 is what Matroska/sinks already coerce Unknown to, and is obviously wrong.
            AudioChannels::Unknown => 0,
        }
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

    /// Exact layout from full-range (heights included) and LFE channel counts,
    /// the `N.M` label; `Unknown` when no variant names it.
    pub(crate) fn from_layout(full: u8, lfe: u8) -> Self {
        match (full, lfe) {
            (1, 0) => AudioChannels::Mono,
            (2, 0) => AudioChannels::Stereo,
            (2, 1) => AudioChannels::Stereo21,
            (3, 0) => AudioChannels::Surround30,
            (3, 1) => AudioChannels::Surround31,
            (4, 0) => AudioChannels::Quad,
            (4, 1) => AudioChannels::Surround41,
            (5, 0) => AudioChannels::Surround50,
            (5, 1) => AudioChannels::Surround51,
            (6, 0) => AudioChannels::Surround60,
            (6, 1) => AudioChannels::Surround61,
            (7, 0) => AudioChannels::Surround70,
            (7, 1) => AudioChannels::Surround71,
            _ => AudioChannels::Unknown,
        }
    }
}

// Display for AudioChannels is generated by enum_str! macro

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

    /// Sample rate in Hz. For a combo, the extension's: the rate the whole stream plays at.
    pub fn hz(&self) -> f64 {
        match self {
            SampleRate::S44_1 => 44100.0,
            SampleRate::S48 => 48000.0,
            SampleRate::S88_2 => 88200.0,
            SampleRate::S96 | SampleRate::S48_96 => 96000.0,
            SampleRate::S176_4 => 176400.0,
            SampleRate::S192 | SampleRate::S48_192 => 192000.0,
            // 0.0, not 48000.0 — see AudioChannels::count. A fabricated rate is
            // indistinguishable from a real one; a zero is not.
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

// Display for SampleRate is generated by enum_str! macro

impl HdrFormat {
    pub fn name(&self) -> &'static str {
        match self {
            HdrFormat::Sdr => "SDR",
            HdrFormat::Hdr10 => "HDR10",
            HdrFormat::Hdr10Plus => "HDR10+",
            HdrFormat::DolbyVision => "Dolby Vision",
            HdrFormat::Hlg => "HLG",
        }
    }

    // Every variant: `FromStr` searches this list. Add a new one here too: the compiler does not
    // check it.
    const ALL_HDR: &[HdrFormat] = &[
        HdrFormat::Sdr,
        HdrFormat::Hdr10,
        HdrFormat::Hdr10Plus,
        HdrFormat::DolbyVision,
        HdrFormat::Hlg,
    ];

    /// Compact identifier for serialization.
    pub fn id(&self) -> &'static str {
        match self {
            HdrFormat::Sdr => "sdr",
            HdrFormat::Hdr10 => "hdr10",
            HdrFormat::Hdr10Plus => "hdr10+",
            HdrFormat::DolbyVision => "dv",
            HdrFormat::Hlg => "hlg",
        }
    }
}

impl std::fmt::Display for HdrFormat {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.name())
    }
}

impl ColorSpace {
    pub fn name(&self) -> &'static str {
        match self {
            ColorSpace::Bt709 => "BT.709",
            ColorSpace::Bt2020 => "BT.2020",
            ColorSpace::Bt470bg => "BT.470BG",
            ColorSpace::Smpte170m => "SMPTE 170M",
            ColorSpace::Unknown => "",
        }
    }

    // Every variant: `FromStr` searches this list. Add a new one here too: the compiler does not
    // check it.
    const ALL_CS: &[ColorSpace] = &[
        ColorSpace::Bt709,
        ColorSpace::Bt2020,
        ColorSpace::Bt470bg,
        ColorSpace::Smpte170m,
        ColorSpace::Unknown,
    ];

    /// Compact identifier for serialization (round-trips via `FromStr`).
    pub fn id(&self) -> &'static str {
        match self {
            ColorSpace::Bt709 => "bt709",
            ColorSpace::Bt2020 => "bt2020",
            ColorSpace::Bt470bg => "bt470bg",
            ColorSpace::Smpte170m => "smpte170m",
            ColorSpace::Unknown => "unknown",
        }
    }
}

impl std::fmt::Display for ColorSpace {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.name())
    }
}

impl std::str::FromStr for ColorSpace {
    type Err = ();
    fn from_str(s: &str) -> std::result::Result<Self, ()> {
        for v in ColorSpace::ALL_CS {
            if v.id() == s {
                return Ok(*v);
            }
        }
        // Also accept display names (e.g. "BT.2020").
        for v in ColorSpace::ALL_CS {
            if v.name() == s {
                return Ok(*v);
            }
        }
        Ok(ColorSpace::Unknown)
    }
}

// ─── FromStr impls ─────────────────────────────────────────────────────────
// Each `enum_str!` type has one (string, variant) table behind its Display and FromStr. Codec,
// HdrFormat and ColorSpace write `name()` and `id()` by hand; their FromStr reads those back.

macro_rules! enum_str {
    ($name:ident, $default:expr, [ $( ($s:expr, $v:expr) ),* $(,)? ]) => {
        impl $name {
            const ALL: &[(&'static str, $name)] = &[ $( ($s, $v), )* ];
        }
        impl std::fmt::Display for $name {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                for (s, v) in $name::ALL {
                    if v == self { return f.write_str(s); }
                }
                // Unknown is kept out of ALL so FromStr("unknown") round-trips via
                // $default without a duplicate key; display it visibly rather than
                // an empty string, which produced blank metadata in labels/logs.
                f.write_str("unknown")
            }
        }
        impl std::str::FromStr for $name {
            type Err = ();
            fn from_str(s: &str) -> std::result::Result<Self, ()> {
                for (k, v) in $name::ALL {
                    if *k == s { return Ok(*v); }
                }
                Ok($default)
            }
        }
    };
}

enum_str!(
    Resolution,
    Resolution::Unknown,
    [
        ("480i", Resolution::R480i),
        ("480p", Resolution::R480p),
        ("576i", Resolution::R576i),
        ("576p", Resolution::R576p),
        ("720p", Resolution::R720p),
        ("1080i", Resolution::R1080i),
        ("1080p", Resolution::R1080p),
        ("2160p", Resolution::R2160p),
        ("4320p", Resolution::R4320p),
    ]
);

enum_str!(
    FrameRate,
    FrameRate::Unknown,
    [
        ("23.976", FrameRate::F23_976),
        ("24", FrameRate::F24),
        ("25", FrameRate::F25),
        ("29.97", FrameRate::F29_97),
        ("30", FrameRate::F30),
        ("50", FrameRate::F50),
        ("59.94", FrameRate::F59_94),
        ("60", FrameRate::F60),
    ]
);

enum_str!(
    AudioChannels,
    AudioChannels::Unknown,
    [
        ("mono", AudioChannels::Mono),
        ("stereo", AudioChannels::Stereo),
        ("2.1", AudioChannels::Stereo21),
        ("3.0", AudioChannels::Surround30),
        ("3.1", AudioChannels::Surround31),
        ("4.0", AudioChannels::Quad),
        ("4.1", AudioChannels::Surround41),
        ("5.0", AudioChannels::Surround50),
        ("5.1", AudioChannels::Surround51),
        ("6.0", AudioChannels::Surround60),
        ("6.1", AudioChannels::Surround61),
        ("7.0", AudioChannels::Surround70),
        ("7.1", AudioChannels::Surround71),
    ]
);

enum_str!(
    SampleRate,
    SampleRate::Unknown,
    [
        ("44.1kHz", SampleRate::S44_1),
        ("48kHz", SampleRate::S48),
        ("88.2kHz", SampleRate::S88_2),
        ("96kHz", SampleRate::S96),
        ("176.4kHz", SampleRate::S176_4),
        ("192kHz", SampleRate::S192),
        ("48/96kHz", SampleRate::S48_96),
        ("48/192kHz", SampleRate::S48_192),
    ]
);

impl std::str::FromStr for Codec {
    type Err = ();
    fn from_str(s: &str) -> std::result::Result<Self, ()> {
        for v in Codec::ALL_CODECS {
            if v.id() == s {
                return Ok(*v);
            }
        }
        // Also accept display names
        for v in Codec::ALL_CODECS {
            if v.name() == s {
                return Ok(*v);
            }
        }
        Ok(Codec::Unknown(0))
    }
}

impl std::str::FromStr for HdrFormat {
    type Err = ();
    fn from_str(s: &str) -> std::result::Result<Self, ()> {
        for v in HdrFormat::ALL_HDR {
            if v.id() == s {
                return Ok(*v);
            }
        }
        // Also accept display names
        for v in HdrFormat::ALL_HDR {
            if v.name() == s {
                return Ok(*v);
            }
        }
        // An unrecognised string is an error, not silently SDR. ("sdr"/"SDR"
        // already matched above.) Callers that want SDR-on-unknown opt in
        // explicitly with `.unwrap_or(HdrFormat::Sdr)` (e.g. mux/meta.rs).
        Err(())
    }
}
