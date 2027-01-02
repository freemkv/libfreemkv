//! The byte that says how an elementary stream is coded: `stream_type` in an MPEG-TS PMT,
//! `stream_coding_type` in a Blu-ray playlist. Both use one value space (ISO/IEC 13818-1 Table
//! 2-34; the codes from 0x80 are the BD-ROM's, in the user-private range).

/// MPEG-2 video.
pub const MPEG2_VIDEO: u8 = 0x02;
/// H.264.
pub const H264: u8 = 0x1B;
/// The MVC dependent view of a 3D Blu-ray (right eye), under its own PID; the base view is
/// [`H264`].
pub const H264_MVC: u8 = 0x20;
/// H.265.
pub const HEVC: u8 = 0x24;
/// SMPTE VC-1.
pub const VC1: u8 = 0xEA;

/// Sound that is not compressed.
pub const LPCM: u8 = 0x80;
/// Dolby Digital.
pub const AC3: u8 = 0x81;
/// DTS.
pub const DTS: u8 = 0x82;
/// Dolby TrueHD, lossless.
pub const TRUEHD: u8 = 0x83;
/// Dolby Digital Plus (E-AC-3).
pub const AC3_PLUS: u8 = 0x84;
/// DTS-HD High Resolution.
pub const DTS_HD_HR: u8 = 0x85;
/// DTS-HD Master Audio, lossless.
pub const DTS_HD_MA: u8 = 0x86;

/// Presentation Graphics: subtitles.
pub const PG: u8 = 0x90;
/// Interactive Graphics: a menu overlay, not a subtitle.
pub const IG: u8 = 0x91;
/// Subtitles as text, not as pictures.
pub const TEXT_SUBTITLE: u8 = 0x92;

/// Dolby Digital Plus as secondary audio.
pub const AC3_PLUS_SECONDARY: u8 = 0xA1;
/// DTS Express (DTS-HD LBR) as secondary audio: lossy, unlike [`DTS_HD_MA`].
pub const DTS_HD_SECONDARY: u8 = 0xA2;
