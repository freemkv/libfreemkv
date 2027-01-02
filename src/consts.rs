//! Physical media constants — the single source of truth.
//!
//! Naming convention: a constant is prefixed by the **narrowest scope where it
//! is valid**. A value common to all optical media carries no prefix; a value
//! specific to a container/format/disc-type is prefixed by it
//! (`TS_`, `BD_`, …). Define each physical quantity here exactly once and import
//! it — never re-declare a bare literal or a local copy.

/// Bytes per logical sector on every optical medium freemkv reads
/// (Blu-ray, DVD-Video, CD-ROM Mode 1). Universal — hence unprefixed.
///
/// `usize` because its dominant use is buffer sizing and slice indexing, where
/// Rust *requires* `usize` (`vec![0u8; SECTOR_BYTES]`, `buf.len() < SECTOR_BYTES`).
/// For byte-offset / capacity arithmetic — which is `u64` because a disc can
/// exceed 4 GiB — use [`SECTOR_BYTES_U64`] instead of casting at each site.
pub(crate) const SECTOR_BYTES: usize = 2048;

/// [`SECTOR_BYTES`] as `u64`, for byte-offset and capacity arithmetic. The
/// single `usize → u64` boundary cast lives here, once, so offset math across
/// the workspace reads as `sectors * SECTOR_BYTES_U64` with no per-site cast.
pub const SECTOR_BYTES_U64: u64 = SECTOR_BYTES as u64;

/// Milliseconds per second. For turning a byte count ÷ bytes-per-second into a
/// movie-time figure (`bytes / bps * MILLIS_PER_SEC`) without a bare `1000.0`.
pub(crate) const MILLIS_PER_SEC: f64 = 1_000.0;

/// Bytes per MPEG-2 transport-stream packet. Common to all MPEG-TS, not just
/// Blu-ray — prefixed by the format, not a disc type.
pub(crate) const TS_PACKET_BYTES: usize = 188;

/// Bytes in an MPEG-2 transport-stream packet header: sync byte, the
/// flags/PID word, and the adaptation/continuity byte.
pub(crate) const TS_HEADER_BYTES: usize = 4;

/// Bytes in the arrival-timestamp prefix a Blu-ray M2TS prepends to each TS
/// packet to form a source packet. Same width as a TS header but a distinct
/// quantity ([`TS_HEADER_BYTES`]) — do not conflate.
pub(crate) const BD_TIMESTAMP_PREFIX_BYTES: usize = 4;

/// Bytes of payload in an MPEG-2 transport-stream packet:
/// [`TS_PACKET_BYTES`] minus the [`TS_HEADER_BYTES`] header.
pub(crate) const TS_PAYLOAD_BYTES: usize = TS_PACKET_BYTES - TS_HEADER_BYTES;

/// Bytes per Blu-ray M2TS *source packet*: a TS packet ([`TS_PACKET_BYTES`])
/// prefixed with the [`BD_TIMESTAMP_PREFIX_BYTES`] arrival-timestamp header.
/// A BDAV/M2TS construct only — DVD VOBs have no source packets — hence `BD_`.
pub(crate) const BD_SOURCE_PACKET_BYTES: usize = TS_PACKET_BYTES + BD_TIMESTAMP_PREFIX_BYTES;

/// Elementary-stream coding-type codes — the single source of truth for the
/// byte that identifies a stream's codec.
///
/// Shared registry for the MPEG-TS PMT `stream_type` and the Blu-ray STN/CLPI
/// `stream_coding_type`, which use the same value space. Unprefixed because
/// every consumer of either spec reads or writes this one byte. Each constant
/// is `u8`: the spec defines an 8-bit field, so the code compares it directly
/// against a buffer byte with no casts.
pub mod coding_type {
    /// MPEG-2 video (ISO/IEC 13818-1 Table 2-34).
    pub(crate) const MPEG2_VIDEO: u8 = 0x02;
    /// H.264 / AVC video (ISO/IEC 13818-1 Table 2-34).
    pub const H264: u8 = 0x1B;
    /// H.264 / MVC dependent view (Blu-ray 3D right-eye substream). Carried in
    /// the SSIF interleaved stream under its own PID; the base view is [`H264`].
    /// ISO/IEC 13818-1 stream_type 0x20 (MVC video sub-bitstream).
    pub(crate) const H264_MVC: u8 = 0x20;
    /// HEVC / H.265 video (ISO/IEC 13818-1 Table 2-34, 2015 amendment).
    pub const HEVC: u8 = 0x24;
    /// SMPTE VC-1 video (BD-ROM convention, ISO user-private range).
    pub(crate) const VC1: u8 = 0xEA;

    /// LPCM audio (BD-ROM convention).
    pub(crate) const LPCM: u8 = 0x80;
    /// Dolby Digital (AC-3) audio (BD-ROM / ATSC A/52 convention).
    pub(crate) const AC3: u8 = 0x81;
    /// DTS audio (BD-ROM convention).
    pub const DTS: u8 = 0x82;
    /// Dolby TrueHD audio (BD-ROM convention).
    pub const TRUEHD: u8 = 0x83;
    /// Dolby Digital Plus (E-AC-3 / AC-3+) audio (BD-ROM convention).
    pub(crate) const AC3_PLUS: u8 = 0x84;
    /// DTS-HD High Resolution audio (BD-ROM Part 3-1).
    pub(crate) const DTS_HD_HR: u8 = 0x85;
    /// DTS-HD Master Audio (lossless) (BD-ROM Part 3-1).
    pub(crate) const DTS_HD_MA: u8 = 0x86;

    /// Presentation Graphics — PG subtitle stream (BD-ROM HDMV).
    pub(crate) const PG: u8 = 0x90;
    /// Interactive Graphics — IG / BD-J menu overlay, NOT a subtitle (BD-ROM HDMV).
    pub(crate) const IG: u8 = 0x91;
    /// Text subtitle stream (BD-ROM HDMV).
    pub(crate) const TEXT_SUBTITLE: u8 = 0x92;

    /// Secondary Dolby Digital Plus audio (BD-ROM convention).
    pub(crate) const AC3_PLUS_SECONDARY: u8 = 0xA1;
    /// Secondary DTS-HD audio — DTS Express / DTS-HD LBR, a LOSSY low-bitrate
    /// stream for picture-in-picture and BD-J mixing (BD-ROM Part 3
    /// `stream_coding_type` table). The lossless primary is [`DTS_HD_MA`]
    /// (0x86); this code is its lossy secondary counterpart, parallel to
    /// [`AC3_PLUS_SECONDARY`] (0xA1) on the Dolby side.
    pub(crate) const DTS_HD_SECONDARY: u8 = 0xA2;
}

/// MPEG PES `stream_id` codes — the byte after the `00 00 01` start-code prefix
/// that identifies an elementary stream's role in a PES packet (ISO/IEC
/// 13818-1 Table 2-22). Shared by the program-stream demuxer and the TS/M2TS
/// muxers, so defined here once. Each is `u8` (matches the byte on the wire).
pub mod pes_stream_id {
    /// Video stream (`1110 xxxx`; freemkv emits the base id `0xE0`).
    pub(crate) const VIDEO: u8 = 0xE0;
    /// MPEG audio stream (`110x xxxx`; 11172-3/13818-3/13818-7, freemkv emits `0xC0`).
    pub(crate) const MPEG_AUDIO: u8 = 0xC0;
    /// system_header start code — the MPEG-PS `00 00 01 BB` structural header
    /// (rate/bound bounds), never an elementary stream. On a DVD NAV pack it
    /// follows the pack header, so it lands at sector offset 0x11.
    pub(crate) const SYSTEM_HEADER: u8 = 0xBB;
    /// program_stream_map — the `00 00 01 BC` structural table (MS-8).
    pub(crate) const PROGRAM_STREAM_MAP: u8 = 0xBC;
    /// private_stream_1 — AC-3 / DTS / LPCM / PGS subtitle payloads.
    pub(crate) const PRIVATE_STREAM_1: u8 = 0xBD;
    /// padding_stream — stuffing bytes only, no payload to demux.
    pub(crate) const PADDING_STREAM: u8 = 0xBE;
    /// private_stream_2 — DVD navigation (PCI/DSI); carries no muxable ES.
    pub(crate) const PRIVATE_STREAM_2: u8 = 0xBF;

    /// Highest video stream_id — the `1110 xxxx` video range tops out at 0xEF.
    pub(crate) const VIDEO_MAX: u8 = 0xEF;

    /// Inclusive range of the PES `stream_id`s from [`PRIVATE_STREAM_1`] (0xBD) through
    /// [`VIDEO_MAX`] (0xEF). It includes [`PADDING_STREAM`] and [`PRIVATE_STREAM_2`], which
    /// carry no elementary stream: test for those first. Pack (0xBA), system-header (0xBB)
    /// and program-end (0xB9) codes are below it.
    pub(crate) const PAYLOAD_RANGE: core::ops::RangeInclusive<u8> = PRIVATE_STREAM_1..=VIDEO_MAX;
}
