//! Sizes and stream ids of MPEG transport and program streams.

/// Bytes per MPEG-2 transport-stream packet. Common to all MPEG-TS, not just
/// Blu-ray — prefixed by the format, not a disc type.
pub const TS_PACKET_BYTES: usize = 188;

/// Bytes in an MPEG-2 transport-stream packet header: sync byte, the
/// flags/PID word, and the adaptation/continuity byte.
pub const TS_HEADER_BYTES: usize = 4;

/// Bytes in the arrival-timestamp prefix a Blu-ray M2TS prepends to each TS
/// packet to form a source packet. Same width as a TS header but a distinct
/// quantity ([`TS_HEADER_BYTES`]) — do not conflate.
pub const BD_TIMESTAMP_PREFIX_BYTES: usize = 4;

/// Bytes of payload in an MPEG-2 transport-stream packet:
/// [`TS_PACKET_BYTES`] minus the [`TS_HEADER_BYTES`] header.
pub const TS_PAYLOAD_BYTES: usize = TS_PACKET_BYTES - TS_HEADER_BYTES;

/// Bytes per Blu-ray M2TS *source packet*: a TS packet ([`TS_PACKET_BYTES`])
/// prefixed with the [`BD_TIMESTAMP_PREFIX_BYTES`] arrival-timestamp header.
/// A BDAV/M2TS construct only — DVD VOBs have no source packets — hence `BD_`.
pub const BD_SOURCE_PACKET_BYTES: usize = TS_PACKET_BYTES + BD_TIMESTAMP_PREFIX_BYTES;

/// MPEG PES `stream_id` codes — the byte after the `00 00 01` start-code prefix
/// that identifies an elementary stream's role in a PES packet (ISO/IEC
/// 13818-1 Table 2-22). Shared by the program-stream demuxer and the TS/M2TS
/// muxers, so defined here once. Each is `u8` (matches the byte on the wire).
pub mod pes_stream_id {
    /// Video stream (`1110 xxxx`; freemkv emits the base id `0xE0`).
    pub const VIDEO: u8 = 0xE0;
    /// MPEG audio stream (`110x xxxx`; 11172-3/13818-3/13818-7, freemkv emits `0xC0`).
    pub const MPEG_AUDIO: u8 = 0xC0;
    /// system_header start code — the MPEG-PS `00 00 01 BB` structural header
    /// (rate/bound bounds), never an elementary stream. On a DVD NAV pack it
    /// follows the pack header, so it lands at sector offset 0x11.
    pub const SYSTEM_HEADER: u8 = 0xBB;
    /// program_stream_map — the `00 00 01 BC` structural table (MS-8).
    pub const PROGRAM_STREAM_MAP: u8 = 0xBC;
    /// private_stream_1 — AC-3 / DTS / LPCM / PGS subtitle payloads.
    pub const PRIVATE_STREAM_1: u8 = 0xBD;
    /// padding_stream — stuffing bytes only, no payload to demux.
    pub const PADDING_STREAM: u8 = 0xBE;
    /// private_stream_2 — DVD navigation (PCI/DSI); carries no muxable ES.
    pub const PRIVATE_STREAM_2: u8 = 0xBF;

    /// Highest video stream_id — the `1110 xxxx` video range tops out at 0xEF.
    pub const VIDEO_MAX: u8 = 0xEF;

    /// Inclusive range of the PES `stream_id`s from [`PRIVATE_STREAM_1`] (0xBD) through
    /// [`VIDEO_MAX`] (0xEF). It includes [`PADDING_STREAM`] and [`PRIVATE_STREAM_2`], which
    /// carry no elementary stream: test for those first. Pack (0xBA), system-header (0xBB)
    /// and program-end (0xB9) codes are below it.
    pub const PAYLOAD_RANGE: core::ops::RangeInclusive<u8> = PRIVATE_STREAM_1..=VIDEO_MAX;
}
