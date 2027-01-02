//! Clip information (`BDMV/CLIPINF/*.clpi`): what describes one stream file of a Blu-ray.
//!
//! Only the number of packets is read. The tables behind it repeat what the playlists say, and a
//! clip is read whole, so its entry points are not needed.

use crate::bytes::be32_at;
use crate::error::{Error, Result};

/// Bytes of a CLPI the scan needs: the header through `source_packet_count` (56..60).
/// The scan reads only this prefix, never the tables behind it.
pub const HEADER_BYTES: usize = 60;

/// The number of 192-byte packets in the clip, from the head of its CLPI file (at least
/// [`HEADER_BYTES`] of it, or all of it). A file cut before the number gives 0, unknown. It fails
/// on a bad magic or a head under 16 bytes.
pub fn packet_count(data: &[u8]) -> Result<u32> {
    // 16 bytes reach the section offsets; below that, nothing usable.
    if data.len() < 16 || &data[0..4] != b"HDMV" {
        return Err(Error::Clpi);
    }
    // ClipInfo section at offset 40
    // source_packet_count at offset 40 + 4(len) + 2(reserved) + 1(stream_type) + 1(app_type) + 4(reserved) + 4(ts_rate)
    Ok(be32_at(data, 56).unwrap_or(0))
}

#[cfg(test)]
#[path = "clpi_tests.rs"]
mod tests;
