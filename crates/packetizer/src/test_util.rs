//! Packets, frames and elementary streams for tests.

pub mod dolby;
pub mod dts;
pub mod mp2;
pub mod pgs;

pub use titles::test_util::{audio_stream, clip};

use crate::{Frame, Packet};

pub fn pes_frame(track: usize, pts: i64, keyframe: bool, data: Vec<u8>) -> Frame {
    Frame {
        track,
        pts,
        keyframe,
        data,
        source: None,
        duration_ns: None,
        discard_padding_ns: 0,
        coding: None,
    }
}

pub fn pes_packet(pid: u16, pts: Option<i64>, data: Vec<u8>) -> Packet {
    Packet {
        pid,
        pts,
        dts: None,
        data,
        source: None,
        discontinuity: false,
    }
}
