//! Title and frame parts for tests: each function takes what a test is about and fills in the
//! rest.

pub(crate) use titles::test_util::*;

use crate::mux::ts::PesPacket;
use crate::pes::PesFrame;

pub(crate) fn pes_frame(track: usize, pts: i64, keyframe: bool, data: Vec<u8>) -> PesFrame {
    PesFrame {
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

pub(crate) fn pes_packet(pid: u16, pts: Option<i64>, data: Vec<u8>) -> PesPacket {
    PesPacket {
        pid,
        pts,
        dts: None,
        data,
        source: None,
        discontinuity: false,
    }
}
