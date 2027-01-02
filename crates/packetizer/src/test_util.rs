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

// A PES of the audio tests' PID.
pub fn make_pes(data: Vec<u8>, pts: Option<i64>) -> Packet {
    pes_packet(0x1100, pts, data)
}

/// Frames of a TrueHD track cut by the parser from packets of (units, PTS in 90 kHz ticks).
pub fn truehd_frames(track: usize, packets: &[(usize, i64)]) -> Vec<Frame> {
    use crate::codec::{CodecParser as _, truehd::TrueHdParser};
    // 200 bytes long by its header, and no restart point.
    let mut unit = vec![0x11; 200];
    unit[..4].copy_from_slice(&[0, 100, 0, 0]);
    let mut parser = TrueHdParser::new();
    let mut units = Vec::new();
    for &(n, pts) in packets {
        units.extend(parser.parse(&make_pes(unit.repeat(n), Some(pts))));
    }
    units.extend(parser.flush());
    let frames = units.into_iter().map(|u| Frame::from_unit(track, u));
    frames.collect()
}

/// Packets of an undamaged TrueHD track whose second and third time are over one unit early.
pub const TRUEHD_EARLY_TIMES: [(usize, i64); 4] =
    [(4, 90_000), (2, 90_150), (1, 90_225), (1, 90_450)];

// A xorshift for the property fuzzes; seed it through `mix`.
pub struct Rng(pub u64);

impl Rng {
    pub fn next_u64(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
    pub fn below(&mut self, n: u64) -> u64 {
        self.next_u64() % n.max(1)
    }
    pub fn chance(&mut self, per_mille: u64) -> bool {
        self.below(1000) < per_mille
    }
    pub fn bytes(&mut self, n: usize) -> Vec<u8> {
        (0..n).map(|_| self.next_u64() as u8).collect()
    }
}

// splitmix64's finaliser: distinct, well-mixed seeds for consecutive inputs (never 0).
pub fn mix(mut z: u64) -> u64 {
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    (z ^ (z >> 31)) | 1
}
