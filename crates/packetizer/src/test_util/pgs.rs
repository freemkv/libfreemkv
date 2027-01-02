//! PGS display sets, whole and cut into packets.

use super::pes_packet;
use crate::Packet;
use crate::codec::pgs::PgsParser;
use crate::codec::{AccessUnit, CodecParser};

pub fn segment(kind: u8, payload: &[u8]) -> Vec<u8> {
    let mut data = vec![kind];
    data.extend_from_slice(&u16::try_from(payload.len()).unwrap().to_be_bytes());
    data.extend_from_slice(payload);
    data
}

pub fn pcs(objects: u8, forced: bool, number: u16) -> Vec<u8> {
    let mut data = vec![0x07, 0x80, 0x04, 0x38, 0x10]; // 1920x1080
    data.extend_from_slice(&number.to_be_bytes());
    data.extend_from_slice(&[if objects == 0 { 0 } else { 0x80 }, 0, 0, objects]);
    for object in 0..objects {
        data.extend_from_slice(&[0, object, 0, if forced { 0x40 } else { 0 }, 0, 0, 0, 0]);
    }
    segment(0x16, &data)
}

pub fn window() -> Vec<u8> {
    segment(0x17, &[1, 0, 0, 0, 0, 0, 0, 2, 0, 2])
}

pub fn end() -> Vec<u8> {
    segment(0x80, &[])
}

pub fn display(forced: bool, number: u16) -> Vec<u8> {
    [
        pcs(1, forced, number),
        window(),
        // Palette 0, version 0, colour 1: opaque white.
        segment(0x14, &[0, 0, 1, 235, 128, 128, 255]),
        // Object 0, first+last, 2x2, RLE: two white pixels + EOL per row.
        segment(
            0x15,
            &[0, 0, 0, 0xc0, 0, 0, 12, 0, 2, 0, 2, 1, 1, 0, 0, 1, 1, 0, 0],
        ),
        end(),
    ]
    .concat()
}

pub fn clear(number: u16) -> Vec<u8> {
    [pcs(0, false, number), window(), end()].concat()
}

pub fn packet(data: Vec<u8>, pts: Option<i64>) -> Packet {
    pes_packet(0x1200, pts, data)
}

pub fn sparse_sequence() -> Vec<AccessUnit> {
    let mut parser = PgsParser::new();
    let mut frames = Vec::new();
    for (start, number) in [(180, 0), (3780, 2)] {
        frames.extend(parser.parse(&packet(display(true, number), Some(start * 90_000))));
        frames.extend(parser.parse(&packet(
            pcs(0, false, number + 1),
            Some((start + 3) * 90_000),
        )));
        // Separate WDS and END PES packets reproduce the old orphaned segments.
        frames.extend(parser.parse(&packet(window(), Some((start + 3) * 90_000))));
        frames.extend(parser.parse(&packet(end(), Some((start + 3) * 90_000))));
    }
    frames.extend(parser.flush());
    frames
}
