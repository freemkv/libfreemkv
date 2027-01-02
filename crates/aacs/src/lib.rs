#![doc = include_str!("../README.md")]

pub mod bus_removal;
pub mod cci;
pub mod container;
pub mod content;
mod crypto;
pub mod derive;
pub mod hddvd;
pub mod hex;
pub mod inf;
pub mod keydb;
pub mod login;
pub mod mkb;
pub mod segment;
#[doc(hidden)]
pub mod segment_key;
#[cfg(any(test, feature = "test-util"))]
pub mod test_util;
pub mod types;
pub mod variant;

// The quotes the spec tests check against: one copy for the workspace.
#[cfg(test)]
#[path = "../../../tests/spec/mod.rs"]
#[allow(dead_code)]
mod spec;

const SECTOR_BYTES: usize = 2048;

/// A source packet of a BDAV stream: a 4-byte header, then the 188-byte TS packet.
const BD_SOURCE_PACKET_BYTES: usize = 192;

// Whether the first sector of `file` is all zeros, as an image holds a lost one. No AACS file starts
// with 2048 of them.
fn starts_blank(file: &[u8]) -> bool {
    file.iter().take(SECTOR_BYTES).all(|&b| b == 0)
}
