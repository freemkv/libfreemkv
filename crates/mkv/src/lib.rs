#![doc = include_str!("../README.md")]

pub mod diag;
pub mod ebml;
mod error;
mod muxer;
mod stream;
// PTS of VC-1 read from a Matroska VfW-compatibility (decode-order) track.
mod vfw_pts;

pub use error::Error;
pub use muxer::{MkvMuxer, MkvTrack, fit_refusal};
pub use stream::{
    MkvProbe, MkvProbeTrack, MkvStream, MkvTrackKind, WriteOptions, parse_freemkv_version,
    probe_mkv, probe_mkv_with_cues,
};

use std::io::{Seek, Write};

/// Combined `Write + Seek` for sinks accepted by the MKV muxer.
///
/// Matroska's `SeekHead`, `Cues`, and `Cluster` size fields are written with
/// placeholder values during streaming and updated in-place at finalization,
/// so the output sink must support seeking. Provided as a single trait
/// alias so callers don't have to repeat `Write + Seek` everywhere; the
/// blanket impl below opts every `T: Write + Seek` in automatically
/// (`File`, `BufWriter<File>`, `Cursor<Vec<u8>>`).
pub trait WriteSeek: Write + Seek {}
impl<T: Write + Seek> WriteSeek for T {}

#[cfg(test)]
#[path = "../../../tests/sweep.rs"]
mod sweep;
#[cfg(test)]
#[path = "../../../tests/testlog.rs"]
mod testlog;
