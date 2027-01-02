#![doc = include_str!("../README.md")]

pub mod au_assembly;
mod bytes;
pub mod codec;
pub mod decode_ts;
mod error;
mod fit;
mod frame;
pub mod hevc;
mod lost;
pub mod picture;
pub mod resync;
#[cfg(any(test, feature = "test-util"))]
pub mod test_util;
pub mod timeline;

pub use codec::{AccessUnit, CodecParser, parser_for_codec};
pub use error::Error;
pub use fit::{FitReport, SkipReason, UnstoredExtensions, mp2_base_pid};
pub use frame::{Frame, FrameSink, FrameSource, Packet, SourcePos, TrackTiming, finish_once};
pub use lost::LostUnits;

#[cfg(test)]
#[path = "../../../tests/testlog.rs"]
mod testlog;
