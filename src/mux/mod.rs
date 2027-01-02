//! The frame half of the pipeline: inputs implement [`crate::pes::PesSource`] (read a format →
//! frames), outputs [`crate::pes::PesSink`] (write frames → a format). Every input
//! scheme opens through [`open_source`] / [`input`], every output through [`output`].
//!
//! ```no_run
//! # fn run() -> std::io::Result<()> {
//! let (opts, ctx) = (libfreemkv::MuxOptions::default(), libfreemkv::Ctx::default());
//! let done = libfreemkv::mux_url("iso://Disc.iso", None, "mkv://Movie.mkv", &opts, &ctx)?;
//! assert!(done.completed && done.undelivered_streams.is_empty());
//! # Ok(())
//! # }
//! ```
//! A caller pumping frames itself holds them until `headers_ready()`, then copies each
//! `codec_private(i)` into `title.codec_privates` before it opens the output.
//!
//! A whole-disc copy (`iso://`, `dir://`) has no PES output; `freemkv_engine` and
//! [`crate::Disc::extract_tree`] do those.

// Public modules — types here are intentionally part of the consumable API.
mod container;
pub mod driver;
pub mod pipelined_stream;
pub mod resolve;
mod scheme;
pub mod select;
mod selected;
pub mod source;

// Internal-only modules (referenced only via `crate::mux::…`; not public API).
pub(crate) mod demux_sink;
pub(crate) mod demux_thread;

// Internal modules — implementation details. Their *types* are re-exported where
// appropriate (`MkvStream`/`M2tsStream` from `lib.rs`), but the paths are not API.
// Pre-0.13 these were `pub`, leaking EBML/TS/network/stdio internals.
pub(crate) mod ebml;
/// `fvi://` sink — freemkv's native per-picture video index. A write-only PES sink that emits
/// one JSON-Lines record per coded picture; records are [`videomap`] types.
pub(crate) mod fvi_sink;
pub(crate) mod header_gate;

/// FMKV metadata header (used by `M2tsStream` / `NetworkStream` / `StdioStream`
/// to round-trip codec_privates that don't fit inside the underlying format).
/// Exposed for integration tests that exercise the wire format directly.
pub mod meta;
pub(crate) mod meta_sink;

pub(crate) mod fit;
pub(crate) mod mkv;
pub(crate) mod mkvstream;

pub(crate) mod network;
pub(crate) mod null;
pub(crate) mod pes_output;
pub(crate) mod stdio;
// PTS of VC-1 read from a Matroska VfW-compatibility (decode-order) track.
pub(crate) mod vfw_pts;
// Per-picture video index (FVI model) consumed by fvi_sink; pure data,
// serialization-independent.
pub(crate) mod videomap;

pub(crate) use mpeg::ps;
#[cfg(not(feature = "bench-internals"))]
pub(crate) use mpeg::ts;

// `bench.yml` also builds `bench_internals.rs` in older versions, so it uses their names.
#[cfg(feature = "bench-internals")]
pub(crate) mod ts {
    pub(crate) use mpeg::ts::*;
    pub(crate) use packetizer::Packet as PesPacket;
}
#[cfg(feature = "bench-internals")]
mod codec {
    pub(super) use packetizer::codec::{
        AccessUnit as Frame, CodecParser, ac3, crc, parser_for_codec,
    };
}

/// Bench-only wrappers over the crate-private mux stages. Not API.
#[cfg(feature = "bench-internals")]
#[doc(hidden)]
#[path = "bench_internals.rs"]
pub mod __bench;

// `demux://`/`fvi://` sinks are built internally by `output()`; not public API.
// The provenance types ARE public: `output()` takes a `SourceInfo` so an `fvi://`
// destination records the INPUT it was built from (§6.2), not the file written.
pub use container::{Container, M2tsStream, Mp4Sink, MpgSink};
pub use driver::{MuxOptions, MuxOutcome, mux_url, mux_with_keys};
pub use fit::fit_report;

pub use mkvstream::{
    MkvProbe, MkvProbeTrack, MkvStream, MkvTrackKind, parse_freemkv_version, probe_mkv,
    probe_mkv_with_cues,
};
pub use packetizer::{FitReport, SkipReason};
pub use source::{ScannedTitle, Source, open_source};
pub use videomap::{Medium, SourceInfo};
// `Mp4Sink` is public so a caller driving the sink can ask `final_report()` what
// the finished file contains — the pre-mux `mp4_fit_report` is only a prediction,
// and two of its inclusions can still be dropped at `finish()`.
pub use mp4::fit_report as mp4_fit_report;
pub use network::{NetworkStream, is_blocked_ip};
pub use null::NullStream;
pub use pipelined_stream::PipelinedPesStream;
pub use resolve::{InputOptions, SinkCaps, StreamUrl, disc_root_of, input, output, parse_url};
pub use scheme::{SchemeInfo, SinkKind, SourceKind, UrlTarget};
pub use stdio::StdioStream;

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
mod fvi_pipeline_tests;
#[cfg(test)]
pub(crate) mod interop_tests;
#[cfg(test)]
mod mpg_tests;
#[cfg(test)]
pub(crate) mod parity_tests;
#[cfg(test)]
mod pgs_tests;
#[cfg(test)]
mod stage_tests;

#[cfg(test)]
#[path = "mod_tests.rs"]
mod tests;
