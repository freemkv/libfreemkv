//! The PES half of the pipeline: inputs implement [`crate::pes::PesSource`] (read a format →
//! PES frames), outputs [`crate::pes::PesSink`] (write PES frames → a format). Every input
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
//! A whole-disc copy (`iso://`, `dir://`) is a block chain: see [`crate::io::open_block_sink`].

// Public modules — types here are intentionally part of the consumable API.
pub mod driver;
pub mod pipelined_stream;
pub mod resolve;
mod scheme;
pub mod select;
mod selected;
pub mod source;

// Internal-only modules (referenced only via `crate::mux::…`; not public API).
// `#[allow(dead_code)]`: narrowing `pub`→`pub(crate)` surfaces helpers only
// reachable as unused public API — kept as tested scaffolding, not deleted.
pub(crate) mod au_assembly;
#[allow(dead_code)]
pub(crate) mod codec;
pub(crate) mod decode_ts;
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
pub(crate) mod m2ts;
/// FMKV metadata header (used by `M2tsStream` / `NetworkStream` / `StdioStream`
/// to round-trip codec_privates that don't fit inside the underlying format).
/// Exposed for integration tests that exercise the wire format directly.
pub mod meta;
pub(crate) mod meta_sink;

pub(crate) mod fit;
pub(crate) mod hevc;
pub(crate) mod mkv;
pub(crate) mod mkvstream;
pub(crate) mod mp4;
pub(crate) mod mpg;
pub(crate) mod network;
pub(crate) mod null;
pub(crate) mod pes_output;
pub(crate) mod picture;
pub(crate) mod ps;
pub(crate) mod resync;
pub(crate) mod stdio;
// Shared clip-boundary timeline-continuity corrector (used by the MKV muxer
// and the `demux://` sink). Own `//!` docs live in timeline.rs; keep this a
// plain `//` so rustdoc resolves those links in the module's own scope.
pub(crate) mod timeline;
pub(crate) mod ts;
pub(crate) mod tsmux;
// PTS of VC-1 read from a Matroska VfW-compatibility (decode-order) track.
pub(crate) mod vfw_pts;
// Per-picture video index (FVI model) consumed by fvi_sink; pure data,
// serialization-independent.
pub(crate) mod videomap;

/// Bench-only wrappers over the crate-private mux stages. Not API.
#[cfg(feature = "bench-internals")]
#[doc(hidden)]
#[path = "bench_internals.rs"]
pub mod __bench;

// `demux://`/`fvi://` sinks are built internally by `output()`; not public API.
// The provenance types ARE public: `output()` takes a `SourceInfo` so an `fvi://`
// destination records the INPUT it was built from (§6.2), not the file written.
pub use driver::{MuxOptions, MuxOutcome, mux_url, mux_with_keys};
pub use fit::{SkipReason, fit_report};
#[allow(unused_imports)]
pub(crate) use fit::{FitReport};
#[allow(unused_imports)]
pub(crate) use m2ts::{M2tsStream};
pub use mkvstream::{MkvProbe, MkvProbeTrack, MkvTrackKind, parse_freemkv_version, probe_mkv, probe_mkv_with_cues};
#[allow(unused_imports)]
pub(crate) use mkvstream::{MkvStream};
pub use source::{ScannedTitle, Source};
#[allow(unused_imports)]
pub(crate) use source::{open_source};
pub use videomap::{Medium};
#[allow(unused_imports)]
pub(crate) use videomap::{SourceInfo};
/// Why a stream was excluded from an `mp4://` mux: the container-neutral [`SkipReason`].
#[deprecated(note = "use SkipReason")]
pub(crate) type Mp4SkipReason = fit::SkipReason;
/// The plan for an `mp4://` mux: the container-neutral [`FitReport`]. A pre-mux plan is a
/// prediction; [`Mp4Sink::final_report`] says what the file holds after `finish()`.
#[deprecated(note = "use FitReport")]
pub(crate) type Mp4FitReport = fit::FitReport;
// `Mp4Sink` is public so a caller driving the sink can ask `final_report()` what
// the finished file contains — the pre-mux `mp4_fit_report` is only a prediction,
// and two of its inclusions can still be dropped at `finish()`.
pub(crate) use mp4::fit_report as mp4_fit_report;
#[allow(unused_imports)]
pub(crate) use mp4::{Mp4Sink};
#[allow(unused_imports)]
pub(crate) use mpg::{MpgSink};
pub use network::{is_blocked_ip};
#[allow(unused_imports)]
pub(crate) use network::{NetworkStream};
#[allow(unused_imports)]
pub(crate) use null::{NullStream};
#[allow(unused_imports)]
pub(crate) use pipelined_stream::{PipelinedPesStream};
pub use resolve::{InputOptions, SinkCaps, StreamUrl, disc_root_of, input, output, parse_url};
pub use scheme::{SchemeInfo, SourceKind, UrlTarget};
#[allow(unused_imports)]
pub(crate) use scheme::{SinkKind};
#[allow(unused_imports)]
pub(crate) use stdio::{StdioStream};

use std::io::{Seek, Write};

/// Combined `Write + Seek` for sinks accepted by the MKV muxer.
///
/// Matroska's `SeekHead`, `Cues`, and `Cluster` size fields are written with
/// placeholder values during streaming and updated in-place at finalization,
/// so the output sink must support seeking. Provided as a single trait
/// alias so callers don't have to repeat `Write + Seek` everywhere; the
/// blanket impl below opts every `T: Write + Seek` in automatically
/// (`File`, `BufWriter<File>`, `Cursor<Vec<u8>>`).
pub(crate) trait WriteSeek: Write + Seek {}
impl<T: Write + Seek> WriteSeek for T {}

#[cfg(test)]
mod fvi_pipeline_tests;
#[cfg(test)]
pub(crate) mod interop_tests;
#[cfg(test)]
pub(crate) mod parity_tests;
#[cfg(test)]
mod stage_tests;

#[cfg(test)]
#[path = "mod_tests.rs"]
mod tests;
