//! File I/O helpers that bound kernel cache pressure on big writes.
//!
//! `WritebackFile` wraps `std::fs::File` (`Write` + `Seek`) for large
//! sequential writes. `FileSectorSource` is the read-side dual,
//! implementing [`crate::sector::SectorSource`] for ISO reads.
//! `Pipeline` + `Sink` overlaps reads with writes via a bounded
//! channel + consumer thread.

pub mod artifact_lock;
pub mod block_sink;
pub(crate) mod bounded;
pub mod file_sector_source;
mod flush;
pub mod fsync;
pub mod image_writer;
pub mod publish;
mod writeback;
mod writeback_file;

#[cfg(target_os = "macos")]
pub(crate) mod platform_macos;

pub mod pipeline;
pub mod tree_sink;

pub use artifact_lock::{ArtifactLock};
pub use block_sink::{null_device};
#[allow(unused_imports)]
pub(crate) use block_sink::{BlockSink, IsoSink, NullBlockSink, is_null_device, open_block_sink};
#[cfg(test)]
pub(crate) use flush::{FlushOps, FlushTiming};
pub use flush::{durable_sync_file};
#[allow(unused_imports)]
pub(crate) use flush::{FlushProgress};
pub use tree_sink::{TreeSink};
#[allow(unused_imports)]
pub(crate) use tree_sink::{open_tree_sink};
pub use writeback_file::{WritebackFile};

pub use pipeline::{DEFAULT_PIPELINE_DEPTH, Flow, Pipeline, Sink, WRITE_THROUGH_DEPTH};
#[allow(unused_imports)]
pub(crate) use pipeline::{WRITE_PIPELINE_DEPTH};

/// Whether an open with O_NOFOLLOW failed because the path is a symlink: ELOOP, and EMLINK on
/// FreeBSD.
#[cfg(unix)]
pub(crate) fn is_symlink_refusal(e: &std::io::Error) -> bool {
    let errno = e.raw_os_error();
    errno == Some(libc::ELOOP) || (cfg!(target_os = "freebsd") && errno == Some(libc::EMLINK))
}
