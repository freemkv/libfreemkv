//! The one event vocabulary every stage reports through (pipeline design §2.5).
//!
//! A stage emits through [`Ctx::events`](crate::Ctx); a consumer implements [`Events`] once
//! and matches the variants it renders. Data only: no display logic, no English text.

use crate::disc::DiscTitle;
use crate::progress::PassProgress;

/// What a stage reports while it runs. Borrowed: an [`Events`] impl copies out what it keeps.
#[derive(Debug, Clone, Copy)]
#[non_exhaustive]
pub enum Event<'a> {
    /// Source bytes delivered so far by the read stage, of `total` planned (0 if unknown).
    BytesRead { bytes: u64, total: u64 },
    /// A read error at `lba` was zero-filled and skipped (skip-errors policy).
    SectorSkipped { lba: u64 },
    /// `units` of 6144 bytes in the read starting at `lba` were counted as lost: blanked AACS
    /// data or CSS packs no key opens; or, in a title read, such packs left scrambled where
    /// nothing can judge them. Single packs (HD DVD, CSS) count three to a unit,
    /// rounded up per read, so the sum may exceed `LossReport::units_blanked`.
    UnitBlanked { lba: u64, units: u64 },
    /// The adaptive live read batch changed to `new_size` sectors.
    BatchSizeChanged {
        new_size: u16,
        reason: BatchSizeReason,
    },
    /// A recovery, extract or image pass's running totals.
    Pass(&'a PassProgress),
    /// Bytes handed to the output so far, of the planned `total` (0 if unknown).
    BytesWritten { bytes: u64, total: u64 },
    /// While the output is flushed at the end: bytes made durable so far. At most 4 per
    /// second and none while nothing moves, so silence means a stalled flush (stop §4.5).
    BytesDurable { bytes: u64, total: u64 },
    /// The output opened for `title`. Streams the sink refused at open are left out (indices
    /// compact); `MuxOutcome::undelivered_streams` keeps source indices. Streams the
    /// container's plan leaves out are still listed: `fit_report` for this title names them.
    /// `file` is the opened file's identity, read from the sink's handle
    /// ([`file_identity_of`](crate::io::artifact_lock::file_identity_of)); `None` for a
    /// non-file sink or when that fstat failed.
    OutputOpened {
        title: &'a DiscTitle,
        file: Option<(u64, u64)>,
    },
}

/// Why the adaptive batch sizer changed size.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BatchSizeReason {
    /// Read failed; sizer halved the batch.
    Shrunk,
    /// Clean-read streak threshold hit; sizer doubled toward preferred.
    Probed,
}

/// A consumer of [`Event`]s. Called from stage threads (the read producer, the mux pump):
/// keep it cheap and non-blocking.
pub(crate) trait Events: Send + Sync {
    /// One event. The default ignores it.
    fn event(&self, _e: &Event<'_>) {}
}

/// An [`Events`] that ignores everything.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct NoEvents;

impl Events for NoEvents {}

impl<F: Fn(&Event<'_>) + Send + Sync> Events for F {
    fn event(&self, e: &Event<'_>) {
        self(e)
    }
}
