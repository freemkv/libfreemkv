//! Windows: the canonical sequential-access hint is
//! `FILE_FLAG_SEQUENTIAL_SCAN`, which must be passed to `CreateFile`
//! at open time and cannot be set afterward via
//! `SetFileInformationByHandle`. Since `FileSectorSource::open` uses a
//! plain `File::open`, the hints in this module are no-op stubs.

use std::fs::File;

/// No-op stub. `FILE_FLAG_SEQUENTIAL_SCAN` can only be set at
/// `CreateFile` open time, which the plain `File::open` path does not
/// do, so there is no post-open hint to issue here.
pub(crate) fn hint_sequential(_file: &File, _len_bytes: u64) {
    tracing::debug!(
        target: "mux",
        "FileSectorSource hint_sequential: windows no-op stub"
    );
}

/// Windows page-cache eviction is not exposed via a posix_fadvise
/// equivalent. The kernel does its own working-set management. No-op
/// for now.
pub(crate) fn drop_window(_file: &File, _start: u64, _len: u64) {}

// Async-prefetch hint: a no-op. `FILE_FLAG_SEQUENTIAL_SCAN` would make the kernel read
// ahead, but the plain `File::open` does not set it (see the module doc).
pub(crate) fn prefetch(_file: &File, _offset: u64, _len: u64) {}
