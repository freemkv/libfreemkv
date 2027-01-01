//! Linux platform impl for [`super::WritebackFile`].
//!
//! - `preallocate`: `fallocate(FALLOC_FL_KEEP_SIZE)` — reserve extents
//!   without growing the reported file size. Reduces extent
//!   fragmentation on large sequential writes (mux output on NFS in
//!   particular).
//!
//! The durable flush lives in [`crate::io::flush`] (stop design §2.10).

use std::fs::File;
use std::os::unix::io::AsRawFd;

use crate::platform::fs_type::{FsType, detect_fd, is_network_fd};

/// Pre-reserve extents for `size_bytes` of upcoming sequential writes.
/// Best-effort: a non-zero rc is logged but not propagated, since the
/// caller would just continue with the unreserved file anyway. True if extents were
/// reserved anywhere but on a network folder.
pub(super) fn preallocate(file: &File, size_bytes: u64) -> bool {
    // FALLOC_FL_KEEP_SIZE keeps the reported file size at 0 (writes grow it normally)
    // while pre-reserving extents. Clamp to `off_t` range; an unchecked `as i64`
    // cast would wrap a >= 2^63 size to a negative length (EINVAL no-op).
    let len = i64::try_from(size_bytes).unwrap_or(i64::MAX);
    // SAFETY: a valid borrowed fd; the kernel reads no user memory.
    let rc = unsafe { libc::fallocate(file.as_raw_fd(), libc::FALLOC_FL_KEEP_SIZE, 0, len) };
    tracing::debug!(
        target: "mux",
        "WritebackFile fallocate size_hint={size_bytes} rc={rc} ok={}",
        rc == 0
    );
    let fd = file.as_raw_fd();
    let (kind, network) = (detect_fd(fd), is_network_fd(fd));
    // A reservation that failed part-way may have taken blocks: give them back.
    if rc != 0
        && releasable(0, kind, network)
        && let Err(e) = release(file)
    {
        tracing::debug!(target: "mux", error = %e, "WritebackFile partial reservation kept");
    }
    releasable(rc, kind, network)
}

// Whether a reservation is to be released at close: not on a network folder, where the
// truncate is a flush nobody can interrupt.
fn releasable(rc: libc::c_int, kind: FsType, network: bool) -> bool {
    rc == 0 && kind != FsType::Nfs && !network
}

// Free the blocks reserved past EOF: a truncate to the same length does it.
pub(super) fn release(file: &File) -> std::io::Result<()> {
    file.set_len(file.metadata()?.len())
}

#[cfg(test)]
mod tests {
    use super::*;

    // Any local filesystem frees the blocks; a network folder is left alone.
    #[test]
    fn a_reservation_is_released_except_on_a_network_folder() {
        assert!(releasable(0, FsType::Unknown, false));
        assert!(!releasable(0, FsType::Nfs, true));
        assert!(!releasable(0, FsType::Unknown, true));
        assert!(!releasable(-1, FsType::Local, false));
    }
}
