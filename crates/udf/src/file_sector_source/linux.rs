//! Linux: a wider readahead window from the start, and pages that were read are dropped again. Both
//! are advice, so a failure changes nothing and is not looked at.

use std::fs::File;
use std::os::unix::io::AsRawFd;

pub(crate) fn hint_sequential(file: &File) {
    advise(file, 0, 0, libc::POSIX_FADV_SEQUENTIAL);
}

/// Drops the pages of `len` bytes from `start` on from the page cache.
pub(crate) fn drop_window(file: &File, start: u64, len: u64) {
    advise(file, start, len, libc::POSIX_FADV_DONTNEED);
}

fn advise(file: &File, start: u64, len: u64, advice: libc::c_int) {
    // SAFETY: a valid borrowed fd; an advisory call.
    unsafe {
        libc::posix_fadvise(file.as_raw_fd(), start as i64, len as i64, advice);
    }
}

/// Starts to read `len` bytes at `offset` into the page cache, without waiting for them.
pub(crate) fn prefetch(file: &File, offset: u64, len: u64) {
    // SAFETY: a valid borrowed fd; an advisory call.
    unsafe {
        libc::readahead(file.as_raw_fd(), offset as i64, len as usize);
    }
}
