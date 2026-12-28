//! Linux `fstatfs`-based filesystem type detection.
//!
//! Recognised local-FS magics: ext2/3/4, xfs, btrfs, tmpfs. NFS is the
//! one network FS this layer cares about (the buffering decision keys
//! off it). Anything else maps to [`FsType::Unknown`].

use std::os::unix::io::RawFd;

use super::FsType;

// Magic numbers from `<linux/magic.h>`. Kept literal here so we don't
// depend on libc exposing each one — only `NFS_SUPER_MAGIC` is
// guaranteed to be present across libc / musl revisions.
const EXT2_SUPER_MAGIC: i64 = 0xEF53;
const XFS_SUPER_MAGIC: i64 = 0x5846_5342;
const BTRFS_SUPER_MAGIC: i64 = 0x9123_683E;
const TMPFS_MAGIC: i64 = 0x0102_1994;

// Classify an `f_type` magic from `fstatfs`.
#[allow(clippy::unnecessary_cast)]
fn classify_f_type(f_type: i64) -> FsType {
    let nfs_magic = libc::NFS_SUPER_MAGIC as i64;
    if f_type == nfs_magic {
        return FsType::Nfs;
    }
    match f_type {
        EXT2_SUPER_MAGIC | XFS_SUPER_MAGIC | BTRFS_SUPER_MAGIC | TMPFS_MAGIC => FsType::Local,
        _ => FsType::Unknown,
    }
}

// Network filesystems from `<linux/magic.h>` (CIFS_SUPER_MAGIC, SMB2_SUPER_MAGIC,
// SMB_SUPER_MAGIC, CEPH_SUPER_MAGIC, AFS_SUPER_MAGIC). `f_type` may arrive sign-extended.
const NETWORK_MAGICS: [u32; 5] = [0xFF53_4D42, 0xFE53_4D42, 0x517B, 0x00C3_6400, 0x5346_414F];

// Whether an `f_type` is a network filesystem. Anything else counts as a drive, FUSE too:
// it carries USB drives (ntfs-3g) and storage pools.
fn is_network_f_type(f_type: i64) -> bool {
    classify_f_type(f_type) == FsType::Nfs || NETWORK_MAGICS.contains(&(f_type as u32))
}

fn f_type_of(fd: RawFd) -> Option<i64> {
    // SAFETY: an all-zero `statfs` is a valid value for the call to fill in.
    let mut buf: libc::statfs = unsafe { std::mem::zeroed() };
    // SAFETY: `fstatfs` only writes the live out-buffer; a bad fd is an error return.
    let rc = unsafe { libc::fstatfs(fd, &mut buf) };
    #[allow(clippy::unnecessary_cast)]
    (rc == 0).then_some(buf.f_type as i64)
}

/// Whether `fd` is open on a network filesystem; `false` if that cannot be told.
pub(super) fn is_network_fd_impl(fd: RawFd) -> bool {
    f_type_of(fd).is_some_and(is_network_f_type)
}

/// `fstatfs` classification of an open fd. Used by the writeback pipeline,
/// which knows the open `File` but not its original path.
pub(super) fn detect_fd_impl(fd: RawFd) -> FsType {
    f_type_of(fd).map_or(FsType::Unknown, classify_f_type)
}

#[cfg(test)]
#[path = "linux_tests.rs"]
mod tests;
