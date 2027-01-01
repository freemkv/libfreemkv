//! What the Linux and FreeBSD backends share: both open a device node and send commands on it.

use crate::error::Error;
use std::path::Path;
use std::time::Duration;

/// SPC-4 PREVENT ALLOW MEDIUM REMOVAL (0x1E) with PREVENT=0. Sent by `Drop` so
/// the tray is not left locked; a six-byte group-0 CDB.
pub(super) const ALLOW_MEDIUM_REMOVAL: [u8; 6] = [super::SCSI_PREVENT_ALLOW, 0, 0, 0, 0, 0];
/// PREVENT field values (CDB byte 4 bits 1:0) tracked for the Drop unlock.
pub(super) const ALLOW: u8 = 0b00;
pub(super) const PREVENT: u8 = 0b01;

/// How long teardown waits for the last ALLOW, so that a process which exits right after it still
/// sends the command; a wedged drive must not hold the caller longer.
pub(super) const DROP_UNLOCK_WAIT: Duration = Duration::from_secs(1);

// Run `job`, then `after`, on a thread of their own. Whether `job` ended within `wait`.
pub(super) fn run_bounded(
    wait: Duration,
    job: impl FnOnce() + Send + 'static,
    after: impl FnOnce() + Send + 'static,
) -> std::io::Result<bool> {
    let (done, ended) = std::sync::mpsc::channel();
    std::thread::Builder::new().spawn(move || {
        job();
        let _ = done.send(());
        after();
    })?;
    Ok(ended.recv_timeout(wait).is_ok())
}

// The errno of a failed command ioctl that says the handle's device is gone or was reset: a USB
// drive that resets often fails the ioctl itself instead of reporting a transport error.
pub(super) fn device_is_gone(errno: i32) -> bool {
    matches!(errno, libc::ENODEV | libc::ENXIO | libc::EIO)
}

// Map errno from a failed open(): EACCES -> DevicePermission, ENOENT/ENXIO/
// ENODEV -> DeviceNotFound, else (EMFILE, EIO, EBUSY) IoError, so the real
// cause is not reported as an unplug. No English text (app layer localizes).
pub(super) fn map_open_error(err: &std::io::Error, device: &Path) -> Error {
    let path = device.display().to_string();
    if err.kind() == std::io::ErrorKind::PermissionDenied {
        Error::DevicePermission { path }
    } else if err.kind() == std::io::ErrorKind::NotFound
        || matches!(err.raw_os_error(), Some(libc::ENXIO | libc::ENODEV))
    {
        Error::DeviceNotFound { path }
    } else {
        Error::IoError {
            source: match err.raw_os_error() {
                Some(code) => std::io::Error::from_raw_os_error(code),
                None => std::io::Error::new(err.kind(), err.to_string()),
            },
        }
    }
}

/// `dev` entries named `<prefix><digits>`, by number.
pub(super) fn dev_nodes(dev: &Path, prefix: &str) -> Vec<String> {
    let mut names: Vec<String> = std::fs::read_dir(dev)
        .into_iter()
        .flatten()
        .flatten()
        .map(|e| e.file_name().to_string_lossy().to_string())
        .filter(|name| super::is_numbered(name, prefix))
        .collect();
    names.sort_by_key(|name| node_number(name));
    names
}

pub(super) fn node_number(name: &str) -> u32 {
    name.trim_start_matches(|c: char| c.is_ascii_alphabetic())
        .parse()
        .unwrap_or(u32::MAX)
}
