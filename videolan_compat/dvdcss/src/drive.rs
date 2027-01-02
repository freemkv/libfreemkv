//! A DVD drive, logged in to.

use ::drive::{Drive, Error, scsi};
use css::login;
use std::path::Path;

use crate::Log;

/// A drive that this program has logged in to.
pub struct DvdDrive {
    pub drive: Drive,
    /// The size of its disc.
    pub blocks: u32,
    /// What the disc says about its protection, if the drive told.
    pub protection: Option<u8>,
}

impl DvdDrive {
    /// Opens the drive at `path`, an empty path for the first one with a disc, and logs in to it.
    pub fn open(path: &Path, log: &mut Log) -> Result<Self, Error> {
        let mut drive = find(path)?;
        // A disc that was just put in needs some time.
        drive.wait_ready()?;
        let dead = |_| Error::transport(scsi::SCSI_REPORT_KEY);
        let protection = login::protection(&mut drive).map_err(dead)?;
        log.debug(&format!("the disc says it has protection {protection:?}"));
        // Also when it says none, which may be wrong. Without a login the other blocks still read.
        if !login::unlock(&mut drive).map_err(dead)? {
            log.debug("the drive refused the login: scrambled blocks may not be readable");
        }
        // Byte 4 starts with 00 for a drive without a region, and byte 6 is 1 when it needs one.
        let region = drive.report_key_rpc_state().unwrap_or_default();
        let none = region.len() > 6 && region[4] >> 6 == 0 && region[6] == 1;
        if none && protection != Some(0) {
            log.error(c"the drive has no region set and may refuse to read this disc");
        }
        Ok(DvdDrive {
            blocks: drive.read_capacity()?,
            drive,
            protection,
        })
    }
}

fn find(path: &Path) -> Result<Drive, Error> {
    if path.as_os_str().is_empty() {
        return first_drive();
    }
    // macOS lets only an optical drive be opened, and takes the disc from the system for it.
    if cfg!(not(target_vendor = "apple")) {
        crate::shared_drive::open_optical(path)?;
    }
    Drive::open(path)
}

#[cfg(not(test))]
fn first_drive() -> Result<Drive, Error> {
    ::drive::autodetect(None)
}

// The drive that a test brings along: none of the machine is touched.
#[cfg(test)]
thread_local! {
    pub static TEST_DRIVE: std::cell::RefCell<Option<Drive>> = const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
fn first_drive() -> Result<Drive, Error> {
    let path = String::new();
    TEST_DRIVE.take().ok_or(Error::DeviceNotFound { path })
}
