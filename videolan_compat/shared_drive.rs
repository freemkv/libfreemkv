//! What the layers that log in to a drive have in common. Each takes this file in as a module.

use ::drive::Error;
use ::drive::scsi::{self, ScsiTransport};
use std::path::Path;

/// Opens the device at `path` for commands, if it is an optical drive.
pub fn open_optical(path: &Path) -> Result<Box<dyn ScsiTransport>, Error> {
    let mut device = scsi::open(path)?;
    // INQUIRY: the kind of device is in the first byte, 5 for a CD, DVD or Blu-ray drive.
    let kind = scsi::inquiry(&mut *device)?.raw.first().map(|b| b & 0x1F);
    if kind == Some(5) {
        return Ok(device);
    }
    let path = path.to_string_lossy().into_owned();
    Err(Error::DeviceNotFound { path })
}
