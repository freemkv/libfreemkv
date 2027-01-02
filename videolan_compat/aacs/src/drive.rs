//! What only a drive gives out, to a program that has logged in to it.

use std::ffi::c_int;
use std::path::Path;

use crate::disc::MMC_OPEN;

/// A number of 16 bytes that the drive reads from a part of the disc it keeps to itself.
pub enum Ask {
    VolumeId,
    Serial,
}

/// Asks the drive that has the disc at `path`. The one place to fill in when this library talks to
/// drives; the key of a bus encryption comes with it.
pub fn ask(_path: Option<&Path>, _what: Ask) -> Result<[u8; 16], c_int> {
    Err(MMC_OPEN)
}
