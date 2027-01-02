//! What the layers that log in to a drive have in common. Each takes this file in as a module.

use ::drive::scsi::{self, SCSI_STATUS_CHECK_CONDITION, SCSI_STATUS_TRANSPORT_FAILURE};
use ::drive::{Error, extract_scsi_context};
use std::path::Path;

/// The status and the sense of a command that failed, in the form that the logins take.
pub fn why_failed(e: &Error) -> (u8, Option<[u8; 32]>) {
    let (status, sense) = match e {
        Error::ScsiError { .. } | Error::DiscRead { .. } => extract_scsi_context(e),
        // The system refused this one command: there is nothing wrong with the drive.
        Error::DevicePermission { .. } => (SCSI_STATUS_CHECK_CONDITION, None),
        _ => (SCSI_STATUS_TRANSPORT_FAILURE, None),
    };
    let sense = sense.map(|sense| {
        let mut bytes = [0; 32];
        (bytes[2], bytes[12], bytes[13]) = (sense.sense_key, sense.asc, sense.ascq);
        bytes
    });
    (status, sense)
}

/// Opens the device at `path` for commands, if it is an optical drive.
pub fn open_optical(path: &Path) -> Result<Box<dyn scsi::ScsiTransport>, Error> {
    let mut device = scsi::open(path)?;
    // INQUIRY: the kind of device is in the first byte, 5 for a CD, DVD or Blu-ray drive.
    let kind = scsi::inquiry(&mut *device)?.raw.first().map(|b| b & 0x1F);
    if kind == Some(5) {
        return Ok(device);
    }
    let path = path.to_string_lossy().into_owned();
    Err(Error::DeviceNotFound { path })
}

#[cfg(test)]
#[test]
fn a_login_can_tell_a_refusal_from_a_dead_bus() {
    let sense = scsi::ScsiSense {
        sense_key: 5,
        asc: 0x6F,
        ascq: 3,
    };
    let refused = Error::ScsiError {
        opcode: 0x28,
        status: 2,
        sense: Some(sense),
    };
    let (status, sense) = why_failed(&refused);
    let sense = sense.expect("sense");
    assert_eq!((status, sense[2], sense[12], sense[13]), (2, 5, 0x6F, 3));
    let path = String::new;
    let not_allowed = Error::DevicePermission { path: path() };
    assert_eq!(why_failed(&not_allowed), (2, None));
    let gone = Error::DeviceNotFound { path: path() };
    assert_eq!(why_failed(&gone), (0xFF, None));
    assert_eq!(why_failed(&Error::transport(0x28)), (0xFF, None));
}
