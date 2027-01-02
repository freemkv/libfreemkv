//! What a drive, or a command to it, can fail with.

use crate::scsi::{SCSI_STATUS_TRANSPORT_FAILURE, ScsiSense};
use std::fmt;

pub type Result<T> = std::result::Result<T, Error>;

/// Why a drive could not be used, or a command to it failed.
#[derive(Debug)]
#[non_exhaustive]
pub enum Error {
    /// There is no such device, or it is gone. The path is empty where no drive was found at all.
    DeviceNotFound { path: String },
    /// The system does not let this user open the device.
    DevicePermission { path: String },
    /// Another program holds the drive. `kr` is the system's code.
    DeviceLocked { path: String, kr: u32 },
    /// The drive did not become ready.
    DeviceNotReady { path: String },
    /// macOS has no SCSI interface for this device. `kr` is the system's code.
    IoKitPluginFailed { path: String, kr: u32 },
    /// This system has no way to send a command to a drive.
    UnsupportedPlatform { target: String },
    /// The drive answered INQUIRY with too few bytes to identify it.
    DriveInquiryShort,
    /// The command is longer than the system can send.
    InvalidCdbLength { len: usize, max: usize },
    /// The drive rejected a command, or gave no answer ([`SCSI_STATUS_TRANSPORT_FAILURE`]).
    ScsiError {
        opcode: u8,
        status: u8,
        sense: Option<ScsiSense>,
    },
    /// A sector was not read. Without a status there was no answer of the drive that says why.
    DiscRead {
        sector: u64,
        status: Option<u8>,
        sense: Option<ScsiSense>,
    },
    /// The drive's answer about the size of the disc is too short.
    DiscCapacityMalformed,
    /// The disc has more sectors than a number of 32 bits can count.
    DiscCapacityOverflow,
    /// The system failed.
    IoError { source: std::io::Error },
    /// The caller's stop flag was set.
    Halted,
}

impl Error {
    /// A [`Error::DiscRead`] with no status and no sense: `sector` was not read, and no drive
    /// answer says why.
    pub fn unread(sector: impl Into<u64>) -> Self {
        Error::DiscRead {
            sector: sector.into(),
            status: None,
            sense: None,
        }
    }

    /// A command the drive gave no SCSI status for: a timeout, a wedged bridge, a dead bus.
    pub fn transport(opcode: u8) -> Self {
        Error::ScsiError {
            opcode,
            status: SCSI_STATUS_TRANSPORT_FAILURE,
            sense: None,
        }
    }

    /// The sense the drive returned, if it did.
    pub fn scsi_sense(&self) -> Option<&ScsiSense> {
        match self {
            Error::ScsiError { sense, .. } | Error::DiscRead { sense, .. } => sense.as_ref(),
            _ => None,
        }
    }

    /// True if the drive or its bus is gone, rather than a sector unreadable.
    pub fn is_scsi_transport_failure(&self) -> bool {
        self.scsi_status() == Some(SCSI_STATUS_TRANSPORT_FAILURE)
    }

    /// The SCSI status behind this error, if it has one. A failed system call or a vanished
    /// device is a dead bus, not a bad sector, and counts as [`SCSI_STATUS_TRANSPORT_FAILURE`].
    pub fn scsi_status(&self) -> Option<u8> {
        match self {
            Error::ScsiError { status, .. } => Some(*status),
            Error::DiscRead { status, .. } => *status,
            Error::IoError { .. } | Error::DeviceNotFound { .. } => {
                Some(SCSI_STATUS_TRANSPORT_FAILURE)
            }
            _ => None,
        }
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let answer = |f: &mut fmt::Formatter<'_>, status: u8, sense: &Option<ScsiSense>| {
            if status == SCSI_STATUS_TRANSPORT_FAILURE {
                return f.write_str("no answer from the drive");
            }
            write!(f, "status {status:#04x}")?;
            match sense {
                Some(s) => write!(
                    f,
                    ", sense {:02x}/{:02x}/{:02x}",
                    s.sense_key, s.asc, s.ascq
                ),
                None => Ok(()),
            }
        };
        match self {
            Error::DeviceNotFound { path } if path.is_empty() => f.write_str("no drive found"),
            Error::DeviceNotFound { path } => write!(f, "no such drive: {path}"),
            Error::DevicePermission { path } => write!(f, "no permission to use the drive {path}"),
            Error::DeviceLocked { path, kr } => {
                write!(f, "another program uses the drive {path} ({kr:#010x})")
            }
            Error::DeviceNotReady { path } => write!(f, "the drive {path} is not ready"),
            Error::IoKitPluginFailed { path, kr } => {
                write!(f, "no SCSI interface for the drive {path} ({kr:#010x})")
            }
            Error::UnsupportedPlatform { target } => write!(f, "no drive access on {target}"),
            Error::DriveInquiryShort => f.write_str("the drive's identification is too short"),
            Error::InvalidCdbLength { len, max } => {
                write!(
                    f,
                    "a command of {len} bytes; the system sends at most {max}"
                )
            }
            Error::ScsiError {
                opcode,
                status,
                sense,
            } => {
                write!(f, "command {opcode:#04x} failed: ")?;
                answer(f, *status, sense)
            }
            Error::DiscRead {
                sector,
                status: None,
                ..
            } => write!(f, "sector {sector} was not read"),
            Error::DiscRead {
                sector,
                status: Some(status),
                sense,
            } => {
                write!(f, "sector {sector} was not read: ")?;
                answer(f, *status, sense)
            }
            Error::DiscCapacityMalformed => f.write_str("the drive's disc size is too short"),
            Error::DiscCapacityOverflow => f.write_str("the disc has too many sectors"),
            Error::IoError { source } => source.fmt(f),
            Error::Halted => f.write_str("stopped"),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Error::IoError { source } => Some(source),
            _ => None,
        }
    }
}

impl From<std::io::Error> for Error {
    fn from(source: std::io::Error) -> Self {
        Error::IoError { source }
    }
}
