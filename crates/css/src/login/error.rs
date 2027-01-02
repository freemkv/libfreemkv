//! Why the login of a DVD drive failed.

use super::scsi::{ScsiError, is_dead_bus};
use std::fmt;

/// What the login gives back.
pub type Result<T> = std::result::Result<T, Error>;

/// Why the login failed.
#[derive(Debug, Clone)]
pub enum Error {
    /// The CSS bus-authentication challenge-response failed.
    CssAuthFailed,
    /// The command got no answer.
    Scsi(ScsiError),
}

impl Error {
    // Stable numeric code (logged). Values are local to this module.
    pub(crate) fn code(&self) -> u16 {
        match self {
            Error::CssAuthFailed => 7201,
            Error::Scsi(_) => 7299,
        }
    }

    /// True if this is a transport-layer SCSI failure (bus dead).
    pub fn is_transport_failure(&self) -> bool {
        matches!(self, Error::Scsi(s) if is_dead_bus(s))
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::CssAuthFailed => f.write_str("the drive did not accept the CSS login"),
            Error::Scsi(e) => write!(f, "the drive gave no answer (status 0x{:02X})", e.status),
        }
    }
}

impl std::error::Error for Error {}

impl From<ScsiError> for Error {
    fn from(e: ScsiError) -> Self {
        Error::Scsi(e)
    }
}

/// Collapse a SCSI-layer failure from a bus-auth step onto the CSS auth code —
/// but NEVER a transport fault, which the caller must see to stop using the bus.
pub(crate) fn step_err(e: ScsiError) -> Error {
    let err = Error::Scsi(e);
    if err.is_transport_failure() {
        err
    } else {
        Error::CssAuthFailed
    }
}

#[cfg(test)]
#[path = "error_tests.rs"]
mod tests;
