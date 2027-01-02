//! Why a disc's keys could not be found or used.

use std::fmt;
use std::io;

/// What the key search gives back.
pub type Result<T> = std::result::Result<T, Error>;

/// Why a key search ended without an answer.
#[derive(Debug)]
#[non_exhaustive]
pub enum Error {
    /// A file of the disc is scrambled, and no key found on the disc opens it.
    NoKey,
    /// The caller's stop flag was set.
    Stopped,
    /// The file system, or a read ([`udf::Error::Read`]), failed.
    Udf(udf::Error),
}

impl Error {
    pub(crate) fn read(e: io::Error) -> Self {
        Error::Udf(udf::Error::Read(e))
    }

    // Whether reading is over with this error.
    pub(crate) fn ends(&self, reader: &dyn udf::SectorRead) -> bool {
        match self {
            Error::Stopped => true,
            Error::Udf(e) => e.ends(reader),
            Error::NoKey => false,
        }
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::NoKey => f.write_str("no key found on the disc opens a scrambled file"),
            Error::Stopped => f.write_str("stopped"),
            Error::Udf(e) => e.fmt(f),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Error::Udf(e) => e.source(),
            _ => None,
        }
    }
}

impl From<udf::Error> for Error {
    fn from(e: udf::Error) -> Self {
        Error::Udf(e)
    }
}
