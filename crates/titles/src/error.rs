//! What can go wrong.

use std::fmt;
use std::mem::discriminant;
use udf::SectorRead;

/// A result with this crate's [`Error`].
pub type Result<T> = std::result::Result<T, Error>;

/// Why a disc's titles, or one of the files that describe them, cannot be read.
#[derive(Debug)]
#[non_exhaustive]
pub enum Error {
    /// The file system cannot be read, or not this part of it.
    Udf(udf::Error),
    /// A DVD's IFO file is damaged, or is none.
    Ifo,
    /// A Blu-ray playlist is damaged, or is none.
    Mpls,
    /// A Blu-ray clip information file is damaged, or is none.
    Clpi,
}

impl Error {
    // Whether reading is over with this error.
    pub(crate) fn ends(&self, reader: &dyn SectorRead) -> bool {
        matches!(self, Error::Udf(e) if e.ends(reader))
    }

    // Whether both name the same kind of fault. A failed read and a damaged sector are one kind.
    pub(crate) fn is_like(&self, other: &Error) -> bool {
        let unread = |e: &udf::Error| matches!(e, udf::Error::Read(_) | udf::Error::Damaged { .. });
        match (self, other) {
            (Error::Udf(a), Error::Udf(b)) => {
                (unread(a) && unread(b)) || discriminant(a) == discriminant(b)
            }
            _ => discriminant(self) == discriminant(other),
        }
    }
}

impl From<udf::Error> for Error {
    fn from(e: udf::Error) -> Self {
        Error::Udf(e)
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Udf(e) => e.fmt(f),
            Error::Ifo => f.write_str("damaged IFO file"),
            Error::Mpls => f.write_str("damaged playlist"),
            Error::Clpi => f.write_str("damaged clip information file"),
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
