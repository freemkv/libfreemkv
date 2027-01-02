//! Why an output could not be finished.

use std::fmt;
use std::io;

/// Why an output could not be finished. The traits of this crate return [`io::Error`], which
/// holds one of these: `downcast` gives it back.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum Error {
    /// The output is closed: it was finished before, or a write or its closing failed.
    Closed,
    /// The marks of the playlist left no frame to write.
    NothingWritten,
    /// The marks of the playlist left out more frames than were written, and the frames that
    /// were written do not cover what the marks select.
    MostDropped { dropped: u64, written: u64 },
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Closed => f.write_str("the output is closed"),
            Error::NothingWritten => f.write_str("no frame was written"),
            Error::MostDropped { dropped, written } => write!(
                f,
                "{dropped} frames were outside the marks of the playlist and {written} were written"
            ),
        }
    }
}

impl std::error::Error for Error {}

impl From<Error> for io::Error {
    fn from(e: Error) -> Self {
        io::Error::other(e)
    }
}
