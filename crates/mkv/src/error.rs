//! Why a Matroska file could not be written or read.

use std::fmt;
use std::io;

/// Why a Matroska file could not be written or read. The functions of this crate return
/// [`io::Error`], which holds one of these or a [`packetizer::Error`]: `downcast` gives it back.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Error {
    /// The file read is damaged, cut short, or no Matroska file.
    Invalid,
    /// The sizes of a laced block do not fit the block.
    Lacing,
    /// An element is larger than EBML can say.
    Unencodable,
    /// No frame came that a file can start with.
    Empty,
    /// A frame or a setting names a track that the output does not have.
    TrackRange {
        /// The track that was named, counted from 0.
        track: usize,
        /// How many there are.
        tracks: usize,
    },
    /// The track headers are written: the setting comes too late.
    HeaderWritten,
    /// A write to a stream that was opened for reading.
    ReadOnly,
    /// A read from a stream that was created for writing.
    WriteOnly,
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Invalid => f.write_str("the Matroska file is damaged or cut short"),
            Error::Lacing => f.write_str("the frame sizes of a laced block do not fit it"),
            Error::Unencodable => f.write_str("an element is too large for EBML"),
            Error::Empty => f.write_str("no frame came that a file can start with"),
            Error::TrackRange { track, tracks } => {
                write!(f, "track {track} of an output with {tracks} tracks")
            }
            Error::HeaderWritten => f.write_str("the track headers are already written"),
            Error::ReadOnly => f.write_str("the stream is open for reading"),
            Error::WriteOnly => f.write_str("the stream is open for writing"),
        }
    }
}

impl std::error::Error for Error {}

impl From<Error> for io::Error {
    fn from(e: Error) -> Self {
        // The reader tells bad data from a failed disk by the kind.
        let kind = match e {
            Error::Invalid | Error::Lacing | Error::Unencodable | Error::Empty => {
                io::ErrorKind::InvalidData
            }
            _ => io::ErrorKind::Other,
        };
        io::Error::new(kind, e)
    }
}

/// The error of this crate that `e` holds.
pub(crate) fn held(e: &io::Error) -> Option<Error> {
    e.get_ref()?.downcast_ref().copied()
}
