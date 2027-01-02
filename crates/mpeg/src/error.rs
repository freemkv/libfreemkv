//! Why a transport or program stream could not be written.

use std::fmt;
use std::io;

/// Why a transport or program stream could not be written. The functions of this crate return
/// [`io::Error`], which holds one of these or a [`packetizer::Error`]: `downcast` gives it back.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Error {
    /// A frame or a setting names a track that the output does not have.
    TrackRange { track: usize, tracks: usize },
    /// No track got a frame.
    Empty,
    /// The title has no MPEG-1 or MPEG-2 video.
    NoVideoTrack,
    /// A frame does not fit the packets of a program stream.
    Unpacketized,
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::TrackRange { track, tracks } => {
                write!(f, "track {track} of an output with {tracks} tracks")
            }
            Error::Empty => f.write_str("no track got a frame"),
            Error::NoVideoTrack => f.write_str("the title has no MPEG-1 or MPEG-2 video"),
            Error::Unpacketized => f.write_str("a frame does not fit the packets"),
        }
    }
}

impl std::error::Error for Error {}

impl From<Error> for io::Error {
    fn from(e: Error) -> Self {
        io::Error::other(e)
    }
}
