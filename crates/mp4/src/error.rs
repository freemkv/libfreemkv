//! Why an MP4 file could not be written or read.

use std::fmt;
use std::io;

/// Why an MP4 file could not be written or read. The functions of this crate return
/// [`io::Error`], which holds one of these or a [`packetizer::Error`]: `downcast` gives it back.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Error {
    /// The file to read is damaged, or has nothing in it that this crate knows.
    Invalid,
    /// The title has no HEVC or H.264 video.
    NoVideoTrack,
    /// The configuration of the video (`hvcC` or `avcC`) is missing.
    MissingCodecPrivate,
    /// The size of the picture is unknown, and a track needs one.
    UnknownResolution,
    /// No track got a frame.
    Empty,
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Error::Invalid => "not an MP4 file this can read",
            Error::NoVideoTrack => "the title has no HEVC or H.264 video",
            Error::MissingCodecPrivate => "the video has no configuration record",
            Error::UnknownResolution => "the picture size is unknown",
            Error::Empty => "no track got a frame",
        })
    }
}

impl std::error::Error for Error {}

impl From<Error> for io::Error {
    fn from(e: Error) -> Self {
        io::Error::other(e)
    }
}
