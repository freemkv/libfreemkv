//! What can go wrong, and what a failed read means for the rest of a walk.

use crate::{Fault, SectorRead};
use std::fmt;

pub type Result<T> = std::result::Result<T, Error>;

/// Why a file system, or a part of it, cannot be read.
#[derive(Debug)]
#[non_exhaustive]
pub enum Error {
    /// There is no UDF file system.
    NotUdf,
    /// There is no such file or folder.
    NotFound { path: String },
    /// The list of extents of a file or folder is too long, runs in a loop or is broken.
    TooManyDescriptors,
    /// The file's bytes are in its File Entry, so it has no extents.
    EmbeddedData,
    /// A part of the file was never recorded.
    Unrecorded { path: String },
    /// Renaming an entry to `path` would give two entries the same name.
    NameCollision { path: String },
    /// Sector `lba` was read but makes no sense, or a limit was reached there.
    Damaged { lba: u32 },
    /// A read failed. This is the error of the [`SectorRead`].
    Read(std::io::Error),
}

impl Error {
    pub(crate) fn unread(lba: u32) -> Self {
        Error::Damaged { lba }
    }

    // What this error means for the rest of the disc, `None` when it is about no sector. A sector
    // that makes no sense counts as one without an answer.
    pub(crate) fn fault(&self, reader: &dyn SectorRead) -> Option<Fault> {
        match self {
            Error::Read(e) => Some(reader.fault(e)),
            Error::Damaged { .. } => Some(Fault::NoAnswer),
            _ => None,
        }
    }

    /// Whether reading is over with this error ([`Fault::Ended`]): a stop, or the source is gone.
    pub fn ends(&self, reader: &dyn SectorRead) -> bool {
        self.fault(reader) == Some(Fault::Ended)
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::NotUdf => f.write_str("no UDF file system"),
            Error::NotFound { path } => write!(f, "{path} not found"),
            Error::TooManyDescriptors => f.write_str("the list of extents cannot be followed"),
            Error::EmbeddedData => f.write_str("the data is in the File Entry, not in extents"),
            Error::Unrecorded { path } => write!(f, "a part of {path} was never recorded"),
            Error::NameCollision { path } => write!(f, "the name {path} is taken"),
            Error::Damaged { lba } => write!(f, "sector {lba} is damaged"),
            Error::Read(e) => write!(f, "read failed: {e}"),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Error::Read(e) => Some(e),
            _ => None,
        }
    }
}
