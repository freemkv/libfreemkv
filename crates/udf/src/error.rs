//! What can go wrong, and what a failed read means for the rest of a walk.

use crate::{Fault, SectorRead};
use std::fmt;

/// The result of everything that can fail with an [`Error`].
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
    /// Two entries of a folder would have the same name, that of `path`.
    NameCollision { path: String },
    /// Sector `lba` was read but makes no sense, or a limit was reached there.
    Damaged { lba: u32 },
    /// The image file `path` has more sectors than 32 bits can count.
    IsoTooLarge { path: String },
    /// The image file ends before the sectors asked for from `lba` on: it has `have` bytes, and
    /// `want` are needed.
    ImageEndsBeforeRead { lba: u32, have: u64, want: u64 },
    /// A folder to read as an image has neither `BDMV` nor `VIDEO_TS`.
    DirImageUnsupportedTree,
    /// The folder is a Blu-ray 3D disc. Some of its files share their sectors.
    DirImageSsifUnsupported,
    /// The file `path` cannot be where its IFO says, or that IFO is cut short.
    DirImagePlacement { path: String },
    /// The folder `path` has more entries than UDF or this crate allows.
    DirImageFanout { path: String },
    /// The image of the folder would be too large, or its tree too large or too deep.
    DirImageTooLarge,
    /// The name of `path` is too long for UDF.
    DirNameTooLong { path: String },
    /// The file `path` changed after the folder was opened as an image.
    DirImageFileChanged { path: String },
    /// A read failed, or a file or folder of this computer did not open. This is the error of the
    /// [`SectorRead`] or of the system.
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
            Error::IsoTooLarge { path } => write!(f, "{path} is too large for an image"),
            Error::ImageEndsBeforeRead { lba, have, want } => {
                write!(
                    f,
                    "the image ends at byte {have}, and sector {lba} needs {want}"
                )
            }
            Error::DirImageUnsupportedTree => f.write_str("no BDMV or VIDEO_TS in the folder"),
            Error::DirImageSsifUnsupported => f.write_str("a folder of a 3D disc is no image"),
            Error::DirImagePlacement { path } => write!(f, "{path} has no place in the image"),
            Error::DirImageFanout { path } => write!(f, "{path} has too many entries"),
            Error::DirImageTooLarge => {
                f.write_str("the folder is too large or too deep for an image")
            }
            Error::DirNameTooLong { path } => write!(f, "the name of {path} is too long"),
            Error::DirImageFileChanged { path } => write!(f, "{path} changed while in use"),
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

impl From<Error> for std::io::Error {
    fn from(e: Error) -> Self {
        match e {
            Error::Read(e) => e,
            e => std::io::Error::new(std::io::ErrorKind::InvalidData, e),
        }
    }
}

// The way back, for the tests of the readers.
#[cfg(test)]
pub(crate) fn of_read(e: std::io::Error) -> Error {
    e.downcast().unwrap_or_else(Error::Read)
}
