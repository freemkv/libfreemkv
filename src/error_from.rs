//! The errors of the crates beside this one, as [`Error`].

use crate::error::Error;

impl From<::drive::Error> for Error {
    fn from(e: ::drive::Error) -> Self {
        use ::drive::Error as D;
        match e {
            D::DeviceNotFound { path } => Error::DeviceNotFound { path },
            D::DevicePermission { path } => Error::DevicePermission { path },
            D::DeviceLocked { path, kr } => Error::DeviceLocked { path, kr },
            D::DeviceNotReady { path } => Error::DeviceNotReady { path },
            D::IoKitPluginFailed { path, kr } => Error::IoKitPluginFailed { path, kr },
            D::UnsupportedPlatform { target } => Error::UnsupportedPlatform { target },
            D::DriveInquiryShort => Error::DriveInquiryShort,
            D::InvalidCdbLength { len, max } => Error::InvalidCdbLength { len, max },
            D::ScsiError {
                opcode,
                status,
                sense,
            } => Error::ScsiError {
                opcode,
                status,
                sense,
            },
            D::DiscRead {
                sector,
                status,
                sense,
            } => Error::DiscRead {
                sector,
                status,
                sense,
            },
            D::DiscCapacityMalformed => Error::DiscCapacityMalformed,
            D::DiscCapacityOverflow => Error::DiscCapacityOverflow,
            D::IoError { source } => Error::from(source),
            D::Halted => Error::Halted,
            // `drive::Error` can grow.
            _ => Error::transport(0),
        }
    }
}

impl<T> From<crate::halt::Halted<T>> for Error {
    fn from(_: crate::halt::Halted<T>) -> Self {
        Error::Halted
    }
}

#[cfg(feature = "rip")]
impl From<udf::Error> for Error {
    fn from(e: udf::Error) -> Self {
        use udf::Error as U;
        match e {
            U::NotUdf => Error::UdfNotFilesystem,
            U::NotFound { path } => Error::UdfNotFound { path },
            U::TooManyDescriptors => Error::UdfAdChainTooLong,
            U::EmbeddedData => Error::UdfEmbeddedData,
            U::Unrecorded { path } => Error::UdfUnrecordedExtent { path },
            U::NameCollision { path } => Error::DirNameCollision { host: path },
            U::Damaged { lba } => Error::unread(lba),
            U::IsoTooLarge { path } => Error::IsoTooLarge { path },
            U::ImageEndsBeforeRead { lba, have, want } => {
                Error::ImageEndsBeforeRead { lba, have, want }
            }
            U::DirImageUnsupportedTree => Error::DirImageUnsupportedTree,
            U::DirImageSsifUnsupported => Error::DirImageSsifUnsupported,
            U::DirImagePlacement { path } => Error::DirImagePlacement { path },
            U::DirImageFanout { path } => Error::DirImageFanout { path },
            U::DirImageTooLarge => Error::DirImageTooLarge,
            U::DirNameTooLong { path } => Error::DirNameTooLong { path },
            U::DirImageFileChanged { path } => Error::DirImageFileChanged { path },
            U::Read(e) => Error::from(e),
            // `udf::Error` can grow. Without a sector to name, 0 stands for it.
            _ => Error::unread(0u32),
        }
    }
}

#[cfg(feature = "rip")]
impl From<titles::Error> for Error {
    fn from(e: titles::Error) -> Self {
        use titles::Error as T;
        match e {
            T::Udf(e) => Error::from(e),
            T::Ifo => Error::IfoParse,
            T::Mpls => Error::MplsParse,
            T::Clpi => Error::ClpiParse,
            // `titles::Error` can grow.
            _ => Error::unread(0u32),
        }
    }
}

#[cfg(feature = "rip")]
impl From<::css::Error> for Error {
    fn from(e: ::css::Error) -> Self {
        use ::css::Error as C;
        match e {
            C::NoKey => Error::WholeDiscKeyMissing,
            C::Stopped => Error::Halted,
            C::Udf(e) => Error::from(e),
            // `css::Error` can grow.
            _ => Error::unread(0u32),
        }
    }
}

#[cfg(feature = "rip")]
impl From<packetizer::Error> for Error {
    fn from(e: packetizer::Error) -> Self {
        use packetizer::Error as P;
        match e {
            P::Closed => Error::StreamClosed,
            P::NothingWritten => Error::SinkWroteNothing,
            P::MostDropped { dropped, written } => Error::SeamPlanDroppedMost { dropped, written },
            // `packetizer::Error` can grow.
            _ => Error::IoError { source: e.into() },
        }
    }
}

/// The error of an output that could not be finished, with one of `packetizer` in it as ours.
#[cfg(feature = "rip")]
pub(crate) fn of_output(e: std::io::Error) -> std::io::Error {
    match e.downcast::<packetizer::Error>() {
        Ok(e) => Error::from(e).into(),
        Err(e) => e,
    }
}

/// The error of a failed read of an image file or folder, which has one of `udf` in it.
#[cfg(feature = "rip")]
pub(crate) fn of_image(e: std::io::Error) -> Error {
    match e.downcast::<udf::Error>() {
        Ok(e) => Error::from(e),
        Err(e) => Error::from(e),
    }
}

#[cfg(all(test, feature = "rip"))]
#[path = "error_from_tests.rs"]
mod tests;
