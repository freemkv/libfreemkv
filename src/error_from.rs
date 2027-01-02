//! The errors of the crates beside this one, as [`Error`].

use crate::error::Error;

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

/// The error of a failed read of an image file or folder, which has one of `udf` in it.
pub(crate) fn of_image(e: std::io::Error) -> Error {
    match e.downcast::<udf::Error>() {
        Ok(e) => Error::from(e),
        Err(e) => Error::from(e),
    }
}

#[cfg(test)]
#[path = "error_from_tests.rs"]
mod tests;
