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

#[cfg(test)]
#[path = "error_from_tests.rs"]
mod tests;
