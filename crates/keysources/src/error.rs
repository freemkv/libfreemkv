//! Why a key source gave no answer.

use std::fmt;
use std::io;

/// Why a key source gave no answer. None of these means that there is no key for the disc.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Error {
    /// The caller's stop flag was set.
    Halted,
    /// The disc could not be read.
    DiscRead { reason: String },
    /// The keydb could not be read.
    KeydbLoad { path: String },
    /// The keydb could not be written. The one that was there is unchanged.
    KeydbWrite { path: String },
    /// The bytes are not text, or a damaged archive.
    KeydbParse,
    /// It is no keydb: no row in it, too large, or not text.
    KeydbInvalid,
    /// The address of the key service cannot be used.
    KeyServiceUrlInvalid,
    /// The token holds a character that no token has.
    KeyServiceTokenInvalid,
    /// The host of the key service was not found.
    KeyServiceHostNotFound,
    /// There was no secure connection to the key service.
    KeyServiceTls,
    /// The key service stopped moving data.
    KeyServiceTimeout,
    /// The connection to the key service was refused or cut.
    KeyServiceUnavailable,
    /// The key service does not accept the token.
    KeyServiceUnauthorized,
    /// The key service got too many requests.
    KeyServiceRateLimited,
    /// The key service has a fault of its own.
    KeyServiceServerError,
    /// The answer is not one of a key service.
    KeyServiceBadReply,
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Error::Halted => "stopped",
            Error::DiscRead { reason } => return write!(f, "the disc was not read: {reason}"),
            Error::KeydbLoad { path } => return write!(f, "{path} cannot be read"),
            Error::KeydbWrite { path } => return write!(f, "{path} cannot be written"),
            Error::KeydbParse => "not a text file or a whole archive",
            Error::KeydbInvalid => "not a keydb",
            Error::KeyServiceUrlInvalid => "the key service's URL cannot be used",
            Error::KeyServiceTokenInvalid => "the key service's token cannot be used",
            Error::KeyServiceHostNotFound => "the key service's host was not found",
            Error::KeyServiceTls => "no secure connection to the key service",
            Error::KeyServiceTimeout => "the key service did not answer in time",
            Error::KeyServiceUnavailable => "the connection to the key service was refused or cut",
            Error::KeyServiceUnauthorized => "the key service does not accept the token",
            Error::KeyServiceRateLimited => "too many requests to the key service",
            Error::KeyServiceServerError => "the key service has a fault of its own",
            Error::KeyServiceBadReply => "not an answer of a key service",
        })
    }
}

impl std::error::Error for Error {}

impl From<Error> for io::Error {
    fn from(e: Error) -> Self {
        io::Error::other(e)
    }
}
