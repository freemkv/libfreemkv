#![doc = include_str!("../README.md")]

mod bytes;
pub mod consts;
mod error;
pub mod m2ts;
pub mod mpg;
pub mod ps;
#[cfg(any(test, feature = "test-util"))]
pub mod test_util;
pub mod ts;
mod tsmux;

pub use error::Error;
pub use m2ts::M2tsStream;
pub use mpg::MpgSink;

#[cfg(test)]
#[path = "../../../tests/testlog.rs"]
mod testlog;
