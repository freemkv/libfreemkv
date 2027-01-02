#![doc = include_str!("../README.md")]

mod drive;
mod error;
pub mod halt;
mod heartbeat;
mod identity;
mod login;
pub mod scsi;
#[cfg(any(test, feature = "test-util"))]
pub mod test_util;

pub use drive::{
    AliasGuard, BusWiring, CleanupCtx, Drive, DriveStatus, Unlock, UnlockOutcome, autodetect,
    extract_scsi_context, find_drive,
};
pub use error::{Error, Result};
pub use halt::Halt;
pub use heartbeat::Heartbeat;
pub use identity::DriveId;

#[cfg(test)]
#[allow(dead_code)]
#[path = "../../../tests/spec/mod.rs"]
mod spec;
#[cfg(test)]
#[path = "../../../tests/testlog.rs"]
mod testlog;
