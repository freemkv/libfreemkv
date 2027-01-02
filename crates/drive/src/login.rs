//! The logins of the crates `aacs` and `css` take a [`Drive`] as it is: here are its answers in
//! their form. The login of `aacs` also takes an opened device alone, for a disc that the system
//! goes on using.

use crate::error::{Error, Result};
use crate::scsi::{
    DataDirection, SCSI_STATUS_CHECK_CONDITION, SCSI_STATUS_TRANSPORT_FAILURE, ScsiResult,
    ScsiTransport,
};
use crate::{CleanupCtx, Drive, extract_scsi_context};
use std::time::Duration;

// Why a command has no result: its status, and its sense if the drive gave one. After a stop and
// for a fault of the bus that is 0xFF without a sense, which ends a login.
fn why_failed(cdb: &[u8], error: &Error) -> (u8, Option<[u8; 32]>) {
    let opcode = cdb.first().copied().unwrap_or(0);
    let (status, sense) = match error {
        Error::ScsiError { .. } | Error::DiscRead { .. } => extract_scsi_context(error),
        // The system refused this one command: there is nothing wrong with the drive.
        Error::DevicePermission { .. } => {
            tracing::warn!(target: "drive", opcode, error = %error, "the system does not permit this command of a login");
            (SCSI_STATUS_CHECK_CONDITION, None)
        }
        _ => (SCSI_STATUS_TRANSPORT_FAILURE, None),
    };
    let no_answer = status == SCSI_STATUS_TRANSPORT_FAILURE && sense.is_none();
    if no_answer && !matches!(error, Error::Halted) {
        tracing::warn!(target: "drive", opcode, error = %error, "a command of a login got no answer");
    }
    let bytes = sense.map(|sense| {
        let mut bytes = [0; 32];
        (bytes[2], bytes[12], bytes[13]) = (sense.sense_key & 0x0F, sense.asc, sense.ascq);
        bytes
    });
    (status, bytes)
}

type Device = Box<dyn ScsiTransport>;

fn clean_up(
    drive: &mut Drive,
    cdb: &[u8],
    way: DataDirection,
    data: &mut [u8],
    timeout_ms: u32,
) -> Result<ScsiResult> {
    drive.exec_cleanup(cdb, way, data, timeout_ms, CleanupCtx::Plain)
}

fn send(
    device: &mut Device,
    cdb: &[u8],
    way: DataDirection,
    data: &mut [u8],
    timeout_ms: u32,
) -> Result<ScsiResult> {
    device.execute(cdb, way, data, timeout_ms)
}

// Each of the two crates has its own types for the same, so that it needs no crate for drives.
// `$send` and `$clean_up` are the functions that run a command on `$drive`.
macro_rules! takes {
    ($from:ident: $drive:ty, $send:path, $clean_up:path, { $($pause:tt)* }) => {
        const _: () = {
            use $from::login;

            fn answer(
                cdb: &[u8],
                result: Result<ScsiResult>,
            ) -> std::result::Result<login::ScsiResult, login::ScsiError> {
                match result {
                    Ok(r) => Ok(login::ScsiResult {
                        status: r.status,
                        bytes_transferred: r.bytes_transferred,
                        sense: r.sense,
                    }),
                    Err(error) => {
                        let (status, sense) = why_failed(cdb, &error);
                        Err(login::ScsiError { status, sense })
                    }
                }
            }

            fn way(direction: login::DataDirection) -> DataDirection {
                match direction {
                    login::DataDirection::FromDevice => DataDirection::FromDevice,
                    login::DataDirection::ToDevice => DataDirection::ToDevice,
                }
            }

            impl login::ScsiTransport for $drive {
                fn execute(
                    &mut self,
                    cdb: &[u8],
                    direction: login::DataDirection,
                    data: &mut [u8],
                    timeout_ms: u32,
                ) -> std::result::Result<login::ScsiResult, login::ScsiError> {
                    answer(cdb, $send(self, cdb, way(direction), data, timeout_ms))
                }

                fn execute_cleanup(
                    &mut self,
                    cdb: &[u8],
                    direction: login::DataDirection,
                    data: &mut [u8],
                    timeout_ms: u32,
                ) -> std::result::Result<login::ScsiResult, login::ScsiError> {
                    answer(cdb, $clean_up(self, cdb, way(direction), data, timeout_ms))
                }

                $($pause)*
            }
        };
    };
}

takes!(aacs: Drive, Drive::exec, clean_up, {
    // It ends early after a stop.
    fn pause(&mut self, d: Duration) -> std::result::Result<(), login::ScsiError> {
        let status = SCSI_STATUS_TRANSPORT_FAILURE;
        Drive::pause(self, d).map_err(|_| login::ScsiError { status, sense: None })
    }
});
takes!(aacs: Device, send, send, {});
#[cfg(feature = "css")]
takes!(css: Drive, Drive::exec, clean_up, {});

#[cfg(test)]
#[path = "login_tests.rs"]
mod tests;
