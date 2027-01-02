//! A DVD drive: the login to it, and the blocks of its disc.

use ::drive::{CleanupCtx, Drive, Error, scsi};
use css::login::{self, DataDirection, ScsiError, ScsiResult, ScsiTransport};
use std::io;
use std::path::Path;

use crate::shared_drive::why_failed;
use crate::{BLOCK, Log};

// The most blocks that are read at once: a bad one among them means to read all of them again.
const MOST: usize = 64;

/// A drive that this program has logged in to.
pub struct DvdDrive {
    drive: Drive,
    blocks: u32,
    /// What the disc says about its protection, if the drive told.
    pub protection: Option<u8>,
}

impl DvdDrive {
    /// Opens the drive at `path`, an empty path for the first one with a disc, and logs in to it.
    pub fn open(path: &Path, log: &Log) -> io::Result<Self> {
        let drive = find(path).map_err(io::Error::other)?;
        Self::log_in(drive, log).map_err(io::Error::other)
    }

    fn log_in(mut drive: Drive, log: &Log) -> Result<Self, Error> {
        // A disc that was just put in needs some time.
        drive.wait_ready()?;
        let dead = |_| Error::transport(scsi::SCSI_REPORT_KEY);
        let protection = login::protection(&mut Bus(&mut drive)).map_err(dead)?;
        log.debug(&format!("the disc says it has protection {protection:?}"));
        // Without a login the other blocks can still be read.
        if protection != Some(0) && !login::unlock(&mut Bus(&mut drive)).map_err(dead)? {
            log.debug("the drive refused the login: scrambled blocks may not be readable");
        }
        Ok(DvdDrive {
            blocks: drive.read_capacity()?,
            drive,
            protection,
        })
    }

    /// Reads on from `block`. Returns the bytes read: fewer at the end, or before a bad block.
    pub fn read(&mut self, block: u32, buf: &mut [u8]) -> io::Result<usize> {
        let left = self.blocks.saturating_sub(block) as usize;
        let want = left.min(buf.len() / BLOCK);
        let (mut done, mut most) = (0, MOST);
        while done < want {
            let count = most.min(want - done);
            let part = &mut buf[done * BLOCK..][..count * BLOCK];
            let at = block + done as u32;
            // A block alone gets every try that the drive has.
            match self.drive.read(at, count as u16, part, count == 1) {
                Ok(_) => done += count,
                // One of them is bad, and those before it are not.
                Err(e) if count > 1 && !e.is_scsi_transport_failure() => most = count / 2,
                Err(e) if done == 0 => return Err(io::Error::other(e)),
                Err(_) => break,
            }
        }
        Ok(done * BLOCK)
    }
}

fn find(path: &Path) -> Result<Drive, Error> {
    if path.as_os_str().is_empty() {
        return first_drive();
    }
    // macOS lets only an optical drive be opened, and takes the disc from the system for it.
    if cfg!(not(target_vendor = "apple")) {
        crate::shared_drive::open_optical(path)?;
    }
    Drive::open(path)
}

#[cfg(not(test))]
fn first_drive() -> Result<Drive, Error> {
    ::drive::autodetect(None)
}

// The drive that a test brings along: none of the machine is touched.
#[cfg(test)]
thread_local! {
    pub static TEST_DRIVE: std::cell::RefCell<Option<Drive>> = const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
fn first_drive() -> Result<Drive, Error> {
    let path = String::new();
    TEST_DRIVE.take().ok_or(Error::DeviceNotFound { path })
}

// The way of the login to the drive.
struct Bus<'a>(&'a mut Drive);

impl ScsiTransport for Bus<'_> {
    fn execute(
        &mut self,
        cdb: &[u8],
        direction: DataDirection,
        data: &mut [u8],
        timeout_ms: u32,
    ) -> Result<ScsiResult, ScsiError> {
        answer(self.0.exec(cdb, way(direction), data, timeout_ms))
    }

    fn execute_cleanup(
        &mut self,
        cdb: &[u8],
        direction: DataDirection,
        data: &mut [u8],
        timeout_ms: u32,
    ) -> Result<ScsiResult, ScsiError> {
        let plain = CleanupCtx::Plain;
        answer(
            self.0
                .exec_cleanup(cdb, way(direction), data, timeout_ms, plain),
        )
    }
}

fn way(direction: DataDirection) -> scsi::DataDirection {
    match direction {
        DataDirection::FromDevice => scsi::DataDirection::FromDevice,
        DataDirection::ToDevice => scsi::DataDirection::ToDevice,
    }
}

fn answer(result: Result<scsi::ScsiResult, Error>) -> Result<ScsiResult, ScsiError> {
    match result {
        Ok(r) => Ok(ScsiResult {
            status: r.status,
            bytes_transferred: r.bytes_transferred,
            sense: r.sense,
        }),
        Err(e) => {
            let (status, sense) = why_failed(&e);
            Err(ScsiError { status, sense })
        }
    }
}
