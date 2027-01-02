//! `udf::fixture` for this crate's tests, with discs that fail as a drive does.

pub(crate) use ::udf::fixture::*;

use crate::sector::SectorSource;
use ::udf::SectorRead;

impl SectorSource for MemDisc {
    fn read_sectors(
        &mut self,
        lba: u32,
        count: u16,
        buf: &mut [u8],
        recovery: bool,
    ) -> crate::error::Result<usize> {
        let buf = &mut buf[..usize::from(count) * 2048];
        Ok(SectorRead::read_sectors(self, lba, buf, recovery)?)
    }
}

impl SectorSource for GenReader {
    fn read_sectors(
        &mut self,
        lba: u32,
        count: u16,
        buf: &mut [u8],
        recovery: bool,
    ) -> crate::error::Result<usize> {
        let buf = &mut buf[..usize::from(count) * 2048];
        Ok(SectorRead::read_sectors(self, lba, buf, recovery)?)
    }
}

/// How a [`FaultyDisc`] goes on after a read of its bad sectors failed.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum AfterFault {
    /// Every read of those sectors fails, every other one works: a sector that hangs the drive.
    SameSectors,
    /// Nothing fails any more: one command timed out.
    Clears,
    /// Every read fails: the bus is dead.
    Dead,
    /// As `SameSectors`, but the first read after it gets the report of a reset.
    Reset,
}

/// `inner`, except that a read covering a sector in `at` fails with `fault`.
pub struct FaultyDisc<S> {
    after: AfterFault,
    /// `reads` before the first failed one, that one included.
    pub failed_at: Option<usize>,
    pub inner: S,
    pub at: Vec<u32>,
    pub fault: fn() -> crate::error::Error,
    /// The size it states; 0 is a live drive.
    pub sectors: u32,
    /// The first sector of every read.
    pub reads: Vec<u32>,
}

impl<S> FaultyDisc<S> {
    pub fn new(inner: S, at: &[u32], fault: fn() -> crate::error::Error, sectors: u32) -> Self {
        FaultyDisc {
            after: AfterFault::SameSectors,
            failed_at: None,
            inner,
            at: at.to_vec(),
            fault,
            sectors,
            reads: Vec::new(),
        }
    }

    pub fn after(mut self, after: AfterFault) -> Self {
        self.after = after;
        self
    }
}

impl<S: SectorSource> SectorSource for FaultyDisc<S> {
    fn capacity_sectors(&self) -> u32 {
        self.sectors
    }
    fn read_sectors(
        &mut self,
        lba: u32,
        count: u16,
        buf: &mut [u8],
        recovery: bool,
    ) -> crate::error::Result<usize> {
        self.reads.push(lba);
        let covered = lba..lba.saturating_add(u32::from(count));
        let hit = self.at.iter().any(|at| covered.contains(at));
        let fails = match self.after {
            AfterFault::SameSectors | AfterFault::Reset => hit,
            AfterFault::Clears => hit && self.failed_at.is_none(),
            AfterFault::Dead => hit || self.failed_at.is_some(),
        };
        if fails {
            self.failed_at.get_or_insert(self.reads.len());
            return Err((self.fault)());
        }
        if self.after == AfterFault::Reset && self.failed_at == Some(self.reads.len() - 1) {
            return Err(crate::error::Error::DiscRead {
                sector: u64::from(lba),
                status: Some(0x02),
                sense: Some(crate::scsi::ScsiSense {
                    sense_key: 6,
                    asc: 0x29,
                    ascq: 0,
                }),
            });
        }
        self.inner.read_sectors(lba, count, buf, recovery)
    }
}

impl<S: SectorSource> SectorRead for FaultyDisc<S> {
    crate::sector::for_crates::as_sector_source!();
}

/// A command that timed out, as every backend reports it.
pub fn timed_out() -> crate::error::Error {
    crate::error::Error::ScsiError {
        opcode: 0x28,
        status: crate::scsi::SCSI_STATUS_TRANSPORT_FAILURE,
        sense: None,
    }
}

/// A failed ioctl on a drive, or a failed read of an image file.
pub fn failed_read_call() -> crate::error::Error {
    crate::error::Error::IoError {
        source: std::io::Error::from(std::io::ErrorKind::Other),
    }
}

/// An unplugged drive.
pub fn unplugged() -> crate::error::Error {
    crate::error::Error::DeviceNotFound {
        path: String::new(),
    }
}

/// A sector the drive could not read.
pub fn bad_sector() -> crate::error::Error {
    crate::error::Error::DiscRead {
        sector: 0,
        status: Some(0x02),
        sense: None,
    }
}

/// The ways a drive's bus fails.
pub const BUS_FAULTS: [fn() -> crate::error::Error; 3] = [timed_out, failed_read_call, unplugged];
