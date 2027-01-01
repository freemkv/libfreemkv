//! What a failed read means to a scan.
//!
//! A command that times out, or that resets the bridge, looks the same whether the bus is dead
//! or one sector hangs the drive. The first ends a scan: what is missing would be taken for
//! absent. The second is damage, and costs only what lies there. [`ScanReads`] tells them
//! apart for every read of a scan or an identify, in one place: it asks the drive for a sector
//! it is known to read.

use crate::consts::SECTOR_BYTES;
use crate::error::{Error, Result};
use crate::keys::evidence::fatal_read_of;
use crate::sector::SectorSource;
use crate::udf::BufferedSectorReader;

// The usual UDF anchor (ECMA-167 3/8.4.2.1). Any answer, a medium error included, shows the
// bus works.
const KNOWN_GOOD_LBA: u32 = crate::udf::ANCHOR_LBA;

// Reads that failed twice, after which none is repeated: with many hanging sectors every
// repeat costs a whole timeout.
const MAX_FAILED_REPEATS: u8 = 2;

/// The reader of a scan or a key acquisition. A sector that hangs the drive fails as an
/// unreadable one ([`Error::DiscRead`]). A Stop, a gone source or a dead bus ends the reading:
/// every read from then on fails at once, and [`verdict`](Self::verdict) gives the first error.
pub(crate) struct ScanReads<'a> {
    inner: &'a mut dyn SectorSource,
    ended: Option<Error>,
    failed_repeats: u8,
    /// `inner` itself reads a failed single sector a second time.
    repeats_singles: bool,
    /// Ends the reading at the next read once cancelled.
    halt: Option<crate::halt::Halt>,
}

impl<'a> ScanReads<'a> {
    pub(crate) fn new(inner: &'a mut dyn SectorSource) -> Self {
        Self {
            inner,
            ended: None,
            failed_repeats: 0,
            repeats_singles: false,
            halt: None,
        }
    }

    /// Over the live scan's buffered reader, which repeats a failed single sector itself: once
    /// more here would cost another two timeouts.
    pub(crate) fn buffered<S>(inner: &'a mut BufferedSectorReader<'_, S>) -> Self
    where
        S: SectorSource + ?Sized,
    {
        Self {
            repeats_singles: true,
            ..Self::new(inner)
        }
    }

    /// The same reads, ended by a Stop on `halt` too: an image answers no Stop itself.
    pub(crate) fn with_halt(mut self, halt: Option<&crate::halt::Halt>) -> Self {
        self.halt = halt.cloned();
        self
    }

    /// `result` of the work done over these reads, or the error that ended them: a step may
    /// have taken it for a missing file and gone on.
    pub(crate) fn verdict<T>(self, result: Result<T>) -> Result<T> {
        self.ended.map_or(result, Err)
    }

    // The error a read gets once the reading has ended: a Stop, or a source that is gone.
    fn refusal(&self) -> Option<Error> {
        self.ended.as_ref().map(|e| match e {
            Error::Halted => Error::Halted,
            _ => Error::SourceTerminated,
        })
    }

    fn end(&mut self, e: Error) -> Error {
        self.ended = Some(e);
        self.refusal().unwrap_or(Error::SourceTerminated)
    }

    fn is_bus_fault(&self, read: &Result<usize>) -> bool {
        matches!(read, Err(e) if !matches!(e, Error::Halted | Error::SourceTerminated)
            && fatal_read_of(&*self.inner, e))
    }

    fn read(
        &mut self,
        repeated: bool,
        (lba, count): (u32, u16),
        buf: &mut [u8],
        read: impl Fn(&mut dyn SectorSource, &mut [u8]) -> Result<usize>,
    ) -> Result<usize> {
        if self.ended.is_none() && self.halt.as_ref().is_some_and(|h| h.is_cancelled()) {
            return Err(self.end(Error::Halted));
        }
        if let Some(e) = self.refusal() {
            return Err(e);
        }
        // The report of a reset says nothing about the sectors: ask for them again.
        let read = |src: &mut dyn SectorSource, buf: &mut [u8]| match read(src, buf) {
            Err(e) if crate::scsi::reports_reset(&e) => read(src, buf),
            got => got,
        };
        let mut got = read(&mut *self.inner, buf);
        // One timeout may be a passing one: a read is judged by its second failure.
        if !repeated && self.failed_repeats < MAX_FAILED_REPEATS && self.is_bus_fault(&got) {
            let again = read(&mut *self.inner, buf);
            if self.is_bus_fault(&again) {
                self.failed_repeats += 1;
            } else {
                got = again;
            }
        }
        let bus_fault = self.is_bus_fault(&got);
        match got {
            Err(e) if bus_fault => Err(self.judge(lba, count, e)),
            Err(e @ (Error::Halted | Error::SourceTerminated)) => Err(self.end(e)),
            got => got,
        }
    }

    // `e` failed the read at `lba` at the transport: damage if the drive still answers.
    fn judge(&mut self, lba: u32, count: u16, e: Error) -> Error {
        // Asked when the failed read covers the anchor itself: the Volume Recognition
        // Sequence (ECMA-167 2/8.3).
        const OTHER_LBA: u32 = 16;
        let covers = lba <= KNOWN_GOOD_LBA && KNOWN_GOOD_LBA - lba < u32::from(count);
        let ask = if covers { OTHER_LBA } else { KNOWN_GOOD_LBA };
        let mut sector = [0u8; SECTOR_BYTES];
        let probe = self
            .inner
            .read_sectors_fua(ask, 1, &mut sector, false, true);
        if self.is_bus_fault(&probe) {
            tracing::warn!(
                target: "freemkv::scan",
                phase = "scan_read",
                lba,
                count,
                error_code = e.code(),
                "the drive no longer answers; ending the reads"
            );
            return self.end(e);
        }
        if let Err(gone @ (Error::Halted | Error::SourceTerminated)) = probe {
            return self.end(gone);
        }
        // Any other answer, a medium error included, is the drive's own: the bus works.
        tracing::warn!(
            target: "freemkv::scan",
            phase = "scan_read",
            lba,
            count,
            error_code = e.code(),
            "the drive hangs on these sectors but answers elsewhere; taking them as damaged"
        );
        Error::DiscRead {
            sector: u64::from(lba),
            status: None,
            sense: None,
        }
    }
}

/// `Err` when a scan of `source` cannot go on: a Stop, or a drive that no longer answers. For a
/// command outside these reads that failed at the transport, which alone does not tell a dead
/// bus from one lost command.
pub(super) fn check_answers(source: &mut dyn SectorSource) -> Result<()> {
    let mut sector = [0u8; SECTOR_BYTES];
    let mut reads = ScanReads::new(source);
    // Only what ends the reads counts: an error that does not (a medium error) is an answer.
    let _ = reads.read_sectors_fua(KNOWN_GOOD_LBA, 1, &mut sector, false, true);
    reads.verdict(Ok(()))
}

impl SectorSource for ScanReads<'_> {
    fn capacity_sectors(&self) -> u32 {
        self.inner.capacity_sectors()
    }
    fn read_sectors(&mut self, lba: u32, n: u16, buf: &mut [u8], recovery: bool) -> Result<usize> {
        let repeated = n == 1 && self.repeats_singles;
        self.read(repeated, (lba, n), buf, |src, buf| {
            src.read_sectors(lba, n, buf, recovery)
        })
    }
    fn read_sectors_fua(
        &mut self,
        lba: u32,
        n: u16,
        buf: &mut [u8],
        recovery: bool,
        fua: bool,
    ) -> Result<usize> {
        // A FUA read goes past the buffer, which then repeats nothing.
        let repeated = n == 1 && self.repeats_singles && !fua;
        self.read(repeated, (lba, n), buf, |src, buf| {
            src.read_sectors_fua(lba, n, buf, recovery, fua)
        })
    }
    fn set_speed(&mut self, kbs: u16) {
        self.inner.set_speed(kbs)
    }
    fn set_unit_base(&mut self, lba: u32) {
        self.inner.set_unit_base(lba)
    }
    fn unmapped_stream_files(&self) -> &[crate::sector::bus_removal::UnmappedStreamFile] {
        self.inner.unmapped_stream_files()
    }
    fn random_access(&self) -> bool {
        self.inner.random_access()
    }
}

#[cfg(test)]
#[path = "scan_reads_tests.rs"]
mod tests;
