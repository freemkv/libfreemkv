//! Mounts a live drive's filesystem: READ CAPACITY with retries, then the buffered UDF read.

use super::{Disc, detect_max_batch_sectors};
use crate::drive::Drive;
use crate::error::{Error, Result};
use crate::udf;

impl Disc {
    /// Read UDF filesystem and set up buffered reader with metadata prefetched.
    /// Shared setup for both identify() and scan().
    pub(super) fn read_udf(
        session: &mut Drive,
    ) -> Result<(u32, udf::BufferedSectorReader<'_, Drive>, udf::UdfFs)> {
        // READ CAPACITY is the sole authoritative whole-disc size (the UDF partition
        // is a subset — 288 sectors short on a real BD, truncating the backup anchor).
        // Its sporadic failures are ridden out by `read_capacity_retrying` (0 on hard fail).
        let capacity = Self::read_capacity_retrying(session)?;
        let (buffered, udf_fs) = Self::open_udf(session, capacity)?;
        Ok((capacity, buffered, udf_fs))
    }

    // UDF filesystem + metadata-prefetched reader, without the READ CAPACITY step.
    // `capacity` 0 (unknown) tries no backup anchor.
    pub(super) fn open_udf(
        session: &mut Drive,
        capacity: u32,
    ) -> Result<(udf::BufferedSectorReader<'_, Drive>, udf::UdfFs)> {
        let batch = detect_max_batch_sectors(session.device_path());
        let mut buffered = udf::BufferedSectorReader::new(session, batch);
        let udf_fs = udf::read_filesystem_buffered(&mut buffered, capacity)?;
        Ok((buffered, udf_fs))
    }

    /// Number of READ CAPACITY attempts before giving up. The command answers
    /// reliably on a healthy drive (measured 5/5 on the target); the field
    /// failure this rides out — GOOD-then-empty / host_status set, no sense,
    /// intermittent, succeeds on retry — is the USB/UAS transport + spin-up
    /// timing signature. Six attempts covers a cold spin-up plus one USB
    /// re-enumeration; needing more means a bad disc or drive, not a blip.
    const READ_CAPACITY_ATTEMPTS: u32 = 6;

    /// First backoff after a failed READ CAPACITY. Backoff grows exponentially
    /// (double each miss) up to [`Self::READ_CAPACITY_BACKOFF_CAP`]. The floor is
    /// well above one revolution — an optical drive can only usefully retry
    /// about once per rotation, so sub-100ms hammering buys nothing.
    const READ_CAPACITY_BACKOFF_START: std::time::Duration = std::time::Duration::from_millis(200);

    /// Cap on the exponential backoff between READ CAPACITY attempts. With six
    /// attempts the sleeps run 200/400/800/1600/2000 ms — a ~5s total budget,
    /// comfortably inside a cold spin-up + one re-enumeration.
    const READ_CAPACITY_BACKOFF_CAP: std::time::Duration = std::time::Duration::from_secs(2);

    /// READ CAPACITY with retry: the hardware sector count, or 0 once retries are
    /// exhausted or the drive refuses deterministically (`read_capacity_is_permanent`).
    /// It is the only authoritative whole-disc size (a UDF partition size would
    /// truncate an image), and its field failures are sporadic, so they are ridden out
    /// with exponential backoff. A 0 keeps scan/identify/MKV lenient; imaging turns it
    /// into [`Error::EmptyImage`] via `image_read_sectors`. A Stop ([`Error::Halted`],
    /// including one during a backoff sleep) is returned, never retried.
    pub(super) fn read_capacity_retrying(session: &mut Drive) -> Result<u32> {
        Self::read_capacity_retrying_with(session, |d, t| Ok(d.pause(t)?))
    }

    // `sleep` is the backoff wait (injectable for tests); it returns Halted on a Stop.
    pub(super) fn read_capacity_retrying_with(
        session: &mut Drive,
        mut sleep: impl FnMut(&Drive, std::time::Duration) -> Result<()>,
    ) -> Result<u32> {
        let mut backoff = Self::READ_CAPACITY_BACKOFF_START;
        let mut attempt = 0;
        loop {
            attempt += 1;
            match Self::read_capacity(session) {
                Ok(sectors) => return Ok(sectors),
                Err(Error::Halted) => return Err(Error::Halted),
                Err(e)
                    if attempt == Self::READ_CAPACITY_ATTEMPTS
                        || Self::read_capacity_is_permanent(&e) =>
                {
                    let permanent = Self::read_capacity_is_permanent(&e);
                    tracing::warn!(
                        target: "freemkv::scan",
                        error = %e,
                        attempts = attempt,
                        reason = if permanent { "permanent" } else { "retries_exhausted" },
                        "READ CAPACITY gave up; disc capacity unavailable (image/ISO output disabled; scan/identify/MKV read by extent and continue)"
                    );
                    return Ok(0);
                }
                Err(e) => {
                    tracing::warn!(
                        target: "freemkv::scan",
                        error = %e,
                        attempt,
                        backoff_ms = backoff.as_millis() as u64,
                        "READ CAPACITY failed; retrying after backoff"
                    );
                    sleep(session, backoff)?;
                    backoff = (backoff * 2).min(Self::READ_CAPACITY_BACKOFF_CAP);
                }
            }
        }
    }

    // Retrying cannot change these: the drive rejects the command, or has no medium.
    fn read_capacity_is_permanent(e: &Error) -> bool {
        e.scsi_sense().is_some_and(|s| {
            s.sense_key == crate::scsi::SENSE_KEY_ILLEGAL_REQUEST
                || (s.sense_key == crate::scsi::SENSE_KEY_NOT_READY && s.asc == 0x3A)
        })
    }

    pub(super) fn read_capacity(session: &mut Drive) -> Result<u32> {
        Ok(session.read_capacity()?)
    }
}
