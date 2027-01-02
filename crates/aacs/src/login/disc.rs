//! The kind of disc. The reads of a login name it, and a drive refuses those for another kind.

use super::scsi::{DataDirection, Result, SCSI_READ_DISC_STRUCTURE, ScsiResult, ScsiTransport};
use std::time::Duration;

/// The kind of disc in a drive, as its commands tell them apart.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum DiscKind {
    /// Also a UHD.
    #[default]
    BluRay,
    HdDvd,
}

/// The drive, with the kind of its disc in the reads, which are written for a Blu-ray.
pub(super) struct WithKind<'a> {
    pub scsi: &'a mut dyn ScsiTransport,
    pub kind: DiscKind,
}

impl ScsiTransport for WithKind<'_> {
    fn execute(
        &mut self,
        cdb: &[u8],
        direction: DataDirection,
        data: &mut [u8],
        timeout_ms: u32,
    ) -> Result<ScsiResult> {
        let mut cdb = cdb.to_vec();
        if cdb[0] == SCSI_READ_DISC_STRUCTURE && self.kind == DiscKind::HdDvd {
            cdb[1] = 0; // the media type of DVD and HD DVD; 1 is Blu-ray
        }
        self.scsi.execute(&cdb, direction, data, timeout_ms)
    }

    fn pause(&mut self, d: Duration) -> Result<()> {
        self.scsi.pause(d)
    }

    fn execute_cleanup(
        &mut self,
        cdb: &[u8],
        direction: DataDirection,
        data: &mut [u8],
        timeout_ms: u32,
    ) -> Result<ScsiResult> {
        self.scsi.execute_cleanup(cdb, direction, data, timeout_ms)
    }
}

#[cfg(test)]
#[path = "disc_tests.rs"]
mod tests;
