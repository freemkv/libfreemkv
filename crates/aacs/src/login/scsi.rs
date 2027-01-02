//! How the login reaches the drive: the caller implements [`ScsiTransport`] for its own SCSI.

/// Which way the data of a command goes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DataDirection {
    /// From the drive to the host.
    FromDevice,
    /// From the host to the drive.
    ToDevice,
}

/// What the drive answered: status byte, bytes transferred, raw sense.
#[derive(Debug, Clone)]
pub struct ScsiResult {
    /// The SCSI status: 0 is good, 2 a refusal that `sense` explains.
    pub status: u8,
    /// How many bytes the drive sent or took.
    pub bytes_transferred: usize,
    /// The first 32 bytes of the sense data, zeros behind them.
    pub sense: [u8; 32],
}

/// A command without a result: no answer, or a refusal that the caller gives as an error, with its
/// sense. Status 0xFF without a sense is a dead bus, which ends the login.
#[derive(Debug, Clone)]
pub struct ScsiError {
    /// 0xFF when there was no answer, else the SCSI status.
    pub status: u8,
    /// The sense data, when there is some.
    pub sense: Option<[u8; 32]>,
}

/// What a [`ScsiTransport`] gives back.
pub type Result<T> = std::result::Result<T, ScsiError>;

/// Sends one command to the drive. `Ok` also for a command the drive refused (see `status`), which
/// may come as an error too; `Err` when it got no answer. A caller that can cancel refuses every
/// command after that with a dead bus (status 0xFF, no sense), but still runs [`execute_cleanup`].
///
/// [`execute_cleanup`]: Self::execute_cleanup
pub trait ScsiTransport {
    /// Sends the command `cdb`, with `data` as what it reads or writes, and waits for its end, at
    /// most `timeout_ms`.
    fn execute(
        &mut self,
        cdb: &[u8],
        direction: DataDirection,
        data: &mut [u8],
        timeout_ms: u32,
    ) -> Result<ScsiResult>;

    /// Wait `d` between two attempts. `Err` (dead bus) as soon as the caller cancels.
    fn pause(&mut self, d: std::time::Duration) -> Result<()> {
        std::thread::sleep(d);
        Ok(())
    }

    /// Run the command that gives the login session back to the drive, also after a cancel.
    fn execute_cleanup(
        &mut self,
        cdb: &[u8],
        direction: DataDirection,
        data: &mut [u8],
        timeout_ms: u32,
    ) -> Result<ScsiResult> {
        self.execute(cdb, direction, data, timeout_ms)
    }
}

/// An allocated AGID (Authentication Grant ID). `Drop` releases it with its REPORT KEY
/// key-format 3Fh CDB, sent through [`ScsiTransport::execute_cleanup`] so a cancelled
/// operation still frees it: exactly one release per allocation.
pub(crate) struct AgidGuard<'a> {
    t: &'a mut (dyn ScsiTransport + 'a),
    agid: u8,
    release: [u8; 12],
    armed: bool,
}

impl<'a> AgidGuard<'a> {
    /// Guard `agid`; `release` is its REPORT KEY (0xA4) key-format 3Fh CDB.
    pub fn new(t: &'a mut (dyn ScsiTransport + 'a), agid: u8, release: [u8; 12]) -> Self {
        // SS-7 (evidence, not spec): REPORT KEY key format 3Fh invalidates the AGID
        // carried in CDB byte 10 bits 7-6.
        debug_assert!(
            release[0] == SCSI_REPORT_KEY && release[10] == ((agid & 0x03) << 6) | 0x3F,
            "AgidGuard needs this AGID's REPORT KEY format-3Fh CDB"
        );
        AgidGuard {
            t,
            agid,
            release,
            armed: true,
        }
    }

    pub fn agid(&self) -> u8 {
        self.agid
    }

    /// Hand the AGID over to the caller, still allocated: nothing is released.
    #[cfg(test)]
    pub fn defuse(mut self) -> u8 {
        self.armed = false;
        self.agid
    }
}

// Manual Debug: the transport is not `Debug`.
impl std::fmt::Debug for AgidGuard<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AgidGuard")
            .field("agid", &self.agid)
            .field("armed", &self.armed)
            .finish()
    }
}

impl Drop for AgidGuard<'_> {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        // Buffer = the CDB's allocation length, or 8 when it names none.
        let alloc = usize::from(u16::from_be_bytes([self.release[8], self.release[9]]));
        let mut buf = vec![0u8; if alloc == 0 { 8 } else { alloc }];
        // Best-effort: a failed release is not a failure of the operation.
        let from = DataDirection::FromDevice;
        let r = self.t.execute_cleanup(&self.release, from, &mut buf, 5_000);
        tracing::debug!(
            target: "freemkv::disc",
            phase = "agid_released",
            agid = self.agid,
            ok = r.as_ref().is_ok_and(|r| r.status == 0),
            "AGID release (REPORT KEY format 3Fh) sent"
        );
    }
}

impl<'a> std::ops::Deref for AgidGuard<'a> {
    type Target = dyn ScsiTransport + 'a;
    fn deref(&self) -> &Self::Target {
        &*self.t
    }
}

impl<'a> std::ops::DerefMut for AgidGuard<'a> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut *self.t
    }
}

/// Parsed SCSI sense.
#[derive(Debug, Clone, Copy)]
pub(crate) struct ScsiSense {
    pub sense_key: u8,
    pub asc: u8,
    pub ascq: u8,
}

impl ScsiSense {
    /// Parse a sense buffer (SPC-4 4.5): in descriptor format (72h, 73h) the key, ASC and ASCQ
    /// are bytes 1 to 3, else bytes 2, 12 and 13.
    pub fn from_buf(sense: &[u8; 32]) -> Self {
        let [key, asc, ascq] = match sense[0] & 0x7F {
            0x72 | 0x73 => [1, 2, 3],
            _ => [2, 12, 13],
        };
        ScsiSense {
            sense_key: sense[key] & 0x0F,
            asc: sense[asc],
            ascq: sense[ascq],
        }
    }
    /// ILLEGAL REQUEST (sense key 0x05) — the drive won't honor the command.
    pub fn is_illegal_request(&self) -> bool {
        self.sense_key == 0x05
    }
    /// ILLEGAL REQUEST with ASC 0x30, "incompatible medium or format": how a drive refuses
    /// the login for a disc it cannot authenticate, such as a UHD in an AACS 1.0 drive.
    pub fn is_incompatible_medium(&self) -> bool {
        self.is_illegal_request() && self.asc == 0x30
    }
}

/// Status of a command that got no answer (bridge crash, disconnect).
pub(crate) const SCSI_STATUS_TRANSPORT_FAILURE: u8 = 0xFF;
/// Status CHECK CONDITION: the drive refused, and says why in the sense.
pub(crate) const SCSI_STATUS_CHECK_CONDITION: u8 = 0x02;

pub(crate) const SCSI_SEND_KEY: u8 = 0xA3;
pub(crate) const SCSI_REPORT_KEY: u8 = 0xA4;
pub(crate) const SCSI_READ_DISC_STRUCTURE: u8 = 0xAD;
/// AACS key class selector used in REPORT/SEND KEY CDBs.
pub(crate) const AACS_KEY_CLASS: u8 = 0x02;

// A scripted drive that can give all three outcomes of a command.
#[cfg(test)]
#[allow(dead_code)] // a fixture
#[path = "scsi_mock_tests.rs"]
pub(crate) mod mock;

#[cfg(test)]
#[path = "scsi_tests.rs"]
mod tests;
