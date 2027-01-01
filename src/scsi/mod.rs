//! SCSI/MMC command interface.
//!
//! Platform backends are in separate files:
//!   - `linux.rs` — SG_IO ioctl
//!   - `macos.rs` — IOKit SCSITaskDeviceInterface (exclusive access)
//!   - `windows.rs` — SPTI (SCSI Pass-Through Interface)

#[cfg(all(
    not(feature = "scsi"),
    any(target_os = "linux", target_os = "macos", target_os = "windows")
))]
compile_error!("libfreemkv needs its `scsi` feature on this platform");

#[cfg(target_os = "linux")]
pub mod linux;
#[cfg(target_os = "macos")]
mod macos;
#[cfg(target_os = "windows")]
mod windows;

// The Linux recovery-thread fd hand-off. Compiled on every platform though
// only `linux.rs` uses it, so its tests run everywhere — the same reasoning as
// `checked_cdb_len`. Rationale and memory ordering: the module's own docs.
#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
pub(crate) mod fd_handoff;

// Which drive to reopen after a fault, for the backends whose handle a fault closes. Its tests
// run everywhere.
#[cfg(any(target_os = "linux", target_os = "macos", test))]
mod reopen;

#[cfg(any(target_os = "macos", test))]
mod hold_mark;

use crate::error::{Error, Result};
use std::path::Path;

// ── SCSI opcodes (SPC-4, MMC-6) ────────────────────────────────────────────

/// SPC-4 TEST UNIT READY — six-byte CDB, no data transfer. Used by
/// [`drive_has_disc`] as the cheapest "is the drive responsive / does
/// it have media?" probe.
pub const SCSI_TEST_UNIT_READY: u8 = 0x00;
pub const SCSI_INQUIRY: u8 = 0x12;
pub const SCSI_READ_CAPACITY: u8 = 0x25;
pub const SCSI_READ_10: u8 = 0x28;
pub const SCSI_READ_BUFFER: u8 = 0x3C;
pub const SCSI_READ_TOC: u8 = 0x43;
pub const SCSI_GET_CONFIGURATION: u8 = 0x46;
pub const SCSI_SET_CD_SPEED: u8 = 0xBB;
pub const SCSI_SET_STREAMING: u8 = 0xB6;
pub const SCSI_GET_PERFORMANCE: u8 = 0xAC;
pub const SCSI_SEND_KEY: u8 = 0xA3;
pub const SCSI_REPORT_KEY: u8 = 0xA4;
pub const SCSI_READ_12: u8 = 0xA8;
#[cfg(feature = "rip")]
pub(crate) const SCSI_READ_16: u8 = 0x88;
#[cfg(feature = "rip")]
pub(crate) const SCSI_READ_CD: u8 = 0xBE;
#[cfg(feature = "rip")]
pub(crate) const SCSI_READ_CD_MSF: u8 = 0xB9;
pub const SCSI_READ_DISC_STRUCTURE: u8 = 0xAD;
#[cfg(any(feature = "rip", target_os = "macos"))]
pub(crate) const SCSI_START_STOP_UNIT: u8 = 0x1B;

/// AACS key class for REPORT KEY / SEND KEY commands.
pub const AACS_KEY_CLASS: u8 = 0x02;

// Timeout for TEST UNIT READY: cheapest SCSI op, no data transfer, 5s is generous. Used by the
// Linux and Windows presence probes and by `Drive::wait_ready` on every platform; a macOS
// build without `rip` has no user.
#[cfg_attr(target_os = "macos", allow(dead_code))]
pub(crate) const TUR_TIMEOUT_MS: u32 = 5_000;

// How many UNIT ATTENTIONs in a row are asked past: a drive can report a reset and a new disc
// before it answers.
pub(crate) const MAX_ATTENTION_RETRIES: u32 = 4;

// Timeout for content READ (READ_10/12) on the ripping fast path
// (`freemkv_engine::recovery::copy`). 10s, calibrated on an LG BU40N + Initio 1618L bridge.
#[cfg(feature = "rip")]
pub(crate) const READ_TIMEOUT_MS: u32 = 10_000;

// Timeout for content READ on the recovery path (`recovery::patch`'s targeted retries). Matches
// sg_dd's 60s ceiling; failed reads usually return in 1-4s.
#[cfg(feature = "rip")]
pub(crate) const READ_RECOVERY_TIMEOUT_MS: u32 = 60_000;

// ── SCSI status bytes (SPC-4 §4.5.5) ────────────────────────────────────────

/// Status byte 0x00 — `GOOD`. Command completed successfully.
pub const SCSI_STATUS_GOOD: u8 = 0x00;
/// Status byte 0x02 — `CHECK CONDITION`. Drive completed the command
/// reply and attached sense data describing the failure.
pub const SCSI_STATUS_CHECK_CONDITION: u8 = 0x02;
/// libfreemkv-synthesised sentinel: the transport never delivered a
/// SCSI status byte (kernel timeout, USB bridge wedge, IOKit service
/// failure). Distinct from any drive-returned value. Carried by
/// [`Error::ScsiError`] with `sense = None`.
pub const SCSI_STATUS_TRANSPORT_FAILURE: u8 = 0xFF;

// ── CDB length validation ──────────────────────────────────────────────────

// Validate a CDB against a transport's field width; REJECT (never truncate) an over-length CDB.
pub(crate) fn checked_cdb_len(cdb: &[u8], max: usize) -> Result<u8> {
    if cdb.is_empty() || cdb.len() > max {
        return Err(Error::InvalidCdbLength {
            len: cdb.len(),
            max,
        });
    }
    // `max` is 16 on every backend, so the cast cannot truncate.
    Ok(cdb.len() as u8)
}

/// Timeout every backend applies when a caller passes `timeout_ms == 0`.
pub(crate) const DEFAULT_TIMEOUT_MS: u32 = 60_000;

// A caller's `timeout_ms`, with 0 (no timeout given) mapped to [`DEFAULT_TIMEOUT_MS`].
pub(crate) fn effective_timeout_ms(timeout_ms: u32) -> u32 {
    if timeout_ms == 0 {
        DEFAULT_TIMEOUT_MS
    } else {
        timeout_ms
    }
}

// SPC-4 defines sense data only for CHECK CONDITION; any other non-GOOD status (BUSY,
// RESERVATION CONFLICT, ...) carries none, so it must not become a fabricated 0/0/0 triple.
pub(crate) fn sense_for_status(status: u8, sense: &[u8], sb_len_wr: u8) -> Option<ScsiSense> {
    (status == SCSI_STATUS_CHECK_CONDITION).then(|| parse_sense(sense, sb_len_wr))
}

#[cfg(test)]
#[path = "mod_drive_name_tests.rs"]
mod drive_name_tests;

#[cfg(test)]
#[path = "mod_transport_arg_tests.rs"]
mod transport_arg_tests;

#[cfg(test)]
#[path = "mod_cdb_len_tests.rs"]
mod cdb_len_tests;

// ── SPC-4 sense keys (§4.5.6 Table 28) ─────────────────────────────────────
// Names match the SCSI spec; predicate methods on [`ScsiSense`] read more
// fluently than raw constant comparisons at call sites.

pub const SENSE_KEY_NO_SENSE: u8 = 0x00;
pub const SENSE_KEY_RECOVERED_ERROR: u8 = 0x01;
pub const SENSE_KEY_NOT_READY: u8 = 0x02;
pub const SENSE_KEY_MEDIUM_ERROR: u8 = 0x03;
pub const SENSE_KEY_HARDWARE_ERROR: u8 = 0x04;
pub const SENSE_KEY_ILLEGAL_REQUEST: u8 = 0x05;
pub const SENSE_KEY_UNIT_ATTENTION: u8 = 0x06;
pub const SENSE_KEY_DATA_PROTECT: u8 = 0x07;
pub const SENSE_KEY_BLANK_CHECK: u8 = 0x08;
pub const SENSE_KEY_ABORTED_COMMAND: u8 = 0x0B;

/// Coarse classification of a SCSI sense key, for callers that need to
/// branch on "what kind of failure was this" without a `match` over every
/// `SENSE_KEY_*` constant. Pure hardware-fact translation — no retry policy
/// here; see the recovery/engine layer for what to DO about a given family.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SenseFamily {
    NotReady,
    Medium,
    Hardware,
    IllegalRequest,
    Other,
}

impl SenseFamily {
    pub fn from_sense_key(sense_key: u8) -> Self {
        match sense_key {
            SENSE_KEY_NOT_READY => SenseFamily::NotReady,
            SENSE_KEY_MEDIUM_ERROR => SenseFamily::Medium,
            SENSE_KEY_HARDWARE_ERROR => SenseFamily::Hardware,
            SENSE_KEY_ILLEGAL_REQUEST => SenseFamily::IllegalRequest,
            _ => SenseFamily::Other,
        }
    }

    /// True for the "wedge family" — some drives (e.g. the BU40N over a
    /// USB-SATA bridge) return Hardware or IllegalRequest sense once their
    /// firmware enters a fast-fail state after sustained bad-media reads.
    pub fn is_wedge_family(self) -> bool {
        matches!(self, SenseFamily::Hardware | SenseFamily::IllegalRequest)
    }
}

#[cfg(test)]
#[path = "mod_sense_family_tests.rs"]
mod sense_family_tests;

// ── Sense parsing ───────────────────────────────────────────────────────────

/// Decoded SPC-4 sense triple — the precise reason a SCSI command failed.
///
/// Returned by `parse_sense` and embedded inside [`Error::ScsiError`]
/// (`sense: Option<ScsiSense>`). Predicate methods (`is_medium_error`,
/// `is_unit_attention`, `is_marginal`, …) read more fluently than raw
/// `sense_key` comparisons at call sites.
///
/// `Default::default()` and [`ScsiSense::NONE`] both produce the all-zero
/// "no sense info" triple (SPC-4 §4.5.3: empty sense buffer = NO SENSE).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ScsiSense {
    /// Sense key — broad failure category (SPC-4 §4.5.6 Table 28).
    /// See the `SENSE_KEY_*` constants for named values.
    pub sense_key: u8,
    /// Additional Sense Code — narrows the cause within a sense key
    /// (SPC-4 §4.5.6 Table 29). E.g. `0x11` = UNRECOVERED READ ERROR.
    pub asc: u8,
    /// Additional Sense Code Qualifier — finest-grain disambiguation.
    /// E.g. `0x05` (with `asc=0x11`) = L-EC UNCORRECTABLE.
    pub ascq: u8,
}

impl ScsiSense {
    /// Sense reply with all-zero fields — explicit "no sense info"
    /// constructor for sites where `Default::default()` would be opaque.
    pub const NONE: ScsiSense = ScsiSense {
        sense_key: 0,
        asc: 0,
        ascq: 0,
    };

    /// `true` when the sense key indicates a *marginal-read* failure — one where a retry or
    /// smaller-granularity read sometimes succeeds: MEDIUM ERROR, NOT READY (dominant on
    /// BU40N), ABORTED COMMAND, RECOVERED ERROR, or NO SENSE. `false` for HARDWARE ERROR, DATA
    /// PROTECT, UNIT ATTENTION, ILLEGAL REQUEST, BLANK CHECK, and unknown keys. Used by
    /// [`Error::is_marginal_read`] / the recovery-copy hysteresis dispatch.
    pub fn is_marginal(&self) -> bool {
        matches!(
            self.sense_key,
            SENSE_KEY_NO_SENSE
                | SENSE_KEY_RECOVERED_ERROR
                | SENSE_KEY_NOT_READY
                | SENSE_KEY_MEDIUM_ERROR
                | SENSE_KEY_ABORTED_COMMAND
        )
    }

    /// `true` if `sense_key == MEDIUM ERROR (3)` — canonical "bad sector"
    /// signal from the drive.
    pub fn is_medium_error(&self) -> bool {
        self.sense_key == SENSE_KEY_MEDIUM_ERROR
    }

    /// `true` if `sense_key == HARDWARE ERROR (4)` — drive itself is
    /// failing. Not recoverable by retry.
    pub fn is_hardware_error(&self) -> bool {
        self.sense_key == SENSE_KEY_HARDWARE_ERROR
    }

    /// `true` if `sense_key == NOT READY (2)` — medium not present /
    /// drive becoming ready / etc.
    pub fn is_not_ready(&self) -> bool {
        self.sense_key == SENSE_KEY_NOT_READY
    }

    /// `true` if `sense_key == UNIT ATTENTION (6)` — disc/drive state
    /// changed since the prior command (media inserted/removed,
    /// power-on reset, parameters changed). Caller should rescan rather
    /// than retry the read.
    pub fn is_unit_attention(&self) -> bool {
        self.sense_key == SENSE_KEY_UNIT_ATTENTION
    }

    /// `true` if `sense_key == DATA PROTECT (7)` — read blocked by
    /// AACS / region / write-protect. Retry won't help.
    pub fn is_data_protect(&self) -> bool {
        self.sense_key == SENSE_KEY_DATA_PROTECT
    }

    /// `true` if `sense_key == ILLEGAL REQUEST (5)` — typically a bug
    /// in the CDB we sent (LBA out of range, reserved bit, etc.). Don't
    /// retry.
    pub fn is_illegal_request(&self) -> bool {
        self.sense_key == SENSE_KEY_ILLEGAL_REQUEST
    }

    /// `true` for sense `05/6F/03` — MMC "READ OF SCRAMBLED SECTOR WITHOUT
    /// AUTHENTICATION". The drive is enforcing CSS and the bus-auth read gate
    /// is not (or no longer) open. Unlike a bare ILLEGAL REQUEST, this is
    /// positive proof the sector is CSS-scrambled — the CSS crack scan keys on
    /// it to distinguish "encrypted but locked" from "unreadable", and must
    /// never collapse it to "unencrypted".
    pub fn is_css_locked(&self) -> bool {
        self.sense_key == SENSE_KEY_ILLEGAL_REQUEST && self.asc == 0x6F && self.ascq == 0x03
    }

    /// `true` if `sense_key == ABORTED COMMAND (B)` — transient; one
    /// retry is usually safe.
    pub fn is_aborted_command(&self) -> bool {
        self.sense_key == SENSE_KEY_ABORTED_COMMAND
    }
}

// Decode an SPC-4 sense buffer into (sense_key, asc, ascq), handling both descriptor
// (0x72/0x73) and fixed (0x70/0x71) response-code formats; pure function shared by all three
// platform backends.
pub(crate) fn parse_sense(sense: &[u8], sb_len_wr: u8) -> ScsiSense {
    let n = (sb_len_wr as usize).min(sense.len());
    if n < 3 {
        return ScsiSense::NONE;
    }
    let response_code = sense[0] & 0x7F;
    let descriptor = response_code == 0x72 || response_code == 0x73;
    if descriptor {
        // Descriptor format: key/asc/ascq are at fixed offsets 1/2/3.
        // n >= 3 is guaranteed by the early return above, so byte 2 is
        // always in bounds; only ascq (byte 3) needs a length check.
        let asc = sense[2];
        let ascq = if n >= 4 { sense[3] } else { 0 };
        ScsiSense {
            sense_key: sense[1] & 0x0F,
            asc,
            ascq,
        }
    } else {
        // Fixed format: key at byte 2, ASC/ASCQ at bytes 12/13.
        let asc = if n >= 13 { sense[12] } else { 0 };
        let ascq = if n >= 14 { sense[13] } else { 0 };
        ScsiSense {
            sense_key: sense[2] & 0x0F,
            asc,
            ascq,
        }
    }
}

/// The sense-key specific progress indication in a sense buffer (§2.11), or `None`
/// when the sense key is not NOT READY / NO SENSE, SKSV is clear, or the buffer is
/// short. Fixed format (70h/71h): SKSV is byte 15 bit 7, the value bytes 16-17;
/// descriptor format (72h/73h): the sense-key specific descriptor, SKSV + bytes 5-6.
pub(crate) fn parse_sense_progress(sense: &[u8], sb_len_wr: u8) -> Option<u16> {
    // SS-1 Table 18: "NO SENSE or NOT READY | Progress indication"; other sense keys
    // give the field another meaning.
    let n = (sb_len_wr as usize).min(sense.len());
    let sense = &sense[..n];
    let progress_key = |k: u8| matches!(k & 0x0F, SENSE_KEY_NO_SENSE | SENSE_KEY_NOT_READY);
    match sense.first()? & 0x7F {
        0x70 | 0x71 => {
            // SS-1 Table 27: byte 15 "SKSV", bytes 15-17 "SENSE KEY SPECIFIC"; SKSV set
            // "indicates the SENSE KEY SPECIFIC field contains valid information".
            if !progress_key(*sense.get(2)?) || sense.get(15)? & 0x80 == 0 {
                return None;
            }
            Some(u16::from_be_bytes([*sense.get(16)?, *sense.get(17)?]))
        }
        0x72 | 0x73 => {
            if !progress_key(*sense.get(1)?) {
                return None;
            }
            // SS-2 Table 12/17: descriptors follow the 8-byte header; the sense key
            // specific descriptor is "DESCRIPTOR TYPE (02h)", "ADDITIONAL LENGTH (06h)".
            let end = (8 + *sense.get(7)? as usize).min(sense.len());
            let mut at = 8;
            while at + 2 <= end {
                let (kind, len) = (sense[at], sense[at + 1] as usize);
                if kind == 0x02 {
                    let d = sense.get(at..at + 2 + len)?;
                    if d.len() < 7 || d[4] & 0x80 == 0 {
                        return None;
                    }
                    return Some(u16::from_be_bytes([d[5], d[6]]));
                }
                at += 2 + len;
            }
            None
        }
        _ => None,
    }
}

// SPC-4 ASC 29h: POWER ON, RESET, OR BUS DEVICE RESET OCCURRED, and its variants.
const ASC_RESET_OCCURRED: u8 = 0x29;

/// The report of a reset. From `execute` it is the drive's own; from `prepare` it is
/// `came_back`'s.
#[cfg(any(feature = "rip", test))]
pub(crate) fn reports_reset(e: &Error) -> bool {
    e.scsi_sense()
        .is_some_and(|s| s.is_unit_attention() && s.asc == ASC_RESET_OCCURRED)
}

/// 06/29/01, POWER ON OCCURRED: the drive lost its power, and with it an unlock or a session.
/// 29/00 and the others also follow a reset, which an unlock in drive RAM outlives.
#[cfg(feature = "rip")]
pub(crate) fn reports_power_on(e: &Error) -> bool {
    e.scsi_sense()
        .is_some_and(|s| s.is_unit_attention() && s.asc == ASC_RESET_OCCURRED && s.ascq == 0x01)
}

/// 06/28, NOT READY TO READY CHANGE, MEDIUM MAY HAVE CHANGED: the disc may be another one.
#[cfg(feature = "rip")]
pub(crate) fn reports_medium_change(e: &Error) -> bool {
    e.scsi_sense()
        .is_some_and(|s| s.is_unit_attention() && s.asc == ASC_MEDIUM_MAY_HAVE_CHANGED)
}

/// What [`ScsiTransport::prepare`] says, once, after a drive that had left the bus was opened
/// again: 06/29/00. The drive's own report went to the system, which was there first.
#[cfg(any(target_os = "linux", target_os = "macos"))]
pub(crate) fn came_back() -> Error {
    Error::ScsiError {
        opcode: 0,
        status: SCSI_STATUS_CHECK_CONDITION,
        sense: Some(ScsiSense {
            sense_key: SENSE_KEY_UNIT_ATTENTION,
            asc: ASC_RESET_OCCURRED,
            ascq: 0x00,
        }),
    }
}

// ── SG_IO driver_status bits ────────────────────────────────────────────────

// DRIVER_SENSE (0x08): SG_IO driver_status bit meaning sense data was
// attached to CHECK CONDITION — mask it off before treating driver_status as a real bus/host problem (Linux-only field).
#[cfg(target_os = "linux")]
pub(crate) const DRIVER_SENSE: u16 = 0x08;

// ── Types ───────────────────────────────────────────────────────────────────

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum DataDirection {
    None,
    FromDevice,
    ToDevice,
}

#[derive(Debug)]
pub struct ScsiResult {
    pub status: u8,
    pub bytes_transferred: usize,
    pub sense: [u8; 32],
}

/// Low-level SCSI transport — one implementation per platform.
pub trait ScsiTransport: Send {
    /// Prepare userspace transport state before dispatch. Operation callers may
    /// supply a token so waits can stop before any hardware command is issued.
    /// Raw execution and permitted post-cancel work use no token.
    ///
    /// A backend that had to open its drive again because it left the bus says so once, with a
    /// 06/29/00 `ScsiError`. It is ready then: the next call succeeds.
    fn prepare(&mut self, _timeout_ms: u32, _halt: Option<&crate::halt::Halt>) -> Result<()> {
        Ok(())
    }

    fn execute(
        &mut self,
        cdb: &[u8],
        direction: DataDirection,
        data: &mut [u8],
        timeout_ms: u32,
    ) -> Result<ScsiResult>;

    /// Maximum number of bytes the transport can carry in a single SCSI
    /// data-in transfer. A READ that requests more than this must be split
    /// into chunks by the caller ([`crate::Drive::read`]) — otherwise the
    /// transport fails the whole command.
    ///
    /// Default is 1 MiB. Linux overrides with the detected device queue
    /// limit, and Windows uses the adapter's `MaximumTransferLength`.
    fn max_transfer_bytes(&self) -> usize {
        1 << 20
    }

    /// The sense-key specific progress indication of the last command's sense data
    /// (a NOT READY or NO SENSE answer with SKSV set), as a fraction of 65 536.
    /// `wait_ready` counts a rising value as progress (stop design §2.11). Default:
    /// no progress reported.
    fn last_sense_progress(&self) -> Option<u16> {
        None
    }
}

// ── Platform-agnostic open, listing, presence ───────────────────────────────

/// Open a SCSI transport for the given device path.
/// Selects the right backend for the current platform.
pub fn open(device: &Path) -> Result<Box<dyn ScsiTransport>> {
    open_with(device, &crate::halt::Halt::new())
}

// Held by a test that opens a real drive, so it cannot race the shim selftests.
#[cfg(all(test, target_os = "macos", feature = "rip"))]
pub(crate) fn shim_test_lock() -> std::sync::MutexGuard<'static, ()> {
    macos::SHIM_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner())
}

// `open` whose waits observe `halt`: the macOS shim's open waits are sliced and cancellable
// (stop design §2.9 M2); SG_IO and SPTI opens do not wait.
pub(crate) fn open_with(device: &Path, halt: &crate::halt::Halt) -> Result<Box<dyn ScsiTransport>> {
    #[cfg(not(target_os = "macos"))]
    let _ = halt;

    #[cfg(target_os = "linux")]
    {
        Ok(Box::new(linux::SgIoTransport::open(device)?))
    }

    #[cfg(target_os = "macos")]
    {
        Ok(Box::new(macos::MacScsiTransport::open(device, halt)?))
    }

    #[cfg(target_os = "windows")]
    {
        Ok(Box::new(windows::SptiTransport::open(device)?))
    }

    #[cfg(not(any(target_os = "linux", target_os = "macos", target_os = "windows")))]
    {
        Err(Error::UnsupportedPlatform {
            target: std::env::consts::OS.to_string(),
        })
    }
}

/// One optical drive on the system. Returned by [`list_drives`]. The
/// fields are populated from a single INQUIRY at enumeration time —
/// no firmware reset, no init.
#[derive(Debug, Clone)]
pub struct DriveInfo {
    /// Platform device path: `/dev/sgN`, or `/dev/srN` where there is no sg node or it may not be
    /// opened (Linux), a stable optical-service `ioreg:<id>` selector (macOS), `\\.\CdRomN`
    /// (Windows).
    pub path: String,
    /// The name the OS shows users: a drive letter like `E:` (Windows),
    /// `/dev/srN` (Linux), `diskN` (macOS, only while a disc is in the drive, mounted or not,
    /// and no process holds the drive exclusively). Equals [`path`](Self::path) when the OS has
    /// no name for the drive.
    pub display_name: String,
    /// SCSI INQUIRY vendor identifier (e.g. `"HL-DT-ST"`).
    pub vendor: String,
    /// SCSI INQUIRY product identifier (e.g. `"BD-RE BU40N"`).
    pub model: String,
    /// SCSI INQUIRY firmware revision (e.g. `"1.04"`).
    pub firmware: String,
}

impl DriveInfo {
    /// The name the OS shows users (`E:`, `/dev/sr1`, `disk4`); the device
    /// [`path`](Self::path) when the OS has none.
    pub fn name(&self) -> &str {
        if self.display_name.is_empty() {
            &self.path
        } else {
            &self.display_name
        }
    }
}

/// The enumerated [`DriveInfo`] for `path`, in any form [`crate::Drive::open`] takes, so an
/// already-open drive can be shown the same way as in a listing. `None` when no
/// enumerated drive matches. This re-runs [`list_drives`] (identity and OS-name lookups,
/// no disc I/O and no exclusive access).
pub fn drive_info(path: &str) -> Option<DriveInfo> {
    drive_named(list_drives(), &names_of(path))
}

// The listed drive that has one of `names`, the first name first.
fn drive_named(drives: Vec<DriveInfo>, names: &[String]) -> Option<DriveInfo> {
    let is = |a: &str, b: &str| a == b || (cfg!(windows) && a.eq_ignore_ascii_case(b));
    let at = names.iter().find_map(|n| {
        drives
            .iter()
            .position(|d| is(&d.path, n) || is(&d.display_name, n))
    })?;
    drives.into_iter().nth(at)
}

// Every name `list_drives` may have for the drive that `path` opens.
fn names_of(path: &str) -> Vec<String> {
    #[cfg(target_os = "linux")]
    {
        linux::names_of(path)
    }

    #[cfg(target_os = "macos")]
    {
        macos::names_of(path)
    }

    #[cfg(target_os = "windows")]
    {
        windows::names_of(path)
    }

    #[cfg(not(any(target_os = "linux", target_os = "macos", target_os = "windows")))]
    {
        vec![path.to_string()]
    }
}

/// Enumerate optical drives present on the system.
///
/// **What it does**: per-platform sysfs / IOKit / setupapi walk for SCSI
/// devices, filtered to type 5 (CD/DVD/BD), with a single INQUIRY each for
/// vendor/model/firmware. No firmware reset, no `Drive::init`, no disc scan.
///
/// **What it doesn't do**: probe disc presence (use [`drive_has_disc`]) or
/// open a `Drive` for ripping (use [`crate::Drive::open`]) — those are
/// heavier operations invoked once a drive is selected.
pub fn list_drives() -> Vec<DriveInfo> {
    #[cfg(target_os = "linux")]
    {
        linux::list_drives()
    }

    #[cfg(target_os = "macos")]
    {
        macos::list_drives()
    }

    #[cfg(target_os = "windows")]
    {
        windows::list_drives()
    }

    #[cfg(not(any(target_os = "linux", target_os = "macos", target_os = "windows")))]
    {
        Vec::new()
    }
}

/// Whether the drive at `path` holds a disc ([`DiscPresence`]).
///
/// Issues TEST UNIT READY, re-issued after a UNIT ATTENTION (up to 4 times), and classifies the
/// sense (MMC-6 Table F.3). macOS asks IOKit: `Present`, `Absent`, or `Settling` while this
/// process holds the drive and for some seconds after it let go of one with a disc.
/// No retry or reset: a wedged drive is `Err(Error::ScsiError)` with status
/// `SCSI_STATUS_TRANSPORT_FAILURE`, one another program holds `DeviceLocked` (Linux: `IoError`,
/// EBUSY); other sense is `Err` too, but `Settling` after a medium change in the same call.
pub fn disc_presence(path: &Path) -> Result<DiscPresence> {
    disc_presence_probe(path).map(|p| p.presence)
}

/// One [`disc_presence_probe`]: the presence, and whether the drive reported a
/// medium change (UNIT ATTENTION 28h) while answering it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct PresenceProbe {
    pub presence: DiscPresence,
    /// SPC-4 ASC 28h, NOT READY TO READY CHANGE, MEDIUM MAY HAVE CHANGED, was among
    /// the UNIT ATTENTIONs re-polled: the disc may have been swapped since the drive's
    /// last command, even when it reads as present now. Always `false` on macOS.
    pub medium_changed: bool,
}

/// [`disc_presence`], also telling whether the drive reported a medium change, so a
/// poll loop sees a disc swapped between two polls (#75: an eject and re-insert after
/// a fault must start the disc again). If the drive fails after it reported one, the
/// presence is `Settling` and the next probe gives the error.
pub fn disc_presence_probe(path: &Path) -> Result<PresenceProbe> {
    #[cfg(target_os = "linux")]
    {
        linux::disc_presence(path)
    }

    #[cfg(target_os = "macos")]
    {
        macos::disc_presence(path).map(|presence| PresenceProbe {
            presence,
            medium_changed: false,
        })
    }

    #[cfg(target_os = "windows")]
    {
        windows::disc_presence(path)
    }

    #[cfg(not(any(target_os = "linux", target_os = "macos", target_os = "windows")))]
    {
        let _ = path;
        Err(Error::UnsupportedPlatform {
            target: std::env::consts::OS.to_string(),
        })
    }
}

/// True if the drive at `path` holds a disc: [`disc_presence`] with `Settling`
/// counted as a disc ([`DiscPresence::has_disc`]). Suitable for a poll-loop tick
/// (~50 ms / drive on a healthy bus). A drive that fails right after it reported a medium change
/// counts as holding one until the next call; [`disc_presence_probe`] shows the change.
pub fn drive_has_disc(path: &Path) -> Result<bool> {
    disc_presence(path).map(DiscPresence::has_disc)
}

// ── CDB builders (platform-agnostic) ────────────────────────────────────────

/// SCSI INQUIRY response.
#[derive(Debug, Clone)]
pub struct InquiryResult {
    pub vendor_id: String,
    pub model: String,
    pub firmware: String,
    pub raw: Vec<u8>,
}

// Timeout for the identification commands (INQUIRY, GET CONFIGURATION 010Ch).
const IDENTIFY_TIMEOUT_MS: u32 = 5_000;
// Standard INQUIRY allocation length, and the shortest reply that holds the identity fields
// (SPC-4 §6.4.2: firmware revision ends at byte 36).
const INQUIRY_ALLOC: usize = 96;
const INQUIRY_MIN_LEN: usize = 36;

// Drive-supplied text is untrusted: control characters (bar NUL padding) become `?`
// so they cannot reach a terminal or log through `Display`.
pub(crate) fn printable(s: &str) -> String {
    s.chars()
        .map(|c| if c.is_control() && c != '\0' { '?' } else { c })
        .collect()
}

/// Send INQUIRY and parse standard response fields. A reply shorter than the identity
/// fields is an error, never a blank identity.
pub fn inquiry(scsi: &mut dyn ScsiTransport) -> Result<InquiryResult> {
    inquiry_alloc(scsi, INQUIRY_ALLOC)
}

/// INQUIRY with the standard 36-byte allocation, for bridges that reject longer ones.
#[cfg(windows)]
pub(crate) fn inquiry_standard(scsi: &mut dyn ScsiTransport) -> Result<InquiryResult> {
    inquiry_alloc(scsi, INQUIRY_MIN_LEN)
}

fn inquiry_alloc(scsi: &mut dyn ScsiTransport, alloc: usize) -> Result<InquiryResult> {
    let cdb = [SCSI_INQUIRY, 0x00, 0x00, 0x00, alloc as u8, 0x00];
    let mut buf = vec![0u8; alloc];
    let r = scsi.execute(
        &cdb,
        DataDirection::FromDevice,
        &mut buf,
        IDENTIFY_TIMEOUT_MS,
    )?;
    if r.bytes_transferred < INQUIRY_MIN_LEN {
        return Err(Error::DriveInquiryShort);
    }

    Ok(InquiryResult {
        vendor_id: printable(String::from_utf8_lossy(&buf[8..16]).trim()),
        model: printable(String::from_utf8_lossy(&buf[16..32]).trim()),
        firmware: printable(String::from_utf8_lossy(&buf[32..36]).trim()),
        raw: buf.to_vec(),
    })
}

/// Send GET CONFIGURATION for feature 0x010C (Firmware Information). Returns
/// the reply (8-byte header + descriptor) cut to what the drive actually sent.
pub fn get_config_010c(scsi: &mut dyn ScsiTransport) -> Result<Vec<u8>> {
    // 8-byte header + 20-byte 010Ch descriptor (MMC-6 §5.3.10).
    const ALLOC: u8 = 28;
    let cdb = [
        SCSI_GET_CONFIGURATION,
        0x02,
        0x01,
        0x0C,
        0x00,
        0x00,
        0x00,
        0x00,
        ALLOC,
        0x00,
    ];
    let mut buf = [0u8; ALLOC as usize];
    let r = scsi.execute(
        &cdb,
        DataDirection::FromDevice,
        &mut buf,
        IDENTIFY_TIMEOUT_MS,
    )?;
    Ok(buf[..gc_reply_len(&buf, r.bytes_transferred)].to_vec())
}

/// Valid length of a GET CONFIGURATION reply: the transfer count, clamped to the
/// buffer and to the header's Data Length + 4 (MMC-6 §5.3.1).
pub(crate) fn gc_reply_len(buf: &[u8], transferred: usize) -> usize {
    let end = transferred.min(buf.len());
    match buf.get(..4) {
        Some(h) if end >= 4 => {
            let data_len = u32::from_be_bytes([h[0], h[1], h[2], h[3]]) as usize;
            end.min(data_len.saturating_add(4))
        }
        _ => end,
    }
}

/// The descriptor for `feature` in a GET CONFIGURATION (RT=10b) reply, feature
/// header included, bounded by [`gc_reply_len`] and its Additional Length. `None`
/// when the drive answered header-only (feature absent) or with another feature.
#[cfg_attr(not(feature = "rip"), allow(dead_code))]
pub(crate) fn gc_feature_descriptor(buf: &[u8], transferred: usize, feature: u16) -> Option<&[u8]> {
    let reply = &buf[..gc_reply_len(buf, transferred)];
    let desc = reply.get(8..)?;
    if desc.len() < 4 || u16::from_be_bytes([desc[0], desc[1]]) != feature {
        return None;
    }
    Some(&desc[..desc.len().min(4 + usize::from(desc[3]))])
}

/// Build a READ BUFFER CDB.
pub fn build_read_buffer(mode: u8, buffer_id: u8, offset: u32, length: u32) -> [u8; 10] {
    [
        SCSI_READ_BUFFER,
        mode,
        buffer_id,
        (offset >> 16) as u8,
        (offset >> 8) as u8,
        offset as u8,
        (length >> 16) as u8,
        (length >> 8) as u8,
        length as u8,
        0x00,
    ]
}

/// Build a SET STREAMING CDB and its performance descriptor (MMC Type 0). DVD and BD
/// drives take their read speed from this; many ignore SET CD SPEED for DVD media,
/// which leaves a video DVD at the drive's slow default (riplock).
pub fn build_set_streaming(read_speed: u16) -> ([u8; 12], [u8; 28]) {
    let cdb = [SCSI_SET_STREAMING, 0, 0, 0, 0, 0, 0, 0, 0, 0, 28, 0];
    let kbs: u32 = if read_speed == 0xFFFF {
        u32::MAX
    } else {
        read_speed.max(1) as u32
    };
    let mut d = [0u8; 28];
    d[8..12].copy_from_slice(&u32::MAX.to_be_bytes()); // end LBA: the whole disc
    d[12..16].copy_from_slice(&kbs.to_be_bytes()); // read size (KB) ...
    d[16..20].copy_from_slice(&1000u32.to_be_bytes()); // ... per 1000 ms
    d[20..24].copy_from_slice(&kbs.to_be_bytes());
    d[24..28].copy_from_slice(&1000u32.to_be_bytes());
    (cdb, d)
}

/// Build a GET PERFORMANCE CDB asking for the nominal read performance (Type 0), one
/// descriptor. Data Type 10h: Tolerance 10b, the only value MMC defines.
pub fn build_get_performance() -> [u8; 12] {
    [SCSI_GET_PERFORMANCE, 0x10, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0]
}

/// The end-of-range read speed (KB/s) from a GET PERFORMANCE reply: 8-byte header, then
/// 16-byte descriptors of start LBA, start speed, end LBA, end speed.
pub fn parse_get_performance(buf: &[u8]) -> Option<u32> {
    let d = buf.get(8..24)?;
    let kbs = u32::from_be_bytes(d[12..16].try_into().ok()?);
    (kbs > 0).then_some(kbs)
}

/// Build a SET CD SPEED CDB.
pub fn build_set_cd_speed(read_speed: u16) -> [u8; 12] {
    [
        SCSI_SET_CD_SPEED,
        0x00,
        (read_speed >> 8) as u8,
        read_speed as u8,
        0xFF,
        0xFF,
        0x00,
        0x00,
        0x00,
        0x00,
        0x00,
        0x00,
    ]
}

/// Build a READ(10) CDB with Force Unit Access (FUA) set — byte 1 bit 3
/// (0x08). FUA bypasses the drive cache and reads directly from the
/// medium. (Note: this is *not* a "raw" read; raw optical reads require
/// READ CD, opcode 0xBE.)
pub fn build_read10_fua(lba: u32, count: u16) -> [u8; 10] {
    [
        SCSI_READ_10,
        0x08,
        (lba >> 24) as u8,
        (lba >> 16) as u8,
        (lba >> 8) as u8,
        lba as u8,
        0x00,
        (count >> 8) as u8,
        count as u8,
        0x00,
    ]
}

/// True if INQUIRY byte 0's peripheral device type (low 5 bits; the high 3
/// are the qualifier) is 05h, an MMC optical drive (SPC-4 §6.4.2).
#[cfg_attr(not(any(feature = "rip", target_os = "windows")), allow(dead_code))]
pub(crate) fn is_optical_peripheral(inquiry: &[u8]) -> bool {
    const PERIPHERAL_TYPE_MASK: u8 = 0x1F;
    const PERIPHERAL_TYPE_OPTICAL: u8 = 0x05;
    inquiry
        .first()
        .is_some_and(|b| b & PERIPHERAL_TYPE_MASK == PERIPHERAL_TYPE_OPTICAL)
}

/// PREVENT ALLOW MEDIUM REMOVAL (1Eh): `Some` of CDB byte 4 bits 1:0 (MMC-6:
/// bit 1 Persistent, bit 0 Prevent; SPC-4 §6.13), `None` for other commands.
#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
pub(crate) fn prevent_allow_request(cdb: &[u8]) -> Option<u8> {
    const PREVENT_ALLOW_MEDIUM_REMOVAL: u8 = 0x1E;
    match cdb {
        [PREVENT_ALLOW_MEDIUM_REMOVAL, _, _, _, b4, ..] => Some(b4 & 0b11),
        _ => None,
    }
}

/// Whether a drive holds a disc, from TEST UNIT READY sense. The split is our
/// reading of MMC-6 Table F.3 (derived, not spec text).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum DiscPresence {
    /// A medium is loaded: GOOD, or a NOT READY state that only exists with one
    /// (04/02, 04/04, 04/07, 04/08, 0Ch, 30h other than cleaning cartridges).
    Present,
    /// NOT READY 3Ah, MEDIUM NOT PRESENT (tray open or closed and empty), or a
    /// cleaning cartridge / cleaning failure (30/03, 30/07): nothing to rip.
    Absent,
    /// Not ready for a reason that does not settle presence: 04/01 (a mounted
    /// disc spinning up or changing Format-layer, MMC-6 §6.22.3), 04/00, 04/03,
    /// 04/09, 3Eh, or another NOT READY. Poll again.
    Settling,
}

impl DiscPresence {
    /// The [`drive_has_disc`] answer: `Settling` counts as a disc, so a poll loop
    /// never drops a session while a mounted disc re-spins.
    pub fn has_disc(self) -> bool {
        self != DiscPresence::Absent
    }
}

/// [`PresenceProbe`] from TEST UNIT READY, `tur` issuing one TUR (Ok = GOOD).
/// UNIT ATTENTIONs are re-polled (up to 4), a 28h among them noted as a medium
/// change; non-NOT-READY sense is `Err`, unless a medium change was noted: then the
/// answer is `Settling`, so the change is not lost.
#[cfg_attr(not(any(target_os = "linux", target_os = "windows")), allow(dead_code))]
pub(crate) fn tur_disc_presence(mut tur: impl FnMut() -> Result<()>) -> Result<PresenceProbe> {
    let mut retries = 0;
    let mut medium_changed = false;
    loop {
        let presence = match tur() {
            Ok(()) => DiscPresence::Present,
            Err(e) => {
                let sense = e.scsi_sense().copied();
                let attention = sense.filter(|s| s.sense_key == SENSE_KEY_UNIT_ATTENTION);
                medium_changed |= attention.is_some_and(|s| s.asc == ASC_MEDIUM_MAY_HAVE_CHANGED);
                match sense {
                    Some(s) if s.sense_key == SENSE_KEY_NOT_READY => {
                        not_ready_presence(s.asc, s.ascq)
                    }
                    Some(_) if attention.is_some() && retries < MAX_ATTENTION_RETRIES => {
                        retries += 1;
                        continue;
                    }
                    // The drive tells a change once: pass it on now, and let the next probe
                    // meet the failure.
                    _ if medium_changed => DiscPresence::Settling,
                    _ => return Err(e),
                }
            }
        };
        return Ok(PresenceProbe {
            presence,
            medium_changed,
        });
    }
}

// SPC-4 ASC 28h: NOT READY TO READY CHANGE, MEDIUM MAY HAVE CHANGED.
const ASC_MEDIUM_MAY_HAVE_CHANGED: u8 = 0x28;

// NOT READY ASC/ASCQ -> presence, derived from MMC-6 Tables F.3 / F.10.
pub(crate) fn not_ready_presence(asc: u8, ascq: u8) -> DiscPresence {
    match (asc, ascq) {
        (0x3A, _) => DiscPresence::Absent,
        // Initializing cmd required, format / operation / long write in progress.
        (0x04, 0x02 | 0x04 | 0x07 | 0x08) => DiscPresence::Present,
        // Write error recovery needed, defects in error window.
        (0x0C, 0x07 | 0x0F) => DiscPresence::Present,
        // Cleaning cartridge installed / cleaning failure: no disc to rip.
        (0x30, 0x03 | 0x07) => DiscPresence::Absent,
        // Incompatible / unreadable medium installed.
        (0x30, _) => DiscPresence::Present,
        _ => DiscPresence::Settling,
    }
}

/// Whether a no-sysfs (unfiltered) sg node belongs in `list_drives`.
#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
#[derive(Debug, Clone, Copy)]
pub(crate) enum NodeProbe {
    /// INQUIRY says peripheral type 05h.
    Optical,
    /// INQUIRY says another peripheral type.
    NotOptical,
    /// Opened but INQUIRY failed, or open failed with e.g. EBUSY.
    Unresponsive,
    /// open() found no device (ENOENT, ENXIO, ENODEV).
    Absent,
    /// open() refused (EACCES, EPERM): nothing says it is optical.
    Denied,
}

/// [`NodeProbe`] for an sg node whose open(2) failed with `errno`.
#[cfg(any(target_os = "linux", target_os = "macos"))]
#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
pub(crate) fn open_failure_probe(errno: Option<i32>) -> NodeProbe {
    match errno {
        Some(libc::ENOENT | libc::ENXIO | libc::ENODEV) => NodeProbe::Absent,
        Some(libc::EACCES | libc::EPERM) => NodeProbe::Denied,
        _ => NodeProbe::Unresponsive,
    }
}

/// Kept unless definitively not an optical drive or not there: a wedged or busy
/// drive must list as present (autorip: "unresponsive"), not as unplugged.
#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
pub(crate) fn keep_unfiltered_node(p: NodeProbe) -> bool {
    matches!(p, NodeProbe::Optical | NodeProbe::Unresponsive)
}

/// Upper bound on an adapter AlignmentMask (page alignment).
pub(crate) const MAX_ALIGNMENT_MASK: usize = 0xFFF;

/// Adapter-reported SPTI AlignmentMask made safe to size a bounce buffer with:
/// widened to the next 2^n-1 if malformed, capped at [`MAX_ALIGNMENT_MASK`].
#[cfg_attr(not(target_os = "windows"), allow(dead_code))]
pub(crate) fn sanitize_alignment_mask(raw: u32) -> usize {
    let smeared = match raw.checked_ilog2() {
        Some(top) => u32::MAX >> (31 - top),
        None => 0,
    };
    (smeared as usize).min(MAX_ALIGNMENT_MASK)
}

/// The SPTD transfer limit for an adapter that reports none: 64 KiB is safe on any Windows
/// storage stack. A limit the adapter does report is kept, even a lower one.
#[cfg(any(target_os = "windows", test))]
pub(crate) const WINDOWS_MIN_TRANSFER_BYTES: usize = 64 * 1024;

// The largest transfer the adapter takes: its length limit, and what its page limit holds with
// one page spared for a buffer that starts inside a page. 0 = not reported.
#[cfg(any(target_os = "windows", test))]
pub(crate) fn transfer_limit(max_length: u32, max_pages: u32) -> usize {
    const PAGE: usize = 4096;
    let by_length = match max_length {
        0 => WINDOWS_MIN_TRANSFER_BYTES,
        n => n as usize,
    };
    match max_pages {
        0 => by_length,
        n => by_length.min((n as usize - 1).max(1).saturating_mul(PAGE)),
    }
}

// Round `p` up to satisfy an SPTI AlignmentMask (`(p + mask) & !mask`); mask=0 means no
// alignment requirement.
#[cfg_attr(not(target_os = "windows"), allow(dead_code))]
pub(crate) fn align_up(p: usize, mask: usize) -> usize {
    (p + mask) & !mask
}

/// Ready a reused SPTI bounce region for a command: the payload to send, else zeros, so that a
/// short reply cannot hand back bytes of an earlier command.
#[cfg(any(target_os = "windows", test))]
pub(crate) fn prime_bounce(region: &mut [u8], data: &[u8], direction: DataDirection) {
    if direction == DataDirection::ToDevice {
        region.copy_from_slice(data);
    } else {
        region.fill(0);
    }
}

/// SPTI TimeOutValue: whole seconds, rounded up, never wrapping; 0 ms is the default timeout.
#[cfg_attr(not(target_os = "windows"), allow(dead_code))]
pub(crate) fn spti_timeout_secs(timeout_ms: u32) -> u32 {
    effective_timeout_ms(timeout_ms).div_ceil(1000)
}

#[cfg(test)]
#[path = "mod_transport_helper_tests.rs"]
mod transport_helper_tests;

#[cfg(test)]
#[path = "mod_align_tests.rs"]
mod align_tests;

#[cfg(test)]
#[path = "mod_parse_sense_tests.rs"]
mod parse_sense_tests;

#[cfg(test)]
#[path = "mod_scsi_sense_predicate_tests.rs"]
mod scsi_sense_predicate_tests;

#[cfg(test)]
#[path = "mod_cdb_builder_tests.rs"]
mod cdb_builder_tests;

#[cfg(test)]
#[path = "mod_inquiry_tests.rs"]
mod inquiry_tests;

#[cfg(test)]
#[path = "mod_sense_progress_tests.rs"]
mod sense_progress_tests;
