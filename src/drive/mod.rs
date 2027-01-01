//! Drive session — open, identify, and read from optical drives.
//!
//! A `Drive` is opened from a device path, identifies itself via INQUIRY,
//! optionally unlocks/initializes via the `freemkv-unlock` dispatch
//! (through `crate::unlock_bridge`), and reads sectors.

pub(crate) mod allow;
#[cfg(test)]
mod stop_tests;

use crate::error::{Error, Result};
use crate::halt::{Halt, Liveness};
use crate::identity::DriveId;
use crate::scsi::{SCSI_TEST_UNIT_READY, ScsiTransport};
use crate::sector::SectorSource;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

pub(crate) use allow::CleanupCtx;

/// The SCSI status and sense behind `e`. Status 0 means the error carries no SCSI context; an
/// I/O error or a missing device counts as a transport failure (`FFh`), never as a bad sector.
pub fn extract_scsi_context(e: &Error) -> (u8, Option<crate::scsi::ScsiSense>) {
    match e {
        Error::ScsiError { status, sense, .. } => (*status, *sense),
        Error::DiscRead { status, sense, .. } => (status.unwrap_or(0), *sense),
        // A failed `ioctl(SG_IO)` or vanished device is a dead-bus fault, not a
        // recoverable bad sector — map to SCSI_STATUS_TRANSPORT_FAILURE so sweep /
        // patch / fill_extents abort the pass instead of zero-filling a wedged device.
        Error::IoError { .. } | Error::DeviceNotFound { .. } => {
            (crate::scsi::SCSI_STATUS_TRANSPORT_FAILURE, None)
        }
        _ => (0, None),
    }
}

// The system refused the command; the drive never saw it.
fn is_refused(e: &Error) -> bool {
    matches!(
        e,
        Error::DevicePermission { .. } | Error::DeviceLocked { .. }
    )
}

/// Physical state of the drive tray and disc.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum DriveStatus {
    /// Tray is open
    TrayOpen,
    /// Tray closed, no disc
    NoDisc,
    /// Tray closed, disc present. It may still be spinning up: [`Drive::wait_ready`] tells when it
    /// can be read.
    DiscPresent,
    /// Not ready, for a reason that does not tell whether there is a disc.
    NotReady,
    /// Could not determine status
    Unknown,
}

// SCSI opcodes used in drive control
const SCSI_START_STOP_UNIT: u8 = allow::START_STOP_UNIT;
/// Idle time the disc sits spun-down during [`Drive::spin_cycle`] before it's
/// spun back up — long enough for the mechanism's fast-fail wedge state to
/// clear. Validated at 5–6 s live.
const SPIN_DOWN_IDLE_SECS: u64 = 5;
/// Settle time after spin-up in [`Drive::spin_cycle`] before the caller reads
/// again, so the first post-cycle read doesn't hit a transient NOT_READY.
const SPIN_UP_SETTLE_SECS: u64 = 10;
const SCSI_PREVENT_ALLOW_MEDIUM_REMOVAL: u8 = allow::PREVENT_ALLOW;
const SCSI_GET_EVENT_STATUS: u8 = 0x4A;
const SCSI_MODE_SENSE: u8 = 0x5A;
const SCSI_MODE_SELECT: u8 = 0x55;
const SCSI_REPORT_KEY: u8 = allow::REPORT_KEY;

// SBC/MMC Read-Write Error Recovery mode page. Flipping PER makes the drive REPORT recovered
// reads instead of silently returning best-effort GOOD data.
const MODE_PAGE_ERROR_RECOVERY: u8 = 0x01;
/// Bit masks in the Read-Write Error Recovery flags byte (page byte 2).
const ERP_FLAG_TB: u8 = 0x20; // Transfer Block: still deliver the recovered data
const ERP_FLAG_PER: u8 = 0x04; // Post Error: report recovered errors
const ERP_FLAG_DTE: u8 = 0x02; // Data Terminate on Error: MUST be off (we want the data)
/// `Parameters Saveable` bit in a mode page's byte 0 — valid only on MODE SENSE;
/// must be cleared before echoing the page back in a MODE SELECT.
const MODE_PAGE_PS_BIT: u8 = 0x80;
/// MODE SENSE(10) parameter header length (bytes), preceding any block
/// descriptors and the mode pages.
const MODE10_HEADER_LEN: usize = 8;

/// Optical disc drive session -- open, identify, unlock, and read.
pub struct Drive {
    scsi: Box<dyn ScsiTransport>,
    /// Name of the unlocker that handled this drive at `init()`, if any matched.
    /// `None` means no unlocker matched and the drive runs in stock mode
    /// (host-cert AACS handshake carries discs).
    unlocked_by: Option<&'static str>,
    // Whether the last scan's CSS bus-auth succeeded.
    css_unlocked: bool,
    /// The OEM Volume ID the matching unlocker returned from `unlock()` at
    /// `init()`, stashed for the AACS handshake phase (which reads it via
    /// [`Drive::oem_vid`] instead of a separate VID read). `None` when no
    /// unlocker matched or the matching unlocker produced no VID — the cert
    /// handshake then acquires the VID.
    oem_vid: Option<[u8; 16]>,
    /// The last tray command this Drive sent was an ALLOW the drive accepted. Until
    /// then Drop sends one ALLOW, whoever locked the tray: as in 1.7, closing a drive
    /// always leaves it ejectable (#75: a drive left locked after a failed rip could
    /// only be freed by a power cycle).
    tray_released: bool,
    pub drive_id: DriveId,
    device_path: String,
    /// The op token every CDB is checked against (§2.2).
    slot: Slot,
    /// Bumped on every `exec` completion, busy while one is in flight (T29 feed).
    progress: Option<Liveness>,
    /// AGIDs allocated through this Drive and not yet invalidated (§2.2 ledger).
    agids: u8,
    /// Whether an unlock or AACS session in force is still there.
    setup: Setup,
    /// `init` read PER as on. That setting ends with the drive's power, as an unlock does.
    per_at_init: bool,
    /// The drive left the bus and came back since `init` or the last AACS handshake began.
    returned: bool,
    /// Returns from off the bus and reported power-ons.
    power_events: u32,
    /// `power_events` when `init` or the last AACS handshake began.
    session_events: u32,
    /// A reset the drive reported was logged.
    reset_logged: bool,
    /// A changed disc, reported to a command that does not pass it on. The next READ gives it.
    untold_change: Option<crate::scsi::ScsiSense>,
    /// Sectors were read since `init`: a disc changed from now on is not the one they are from.
    disc_read: bool,
    /// Commands that failed at the transport through [`Drive::dispatch`]; `init`
    /// compares it across the unlock to leave a just-faulted drive alone (#75).
    transport_faults: u64,
    /// The SINGLE AACS bus-encryption removal point. Decided ONCE from the
    /// unlock/handshake result during [`crate::disc::Disc::scan`] and applied on
    /// every read below this drive, so every reader above (sampler, mux, sweep,
    /// validation) sees already-de-bussed content and never threads a bus key.
    /// Defaults to [`BusStage::Passthrough`](crate::sector::bus_removal::BusStage)
    /// (firmware/vendor unlock de-busses at the drive, or the disc carries no bus
    /// encryption).
    bus_stage: crate::sector::bus_removal::BusStage,
    /// Stream-file bus map gating the host-key de-bus per AACS aligned unit — clear
    /// UDF/nav sectors and CPI=0 units are left untouched. `None` = de-bus every read
    /// sector (a content-only reader). Ignored entirely under `BusStage::Passthrough`.
    bus_gate: Option<crate::sector::bus_removal::BusGate>,
    /// Linux only: handle on the drive's block device (`/dev/sr*`), a second try for sectors
    /// that SCSI READ could not get, through `sr_mod`: it has recovered about half of the bad
    /// sectors one `SG_IO` READ missed. `None` while it cannot be opened; then the READ's error
    /// is the answer.
    #[cfg(target_os = "linux")]
    block_dev_fd: Option<std::os::unix::io::RawFd>,
    /// Linux only: open the block node (again) at the next recovery read: `block_dev_fd` is
    /// `None`, or from before the disc was known to be ready, or its size did not reach the
    /// sector.
    #[cfg(target_os = "linux")]
    block_dev_stale: bool,
    /// Linux only: where the transport says the drive is now.
    #[cfg(target_os = "linux")]
    block_node: Option<crate::scsi::linux::CurrentNode>,
    /// Test-only: every [`Drive::pause`] lasts `1 / time_scale` of the asked time.
    #[cfg(test)]
    time_scale: u32,
}

/// A Drive's bus stage and the map that gates it.
pub(crate) type BusWiring = (
    crate::sector::bus_removal::BusStage,
    Option<crate::sector::bus_removal::BusGate>,
    u32,                            // `power_events` when they were taken off
    Option<crate::scsi::ScsiSense>, // a changed disc not told yet
);

/// Whether the unlock or AACS session a Drive counts on is still in force in the drive. It ends
/// with the drive's power, and sectors read without it can be bus-encrypted and look good.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Setup {
    /// It is, or there is none.
    InPlace,
    /// The drive left the bus and came back, or reported a power-on; not checked yet.
    Doubtful,
    /// Nothing shows that it survived. `init` ends this.
    Lost,
}

/// Which token a Drive checks every CDB against (stop design §2.2).
#[derive(Debug)]
enum Slot {
    /// `own`: the Drive made the token itself ([`Drive::open`]); `false`: the caller's
    /// op token ([`Drive::open_with`], [`Drive::attach`]).
    Attached { token: Halt, own: bool },
    /// No token: `exec` panics in debug, and in release warns once and runs
    /// uncancellably.
    Detached,
}

impl Slot {
    fn own() -> Self {
        Slot::Attached {
            token: Halt::new(),
            own: true,
        }
    }

    fn foreign(halt: &Halt) -> Self {
        Slot::Attached {
            token: halt.clone(),
            own: false,
        }
    }

    fn token(&self) -> Option<&Halt> {
        match self {
            Slot::Attached { token, .. } => Some(token),
            Slot::Detached => None,
        }
    }
}

/// While alive, the Drive checks a `ScanOptions.halt` alias; dropping it (on every
/// exit, unwind included) restores the slot it replaced (§2.2).
pub(crate) struct AliasGuard<'a> {
    drive: &'a mut Drive,
    saved: Option<Slot>,
}

impl std::ops::Deref for AliasGuard<'_> {
    type Target = Drive;
    fn deref(&self) -> &Drive {
        self.drive
    }
}

impl std::ops::DerefMut for AliasGuard<'_> {
    fn deref_mut(&mut self) -> &mut Drive {
        self.drive
    }
}

impl Drop for AliasGuard<'_> {
    fn drop(&mut self) {
        if let Some(slot) = self.saved.take() {
            self.drive.slot = slot;
        }
    }
}

impl Drive {
    /// Open the drive with its own token, cancelled by [`halt`](Self::halt).
    pub fn open(device: &Path) -> Result<Self> {
        Self::open_slot(device, Slot::own())
    }

    /// Open the drive checking the caller's op token: identification and every later
    /// CDB are refused once `halt` is cancelled.
    pub fn open_with(device: &Path, halt: &Halt) -> Result<Self> {
        Self::open_slot(device, Slot::foreign(halt))
    }

    fn open_slot(device: &Path, slot: Slot) -> Result<Self> {
        let t0 = std::time::Instant::now();
        tracing::info!(target: "freemkv::drive", phase = "open", device = %device.display(), "begin");
        #[cfg(target_os = "linux")]
        let (transport, block_node) = {
            let transport = crate::scsi::linux::SgIoTransport::open(device)?;
            let node = transport.current_node();
            (Box::new(transport) as Box<dyn ScsiTransport>, node)
        };
        #[cfg(not(target_os = "linux"))]
        let transport = match slot.token() {
            Some(halt) => crate::scsi::open_with(device, halt)?,
            None => crate::scsi::open(device)?,
        };
        let mut drive = Self::bare(transport, device.to_string_lossy().to_string(), slot);
        drive.drive_id = DriveId::identify(&mut |cdb, dir, buf, t| drive.exec(cdb, dir, buf, t))?;
        tracing::info!(
            target: "freemkv::drive",
            phase = "open",
            device = %device.display(),
            vendor = %drive.drive_id.vendor_id.trim(),
            product = %drive.drive_id.product_id.trim(),
            revision = %drive.drive_id.product_revision.trim(),
            firmware_date = %drive.drive_id.firmware_date.trim(),
            elapsed_ms = t0.elapsed().as_millis() as u64,
            "end"
        );
        #[cfg(target_os = "linux")]
        drive.use_block_node(block_node);
        Ok(drive)
    }

    // A Drive over `scsi` with a blank identity (filled in by the caller).
    fn bare(scsi: Box<dyn ScsiTransport>, device_path: String, slot: Slot) -> Self {
        Drive {
            scsi,
            unlocked_by: None,
            css_unlocked: false,
            oem_vid: None,
            tray_released: false,
            drive_id: DriveId {
                vendor_id: String::new(),
                product_id: String::new(),
                product_revision: String::new(),
                vendor_specific: String::new(),
                firmware_date: String::new(),
                serial_number: String::new(),
                raw_inquiry: Vec::new(),
                raw_gc_010c: Vec::new(),
            },
            device_path,
            slot,
            progress: None,
            agids: 0,
            setup: Setup::InPlace,
            per_at_init: false,
            returned: false,
            power_events: 0,
            session_events: 0,
            reset_logged: false,
            untold_change: None,
            disc_read: false,
            transport_faults: 0,
            bus_stage: crate::sector::bus_removal::BusStage::Passthrough,
            bus_gate: None,
            #[cfg(target_os = "linux")]
            block_dev_fd: None,
            #[cfg(target_os = "linux")]
            block_dev_stale: false,
            #[cfg(target_os = "linux")]
            block_node: None,
            #[cfg(test)]
            time_scale: 1,
        }
    }

    // Test-only: run every pause (wait_ready's, an unlocker's) `divisor` times faster.
    #[cfg(test)]
    pub(crate) fn scale_time_for_test(&mut self, divisor: u32) {
        self.time_scale = divisor.max(1);
    }

    /// Set the SINGLE AACS bus-removal stage for this drive, decided once from
    /// the unlock/handshake result. `AacsHostKey(rdk)` de-busses each content
    /// read in software; `Passthrough` (a firmware/vendor unlock, or a non-bus
    /// disc) is a no-op. Every reader above the drive inherits the result.
    pub fn set_bus_stage(&mut self, stage: crate::sector::bus_removal::BusStage) {
        self.bus_stage = stage;
        // The drive was away after the handshake this key is from.
        let events_since = self.power_events != self.session_events;
        if events_since && self.setup == Setup::InPlace && self.has_session() {
            self.setup = Setup::Doubtful;
        }
    }

    /// Take the bus stage and map off: metadata is never bus-encrypted, and the wired ones may
    /// be another disc's.
    pub(crate) fn take_bus_stage(&mut self) -> BusWiring {
        let passthrough = crate::sector::bus_removal::BusStage::Passthrough;
        let stage = std::mem::replace(&mut self.bus_stage, passthrough);
        let untold = self.untold_change.take();
        (stage, self.bus_gate.take(), self.power_events, untold)
    }

    /// Put back what [`take_bus_stage`](Self::take_bus_stage) took.
    pub(crate) fn restore_bus_stage(&mut self, (stage, gate, events, untold): BusWiring) {
        self.set_bus_stage(stage);
        self.bus_gate = gate;
        // The drive was away, or lost power, while they were off.
        if self.power_events != events && self.has_session() && self.setup == Setup::InPlace {
            self.setup = Setup::Doubtful;
        }
        self.untold_change = self.untold_change.or(untold);
    }

    /// An AACS handshake begins: what happened to the drive before does not touch its session.
    pub(crate) fn begin_session(&mut self) {
        self.returned = false;
        self.session_events = self.power_events;
    }

    // Whether reads count on an unlock or a session: only then can a sector come back
    // bus-encrypted and be taken for a plain one, or be decrypted with a dead key.
    fn counts_on_setup(&self) -> bool {
        self.unlocked_by.is_some() || self.has_session()
    }

    // Whether an error is a one-time report about the drive or its disc that must reach the
    // caller. A reset matters only to an unlock or a session.
    fn is_report(&self, e: &Error) -> bool {
        (self.counts_on_setup() && crate::scsi::reports_reset(e))
            || crate::scsi::reports_medium_change(e)
    }

    // Whether an error is about the drive or its disc, not about a sector that failed.
    #[cfg(target_os = "linux")]
    fn report_stands(&self, e: &Error) -> bool {
        self.is_report(e) || is_loading(e)
    }

    fn has_session(&self) -> bool {
        matches!(
            self.bus_stage,
            crate::sector::bus_removal::BusStage::AacsHostKey(_)
        )
    }

    // The unlock and the session are void: whatever comes next is set up from nothing.
    fn forget_setup(&mut self) {
        self.unlocked_by = None;
        self.css_unlocked = false;
        self.oem_vid = None;
        self.bus_stage = crate::sector::bus_removal::BusStage::Passthrough;
        self.bus_gate = None;
        self.setup = Setup::InPlace;
    }

    /// Gate host-key de-bussing with the disc's stream-file bus map (built by
    /// [`crate::disc::Disc::scan`]); unset means every read sector is content.
    pub fn set_bus_map(&mut self, map: Arc<crate::sector::bus_removal::BusMap>) {
        self.bus_gate = Some(crate::sector::bus_removal::BusGate::new(map));
    }

    /// [`set_bus_map`](Self::set_bus_map) over plain ranges, each treated as
    /// one unit-aligned stream file.
    pub fn set_bus_content_ranges(&mut self, ranges: Arc<[(u32, u32)]>) {
        self.set_bus_map(Arc::new(crate::sector::bus_removal::BusMap::from_ranges(
            &ranges,
        )));
    }

    /// The SOLE application of AACS bus decryption in the read path: under a
    /// host-key stage, de-bus the `data` that a raw read landed at `lba`, gated
    /// by the bus map. `Passthrough` is a no-op, so the raw
    /// `read`/`read_fua` used by internal callers stay bus-encrypted while
    /// `SectorSource` readers above see plaintext content.
    fn remove_bus_encryption(&mut self, lba: u32, data: &mut [u8]) -> Result<()> {
        let crate::sector::bus_removal::BusStage::AacsHostKey(rdk) = self.bus_stage.clone() else {
            return Ok(());
        };
        let mut gate = self.bus_gate.take();
        let mut ended = None;
        // Fast timeout, never recovery. A damaged head is taken as encrypted; a Stop, a lost drive
        // or a report of the drive ends the read.
        crate::sector::bus_removal::debus_read(gate.as_mut(), data, &rdk, lba, &mut |h| {
            if ended.is_some() {
                return None;
            }
            let mut s = [0u8; 2048];
            match self.read_fua(h, 1, &mut s, false, false) {
                Ok(n) if n >= 2048 => Some(s[0]),
                Ok(_) => None,
                Err(e) => {
                    if matches!(e, Error::Halted) || self.is_report(&e) {
                        ended = Some(e);
                    } else if e.is_scsi_transport_failure() {
                        // A sector that only hangs the drive is damage: does the data's own
                        // sector still read?
                        let mut probe = [0u8; 2048];
                        if let Err(gone) = self.read_fua(lba, 1, &mut probe, false, true)
                            && (matches!(gone, Error::Halted)
                                || gone.is_scsi_transport_failure()
                                || self.is_report(&gone))
                        {
                            ended = Some(gone);
                        }
                    }
                    None
                }
            }
        });
        self.bus_gate = gate;
        ended.map_or(Ok(()), Err)
    }

    // Test-only constructor: build a `Drive` over an arbitrary `ScsiTransport`
    // (no profile, no platform driver, no block-device fallback) so
    // command-builder/response-parser logic can be exercised against a mock.
    #[cfg(test)]
    pub(crate) fn from_transport_for_test(scsi: Box<dyn ScsiTransport>) -> Self {
        Self::from_transport(scsi)
    }

    /// Test fixture (feature `test-util`): a Drive over any transport (e.g.
    /// [`crate::test_util::FakeTransport`]) with its own token and a blank identity.
    #[cfg(any(test, feature = "test-util"))]
    pub fn from_transport(scsi: Box<dyn ScsiTransport>) -> Self {
        Self::bare(scsi, "test".to_string(), Slot::own())
    }

    /// Test fixture (feature `test-util`): [`from_transport`](Self::from_transport)
    /// checking the caller's op token, as [`open_with`](Self::open_with) does.
    #[cfg(any(test, feature = "test-util"))]
    pub fn from_transport_with(scsi: Box<dyn ScsiTransport>, halt: &Halt) -> Self {
        Self::bare(scsi, "test".to_string(), Slot::foreign(halt))
    }

    /// Test-only: mark the drive as claimed by a named firmware unlocker at
    /// init(), so the do_handshake_cert anti-poison guard can be exercised.
    #[cfg(test)]
    pub(crate) fn set_unlocker_name_for_test(&mut self, name: &'static str) {
        self.unlocked_by = Some(name);
    }

    /// Test-only: stash the OEM Volume ID a matching unlocker would have
    /// returned at init(), so `do_handshake_cert`'s OEM-VID short-circuit
    /// (skip the cert handshake, credit `drive_unlocked`) can be exercised.
    #[cfg(test)]
    pub(crate) fn set_oem_vid_for_test(&mut self, vid: [u8; 16]) {
        self.oem_vid = Some(vid);
    }

    /// The attached token as a raw flag (a view over the same bit, so setting it
    /// is a Stop). A detached Drive hands out a fresh, never-read flag.
    pub fn halt_flag(&self) -> Arc<std::sync::atomic::AtomicBool> {
        match self.slot.token() {
            Some(t) => t.as_arc().clone(),
            None => Arc::default(),
        }
    }

    /// Cancel the attached token: the next CDB is refused, and a READ in flight is
    /// discarded when it completes.
    pub fn halt(&self) {
        if let Some(t) = self.slot.token() {
            t.cancel();
        }
    }

    /// The token every CDB is checked against, or `None` once [`detach`](Self::detach)ed.
    pub fn token(&self) -> Option<&Halt> {
        self.slot.token()
    }

    /// Check the caller's op token from now on (it replaces the Drive's own).
    pub fn attach(&mut self, halt: &Halt) {
        self.slot = Slot::foreign(halt);
    }

    /// Stop checking any token, handing back the one that was attached. Until the
    /// next [`attach`](Self::attach), `exec` panics in debug builds and in release
    /// warns once and runs uncancellably.
    pub fn detach(&mut self) -> Option<Halt> {
        match std::mem::replace(&mut self.slot, Slot::Detached) {
            Slot::Attached { token, .. } => Some(token),
            Slot::Detached => None,
        }
    }

    /// Report forward progress to `p`: bumped on every CDB completion, and
    /// [`busy`](Liveness::busy) while a CDB (or a scan bus step) is in flight.
    pub fn attach_progress(&mut self, p: &Liveness) {
        self.progress = Some(p.clone());
    }

    pub(crate) fn progress(&self) -> Option<&Liveness> {
        self.progress.as_ref()
    }

    /// The `ScanOptions.halt` alias rule (§2.2): over the Drive's own token (or none),
    /// check `alias` until the guard drops, then restore; over a caller's attached
    /// token, that token wins and a different alias is logged.
    pub(crate) fn alias(&mut self, alias: Option<&Halt>) -> AliasGuard<'_> {
        let saved = match (alias, &self.slot) {
            (None, _) => None,
            (Some(a), Slot::Attached { token, own: false }) => {
                if !Arc::ptr_eq(a.as_arc(), token.as_arc()) {
                    tracing::warn!(
                        target: "freemkv::drive",
                        phase = "halt_alias",
                        "ScanOptions.halt differs from the op token attached to this drive; the attached token wins"
                    );
                }
                None
            }
            (Some(a), _) => Some(std::mem::replace(&mut self.slot, Slot::foreign(a))),
        };
        AliasGuard { drive: self, saved }
    }

    pub(crate) fn is_halted(&self) -> bool {
        self.slot.token().is_some_and(Halt::is_cancelled)
    }

    /// `Err(Halted)` once the attached token is cancelled.
    pub(crate) fn check_token(&self) -> Result<()> {
        self.slot.token().map_or(Ok(()), Halt::check)
    }

    /// Wait `d` on the attached token: `Err(Halted)` within one slice of a Stop.
    pub(crate) fn pause(&self, d: Duration) -> Result<()> {
        #[cfg(test)]
        let d = d / self.time_scale;
        match self.slot.token() {
            Some(t) => t.wait(d),
            None => Halt::new().wait(d),
        }
    }

    /// The §2.2 ledger: what a post-cancel clean-up CDB may release.
    pub(crate) fn ledger(&self) -> allow::Ledger {
        allow::Ledger { agids: self.agids }
    }

    // A Detached exec: a bug in debug; in release, one warning, then uncancellable.
    fn on_detached_exec(&self) {
        static WARNED: std::sync::Once = std::sync::Once::new();
        debug_assert!(false, "Drive::exec on a detached drive");
        WARNED.call_once(|| {
            tracing::warn!(target: "freemkv::drive", phase = "exec", "CDB on a detached drive runs uncancellably");
        });
    }

    /// Every CDB this Drive issues goes through here (§2.2): the token is checked
    /// before dispatch (a cancelled op issues nothing), and a READ-class CDB is
    /// checked again on completion so its buffer is never returned as good.
    pub(crate) fn exec(
        &mut self,
        cdb: &[u8],
        dir: crate::scsi::DataDirection,
        buf: &mut [u8],
        timeout_ms: u32,
    ) -> Result<crate::scsi::ScsiResult> {
        crate::halt::diag::assert_may_block("Drive::exec", Duration::MAX);
        let token = self.slot.token().cloned();
        match &token {
            None => self.on_detached_exec(),
            Some(t) => t.check()?,
        }
        let read = is_read_class(cdb);
        if read {
            self.ensure_set_up()?;
            self.tell_change(cdb[0])?;
        }
        let mut r = self.dispatch(cdb, dir, buf, timeout_ms, token.as_ref());
        if read {
            // The drive was away and this was not sent, or this was answered with the report of a
            // power-on: go on only if it is still set up.
            if self.setup == Setup::Doubtful {
                self.ensure_set_up()?;
                // The check of its settings can be what was told of a new disc.
                self.tell_change(cdb[0])?;
                r = self.dispatch(cdb, dir, buf, timeout_ms, token.as_ref());
            }
            // Answered with the report of a reset instead of the sectors: ask again, unless they
            // could now come back without the unlock or the session. Then the report is the
            // answer, on which a sweep stops.
            if !self.counts_on_setup() && r.as_ref().is_err_and(crate::scsi::reports_reset) {
                r = self.dispatch(cdb, dir, buf, timeout_ms, token.as_ref());
            }
            self.check_token()?;
            self.disc_read |= r.is_ok();
        }
        r
    }

    // A changed disc that an earlier command was told of is the answer to this READ.
    fn tell_change(&mut self, opcode: u8) -> Result<()> {
        match self.untold_change.take() {
            Some(sense) => Err(Error::ScsiError {
                opcode,
                status: crate::scsi::SCSI_STATUS_CHECK_CONDITION,
                sense: Some(sense),
            }),
            None => Ok(()),
        }
    }

    // Before sectors are read from a drive that was away: it may have lost its power. For the
    // caller a drive without its setup is gone, as one off the bus is, until `init` runs.
    fn ensure_set_up(&mut self) -> Result<()> {
        if self.setup == Setup::Doubtful {
            let kept = self.kept_its_settings()?;
            tracing::warn!(
                target: "freemkv::drive",
                phase = "drive_returned",
                kept,
                "the drive left the bus or lost power; without its settings it must be set up again"
            );
            self.setup = if kept { Setup::InPlace } else { Setup::Lost };
        }
        if self.setup == Setup::Lost {
            return Err(Error::DeviceNotFound {
                path: self.device_path.clone(),
            });
        }
        Ok(())
    }

    // Whether the PER setting `init` read as on is on now: the drive kept its power, and with it
    // the unlock and the session. `Err`: a Stop, or the bus failed under the question.
    fn kept_its_settings(&mut self) -> Result<bool> {
        self.check_token()?;
        if !self.per_at_init {
            return Ok(false);
        }
        let faults = self.transport_faults;
        // A drive that came back can answer with two reports first: a reset and a new disc.
        for _ in 0..3 {
            let on = self.reads_per_on();
            self.check_token()?;
            if self.transport_faults != faults {
                return Err(crate::unlock_bridge::unlock_transport_error());
            }
            if let Some(on) = on {
                return Ok(on);
            }
        }
        Ok(false)
    }

    // The drive reports a changed disc once: keep it where the command cannot return it.
    fn keep_change(&mut self, e: &Error) {
        if crate::scsi::reports_medium_change(e) {
            self.untold_change = e.scsi_sense().copied();
        }
    }

    // `keep_change` for commands that also run before anything was read: then no disc was changed
    // under the caller.
    fn keep_change_once_read(&mut self, e: &Error) {
        if self.disc_read {
            self.keep_change(e);
        }
    }

    // Send a command again past the unit attentions that answer it in place of its result.
    fn past_attentions(
        &mut self,
        mut send: impl FnMut(&mut Self) -> Result<crate::scsi::ScsiResult>,
    ) -> Result<crate::scsi::ScsiResult> {
        let mut attentions = 0;
        loop {
            match send(self) {
                Err(e)
                    if e.scsi_sense().is_some_and(|s| s.is_unit_attention())
                        && attentions < crate::scsi::MAX_ATTENTION_RETRIES =>
                {
                    self.keep_change_once_read(&e);
                    attentions += 1;
                }
                r => return r,
            }
        }
    }

    // The answer of a command whose error is not passed on.
    fn answered(&mut self, r: Result<crate::scsi::ScsiResult>) -> Option<crate::scsi::ScsiResult> {
        r.inspect_err(|e| self.keep_change_once_read(e)).ok()
    }

    // The PER bit as the drive has it now; `None` without a readable error-recovery page.
    fn reads_per_on(&mut self) -> Option<bool> {
        self.per_in(MODE_PAGE_ERROR_RECOVERY)
    }

    // The PER bit of the error-recovery page `page` asks for (page control in bits 7-6).
    fn per_in(&mut self, page: u8) -> Option<bool> {
        let sense = self.mode_sense_page(page)?;
        let at = error_recovery_flags_at(&sense)?;
        Some(sense[at] & ERP_FLAG_PER != 0)
    }

    /// A CDB inside a critical section entered before any cancel (§2.4 row 4): not
    /// checked against the token.
    pub(crate) fn exec_uncancellable(
        &mut self,
        cdb: &[u8],
        dir: crate::scsi::DataDirection,
        buf: &mut [u8],
        timeout_ms: u32,
    ) -> Result<crate::scsi::ScsiResult> {
        crate::halt::diag::assert_may_block("Drive::exec_uncancellable", Duration::MAX);
        self.dispatch(cdb, dir, buf, timeout_ms, None)
    }

    /// A clean-up CDB (§2.4): runs as usual until a cancel, then only if the
    /// allow-list admits it from `ctx` with this Drive's ledger; refused with
    /// `Halted` (and not sent) otherwise.
    pub(crate) fn exec_cleanup(
        &mut self,
        cdb: &[u8],
        dir: crate::scsi::DataDirection,
        buf: &mut [u8],
        timeout_ms: u32,
        ctx: CleanupCtx,
    ) -> Result<crate::scsi::ScsiResult> {
        crate::halt::diag::assert_may_block("Drive::exec_cleanup", Duration::MAX);
        let allowed = allow::allowed_after_cancel(cdb, self.ledger(), ctx);
        if self.is_halted() && !allowed {
            return Err(Error::Halted);
        }
        let token = if allowed {
            None
        } else {
            self.slot.token().cloned()
        };
        self.dispatch(cdb, dir, buf, timeout_ms, token.as_ref())
    }

    // The one call into the transport: progress is busy during preparation and dispatch
    // and bumped on its completion, and the AGID ledger follows REPORT KEY.
    fn dispatch(
        &mut self,
        cdb: &[u8],
        dir: crate::scsi::DataDirection,
        buf: &mut [u8],
        timeout_ms: u32,
        token: Option<&Halt>,
    ) -> Result<crate::scsi::ScsiResult> {
        let busy = self.progress.as_ref().map(Liveness::busy);
        let mut dispatched = false;
        let r = (|| {
            let mut told = false;
            while let Err(e) = self.scsi.as_mut().prepare(timeout_ms, token) {
                if told || !crate::scsi::reports_reset(&e) {
                    return Err(e);
                }
                // From here, before any command: the drive had left the bus and is open again.
                told = true;
                self.returned = true;
                self.power_events += 1;
                tracing::warn!(
                    target: "freemkv::drive",
                    phase = "drive_reopened",
                    "the drive left the bus and was opened again; a disc changed meanwhile may go unnoticed"
                );
                // The drive came back as a new device: the old handle reads nothing and pins its
                // number.
                #[cfg(target_os = "linux")]
                self.drop_block_fd();
                if self.counts_on_setup() && self.setup == Setup::InPlace {
                    self.setup = Setup::Doubtful;
                }
                if self.setup != Setup::InPlace && is_read_class(cdb) {
                    return Err(e);
                }
            }
            // Preparation can wait for recovery; Stop during that wait must
            // prevent every ordinary CDB, including non-READ commands.
            if let Some(token) = token {
                token.check()?;
            }
            dispatched = true;
            self.scsi.as_mut().execute(cdb, dir, buf, timeout_ms)
        })();
        drop(busy);
        if let Some(p) = &self.progress {
            p.bump();
        }
        if dispatched {
            self.note_ledger(cdb, buf, r.is_ok());
        }
        if r.as_ref().is_err_and(Error::is_scsi_transport_failure) {
            self.transport_faults += 1;
        }
        if dispatched && r.as_ref().is_err_and(crate::scsi::reports_power_on) {
            self.power_events += 1;
            if self.counts_on_setup() && self.setup == Setup::InPlace {
                self.setup = Setup::Doubtful;
            }
        }
        if dispatched && r.as_ref().is_err_and(crate::scsi::reports_reset) && !self.reset_logged {
            self.reset_logged = true;
            tracing::warn!(
                target: "freemkv::drive",
                phase = "drive_reset",
                opcode = cdb.first().copied().unwrap_or(0),
                setup_at_risk = self.counts_on_setup(),
                "the drive reports that it was reset; going on (further reports are not logged)"
            );
        }
        r
    }

    // The node the drive is on. Its handle is opened again at the first recovery read: by then the
    // kernel can learn the disc's size, and a first open that failed gets another try.
    #[cfg(target_os = "linux")]
    fn use_block_node(&mut self, node: crate::scsi::linux::CurrentNode) {
        self.block_dev_fd = open_block_device_for_sg(&node.path());
        self.block_node = Some(node);
        self.block_dev_stale = true;
    }

    // The handle for the block fallback, opened anew while it is stale.
    #[cfg(target_os = "linux")]
    fn block_fd(&mut self) -> Result<Option<std::os::unix::io::RawFd>> {
        // A Stop that landed since exec's check opens nothing.
        self.check_token()?;
        if self.block_dev_stale {
            let node = self.block_node.as_ref();
            if let Some(fd) = node.and_then(|n| open_block_device_for_sg(&n.path())) {
                // The old one last: the kernel unlocks the tray when no handle is left.
                if let Some(old) = self.block_dev_fd.replace(fd) {
                    crate::scsi::linux::close_block_fd(old);
                }
                self.block_dev_stale = false;
            }
        }
        Ok(self.block_dev_fd)
    }

    // Close the block fd; `block_fd` opens the drive's new node when it is next needed.
    #[cfg(target_os = "linux")]
    fn drop_block_fd(&mut self) {
        if let Some(fd) = self.block_dev_fd.take() {
            crate::scsi::linux::close_block_fd(fd);
        }
        self.block_dev_stale = true;
    }

    // §2.2 ledger: an ALLOW the drive accepted releases the tray (so Drop need not send
    // another), a PREVENT re-arms it; a successful REPORT KEY key format 0 allocates the AGID in
    // response byte 7 bits 7-6; key format 3Fh invalidates the AGID in byte 10 bits 7-6.
    fn note_ledger(&mut self, cdb: &[u8], resp: &[u8], ok: bool) {
        if cdb.first() == Some(&allow::PREVENT_ALLOW) {
            self.tray_released = ok && cdb.get(4).is_some_and(|b| b & 1 == 0);
        }
        // SS-7 (evidence, not spec) libaacs mmc.c: "*agid = (buf[7] & 0xff) >> 6;" on
        // allocation, and "cmd[10] = (agid << 6) | (format & 0x3f);" names the AGID.
        if cdb.first() != Some(&allow::REPORT_KEY) || cdb.len() < 11 {
            return;
        }
        if let Some(agid) = allow::invalidated_agid(cdb) {
            self.agids &= !(1 << agid);
        } else if cdb[10] & 0x3F == 0 && ok && resp.len() > 7 {
            self.agids |= 1 << (resp[7] >> 6);
        }
    }

    /// Close the drive cleanly. Unlocks the tray and closes the fd.
    /// Also runs automatically on Drop as a safety net.
    pub fn close(self) {
        // cleanup() runs here via Drop
    }

    /// Shared cleanup — called by Drop (and thus by close).
    fn cleanup(&mut self) {
        if !self.tray_released {
            self.unlock_tray();
        }
    }

    /// The firmware unlocker that claims this drive by identity (the first in
    /// dispatch order), or `None`. A pure lookup: no drive I/O, and `init()`
    /// need not have run. The identity fact; see [`unlocked_by`](Self::unlocked_by).
    pub fn claimed_by(&self) -> Option<&'static str> {
        crate::unlock_bridge::claimed_by(&self.drive_id)
    }

    /// The firmware unlocker that ACTUALLY unlocked this drive at `init()`, or
    /// `None` if none applied (unsupported drive, or the unlock failed). The
    /// runtime fact; see [`claimed_by`](Self::claimed_by).
    pub fn unlocked_by(&self) -> Option<&'static str> {
        self.unlocked_by
    }

    // Whether the last scan's CSS bus-auth succeeded on this drive.
    pub(crate) fn css_unlocked(&self) -> bool {
        self.css_unlocked
    }

    pub(crate) fn set_css_unlocked(&mut self, done: bool) {
        self.css_unlocked = done;
    }

    /// Whether an unlocker claims this drive by identity:
    /// [`claimed_by`](Self::claimed_by)`.is_some()`.
    pub fn has_profile(&self) -> bool {
        self.claimed_by().is_some()
    }

    /// The unlocker that unlocked this drive at `init()`.
    #[deprecated(note = "use unlocked_by")]
    pub fn unlocker_name(&self) -> Option<&str> {
        self.unlocked_by
    }

    // The OEM Volume ID a matching unlocker returned at Drive::init, if any.
    // AACS uses it to skip the cert handshake. None if no unlocker matched.
    pub(crate) fn oem_vid(&self) -> Option<[u8; 16]> {
        self.oem_vid
    }

    /// Wait for the drive to become ready: TEST UNIT READY every 500 ms until it answers GOOD.
    /// `DeviceNotReady` after 60 s without progress (§2.11: a new answer or a rising progress
    /// indicator), or after 10 min whatever the progress. A Stop ends it between polls.
    /// It fails early with the drive's own `ScsiError` for an unusable disc (02/30) and for an
    /// empty drive: 10 answers 02/3A in a row (about 5 s) with no 04/01 seen.
    /// A command that does not get through (a transport fault, or the system refuses it) gets
    /// 5 s of silence and one re-check, never further polling: a second in a row fails at once.
    pub fn wait_ready(&mut self) -> Result<()> {
        self.wait_ready_with(WaitReadyTiming::PRODUCTION)
    }

    pub(crate) fn wait_ready_with(&mut self, timing: WaitReadyTiming) -> Result<()> {
        // SS-4 TEST UNIT READY: "provides a means to check if the logical unit is ready".
        let tur = [SCSI_TEST_UNIT_READY, 0x00, 0x00, 0x00, 0x00, 0x00];
        let t0 = std::time::Instant::now();
        tracing::info!(target: "freemkv::drive", phase = "wait_ready", "begin");
        let mut hb = crate::progress::Heartbeat::new("wait_ready");
        let ceiling_hit: bool;
        // T6: the answers seen so far and the highest progress indicator; either
        // growing re-arms the no-progress window.
        let moved = Liveness::new();
        let mut stall = crate::halt::StallTimer::new(timing.window, &moved);
        let mut seen: Vec<Option<(u8, u8, u8)>> = Vec::new();
        let mut last: Option<(u8, u8, u8)>;
        let mut best: Option<u16> = None;
        // The last TUR failed at the transport (cleared by any drive answer).
        let mut faulted = false;
        let mut start_sent = false;
        // Consecutive 3Ah answers, and whether 04/01 (a disc being identified) was seen.
        let (mut empty_run, mut becoming_ready_seen) = (0u32, false);
        let mut attempt = 0u64;
        loop {
            attempt += 1;
            hb.tick(t0.elapsed().as_secs(), timing.window.as_secs());
            let mut buf = [0u8; 0];
            match self.exec(
                &tur,
                crate::scsi::DataDirection::None,
                &mut buf,
                crate::scsi::TUR_TIMEOUT_MS,
            ) {
                Ok(_) => {
                    tracing::info!(
                        target: "freemkv::drive",
                        phase = "wait_ready",
                        attempts = attempt,
                        elapsed_ms = t0.elapsed().as_millis() as u64,
                        "end"
                    );
                    return Ok(());
                }
                Err(Error::Halted) => return Err(Error::Halted),
                // T5: a transport fault or a refusal may be a hiccup, but polling a faulted
                // bridge wedges it (#75): silence for the dead-bus budget, then one re-check; a
                // second one in a row ends the wait. Any drive answer clears it.
                Err(e) if e.is_scsi_transport_failure() || is_refused(&e) => {
                    empty_run = 0;
                    if faulted {
                        tracing::warn!(target: "freemkv::drive", phase = "wait_ready", error = %e, "no command gets through after settling either: polling stops");
                        return Err(e);
                    }
                    faulted = true;
                    tracing::warn!(target: "freemkv::drive", phase = "wait_ready", error = %e, settle_ms = timing.dead_bus.as_millis() as u64, "the command did not get through: settling with no commands, then one re-check");
                    self.pause(timing.dead_bus)?;
                    continue;
                }
                Err(e) => {
                    self.keep_change_once_read(&e);
                    faulted = false;
                    let sense = e.scsi_sense().map(|s| (s.sense_key, s.asc, s.ascq));
                    last = sense;
                    // §2.11: a new answer in this wait is progress; the same one, or two
                    // known ones alternating, is not.
                    if !seen.contains(&sense) {
                        seen.push(sense);
                        moved.bump();
                    }
                    // SS-1: "The PROGRESS INDICATION field is a percent complete indication";
                    // a value above the best seen so far is progress.
                    if let Some(p) = self.scsi.last_sense_progress()
                        && best.is_none_or(|b| p > b)
                    {
                        best = Some(p);
                        moved.bump();
                    }
                    let empty = matches!(sense, Some((crate::scsi::SENSE_KEY_NOT_READY, 0x3A, _)));
                    empty_run = if empty { empty_run + 1 } else { 0 };
                    becoming_ready_seen |=
                        sense == Some((crate::scsi::SENSE_KEY_NOT_READY, 0x04, 0x01));
                    // SS-3 MMC-6 Table F.3 "2 3A 00 MEDIUM NOT PRESENT": an empty drive that
                    // never said 04/01 will not become ready.
                    if !becoming_ready_seen && empty_run >= WAIT_READY_MAX_EMPTY_POLLS {
                        return Err(e);
                    }
                    match sense {
                        // SS-3 "2 30 00 INCOMPATIBLE MEDIUM INSTALLED": never becomes
                        // ready, so surface its sense now.
                        Some((crate::scsi::SENSE_KEY_NOT_READY, 0x30, _)) => return Err(e),
                        // SS-3 "2 04 02 LOGICAL UNIT NOT READY, INITIALIZING CMD. REQUIRED":
                        // nothing else spins the unit up, so START UNIT once.
                        Some((crate::scsi::SENSE_KEY_NOT_READY, 0x04, 0x02)) if !start_sent => {
                            start_sent = true;
                            match self.start_unit() {
                                // T5, as for a faulted TUR: silence, then one re-check.
                                Err(e) if e.is_scsi_transport_failure() => {
                                    faulted = true;
                                    tracing::warn!(target: "freemkv::drive", phase = "wait_ready", error = %e, settle_ms = timing.dead_bus.as_millis() as u64, "transport fault on START UNIT: settling with no commands, then one re-check");
                                    self.pause(timing.dead_bus)?;
                                    continue;
                                }
                                r => r?,
                            }
                        }
                        _ => {}
                    }
                }
            }
            let stalled = stall.poll(&moved) == crate::halt::Stall::Expired;
            if stalled || t0.elapsed() >= timing.ceiling {
                ceiling_hit = !stalled;
                break;
            }
            self.pause(timing.poll)?;
        }
        tracing::warn!(
            target: "freemkv::drive",
            phase = "wait_ready",
            elapsed_ms = t0.elapsed().as_millis() as u64,
            window_ms = timing.window.as_millis() as u64,
            ceiling_hit,
            last_sense = ?last,
            attempts = attempt,
            distinct_answers = seen.len(),
            "device never became ready: no progress for the window, or the ceiling was hit"
        );
        Err(Error::DeviceNotReady {
            path: self.device_path.clone(),
        })
    }

    /// Query the physical state of the drive — disc present, tray open, etc.
    /// Uses GET EVENT STATUS NOTIFICATION which works regardless of firmware state.
    pub fn drive_status(&mut self) -> DriveStatus {
        // GET EVENT STATUS NOTIFICATION: polled, media event class (0x10)
        let cdb = [
            SCSI_GET_EVENT_STATUS,
            0x01,
            0x00,
            0x00,
            0x10,
            0x00,
            0x00,
            0x00,
            0x08,
            0x00,
        ];
        let mut buf = [0u8; 8];
        let reply = self.exec(
            &cdb,
            crate::scsi::DataDirection::FromDevice,
            &mut buf,
            5_000,
        );

        // MMC-6 §6.7: byte 5 is Media Status only when the Event Header (NEA flag +
        // Notification Class) announces a Media Event Descriptor. Otherwise decoding
        // it reads as "no disc" for untrusted input, so fall back to TUR instead.
        const NEA: u8 = 0x80;
        const NOTIFICATION_CLASS_MASK: u8 = 0x07;
        const NOTIFICATION_CLASS_MEDIA: u8 = 0x04;
        // Bytes 2..7: the 2 remaining header bytes plus the 4-byte Media Event
        // Descriptor — the shortest reply in which byte 5 exists and is a Media
        // Status.
        const MIN_DESCRIPTOR_LENGTH: u16 = 6;

        let media_status = match reply {
            Ok(r) if r.bytes_transferred >= 6 => {
                let descriptor_len = u16::from_be_bytes([buf[0], buf[1]]);
                let class = buf[2] & NOTIFICATION_CLASS_MASK;
                if buf[2] & NEA == 0
                    && class == NOTIFICATION_CLASS_MEDIA
                    && descriptor_len >= MIN_DESCRIPTOR_LENGTH
                {
                    Some(buf[5])
                } else {
                    tracing::debug!(
                        target: "freemkv::drive",
                        nea = buf[2] & NEA != 0,
                        class,
                        descriptor_len,
                        "get event status carried no media event descriptor"
                    );
                    None
                }
            }
            Err(Error::Halted) => return DriveStatus::Unknown,
            // #75: nothing more to a bus that just faulted.
            Err(e) if e.is_scsi_transport_failure() => {
                tracing::warn!(
                    target: "freemkv::drive",
                    phase = "drive_status",
                    error = %e,
                    "transport fault on GET EVENT STATUS; the status is unknown"
                );
                return DriveStatus::Unknown;
            }
            Err(e) => {
                self.keep_change_once_read(&e);
                None
            }
            Ok(_) => None,
        };

        match media_status {
            Some(media_status) => {
                // Bits 1-0: door/tray state
                // Bit 1: media present, Bit 0: tray open
                match media_status & 0x03 {
                    0x00 => DriveStatus::NoDisc,      // tray closed, no disc
                    0x01 => DriveStatus::TrayOpen,    // tray open, no media
                    0x02 => DriveStatus::DiscPresent, // tray closed, disc present
                    // 0x03 = tray-open AND media-present both set: a contradictory,
                    // transient state. Don't report ready — autorip must not start on
                    // a drive that's still settling — so treat as tray-open.
                    0x03 => DriveStatus::TrayOpen,
                    _ => DriveStatus::Unknown,
                }
            }
            None => self.status_by_test_unit_ready(),
        }
    }

    // `drive_status` without a media event: the sense of TEST UNIT READY tells.
    fn status_by_test_unit_ready(&mut self) -> DriveStatus {
        let tur = [SCSI_TEST_UNIT_READY, 0x00, 0x00, 0x00, 0x00, 0x00];
        let mut attentions = 0;
        loop {
            let dir = crate::scsi::DataDirection::None;
            let e = match self.exec(&tur, dir, &mut [], crate::scsi::TUR_TIMEOUT_MS) {
                Ok(_) => return DriveStatus::DiscPresent,
                Err(e) => e,
            };
            self.keep_change_once_read(&e);
            let Some(sense) = e.scsi_sense() else {
                return DriveStatus::Unknown;
            };
            if sense.is_unit_attention() {
                if attentions < crate::scsi::MAX_ATTENTION_RETRIES {
                    attentions += 1;
                    continue;
                }
                return DriveStatus::NotReady;
            }
            if !sense.is_not_ready() {
                return DriveStatus::Unknown;
            }
            // SS-3 "2 3A 02": MEDIUM NOT PRESENT - TRAY OPEN.
            if (sense.asc, sense.ascq) == (0x3A, 0x02) {
                return DriveStatus::TrayOpen;
            }
            return match crate::scsi::not_ready_presence(sense.asc, sense.ascq) {
                crate::scsi::DiscPresence::Absent => DriveStatus::NoDisc,
                crate::scsi::DiscPresence::Present => DriveStatus::DiscPresent,
                crate::scsi::DiscPresence::Settling => DriveStatus::NotReady,
            };
        }
    }

    /// Name of the unlocker handling this drive: [`unlocked_by`](Self::unlocked_by),
    /// else [`claimed_by`](Self::claimed_by), else `"Unknown"`.
    pub fn platform_name(&self) -> &str {
        self.unlocked_by
            .or_else(|| self.claimed_by())
            .unwrap_or("Unknown")
    }

    /// The path the drive was opened by. After a reconnect the drive may have another one, and
    /// the system may give this one to another drive: list the drives before opening it again.
    pub fn device_path(&self) -> &str {
        &self.device_path
    }

    // Current mounted-disc profile from GET CONFIGURATION (Current Profile, bytes 6-7), a stock
    // MMC command that works before any unlock. `None` if the drive does not tell; only a Stop
    // is an error.
    fn current_profile(&mut self) -> Result<Option<u16>> {
        let cdb = [
            crate::scsi::SCSI_GET_CONFIGURATION,
            0x00, // RT=0: header carries the Current Profile
            0x00,
            0x00, // starting feature 0
            0x00,
            0x00,
            0x00,
            0x00,
            0x08, // allocation length = 8 (header only)
            0x00,
        ];
        let (mut faulted, mut attentions) = (false, 0);
        loop {
            let mut buf = [0u8; 8];
            let dir = crate::scsi::DataDirection::FromDevice;
            let e = match self.exec(&cdb, dir, &mut buf, 5_000) {
                Ok(r) => {
                    let profile = u16::from_be_bytes([buf[6], buf[7]]);
                    return Ok((r.bytes_transferred >= 8).then_some(profile));
                }
                Err(Error::Halted) => return Err(Error::Halted),
                Err(e) => e,
            };
            // #75: silence after a transport fault, then ask once more.
            if e.is_scsi_transport_failure() && !faulted {
                faulted = true;
                tracing::warn!(target: "freemkv::drive", phase = "current_profile", error = %e, "transport fault: settling with no commands, then asking once more");
                self.pause(WAIT_READY_DEAD_BUS_BUDGET)?;
                continue;
            }
            if e.scsi_sense().is_some_and(|s| s.is_unit_attention())
                && attentions < crate::scsi::MAX_ATTENTION_RETRIES
            {
                attentions += 1;
                continue;
            }
            tracing::warn!(target: "freemkv::drive", phase = "current_profile", error = %e, "the drive does not tell the disc type; going on as for a disc that is no DVD");
            // #75: silence again before the commands that follow.
            if e.is_scsi_transport_failure() {
                self.pause(WAIT_READY_DEAD_BUS_BUDGET)?;
            }
            return Ok(None);
        }
    }

    /// True when the mounted disc is a DVD (profile family `0x0010..=0x001F`,
    /// plus DVD+RW DL `0x002A` and DVD+R DL `0x002B`).
    pub(crate) fn disc_is_dvd(&mut self) -> Result<bool> {
        Ok(
            matches!(self.current_profile()?, Some(p) if (0x0010..=0x001F).contains(&p) || p == 0x002A || p == 0x002B),
        )
    }

    /// Initialize drive: drive-prep unlock and init. Optional; removes riplock, enables UHD
    /// reads and speed control. Runs for every disc, DVD included: drive features are
    /// disc-independent, and the AACS/CSS handshakes run later, gated on disc kind. A transport
    /// fault aborts init; other errors fall through to stock mode.
    ///
    /// An unlock or AACS session can be lost when the drive leaves the bus or reports a power-on.
    /// Unless shown to be kept, reads then fail with [`Error::DeviceNotFound`] until this has
    /// run again. The disc must then be scanned again.
    pub fn init(&mut self) -> Result<()> {
        let was_lost = self.setup != Setup::InPlace;
        if was_lost {
            self.forget_setup();
        }
        let r = self.init_drive(true);
        if r.is_err() && was_lost {
            self.setup = Setup::Lost;
        }
        // A scan follows, and reads the disc that is there now.
        self.untold_change = None;
        self.disc_read = false;
        r
    }

    // `may_repeat`: an unlock the drive lost during this run may be made once more.
    fn init_drive(&mut self, mut may_repeat: bool) -> Result<()> {
        let per_before = self.per_at_init;
        self.per_at_init = false;
        self.returned = false;
        self.session_events = self.power_events;
        // The disc may be another one: only this run's Volume ID counts.
        self.oem_vid = None;
        let t0 = std::time::Instant::now();
        tracing::info!(target: "freemkv::drive", phase = "init", "begin");
        // Drive-prep runs for EVERY disc, DVD INCLUDED — drive features are
        // disc-independent; AACS/CSS handshakes run LATER, gated on disc kind. A
        // transport fault aborts init (v1.1.0 invariant); other errors fall through.
        let drive_id = self.drive_id.clone();
        let faults_before = self.transport_faults;
        let (mut matched, mut unlock_res) = crate::unlock_bridge::run_features(self, &drive_id);
        // The drive left the bus and came back under the unlock, and no Volume ID shows that the
        // unlock outlived it (LD goes on after a fault on its last SET CD SPEED): once more.
        if may_repeat && self.returned && matches!(&unlock_res, Ok(Some(u)) if u.vid.is_none()) {
            may_repeat = false;
            self.returned = false;
            (matched, unlock_res) = crate::unlock_bridge::run_features(self, &drive_id);
        }
        // It left the bus again under the repeat, or under the one run that was left.
        let unproven = self.returned && matches!(&unlock_res, Ok(Some(u)) if u.vid.is_none());
        let unlock_faults = self.transport_faults - faults_before;
        // §2.3 reclassification: a Stop is `Halted` before any other result mapping, so
        // the refused CDBs it caused never read as a dead bus.
        self.check_token()?;
        // Power events counted up to here do not touch the unlock.
        let mut kept_until = self.power_events;
        let mut unlocked_now = matches!(unlock_res, Ok(Some(_)));
        let r: Result<()> = match unlock_res {
            Ok(Some(unlocked)) => {
                // Record which firmware unlocker ran, not the id-only lookup.
                self.unlocked_by = Some(matched);
                // Stash the OEM Volume ID (best-effort: a transient miss leaves
                // the drive unlocked with no VID). do_handshake_cert reads `oem_vid()`.
                if let Some(vid) = unlocked.vid {
                    self.oem_vid = Some(vid);
                }
                Ok(())
            }
            // No firmware unlocker claimed the drive — a stock/cert-only drive;
            // the AACS cert route runs later at the handshake phase.
            Ok(None) => {
                self.note_not_unlocked(None);
                Ok(())
            }
            Err(freemkv_unlock::UnlockError::Transport) => {
                self.unlocked_by = None;
                self.css_unlocked = false;
                // The faulting command and its real error were logged by the unlock adapter.
                tracing::warn!(
                    target: "freemkv::drive",
                    phase = "init",
                    unlocker = matched,
                    "firmware unlock aborted on a transport fault; the drive is not unlocked"
                );
                Err(crate::unlock_bridge::unlock_transport_error())
            }
            Err(e) => {
                self.note_not_unlocked(Some(&e));
                Ok(())
            }
        };
        // Max read speed and recovered-error reporting for any disc, best-effort. #75: not
        // after a transport fault during the unlock, even one the unlocker rode out: these
        // commands can wedge a just-faulted USB drive, and its defaults still read.
        if r.is_ok() && unlock_faults > 0 {
            tracing::warn!(
                target: "freemkv::drive",
                phase = "init",
                unlocker = matched,
                transport_faults = unlock_faults,
                skipped = "SET CD SPEED, MODE SELECT",
                "transport fault during the unlock: leaving the drive's speed and error-recovery defaults"
            );
        } else if r.is_ok() {
            let faults_before = self.transport_faults;
            self.set_speed(Self::SPEED_MAX_KBPS);
            // Ask the drive to REPORT recovered/marginal reads instead of silently
            // committing best-effort data as GOOD (the dirty-disc "passed-clean-but-
            // decodes-with-errors" trap). Best-effort: unsupported drives keep defaults.
            let mut was_on = None;
            if self.transport_faults == faults_before {
                was_on = self.select_recovered_error_reporting();
                // PER is still on from an earlier run: the drive kept its power until here.
                if per_before && was_on == Some(true) {
                    kept_until = self.power_events;
                }
            }
            if self.transport_faults == faults_before {
                // PER on proves nothing later if it is also the drive's default (PC = 10b); no
                // answer to that keeps the proof.
                self.per_at_init = self.reads_per_on() == Some(true)
                    && (was_on == Some(false)
                        || self.per_in(0x80 | MODE_PAGE_ERROR_RECOVERY) != Some(true));
            }
        }
        // A Stop that landed during one of the best-effort commands still ends this as `Halted`.
        let r = r.and_then(|()| self.check_token());
        // A power-on reported by the commands above is newer than the unlock.
        let lost = unlocked_now && (unproven || self.power_events != kept_until);
        if r.is_err() && lost {
            self.setup = Setup::Lost;
        }
        if r.is_ok() && lost {
            // #75: no second unlock on a bus that faulted in this run.
            let repeat = may_repeat && self.transport_faults == faults_before;
            tracing::warn!(
                target: "freemkv::drive",
                phase = "init_unlock_lost",
                unlocker = matched,
                repeat,
                "the drive lost its power after the unlock"
            );
            if repeat {
                self.forget_setup();
                let r = self.init_drive(false);
                if r.is_err() {
                    self.setup = Setup::Lost;
                }
                return r;
            }
            self.unlocked_by = None;
            self.css_unlocked = false;
            self.oem_vid = None;
            unlocked_now = false;
        }
        if r.is_ok() && self.setup != Setup::InPlace {
            // It was away meanwhile. An unlock this run made is new; an older one, or an AACS
            // session, is gone.
            if !unlocked_now {
                self.unlocked_by = None;
                self.css_unlocked = false;
                self.oem_vid = None;
            }
            self.bus_stage = crate::sector::bus_removal::BusStage::Passthrough;
            self.bus_gate = None;
            self.setup = Setup::InPlace;
        }
        tracing::info!(
            target: "freemkv::drive",
            phase = "init",
            ok = r.is_ok(),
            unlocker = self.unlocked_by.unwrap_or("none"),
            elapsed_ms = t0.elapsed().as_millis() as u64,
            "end"
        );
        r
    }

    // The unlock of this run did not happen: one of an earlier run no longer counts. A drive an
    // unlocker claims by identity then runs in stock mode, and the log says so.
    fn note_not_unlocked(&mut self, error: Option<&freemkv_unlock::UnlockError>) {
        self.unlocked_by = None;
        self.css_unlocked = false;
        if let Some(unlocker) = self.claimed_by() {
            tracing::warn!(
                target: "freemkv::drive",
                phase = "init_not_unlocked",
                unlocker,
                error = ?error,
                "the drive was not unlocked; it runs in stock mode"
            );
        }
    }

    /// No-op retained for API stability. Disc-speed calibration is now
    /// unlocker-specific and runs inside the unlocker's `unlock()` at `init()`
    /// (for every disc, including DVD), so there is nothing to do here — this
    /// only emits the begin/end trace span. Kept so existing callers and the
    /// `probe_disc_without_unlocker_is_ok_noop` test need not change.
    pub fn probe_disc(&mut self) -> Result<()> {
        let t0 = std::time::Instant::now();
        tracing::info!(target: "freemkv::drive", phase = "probe_disc", "begin");
        // Disc-speed calibration is unlocker-specific and now lives inside
        // the unlocker's `unlock()` (run at `init()`, for every disc including
        // DVD). Nothing to do here — no disc-type branch.
        tracing::info!(
            target: "freemkv::drive",
            phase = "probe_disc",
            elapsed_ms = t0.elapsed().as_millis() as u64,
            "end (calibration handled by unlocker at init)"
        );
        Ok(())
    }

    /// Query a specific GET CONFIGURATION feature by code.
    /// Returns the feature descriptor (without the 8-byte header), or None if the
    /// drive does not report that feature.
    pub fn get_config_feature(&mut self, feature_code: u16) -> Option<Vec<u8>> {
        let cdb = [
            crate::scsi::SCSI_GET_CONFIGURATION,
            0x02,
            (feature_code >> 8) as u8,
            feature_code as u8,
            0x00,
            0x00,
            0x00,
            0x01,
            0x00,
            0x00,
        ];
        let mut buf = vec![0u8; 256];
        let dir = crate::scsi::DataDirection::FromDevice;
        let r = self.exec(&cdb, dir, &mut buf, 5_000);
        let r = self.answered(r)?;
        crate::scsi::gc_feature_descriptor(&buf, r.bytes_transferred, feature_code)
            .map(<[u8]>::to_vec)
    }

    /// Read REPORT KEY RPC state (region playback control).
    pub fn report_key_rpc_state(&mut self) -> Option<Vec<u8>> {
        let cdb = [
            SCSI_REPORT_KEY,
            0x00,
            0x00,
            0x00,
            0x00,
            0x00,
            0x00,
            0x00,
            0x00,
            0x08,
            0x08,
            0x00,
        ];
        let mut buf = vec![0u8; 8];
        let dir = crate::scsi::DataDirection::FromDevice;
        let r = self.past_attentions(|d| d.exec(&cdb, dir, &mut buf, 5_000));
        let r = self.answered(r)?;
        let end = r.bytes_transferred.min(buf.len());
        if end > 0 {
            Some(buf[..end].to_vec())
        } else {
            None
        }
    }

    /// Read MODE SENSE page data.
    pub fn mode_sense_page(&mut self, page: u8) -> Option<Vec<u8>> {
        let cdb = [
            SCSI_MODE_SENSE,
            0x00,
            page,
            0x00,
            0x00,
            0x00,
            0x00,
            0x00,
            0xFC,
            0x00,
        ];
        let mut buf = vec![0u8; 252];
        let dir = crate::scsi::DataDirection::FromDevice;
        let r = self.past_attentions(|d| d.exec(&cdb, dir, &mut buf, 5_000));
        let r = self.answered(r)?;
        let end = r.bytes_transferred.min(buf.len());
        if end > 0 {
            Some(buf[..end].to_vec())
        } else {
            None
        }
    }

    /// Ask the drive to REPORT recovered/marginal reads instead of silently
    /// returning best-effort data as GOOD status. MODE SENSE the Read-Write
    /// Error Recovery page, flip `PER` (and `TB` on / `DTE` off so we still get
    /// the data), and MODE SELECT it back — preserving the drive's own retry
    /// count and other bits.
    ///
    /// Best-effort: a drive that doesn't support the page, or rejects the
    /// SELECT, simply keeps its default behaviour. Returns whether the page
    /// was successfully written.
    pub fn enable_recovered_error_reporting(&mut self) -> bool {
        self.select_recovered_error_reporting().is_some()
    }

    // `Some(whether PER was on before)` once the drive accepted the page.
    fn select_recovered_error_reporting(&mut self) -> Option<bool> {
        let Some(sense) = self.mode_sense_page(MODE_PAGE_ERROR_RECOVERY) else {
            tracing::debug!(target: "freemkv::drive", "MODE SENSE error-recovery page unavailable; leaving drive defaults");
            return None;
        };
        let Some(payload) = build_error_recovery_select_payload(&sense) else {
            tracing::debug!(target: "freemkv::drive", "error-recovery page malformed/short; leaving drive defaults");
            return None;
        };
        let was_on = sense[error_recovery_flags_at(&sense)?] & ERP_FLAG_PER != 0;
        // MODE SELECT(10): PF=1 (page format), parameter list length = payload.
        let len = payload.len() as u16;
        let cdb = [
            SCSI_MODE_SELECT,
            0x10, // PF=1, SP=0 (don't persist across power cycles)
            0x00,
            0x00,
            0x00,
            0x00,
            0x00,
            (len >> 8) as u8,
            len as u8,
            0x00,
        ];
        let mut buf = payload;
        match self.exec(&cdb, crate::scsi::DataDirection::ToDevice, &mut buf, 5_000) {
            Ok(_) => {
                tracing::info!(target: "freemkv::drive", phase = "error_recovery", "recovered-error reporting enabled (PER=1) — marginal reads will surface instead of committing silently");
                Some(was_on)
            }
            Err(e) => {
                self.keep_change_once_read(&e);
                tracing::debug!(target: "freemkv::drive", error = %e, "MODE SELECT error-recovery page rejected; leaving drive defaults");
                None
            }
        }
    }

    /// Read vendor-specific READ BUFFER data.
    pub fn read_buffer(&mut self, mode: u8, buffer_id: u8, length: u16) -> Option<Vec<u8>> {
        let cdb = crate::scsi::build_read_buffer(mode, buffer_id, 0, length as u32);
        let mut buf = vec![0u8; length as usize];
        let dir = crate::scsi::DataDirection::FromDevice;
        let r = self.past_attentions(|d| d.exec(&cdb, dir, &mut buf, 5_000));
        let r = self.answered(r)?;
        let end = r.bytes_transferred.min(buf.len());
        if end > 0 {
            Some(buf[..end].to_vec())
        } else {
            None
        }
    }

    /// Whether an unlocker unlocked this drive at `init()`.
    #[deprecated(note = "use unlocked_by().is_some()")]
    pub fn is_ready(&self) -> bool {
        self.unlocked_by.is_some()
    }

    /// Whether an unlocker claims this drive by identity.
    #[deprecated(note = "use claimed_by().is_some()")]
    pub fn has_unlocker(&self) -> bool {
        self.claimed_by().is_some()
    }

    /// Whether an unlocker claims this drive by identity.
    #[deprecated(note = "use claimed_by().is_some()")]
    pub fn is_unlocked(&self) -> bool {
        self.claimed_by().is_some()
    }

    /// Read sectors from the disc. Single-shot — no inline retries, no
    /// SCSI reset.
    ///
    /// `recovery=true` uses `crate::scsi::READ_RECOVERY_TIMEOUT_MS` (60 s, matches sg_dd) for
    /// the `freemkv_engine::recovery::patch` pass; `recovery=false` uses
    /// `crate::scsi::READ_TIMEOUT_MS` (10 s) for `freemkv_engine::recovery::copy`'s fast
    /// skip-forward sweep. Fails at once; orchestration handles retry policy: `DiscRead` when
    /// the drive could not read the sectors, and the transport's own error (`ScsiError` with
    /// status FFh, `IoError`, `DeviceNotFound`) when the bus or the drive is gone.
    pub fn read(&mut self, lba: u32, count: u16, buf: &mut [u8], recovery: bool) -> Result<usize> {
        // Bulk path: FUA off (the drive cache IS the streaming throughput).
        self.read_fua(lba, count, buf, recovery, false)
    }

    /// [`read`], but with an explicit Force Unit Access request: `fua = true`
    /// sets the READ(10) FUA bit so the drive re-fetches the medium instead of
    /// returning a cached copy — the Pass-N marginal-sector lever (see
    /// [`crate::sector::SectorSource::read_sectors_fua`]). The bulk sweep always
    /// passes `false`; only a per-sector recovery handler asks for FUA.
    ///
    /// [`read`]: Drive::read
    pub fn read_fua(
        &mut self,
        lba: u32,
        count: u16,
        buf: &mut [u8],
        recovery: bool,
        fua: bool,
    ) -> Result<usize> {
        let timeout_ms = if recovery {
            crate::scsi::READ_RECOVERY_TIMEOUT_MS
        } else {
            crate::scsi::READ_TIMEOUT_MS
        };
        // TRACE, not DEBUG: this fires on every read (hundreds of thousands per
        // rip). At DEBUG it floods a bug-report log and buries the real events.
        tracing::trace!(
            target: "freemkv::drive",
            lba,
            count,
            recovery,
            timeout_ms,
            "Drive::read enter"
        );

        // Cap each CDB to the transport's max data-in transfer: a single READ past the adapter
        // limit fails outright on some backends (Windows SPTI would report a transport failure).
        // A drive can come back during a command with a smaller limit: then split anew.
        let max_sectors = self.max_sectors();
        if u32::from(count) <= max_sectors {
            match self.read_one(lba, count, buf, timeout_ms, recovery, fua) {
                Err(e) if self.max_sectors() < u32::from(count) && !self.is_report(&e) => {}
                r => return r,
            }
        }

        // Large read: split into `max_sectors`-sized chunks, each a self-contained
        // READ(10). Any chunk error reports that chunk's LBA, not the base LBA.
        let count = count as u32;
        // Check the caller's buffer ONCE, up front: the chunk loop slices `buf` by
        // `count * 2048`, and without this an undersized buffer PANICKED out of the
        // public `read`/`read_fua` instead of returning `Err(DiscRead)` like the single-chunk path.
        if buf.len() < count as usize * 2048 {
            return Err(Error::DiscRead {
                sector: lba as u64,
                status: None,
                sense: None,
            });
        }
        // The whole range must be addressable: READ(10) carries a 32-bit LBA, so a
        // request crossing `u32::MAX` has no valid CDB. `lba + done` was unchecked —
        // a debug panic, or in release a wrap to a low LBA read and returned as requested.
        if lba.checked_add(count.saturating_sub(1)).is_none() {
            return Err(Error::DiscRead {
                sector: lba as u64,
                status: None,
                sense: None,
            });
        }
        let mut done: u32 = 0;
        let mut total: usize = 0;
        while done < count {
            let chunk = (count - done).min(self.max_sectors());
            let cur_lba = lba + done;
            let byte_off = done as usize * 2048;
            let byte_len = chunk as usize * 2048;
            let slice = &mut buf[byte_off..byte_off + byte_len];
            match self.read_one(cur_lba, chunk as u16, slice, timeout_ms, recovery, fua) {
                Ok(n) => {
                    total += n;
                    done += chunk;
                }
                Err(e) if self.max_sectors() < chunk && !self.is_report(&e) => {}
                Err(e) => return Err(e),
            }
        }
        Ok(total)
    }

    // The most sectors the transport takes in one command now.
    fn max_sectors(&self) -> u32 {
        (self.scsi.max_transfer_bytes() / 2048).max(1) as u32
    }

    // One blocking read of the block device, by `pread`: its result and errno. None is issued
    // after a Stop, and one that a Stop lands in ends as the Stop, whatever it read.
    #[cfg(target_os = "linux")]
    fn read_block(&mut self, pread: impl FnOnce() -> isize) -> Result<(isize, i32)> {
        self.check_token()?;
        let n = pread();
        let errno = std::io::Error::last_os_error().raw_os_error().unwrap_or(0);
        self.check_token()?;
        Ok((n, errno))
    }

    // Single READ(10) for up to `count` sectors at `lba`, timeout already
    // resolved by the caller. A failed or short read is `Err(DiscRead)` with
    // `sector = lba`; a transport failure is returned as it is.
    fn read_one(
        &mut self,
        lba: u32,
        count: u16,
        buf: &mut [u8],
        timeout_ms: u32,
        // `recovery` gates only the Linux block-device pread fallback below; on
        // other platforms it is intentionally unused.
        #[cfg_attr(not(target_os = "linux"), allow(unused_variables))] recovery: bool,
        // FUA (Force Unit Access): when set, byte-1 bit 0x08 forces the drive to
        // re-fetch the medium past its cache.
        fua: bool,
    ) -> Result<usize> {
        // FUA is OFF on the bulk path: forcing every READ(10) past the cache disabled
        // readahead on the sequential sweep and collapsed throughput ~10x (UHD → ~2
        // MB/s, DVD → ~0.5 MB/s). Set ONLY per marginal-sector re-read by FuaRetry (#55).
        let mut cdb = crate::scsi::build_read10_fua(lba, count);
        if !fua {
            cdb[1] = 0;
        }

        match self.exec(
            &cdb,
            crate::scsi::DataDirection::FromDevice,
            buf,
            timeout_ms,
        ) {
            Ok(result) if result.bytes_transferred == count as usize * 2048 => {
                Ok(result.bytes_transferred)
            }
            // GOOD status with a residual underrun is a SHORT transfer: `buf`'s tail
            // holds stale bytes, so fail (NonTrimmed, retried) rather than commit stale
            // data — and log it, so it isn't indistinguishable from a scratched disc.
            Ok(result) => {
                tracing::warn!(
                    target: "freemkv::drive",
                    lba,
                    count,
                    transferred = result.bytes_transferred,
                    expected = count as usize * 2048,
                    code = crate::error::E_DISC_READ,
                    "READ(10) returned GOOD status with a residual underrun; refusing the short transfer"
                );
                Err(Error::DiscRead {
                    sector: lba as u64,
                    status: None,
                    sense: None,
                })
            }
            Err(Error::Halted) => Err(Error::Halted),
            // No sector failed, so this must not pass for a bad one, which readers may blank.
            Err(e) if is_refused(&e) => {
                tracing::warn!(target: "freemkv::drive", lba, count, error = %e, "the system refused the READ");
                Err(Error::ScsiError {
                    opcode: crate::scsi::SCSI_READ_10,
                    status: crate::scsi::SCSI_STATUS_TRANSPORT_FAILURE,
                    sense: None,
                })
            }
            Err(e) => {
                let (status, sense) = extract_scsi_context(&e);
                tracing::warn!(
                    target: "freemkv::drive",
                    lba,
                    count,
                    inner_error = %e,
                    scsi_status = status,
                    "Drive::read failed"
                );

                // Preserve dead-bus / disconnected-drive faults (E4000/E5000/E1000)
                // rather than flattening them into E6000 ("disc may be dirty").
                if e.is_scsi_transport_failure() {
                    return Err(e);
                }

                // /dev/srN pread fallback, through sr_mod: it has recovered about half of the bad
                // sectors one SG_IO READ missed (BU40N, UHD disc, 2026-05-08). Not after the report
                // of a reset or a changed disc, nor while the drive is not ready: that stands.
                #[cfg(target_os = "linux")]
                if recovery
                    && !self.report_stands(&e)
                    && buf.len() >= count as usize * 2048
                    && let Some(fd) = self.block_fd()?
                {
                    let len = count as usize * 2048;
                    let offset = lba as i64 * 2048;
                    let (n, errno) = self.read_block(|| {
                        crate::scsi::linux::pread_uncached(fd, &mut buf[..len], offset)
                    })?;
                    if n == len as isize {
                        tracing::info!(
                            target: "freemkv::drive",
                            lba,
                            count,
                            bytes = len,
                            drive = ?self.block_node.as_ref().map(|n| n.path()),
                            "Drive::read recovered via the block device"
                        );
                        return Ok(len);
                    }
                    // Past the size the kernel has, which can be from before the disc was ready.
                    if n == 0 {
                        self.block_dev_stale = true;
                    }
                    tracing::debug!(
                        target: "freemkv::drive",
                        lba,
                        count,
                        pread_ret = n as i64,
                        errno,
                        drive = ?self.block_node.as_ref().map(|n| n.path()),
                        "the block device could not read it either"
                    );
                }

                Err(Error::DiscRead {
                    sector: lba as u64,
                    status: Some(status),
                    sense,
                })
            }
        }
    }

    /// Read the disc capacity in sectors (2048 bytes each).
    pub fn read_capacity(&mut self) -> Result<u32> {
        let cdb = [
            crate::scsi::SCSI_READ_CAPACITY,
            0x00,
            0x00,
            0x00,
            0x00,
            0x00,
            0x00,
            0x00,
            0x00,
            0x00,
        ];
        let mut buf = [0u8; 8];
        let result = self.exec(
            &cdb,
            crate::scsi::DataDirection::FromDevice,
            &mut buf,
            5_000,
        )?;
        decode_read_capacity(&buf, result.bytes_transferred)
    }

    /// SET CD SPEED "use the drive's maximum" sentinel (0xFFFF KB/s per MMC).
    pub const SPEED_MAX_KBPS: u16 = 0xFFFF;

    /// Ask for a read speed. Best-effort: an error is logged. A changed disc reported here is
    /// given by the next read.
    pub fn set_speed(&mut self, speed_kbs: u16) {
        // SET STREAMING first: DVD and BD drives honour it where they ignore SET CD SPEED.
        let (cdb, mut desc) = crate::scsi::build_set_streaming(speed_kbs);
        let dir = crate::scsi::DataDirection::ToDevice;
        let mut sent = self.scsi_execute(&cdb, dir, &mut desc, 5_000);
        // A changed disc answered in place of the command: send it again. Not after a power-on
        // report: `init` starts over on that one.
        if sent.as_ref().is_err_and(crate::scsi::reports_medium_change) {
            if let Err(e) = &sent {
                self.keep_change(e);
            }
            sent = self.scsi_execute(&cdb, dir, &mut desc, 5_000);
        }
        if let Err(e) = sent {
            if matches!(e, Error::Halted) {
                return;
            }
            self.keep_change(&e);
            tracing::warn!(target: "freemkv::drive", error = %e, "SET STREAMING not accepted");
            // #75: nothing more to a bus that just faulted.
            if e.is_scsi_transport_failure() {
                return;
            }
        }
        let cdb = crate::scsi::build_set_cd_speed(speed_kbs);
        let mut dummy = [0u8; 0];
        if let Err(e) = self.scsi_execute(&cdb, crate::scsi::DataDirection::None, &mut dummy, 5_000)
        {
            if matches!(e, Error::Halted) {
                return;
            }
            self.keep_change(&e);
            tracing::warn!(target: "freemkv::drive", error = %e, "SET CD SPEED failed");
        }
    }

    /// The read speed (KB/s) the drive reports for the loaded disc, via GET PERFORMANCE;
    /// `None` when unsupported. Logged once per scan so a drive that stays slow (DVD
    /// riplock) is visible.
    pub fn read_speed_kbs(&mut self) -> Option<u32> {
        let cdb = crate::scsi::build_get_performance();
        let mut buf = [0u8; 24];
        let dir = crate::scsi::DataDirection::FromDevice;
        let r = self.scsi_execute(&cdb, dir, &mut buf, 5_000);
        self.answered(r)?;
        crate::scsi::parse_get_performance(&buf)
    }

    /// Raise the read speed to the drive's maximum and return the speed it then reports. A bus
    /// that faults on the way gets its silence (#75) and is asked nothing more: `None`.
    pub(crate) fn raise_speed(&mut self) -> Result<Option<u32>> {
        let faults_before = self.transport_faults;
        self.set_speed(Self::SPEED_MAX_KBPS);
        let mut kbs = None;
        if self.transport_faults == faults_before {
            kbs = self.read_speed_kbs();
        }
        if self.transport_faults != faults_before {
            tracing::warn!(target: "freemkv::drive", phase = "raise_speed", "transport fault while setting the speed: settling with no commands");
            self.pause(WAIT_READY_DEAD_BUS_BUDGET)?;
        }
        // A scan follows, and reads the disc that is there now.
        self.untold_change = None;
        Ok(kbs)
    }

    /// Lock the tray so the disc cannot be ejected during a rip. After a Stop it
    /// sends nothing and leaves the tray unlocked. A changed disc reported here is given by the
    /// next read.
    pub fn lock_tray(&mut self) {
        // SS-5 MMC-6 Table 329: Persistent 0, Prevent 1 = "Prevent State shall be set (Locked)".
        let prevent = [
            SCSI_PREVENT_ALLOW_MEDIUM_REMOVAL,
            0x00,
            0x00,
            0x00,
            0x01,
            0x00,
        ];
        let mut buf = [0u8; 0];
        // Pre-check: a stopped op must not lock a tray it will never unlock.
        if self.is_halted() {
            return;
        }
        let r = self.past_attentions(|d| {
            let dir = crate::scsi::DataDirection::None;
            let r = d.exec(&prevent, dir, &mut buf, 5_000);
            if let Err(e) = &r {
                d.keep_change(e);
            }
            r
        });
        match r {
            Ok(_) | Err(Error::Halted) => {}
            Err(e) => {
                tracing::warn!(target: "freemkv::drive", error = %e, "PREVENT MEDIUM REMOVAL failed")
            }
        }
    }

    /// Unlock the tray so the user can manually eject the disc. A clean-up CDB: it is
    /// still sent after a Stop (§2.4), and Drop sends it again if the drive refused it.
    pub fn unlock_tray(&mut self) {
        // SS-5 MMC-6 Table 329: Persistent 0, Prevent 0 = "Prevent State shall be cleared (Unlocked)".
        let allow = [
            SCSI_PREVENT_ALLOW_MEDIUM_REMOVAL,
            0x00,
            0x00,
            0x00,
            0x00,
            0x00,
        ];
        let mut buf = [0u8; 0];
        let r = self.past_attentions(|d| {
            let dir = crate::scsi::DataDirection::None;
            d.exec_cleanup(&allow, dir, &mut buf, 5_000, CleanupCtx::Plain)
        });
        // Best-effort (the tray-unlock is advisory), but a failure is worth a warn!
        // rather than a silent `let _`: a stuck PREVENT lock is a real symptom the
        // operator otherwise never sees until the tray won't open.
        match r {
            Ok(_) | Err(Error::Halted) => {}
            Err(e) => {
                self.keep_change_once_read(&e);
                tracing::warn!(
                    target: "freemkv::drive",
                    phase = "unlock_tray",
                    error_code = e.code(),
                    "Failed to clear the medium-removal PREVENT lock; the tray may stay locked until the drive is power-cycled."
                )
            }
        }
    }

    /// Eject the disc tray. Unlocks first, then ejects.
    pub fn eject(&mut self) -> Result<()> {
        self.unlock_tray();
        // SS-6 MMC-6 Table 633: LoEj 1, Start 0 = "Eject the disc if permitted".
        let eject_cdb = allow::EJECT_CDB;
        let mut buf = [0u8; 0];
        self.past_attentions(|d| {
            let dir = crate::scsi::DataDirection::None;
            d.exec(&eject_cdb, dir, &mut buf, 30_000)
        })?;
        Ok(())
    }

    /// `DiscSession::finish(Finish::Eject)` (§2.4 row 2): the ALLOW, whoever locked the tray,
    /// then the eject. Both are clean-up CDBs, so a Stop never refuses them; the eject is the one
    /// START STOP UNIT a Stop still admits.
    pub(crate) fn finish_eject(&mut self) -> Result<()> {
        self.unlock_tray();
        // SS-6 MMC-6 Table 633: LoEj 1, Start 0 = "Eject the disc if permitted".
        let eject_cdb = allow::EJECT_CDB;
        let mut buf = [0u8; 0];
        self.past_attentions(|d| {
            let dir = crate::scsi::DataDirection::None;
            d.exec_cleanup(&eject_cdb, dir, &mut buf, 30_000, CleanupCtx::FinishEject)
        })?;
        Ok(())
    }

    // START STOP UNIT with START=1, LoEj=0 (never ejects). Halted and a transport failure
    // propagate; a rejected START just leaves wait_ready polling.
    fn start_unit(&mut self) -> Result<()> {
        // SS-6 MMC-6 Table 633: LoEj 0, Start 1 = "Start the disc and make ready for access".
        let start = [SCSI_START_STOP_UNIT, 0, 0, 0, 0x01, 0];
        let mut buf = [0u8; 0];
        match self.exec(&start, crate::scsi::DataDirection::None, &mut buf, 30_000) {
            Err(e) if matches!(e, Error::Halted) || e.is_scsi_transport_failure() => Err(e),
            Err(e) => {
                self.keep_change_once_read(&e);
                tracing::warn!(target: "freemkv::drive", phase = "wait_ready", error_code = e.code(), "START UNIT rejected");
                Ok(())
            }
            Ok(_) => Ok(()),
        }
    }

    /// Soft power-cycle the drive mechanism WITHOUT ejecting: spin the disc
    /// down (`START STOP UNIT`, START=0, **LOEJ=0**) then back up (START=1).
    /// This clears the BU40N/Initio fast-fail *wedge* state that a run of
    /// `HARDWARE_ERROR` reads leaves the drive in — the non-eject equivalent of
    /// the power-cycle our notes say the wedge needs. The disc stays loaded (the
    /// BU40N is slot-loading; we NEVER eject to recover — a hands-on eject is a
    /// failure for an unattended service). Validated live 2026-07-01: took the
    /// drive from failing-every-read back to reading at MB/s.
    pub fn spin_cycle(&mut self) -> Result<()> {
        let stop = [SCSI_START_STOP_UNIT, 0, 0, 0, 0x00, 0]; // START=0, LOEJ=0 → spin down
        let start = [SCSI_START_STOP_UNIT, 0, 0, 0, 0x01, 0]; // START=1, LOEJ=0 → spin up
        let mut buf = [0u8; 0];
        // `exec` + `pause`, not blind `thread::sleep`: this ~15 s wait runs from the
        // recovery path, exactly when Stop is likely pressed. A half-finished spin
        // cycle is fine — the next command spins the drive back up.
        self.exec(&stop, crate::scsi::DataDirection::None, &mut buf, 30_000)?;
        self.pause(Duration::from_secs(SPIN_DOWN_IDLE_SECS))?;
        self.exec(&start, crate::scsi::DataDirection::None, &mut buf, 30_000)?;
        self.pause(Duration::from_secs(SPIN_UP_SETTLE_SECS))?;
        Ok(())
    }

    pub fn scsi_execute(
        &mut self,
        cdb: &[u8],
        direction: crate::scsi::DataDirection,
        buf: &mut [u8],
        timeout_ms: u32,
    ) -> Result<crate::scsi::ScsiResult> {
        self.exec(cdb, direction, buf, timeout_ms)
    }
}

impl Drop for Drive {
    fn drop(&mut self) {
        self.cleanup();
        // SgIoTransport::drop() runs next, calling libc::close(fd)
        #[cfg(target_os = "linux")]
        if let Some(fd) = self.block_dev_fd.take() {
            crate::scsi::linux::close_block_fd(fd);
        }
    }
}

// The block node of the drive opened as `opened`: an `srN` is one itself, and sysfs names the
// one behind an `sgN`.
#[cfg(target_os = "linux")]
fn block_node_for(opened: &Path, sys: &Path) -> Option<std::path::PathBuf> {
    let name = opened.file_name()?.to_str()?;
    let is_sr = name
        .strip_prefix("sr")
        .is_some_and(|n| !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit()));
    if is_sr {
        return Some(opened.to_path_buf());
    }
    if !name.starts_with("sg") {
        return None;
    }
    let dir = sys
        .join("class/scsi_generic")
        .join(name)
        .join("device/block");
    let block = std::fs::read_dir(dir).ok()?.flatten().next()?.file_name();
    Some(Path::new("/dev").join(block))
}

// Not ready, so no sector failed: the kernel would wait for the disc and take the report of a
// changed one. 04/3E is what a drive in its fast-fail state says of a bad sector.
#[cfg(target_os = "linux")]
fn is_loading(e: &Error) -> bool {
    e.scsi_sense()
        .is_some_and(|s| s.is_not_ready() && (s.asc, s.ascq) != (0x04, 0x3E))
}

// Each last close of a node makes the kernel send ALLOW to its drive, which can undo a tray lock
// another program set: another drive's node is not opened at all, and is told of once.
#[cfg(target_os = "linux")]
fn warn_other_drive(sg_path: &Path, block_path: &str) {
    static WARNED: std::sync::Once = std::sync::Once::new();
    WARNED.call_once(|| {
        tracing::warn!(
            target: "freemkv::drive",
            sg = %sg_path.display(),
            block_path,
            "the block node by that name is another drive's; no block fallback"
        );
    });
}

// Open the block device of the drive at `sg_path` (its sg or sr node) for read, no O_DIRECT.
// None on any error ("no fallback available").
#[cfg(target_os = "linux")]
fn open_block_device_for_sg(sg_path: &Path) -> Option<std::os::unix::io::RawFd> {
    let block_node = block_node_for(sg_path, Path::new("/sys"))?;
    let block_path = block_node.to_str()?;
    if !crate::scsi::linux::names_same_drive(sg_path, &block_node) {
        warn_other_drive(sg_path, block_path);
        return None;
    }

    let fd = crate::scsi::linux::open_block_ro(block_path);
    if fd < 0 {
        tracing::debug!(
            target: "freemkv::drive",
            sg = %sg_path.display(),
            block_path,
            errno = std::io::Error::last_os_error().raw_os_error().unwrap_or(0),
            "Failed to open block device for fallback; the next recovery read tries again"
        );
        None
    } else if !crate::scsi::linux::is_same_drive(sg_path, fd) {
        // The name went to another drive between the look and the open.
        crate::scsi::linux::close_block_fd(fd);
        warn_other_drive(sg_path, block_path);
        None
    } else {
        tracing::info!(
            target: "freemkv::drive",
            sg = %sg_path.display(),
            block_path,
            fd,
            "Opened /dev/sr* as recovery fallback for failed SCSI reads"
        );
        Some(fd)
    }
}

// `capacity_sectors` stays at its default 0: key acquisition tells a drive from an image file
// by it (`keys::evidence::fatal_read_of`), so a dead bus is never taken for an unreadable unit.
impl SectorSource for Drive {
    fn read_sectors(
        &mut self,
        lba: u32,
        count: u16,
        buf: &mut [u8],
        recovery: bool,
    ) -> Result<usize> {
        let n = self.read(lba, count, buf, recovery)?;
        self.remove_bus_encryption(lba, &mut buf[..n])?;
        Ok(n)
    }

    fn read_sectors_fua(
        &mut self,
        lba: u32,
        count: u16,
        buf: &mut [u8],
        recovery: bool,
        fua: bool,
    ) -> Result<usize> {
        let n = self.read_fua(lba, count, buf, recovery, fua)?;
        self.remove_bus_encryption(lba, &mut buf[..n])?;
        Ok(n)
    }

    fn set_speed(&mut self, kbs: u16) {
        Drive::set_speed(self, kbs);
    }

    // Only a host-key stage leaves sectors bus-encrypted; firmware de-busses at the drive.
    fn unmapped_stream_files(&self) -> &[crate::sector::bus_removal::UnmappedStreamFile] {
        match (&self.bus_stage, &self.bus_gate) {
            (crate::sector::bus_removal::BusStage::AacsHostKey(_), Some(g)) => g.map().unmapped(),
            _ => &[],
        }
    }
}

/// Find an optical drive on this system and open it, **preferring a drive
/// that currently has media**.
///
/// Opens each candidate in enumeration order and returns the first reporting
/// [`DriveStatus::DiscPresent`] via [`Drive::drive_status`]; falls back to the first drive that
/// opened if none report a disc. Only one drive is held open at a time. For
/// just listing drives without opening, use `scsi::list_drives()` instead.
pub fn find_drive() -> Option<Drive> {
    autodetect(None).ok()
}

/// [`find_drive`] under an op token, saying why no drive opened: `Halted` after a Stop, else
/// the first drive's open error, else `DeviceNotFound` with an empty path.
pub(crate) fn autodetect(halt: Option<&Halt>) -> Result<Drive> {
    // Before the listing: on Windows it sends commands to each drive.
    if let Some(h) = halt {
        h.check()?;
    }
    let paths = crate::scsi::list_drives().into_iter().map(|info| info.path);
    autodetect_from(paths, halt, |path| match halt {
        Some(h) => Drive::open_with(std::path::Path::new(path), h),
        None => Drive::open(std::path::Path::new(path)),
    })
}

// `autodetect` over given paths and a given open, for tests.
fn autodetect_from(
    paths: impl IntoIterator<Item = String>,
    halt: Option<&Halt>,
    open: impl Fn(&str) -> Result<Drive>,
) -> Result<Drive> {
    let mut first_err: Option<Error> = None;
    let found = select_drive_with_media(paths, |path| {
        if halt.is_some_and(Halt::is_cancelled) {
            return None;
        }
        match open(path) {
            Ok(drive) if drive.drive_id.is_optical() => Some(drive),
            Ok(mut drive) => {
                tracing::debug!(
                    target: "freemkv::drive",
                    path,
                    "skipping non-optical SCSI device during drive selection"
                );
                // No tray to release: Drop must not send ALLOW to a disk or tape.
                drive.tray_released = true;
                None
            }
            Err(error) => {
                tracing::warn!(
                    target: "freemkv::drive",
                    path,
                    error = %error,
                    "drive open failed during autodetection"
                );
                // A node that is gone is no drive: the caller's "no drive" case has no path.
                if !matches!(error, Error::DeviceNotFound { .. }) {
                    first_err.get_or_insert(error);
                }
                None
            }
        }
    });
    if let Some(h) = halt {
        h.check()?;
    }
    found.ok_or_else(|| {
        first_err.unwrap_or(Error::DeviceNotFound {
            path: String::new(),
        })
    })
}

// Prefer a drive with media, else the first that opened. Only one drive is open
// at a time (macOS allows one live handle): the fallback is released before the
// next open and reopened by path. Split from find_drive for unit tests.
fn select_drive_with_media<P>(
    candidates: impl IntoIterator<Item = P>,
    mut open: impl FnMut(&P) -> Option<Drive>,
) -> Option<Drive> {
    let mut fallback: Option<(P, Option<Drive>)> = None;
    for path in candidates {
        if let Some((_, held)) = fallback.as_mut() {
            *held = None;
        }
        let Some(mut drive) = open(&path) else {
            continue;
        };
        if drive.drive_status() == DriveStatus::DiscPresent {
            return Some(drive);
        }
        if fallback.is_none() {
            fallback = Some((path, Some(drive)));
        }
    }
    match fallback {
        Some((_, Some(drive))) => Some(drive),
        // Accepted edge: if the reopen fails (e.g. another process took the
        // device in the gap) there is no drive to return.
        Some((path, None)) => open(&path),
        None => None,
    }
}

// Where the flags byte of the Error Recovery page lies in a MODE SENSE(10) answer. None if the
// answer is too short or is not that page.
fn error_recovery_flags_at(sense: &[u8]) -> Option<usize> {
    // SPC-4 §7.5.5: the mode parameter list is Mode Data Length + 2 bytes; the
    // transfer count may over-report (ignored residue) and pad with zeros.
    let mode_data_len = usize::from(u16::from_be_bytes([*sense.first()?, *sense.get(1)?]));
    let sense = &sense[..sense.len().min(mode_data_len + 2)];
    if sense.len() < MODE10_HEADER_LEN {
        return None;
    }
    let block_desc_len = u16::from_be_bytes([sense[6], sense[7]]) as usize;
    let page_off = MODE10_HEADER_LEN.checked_add(block_desc_len)?;
    // Need page byte 0 (code), byte 1 (length), byte 2 (flags).
    if page_off.checked_add(3)? > sense.len() {
        return None;
    }
    (sense[page_off] & 0x3F == MODE_PAGE_ERROR_RECOVERY).then_some(page_off + 2)
}

// MODE SENSE(10) Error Recovery page -> MODE SELECT(10) payload enabling
// recovered-error reporting (PER/TB set, DTE/PS cleared), other bits kept.
// None if too short or not the error-recovery page.
fn build_error_recovery_select_payload(sense: &[u8]) -> Option<Vec<u8>> {
    let flags = error_recovery_flags_at(sense)?;
    let mode_data_len = usize::from(u16::from_be_bytes([sense[0], sense[1]]));
    let mut payload = sense[..sense.len().min(mode_data_len + 2)].to_vec();
    // Header: mode-data-length is reserved on SELECT — zero it.
    payload[0] = 0;
    payload[1] = 0;
    // Page byte 0: clear PS (SENSE-only).
    payload[flags - 2] &= !MODE_PAGE_PS_BIT;
    // Flags byte: PER on, TB on, DTE off. Retry count (next byte) untouched.
    payload[flags] |= ERP_FLAG_PER | ERP_FLAG_TB;
    payload[flags] &= !ERP_FLAG_DTE;
    Some(payload)
}

// Decode a READ CAPACITY(10) response into a sector count. A short transfer
// (<4 bytes, would decode a bogus 1-sector disc) is DiscCapacityMalformed;
// the 0xFFFF_FFFF sentinel (last_lba+1 overflows u32) is DiscCapacityOverflow.
pub(crate) fn decode_read_capacity(buf: &[u8; 8], bytes_transferred: usize) -> Result<u32> {
    if bytes_transferred < 4 {
        return Err(Error::DiscCapacityMalformed);
    }
    let last_lba = u32::from_be_bytes([buf[0], buf[1], buf[2], buf[3]]);
    last_lba.checked_add(1).ok_or(Error::DiscCapacityOverflow)
}

// Consecutive MEDIUM NOT PRESENT (3Ah) TURs, with no 04/01 seen, after which
// wait_ready reports the empty drive (~5 s of polling).
const WAIT_READY_MAX_EMPTY_POLLS: u32 = 10;

// How long wait_ready leaves a bus alone after a transport-class TUR failure before
// its one re-check.
const WAIT_READY_DEAD_BUS_BUDGET: Duration = Duration::from_secs(5);

// Absolute wait_ready ceiling: a drive cycling fresh answers can't re-arm the window forever.
const WAIT_READY_CEILING: Duration = Duration::from_secs(600);

/// `wait_ready`'s durations (§2.11, T3/T5/T6), parameters so tests run in ms.
#[derive(Debug, Clone, Copy)]
pub(crate) struct WaitReadyTiming {
    /// The wait between two TEST UNIT READYs.
    pub poll: Duration,
    /// T6: give up after this long with no progress.
    pub window: Duration,
    /// T5: the silence after a transport failure before the one re-check.
    pub dead_bus: Duration,
    /// Absolute cap on the whole wait, however the drive's answers vary.
    pub ceiling: Duration,
}

impl WaitReadyTiming {
    /// 500 ms polls, 60 s without progress (user: "60s"), the 5 s dead-bus budget.
    pub(crate) const PRODUCTION: Self = Self {
        poll: Duration::from_millis(500),
        window: Duration::from_secs(60),
        dead_bus: WAIT_READY_DEAD_BUS_BUDGET,
        ceiling: WAIT_READY_CEILING,
    };
}

// READ-class opcodes: their data is checked against the token again on completion
// (§2.2), so a READ that finishes after a Stop is discarded, never returned as good.
fn is_read_class(cdb: &[u8]) -> bool {
    use crate::scsi::{SCSI_READ_10, SCSI_READ_12, SCSI_READ_16, SCSI_READ_CD, SCSI_READ_CD_MSF};
    matches!(
        cdb.first(),
        Some(&(SCSI_READ_10 | SCSI_READ_12 | SCSI_READ_16 | SCSI_READ_CD | SCSI_READ_CD_MSF))
    )
}

#[cfg(test)]
#[path = "mod_halt_tests.rs"]
mod halt_tests;

#[cfg(test)]
#[path = "mod_command_tests.rs"]
mod command_tests;
