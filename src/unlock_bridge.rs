//! How a drive is opened: by its firmware (`freemkv-unlock`), or by the standard login of the
//! mounted disc (`aacs::login`, `css::login`). One adapter sends the commands of all three over a
//! [`Drive`](crate::drive::Drive). The routes are named only here: a new one must be added to
//! `firmware_unlockers` or `DISC_LOGINS`.

use crate::disc::BusRoute;
use ::aacs::login as aacs;
use ::css::login as css;
use ::drive::{Unlock, UnlockOutcome};
use freemkv_unlock as fu;

/// Sets up a drive: unlocks it where its firmware has to be, freemkv before LD, and removes the
/// limit on its read speed. See [`Drive::init`](crate::Drive::init).
pub fn init_drive(drive: &mut crate::Drive) -> crate::Result<()> {
    Ok(drive.init(&mut run_features)?)
}

/// Map libfreemkv's drive identity to the unlock contract's `DriveId`.
fn to_fu_drive_id(drive_id: &crate::DriveId) -> fu::DriveId {
    fu::DriveId {
        vendor_id: drive_id.vendor_id.clone(),
        product_id: drive_id.product_id.clone(),
        product_revision: drive_id.product_revision.clone(),
        vendor_specific: drive_id.vendor_specific.clone(),
        firmware_date: drive_id.firmware_date.clone(),
    }
}

/// Name of the first firmware unlocker, in dispatch order, that claims the drive with this
/// identity ([`Drive::drive_id`](crate::Drive::drive_id)), or `None`. A pure lookup: no command
/// is sent.
pub fn claimed_by(drive_id: &crate::DriveId) -> Option<&'static str> {
    let id = to_fu_drive_id(drive_id);
    firmware_unlockers()
        .into_iter()
        .find(|u| u.claims(&id))
        .map(|u| u.name())
}

/// The transport of the unlockers and logins over a [`Drive`](crate::drive::Drive) (stop design
/// §2.3): every CDB goes through the Drive's token, so after a Stop the unlocker sees
/// a dead bus (status 0xFF, no sense) and aborts through its transport-fault path.
pub(crate) struct ScsiAdapter<'a> {
    drive: &'a mut crate::drive::Drive,
    /// Open critical spans: while > 0 CDBs run even after a cancel (§2.4 row 4).
    critical: u32,
}

impl<'a> ScsiAdapter<'a> {
    pub(crate) fn new(drive: &'a mut crate::drive::Drive) -> Self {
        ScsiAdapter { drive, critical: 0 }
    }

    fn send(
        &mut self,
        cdb: &[u8],
        dir: crate::scsi::DataDirection,
        data: &mut [u8],
        timeout_ms: u32,
    ) -> Answer {
        let r = if self.critical > 0 {
            self.drive.exec_uncancellable(cdb, dir, data, timeout_ms)
        } else {
            self.drive.exec(cdb, dir, data, timeout_ms)
        };
        answer(cdb, r)
    }

    fn send_cleanup(
        &mut self,
        cdb: &[u8],
        dir: crate::scsi::DataDirection,
        data: &mut [u8],
        timeout_ms: u32,
    ) -> Answer {
        let ctx = if self.critical > 0 {
            ::drive::CleanupCtx::Critical
        } else {
            ::drive::CleanupCtx::Plain
        };
        let r = self.drive.exec_cleanup(cdb, dir, data, timeout_ms, ctx);
        answer(cdb, r)
    }

    fn wait(&mut self, d: std::time::Duration) -> std::result::Result<(), NoAnswer> {
        self.drive.pause(d).map_err(|_| refused())
    }
}

// A command without an answer, in the shape all three transports share: status and raw sense.
type NoAnswer = (u8, Option<[u8; 32]>);
type Answer = std::result::Result<crate::scsi::ScsiResult, NoAnswer>;

// A Stop refusal: the dead-bus shape every unlocker already aborts on.
fn refused() -> NoAnswer {
    (crate::scsi::SCSI_STATUS_TRANSPORT_FAILURE, None)
}

fn to_lib_dir(dir: fu::scsi::DataDirection) -> crate::scsi::DataDirection {
    match dir {
        fu::scsi::DataDirection::None => crate::scsi::DataDirection::None,
        fu::scsi::DataDirection::FromDevice => crate::scsi::DataDirection::FromDevice,
        fu::scsi::DataDirection::ToDevice => crate::scsi::DataDirection::ToDevice,
    }
}

// The drive's result → an unlocker's. `Halted` is a refusal (0xFF). A fault the
// unlocker will read as a dead bus is logged here, the only place its real cause is known.
fn answer(cdb: &[u8], r: ::drive::Result<crate::scsi::ScsiResult>) -> Answer {
    use ::drive::Error;
    match r {
        Ok(r) => Ok(r),
        Err(Error::Halted) => Err(refused()),
        // Transport Err covers both real faults and a normal CHECK CONDITION
        // status; preserve status+sense so AACS's wedge guard and diagnosis can
        // tell a cert rejection from a dead bus (sense_key@2, asc@12, ascq@13).
        Err(e) => {
            // ScsiError/DiscRead carry real status+sense via extract_scsi_context;
            // any other variant is a non-SCSI transport/IO fault (dead bus, not a
            // drive rejection) — surface transport-failure status so unlock bails.
            let (status, sense) = match &e {
                Error::ScsiError { .. } | Error::DiscRead { .. } => {
                    ::drive::extract_scsi_context(&e)
                }
                // The system refused this one command; the drive and its bus are fine.
                Error::DevicePermission { .. } => {
                    tracing::warn!(
                        target: "freemkv::unlock",
                        opcode = cdb.first().copied().unwrap_or(0),
                        error = %e,
                        "the system does not permit this unlocker command"
                    );
                    (crate::scsi::SCSI_STATUS_CHECK_CONDITION, None)
                }
                _ => (crate::scsi::SCSI_STATUS_TRANSPORT_FAILURE, None),
            };
            if status == crate::scsi::SCSI_STATUS_TRANSPORT_FAILURE && sense.is_none() {
                tracing::warn!(
                    target: "freemkv::unlock",
                    opcode = cdb.first().copied().unwrap_or(0),
                    error = %e,
                    "unlocker command failed at the transport"
                );
            }
            let sense_buf = sense.map(|s| {
                let mut b = [0u8; 32];
                b[2] = s.sense_key & 0x0F;
                b[12] = s.asc;
                b[13] = s.ascq;
                b
            });
            Err((status, sense_buf))
        }
    }
}

fn to_fu_result(r: Answer) -> fu::scsi::Result<fu::scsi::ScsiResult> {
    r.map(|r| fu::scsi::ScsiResult {
        status: r.status,
        bytes_transferred: r.bytes_transferred,
        sense: r.sense,
    })
    .map_err(to_fu_error)
}

fn to_fu_error((status, sense): NoAnswer) -> fu::scsi::ScsiError {
    fu::scsi::ScsiError { status, sense }
}

impl fu::scsi::ScsiTransport for ScsiAdapter<'_> {
    fn execute(
        &mut self,
        cdb: &[u8],
        dir: fu::scsi::DataDirection,
        data: &mut [u8],
        timeout_ms: u32,
    ) -> fu::scsi::Result<fu::scsi::ScsiResult> {
        to_fu_result(self.send(cdb, to_lib_dir(dir), data, timeout_ms))
    }

    fn pause(&mut self, d: std::time::Duration) -> fu::scsi::Result<()> {
        self.wait(d).map_err(to_fu_error)
    }

    fn begin_critical(&mut self) -> fu::scsi::Result<()> {
        if self.drive.is_halted() {
            return Err(to_fu_error(refused()));
        }
        self.critical += 1;
        Ok(())
    }

    fn end_critical(&mut self) {
        self.critical = self.critical.saturating_sub(1);
    }
}

impl aacs::ScsiTransport for ScsiAdapter<'_> {
    fn execute(
        &mut self,
        cdb: &[u8],
        dir: aacs::DataDirection,
        data: &mut [u8],
        timeout_ms: u32,
    ) -> std::result::Result<aacs::ScsiResult, aacs::ScsiError> {
        to_aacs_result(self.send(cdb, from_aacs_dir(dir), data, timeout_ms))
    }

    fn pause(&mut self, d: std::time::Duration) -> std::result::Result<(), aacs::ScsiError> {
        self.wait(d).map_err(to_aacs_error)
    }

    fn execute_cleanup(
        &mut self,
        cdb: &[u8],
        dir: aacs::DataDirection,
        data: &mut [u8],
        timeout_ms: u32,
    ) -> std::result::Result<aacs::ScsiResult, aacs::ScsiError> {
        to_aacs_result(self.send_cleanup(cdb, from_aacs_dir(dir), data, timeout_ms))
    }
}

fn from_aacs_dir(dir: aacs::DataDirection) -> crate::scsi::DataDirection {
    match dir {
        aacs::DataDirection::FromDevice => crate::scsi::DataDirection::FromDevice,
        aacs::DataDirection::ToDevice => crate::scsi::DataDirection::ToDevice,
    }
}

fn to_aacs_result(r: Answer) -> std::result::Result<aacs::ScsiResult, aacs::ScsiError> {
    r.map(|r| aacs::ScsiResult {
        status: r.status,
        bytes_transferred: r.bytes_transferred,
        sense: r.sense,
    })
    .map_err(to_aacs_error)
}

fn to_aacs_error((status, sense): NoAnswer) -> aacs::ScsiError {
    aacs::ScsiError { status, sense }
}

impl css::ScsiTransport for ScsiAdapter<'_> {
    fn execute(
        &mut self,
        cdb: &[u8],
        dir: css::DataDirection,
        data: &mut [u8],
        timeout_ms: u32,
    ) -> std::result::Result<css::ScsiResult, css::ScsiError> {
        to_css_result(self.send(cdb, from_css_dir(dir), data, timeout_ms))
    }

    fn execute_cleanup(
        &mut self,
        cdb: &[u8],
        dir: css::DataDirection,
        data: &mut [u8],
        timeout_ms: u32,
    ) -> std::result::Result<css::ScsiResult, css::ScsiError> {
        to_css_result(self.send_cleanup(cdb, from_css_dir(dir), data, timeout_ms))
    }
}

fn from_css_dir(dir: css::DataDirection) -> crate::scsi::DataDirection {
    match dir {
        css::DataDirection::FromDevice => crate::scsi::DataDirection::FromDevice,
        css::DataDirection::ToDevice => crate::scsi::DataDirection::ToDevice,
    }
}

fn to_css_result(r: Answer) -> std::result::Result<css::ScsiResult, css::ScsiError> {
    r.map(|r| css::ScsiResult {
        status: r.status,
        bytes_transferred: r.bytes_transferred,
        sense: r.sense,
    })
    .map_err(|(status, sense)| css::ScsiError { status, sense })
}

// The one Error for an unlocker's `Transport` (bus fault). `Drive::init` and the scan's CSS
// step abort with it; the AACS step keeps it as its handshake failure, for a key source may
// still open the disc.
pub(crate) fn unlock_transport_error() -> crate::error::Error {
    crate::error::Error::transport(0)
}

/// Drive-prep: run the FIRMWARE unlockers (freemkv, including Pioneer runtime / LD) in order,
/// stopping at the first that claims the drive. They key off the drive rather than the disc, so
/// `kind` is `Unknown`. Each removes bus encryption at the drive and reads the OEM Volume
/// ID best-effort.
pub(crate) fn run_features(drive: &mut crate::drive::Drive) -> Unlock {
    let drive_id = drive.drive_id.clone();
    let id = to_fu_drive_id(&drive_id);
    let ctx = fu::UnlockCtx::new(&id, fu::DiscKind::Unknown);
    let mut adapter = ScsiAdapter::new(drive);
    for u in &firmware_unlockers() {
        let outcome = match u.unlock(&mut adapter, &ctx) {
            Ok(None) => continue, // not this one's drive
            Ok(Some(unlocked)) => UnlockOutcome::Unlocked { vid: unlocked.vid },
            Err(fu::UnlockError::Transport) => UnlockOutcome::NoAnswer,
            Err(e) => UnlockOutcome::NotUnlocked {
                claimed_by: claimed_by(&drive_id),
                error: Some(Box::new(e)),
            },
        };
        // No further unlocker is tried after one that failed.
        return Unlock {
            by: u.name(),
            outcome,
        };
    }
    Unlock {
        by: "",
        outcome: UnlockOutcome::NotUnlocked {
            claimed_by: claimed_by(&drive_id),
            error: None,
        },
    }
}

/// The FIRMWARE/drive unlockers, in dispatch order. These key off the DRIVE and
/// remove bus encryption AT THE DRIVE, so a VID from one of them means the drive
/// is already unlocked (see `is_drive_unlocker`). Single constructor so both the
/// dispatch and the name/classification helpers share one source of truth.
fn firmware_unlockers() -> Vec<Box<dyn fu::Unlocker>> {
    vec![
        Box::new(fu::FreemkvUnlocker::new()),
        Box::new(fu::LdUnlocker::new()),
    ]
}

// The AACS host-certificate login. A unit test's trusts the synthetic authority instead of
// the real one, whose private key no test can have.
#[cfg(not(test))]
fn aacs_login() -> aacs::Login {
    aacs::Login::new()
}
#[cfg(test)]
fn aacs_login() -> aacs::Login {
    aacs::test_util::login()
}

/// The AACS cert route: the host-certificate login with certificates from `supply`, which is
/// asked only while the drive is closed. The caller has established that the disc is AACS.
pub(crate) fn run_cert_route(
    drive: &mut crate::drive::Drive,
    supply: &mut dyn aacs::HostCertSupply,
) -> std::result::Result<aacs::Unlocked, aacs::CertRouteFailure> {
    aacs_login().unlock_from(&mut ScsiAdapter::new(drive), supply)
}

/// The Pre-recorded Media Serial Number, in a login of its own with certificates from `supply`.
pub(crate) fn read_media_serial(
    drive: &mut crate::drive::Drive,
    supply: &mut dyn aacs::HostCertSupply,
) -> std::result::Result<Option<[u8; 16]>, aacs::CertRouteFailure> {
    aacs_login().read_media_serial(&mut ScsiAdapter::new(drive), supply)
}

/// The CSS login, which opens the scrambled sectors of a DVD. `Ok(false)`: no DVD, or the drive
/// refused. It gives no key.
pub(crate) fn run_css_login(
    drive: &mut crate::drive::Drive,
) -> std::result::Result<bool, css::Error> {
    css::unlock(&mut ScsiAdapter::new(drive))
}

// The logins of a disc, by the name an app shows, each with the bus route it provides.
const DISC_LOGINS: [(&str, BusRoute); 2] =
    [("AACS", BusRoute::HostCert), ("DVD", BusRoute::CssAuth)];

/// Whether `name` (a matched unlocker's `.name()`) is a firmware/drive unlocker,
/// i.e. one whose success means bus encryption is already removed at the drive.
/// Derived from the real unlocker set, never a hardcoded name list.
///
/// Test-only: no production path classifies a `matched` name here —
/// the AACS cert handshake credits bus removal via its `read_data_key`, and a
/// genuine firmware drive-unlock is surfaced by the OEM-VID short-circuit. Retained
/// so the disjointness invariant stays under test.
#[cfg(test)]
pub(crate) fn is_drive_unlocker(name: &str) -> bool {
    firmware_unlockers().iter().any(|u| u.name() == name)
}

// Every registered unlocker's name and the bus route it provides, in dispatch
// order (firmware set, then disc set).
pub(crate) fn unlocker_routes() -> Vec<(&'static str, BusRoute)> {
    let firmware = firmware_unlockers()
        .into_iter()
        .map(|u| (u.name(), BusRoute::Firmware(u.name())));
    firmware.chain(DISC_LOGINS).collect()
}

#[cfg(test)]
#[path = "unlock_bridge_tests.rs"]
mod tests;
