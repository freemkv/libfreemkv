//! FreeBSD SCSI transport: CAM pass-through, one `/dev/passN` node per drive, through libcam.
//!
//! The C shim (`freebsd_shim.c`) holds what needs the CAM headers, and `cam.rs` what can be
//! decided without the system. `/dev/cdN` is accepted too and mapped to its pass node by asking
//! every pass node for its cd(4) instance, so `/dev/xpt0` is never opened.
//!
//! Opening a pass node sends the drive nothing and does not take it from others: cd(4) and other
//! programs can use it meanwhile. CAM repeats nothing for a command sent this way, and a
//! command's own time limit ends it. As on macOS, a fault closes the handle, and the next
//! command looks for the drive again; `reopen` decides which drive is the same one.

use super::cam::{self, Info, Outcome, Reply};
use super::reopen::{ReopenTarget, SeenDrive, reopen_budget, reopen_within};
use super::unix::{
    ALLOW, ALLOW_MEDIUM_REMOVAL, DROP_UNLOCK_WAIT, PREVENT, dev_nodes, device_is_gone,
    map_open_error, run_bounded,
};
use super::{DataDirection, ScsiResult, ScsiTransport};
use crate::error::{Error, Result};
use crate::halt::Halt;
use std::ffi::{CString, c_char, c_int, c_void};
use std::path::Path;
use std::ptr::NonNull;
use std::sync::Arc;
use std::time::{Duration, Instant};

const DEV: &str = "/dev";
/// CAM's IOCDBLEN: the CDB bytes a CCB holds.
const MAX_CDB_SIZE: usize = 16;
const DROP_UNLOCK_TIMEOUT_MS: u32 = 3_000;
// A command the controller had no room for is sent again, this often and this far apart.
const BUSY_RETRIES: u32 = 5;
const BUSY_WAIT: Duration = Duration::from_millis(100);

unsafe extern "C" {
    fn freemkv_cam_open(node: *const c_char, out: *mut *mut c_void, info: *mut Info) -> c_int;
    fn freemkv_cam_close(device: *mut c_void);
    fn freemkv_cam_execute(
        device: *mut c_void,
        cdb: *const u8,
        cdb_len: u8,
        direction: c_int,
        data: *mut u8,
        data_len: u32,
        timeout_ms: u32,
        reply: *mut Reply,
    ) -> c_int;
}

/// An open pass(4) node.
struct Device(NonNull<c_void>);

// SAFETY: libcam keeps no thread-local state for a device, and the shim only reads it: every
// command has a CCB of its own, and the kernel takes commands on one descriptor from any thread.
unsafe impl Send for Device {}
// SAFETY: as above.
unsafe impl Sync for Device {}

impl Device {
    /// Open `/dev/<node>`, or the errno.
    fn open(node: &str) -> std::result::Result<(Self, Box<Info>), i32> {
        let path = CString::new(format!("{DEV}/{node}")).map_err(|_| libc::ENOENT)?;
        let mut info = Box::new(Info::EMPTY);
        let mut device = std::ptr::null_mut();
        // SAFETY: `path` is NUL-terminated; the shim writes one pointer and one `Info`, whose
        // layout both sides check, and only during the call.
        let errno = unsafe { freemkv_cam_open(path.as_ptr(), &mut device, &mut *info) };
        match NonNull::new(device) {
            Some(device) if errno == 0 => Ok((Self(device), info)),
            _ => Err(errno),
        }
    }

    /// Send one command; what CAM said of it, or the errno of the failed ioctl. `data` is
    /// empty for a command without data.
    fn command(
        &self,
        cdb: &[u8],
        direction: DataDirection,
        data: &mut [u8],
        timeout_ms: u32,
    ) -> Result<std::result::Result<Reply, i32>> {
        let cdb_len = super::checked_cdb_len(cdb, MAX_CDB_SIZE)?;
        let data_len = u32::try_from(data.len()).map_err(|_| Error::transport(cdb[0]))?;
        let direction = match direction {
            DataDirection::None => 0,
            DataDirection::FromDevice => 1,
            DataDirection::ToDevice => 2,
        };
        let mut reply = Reply::default();
        for attempt in 0.. {
            // SAFETY: the device is open until `self` is dropped; the lengths are those of the
            // slices, and the shim keeps no pointer past the call.
            let errno = unsafe {
                freemkv_cam_execute(
                    self.0.as_ptr(),
                    cdb.as_ptr(),
                    cdb_len,
                    direction,
                    data.as_mut_ptr(),
                    data_len,
                    super::effective_timeout_ms(timeout_ms),
                    &mut reply,
                )
            };
            if errno != 0 {
                return Ok(Err(errno));
            }
            if attempt == BUSY_RETRIES || reply.outcome(data.len()) != Outcome::NotSent {
                break;
            }
            Halt::new().wait(BUSY_WAIT)?;
        }
        Ok(Ok(reply))
    }

    /// A command without data, for callers with no transport: the tray unlock at teardown and
    /// the presence probe.
    fn simple(&self, cdb: &[u8], timeout_ms: u32) -> Result<()> {
        let reply = self
            .command(cdb, DataDirection::None, &mut [], timeout_ms)?
            .map_err(|errno| Error::IoError {
                source: std::io::Error::from_raw_os_error(errno),
            })?;
        match reply.outcome(0) {
            Outcome::Done { .. } => Ok(()),
            Outcome::Status { status, sense_len } => Err(Error::ScsiError {
                opcode: cdb[0],
                status,
                sense: super::sense_for_status(status, &reply.sense, sense_len),
            }),
            Outcome::NotSent | Outcome::Failed => Err(Error::transport(cdb[0])),
        }
    }
}

impl Drop for Device {
    fn drop(&mut self) {
        // SAFETY: this is the only owner, and the handle is not used again.
        unsafe { freemkv_cam_close(self.0.as_ptr()) };
    }
}

/// An optical drive and its open node.
struct Opened {
    /// `pass0`.
    node: String,
    device: Device,
    info: Box<Info>,
}

impl Opened {
    fn seen(&self) -> SeenDrive {
        self.info.seen(&self.node)
    }
}

/// One look at every pass(4) node there is.
struct Scan {
    drives: Vec<Opened>,
    /// The cd(4) nodes present (`cd0`).
    disks: Vec<String>,
    /// A node could not be opened, for another reason than that its device is gone.
    refused: bool,
}

impl Scan {
    fn take() -> Self {
        let mut scan = Self {
            drives: Vec::new(),
            disks: dev_nodes(Path::new(DEV), "cd"),
            refused: false,
        };
        for node in dev_nodes(Path::new(DEV), "pass") {
            match Device::open(&node) {
                Ok((device, info)) if info.is_optical() => {
                    scan.drives.push(Opened { node, device, info });
                }
                Ok(_) => {}
                Err(libc::ENXIO | libc::ENODEV | libc::ENOENT) => {}
                Err(errno) => {
                    tracing::debug!(target: "freemkv::scsi", node, errno, "pass device not opened");
                    scan.refused = true;
                }
            }
        }
        scan
    }

    fn unclaimed(&self) -> Vec<&String> {
        let claimed: Vec<String> = self.drives.iter().map(|d| d.info.disk()).collect();
        cam::unclaimed(&self.disks, &claimed)
    }

    /// Every optical drive there is, or `None` if one may be missing: cd(4) has a node for
    /// each, whoever may open it.
    fn present(&self) -> Option<Vec<SeenDrive>> {
        let unknown = self.refused && (self.disks.is_empty() || !self.unclaimed().is_empty());
        (!unknown).then(|| self.drives.iter().map(Opened::seen).collect())
    }

    fn take_drive(&mut self, is: impl Fn(&Opened) -> bool) -> Option<Opened> {
        let at = self.drives.iter().position(is)?;
        Some(self.drives.swap_remove(at))
    }
}

/// The node that `device` names, as a path.
fn node_path(device: &Path) -> String {
    cam::node_path(&device.to_string_lossy(), |link| {
        let target = std::fs::canonicalize(link).ok()?;
        Some(target.to_string_lossy().into_owned())
    })
}

/// Open the drive that `device` names, by its pass(4) or cd(4) node or a link to one. Also the
/// other drives seen on the way.
fn find(device: &Path) -> Result<(Opened, Vec<SeenDrive>)> {
    let path = node_path(device);
    let Some(name) = cam::node_name(&path).map(str::to_string) else {
        return Err(cam::not_found(device, false, false));
    };
    let mut scan = Scan::take();
    let present = scan.drives.iter().map(Opened::seen).collect();
    if let Some(drive) = scan.take_drive(|d| d.node == name || d.info.disk() == name) {
        return Ok((drive, present));
    }
    if !super::is_numbered(&name, "pass") {
        let exists = Path::new(&path).exists();
        return Err(cam::not_found(device, exists, scan.refused));
    }
    // Named directly, so another kind of device is opened too: its INQUIRY tells it apart.
    let (opened, info) = Device::open(&name)
        .map_err(|errno| map_open_error(&std::io::Error::from_raw_os_error(errno), device))?;
    let drive = Opened {
        node: name,
        device: opened,
        info,
    };
    Ok((drive, present))
}

struct CamTransport {
    /// `None` after a fault, until the drive is found again.
    device: Option<Arc<Device>>,
    /// The node opened last, for errors and the log.
    node: String,
    max_transfer: usize,
    target: ReopenTarget,
    /// A wait for the drive ran out: later commands look once instead of waiting again.
    reopen_spent: bool,
    /// The drive left the bus and was found again; `prepare` has not said so yet.
    came_back: bool,
    /// A PREVENT was sent, and no ALLOW has succeeded since: `Drop` sends one.
    prevent_held: bool,
    last_progress: Option<u16>,
}

impl CamTransport {
    fn open(device: &Path) -> Result<Self> {
        let (drive, present) = find(device)?;
        Ok(Self {
            max_transfer: drive.info.max_transfer(),
            target: ReopenTarget::new(drive.seen(), &present),
            node: drive.node,
            device: Some(Arc::new(drive.device)),
            reopen_spent: false,
            came_back: false,
            prevent_held: false,
            last_progress: None,
        })
    }

    /// Close the handle after a fault. Its node is not trusted to be this drive's any more.
    fn mark_faulted(&mut self) {
        // First of all: who else is there now?
        self.target.note_present(Scan::take().present().as_deref());
        self.device = None;
        self.reopen_spent = false;
    }

    /// One look for the drive. It waits for nothing, so it needs no time limit.
    fn try_reopen(&mut self) -> Option<Arc<Device>> {
        let mut scan = Scan::take();
        // A list that may be incomplete still names the drive by its place or its serial.
        let seen: Vec<SeenDrive> = scan.drives.iter().map(Opened::seen).collect();
        let found = self.target.find(&seen)?;
        let drive = scan.take_drive(|d| d.node == found.node)?;
        tracing::info!(
            target: "freemkv::scsi",
            old_node = self.node,
            new_node = drive.node,
            "drive reopened after a transport fault"
        );
        self.came_back |= self.target.came_back(&found);
        self.target.moved_to(found);
        self.max_transfer = drive.info.max_transfer();
        self.node = drive.node;
        Some(Arc::new(drive.device))
    }

    fn device(&mut self, timeout_ms: u32, halt: Option<&Halt>) -> Result<Arc<Device>> {
        if let Some(halt) = halt {
            halt.check()?;
        }
        if let Some(device) = &self.device {
            return Ok(device.clone());
        }
        let started = Instant::now();
        let mut spent = self.reopen_spent;
        let budget = reopen_budget(timeout_ms);
        let found = reopen_within(budget, &mut spent, halt, |_| Ok(self.try_reopen()))?;
        self.reopen_spent = spent && found.is_none();
        let Some(device) = found else {
            let path = format!("{DEV}/{}", self.node);
            tracing::warn!(
                target: "freemkv::scsi",
                device = %path,
                waited_ms = started.elapsed().as_millis() as u64,
                "no device handle after a transport fault; the drive was not found again or could not be opened"
            );
            return Err(Error::DeviceNotFound { path });
        };
        self.device = Some(device.clone());
        Ok(device)
    }
}

impl ScsiTransport for CamTransport {
    fn prepare(&mut self, timeout_ms: u32, halt: Option<&Halt>) -> Result<()> {
        self.device(timeout_ms, halt)?;
        match std::mem::take(&mut self.came_back) {
            true => Err(super::came_back()),
            false => Ok(()),
        }
    }

    fn max_transfer_bytes(&self) -> usize {
        self.max_transfer
    }

    fn last_sense_progress(&self) -> Option<u16> {
        self.last_progress
    }

    fn execute(
        &mut self,
        cdb: &[u8],
        direction: DataDirection,
        data: &mut [u8],
        timeout_ms: u32,
    ) -> Result<ScsiResult> {
        super::checked_cdb_len(cdb, MAX_CDB_SIZE)?;
        self.last_progress = None;
        let started = Instant::now();
        let opcode = cdb[0];

        // Raw callers skip `prepare`. A drive found here after it left the bus fails this one
        // command, and `prepare` says why.
        let was_closed = self.device.is_none();
        let device = self.device(timeout_ms, None)?;
        if was_closed && self.came_back {
            return Err(Error::transport(opcode));
        }

        // Held from the moment a PREVENT is attempted: its outcome may be unknown.
        let removal = super::prevent_allow_request(cdb);
        self.prevent_held |= removal == Some(PREVENT);

        // Without a direction no data is moved, whatever buffer came along.
        let data: &mut [u8] = match direction {
            DataDirection::None => &mut [],
            _ => data,
        };
        let asked = data.len();
        let answer = device.command(cdb, direction, data, timeout_ms)?;
        let elapsed_ms = started.elapsed().as_millis() as u64;
        let reply = match answer {
            Ok(reply) => reply,
            Err(errno) => {
                tracing::warn!(
                    target: "freemkv::scsi",
                    phase = "ioctl_err",
                    opcode,
                    errno,
                    asked,
                    elapsed_ms,
                    "ioctl(CAMIOCOMMAND) failed"
                );
                // Give the detached handle up, so that later commands can find the drive again.
                // Once devfs has removed the node, the handle answers ENOTTY.
                if device_is_gone(errno) || errno == libc::ENOTTY {
                    self.mark_faulted();
                }
                return Err(Error::IoError {
                    source: std::io::Error::from_raw_os_error(errno),
                });
            }
        };
        match reply.outcome(asked) {
            Outcome::Done { bytes } => {
                if removal == Some(ALLOW) {
                    self.prevent_held = false;
                }
                tracing::trace!(
                    target: "freemkv::scsi",
                    phase = "ok",
                    opcode,
                    bytes,
                    elapsed_ms,
                    "execute() success"
                );
                Ok(ScsiResult {
                    status: super::SCSI_STATUS_GOOD,
                    bytes_transferred: bytes,
                    sense: reply.sense,
                })
            }
            Outcome::Status { status, sense_len } => {
                let sense = super::sense_for_status(status, &reply.sense, sense_len);
                self.last_progress =
                    sense.and_then(|_| super::parse_sense_progress(&reply.sense, sense_len));
                tracing::trace!(
                    target: "freemkv::scsi",
                    phase = "scsi_err",
                    opcode,
                    status,
                    ?sense,
                    elapsed_ms,
                    "SCSI status non-zero"
                );
                Err(Error::ScsiError {
                    opcode,
                    status,
                    sense,
                })
            }
            Outcome::NotSent | Outcome::Failed => {
                tracing::warn!(
                    target: "freemkv::scsi",
                    phase = "transport_err",
                    opcode,
                    cam_status = reply.cam_status,
                    reason = reply.status_name(),
                    scsi_status = reply.scsi_status,
                    timeout_ms,
                    elapsed_ms,
                    "transport-level failure (timeout, reset or lost drive)"
                );
                self.mark_faulted();
                Err(Error::transport(opcode))
            }
        }
    }
}

impl Drop for CamTransport {
    fn drop(&mut self) {
        if !self.prevent_held {
            return;
        }
        // After a fault: one look for the drive, as its tray is still locked.
        let Some(device) = self.device.take().or_else(|| self.try_reopen()) else {
            return;
        };
        let theirs = device.clone();
        match run_bounded(DROP_UNLOCK_WAIT, move || unlock(&theirs), || {}) {
            Ok(true) => {}
            Ok(false) => {
                tracing::warn!(target: "freemkv::scsi", phase = "drop_unlock", "the drive has not answered the tray unlock yet; the tray may stay locked");
            }
            // No thread was started, and closing the handle does not unlock the tray.
            Err(_) => unlock(&device),
        }
    }
}

// The tray unlock at teardown.
fn unlock(device: &Device) {
    if let Err(e) = device.simple(&ALLOW_MEDIUM_REMOVAL, DROP_UNLOCK_TIMEOUT_MS) {
        tracing::warn!(target: "freemkv::scsi", phase = "drop_unlock", error = %e, "the tray could not be unlocked; it may stay locked until the drive is power-cycled");
    }
}

// Opening a pass node waits for nothing, so there is nothing for the token to end.
pub(super) fn open(device: &Path, _: &Halt) -> Result<Box<dyn ScsiTransport>> {
    Ok(Box::new(CamTransport::open(device)?))
}

/// The optical drives of this system with the identity CAM keeps of them; no drive gets a
/// command. One whose pass(4) node may not be opened is listed by its cd(4) node, without an
/// identity, so that opening it tells what is not allowed.
pub(super) fn list_drives() -> Vec<super::DriveInfo> {
    let scan = Scan::take();
    let known = scan.drives.iter().map(|d| d.info.drive_info(&d.node));
    let unknown = scan.unclaimed().into_iter();
    known
        .chain(unknown.map(|disk| cam::unopened_drive(disk)))
        .collect()
}

// Every name `list_drives` may have for the drive that `path` opens.
pub(super) fn names_of(path: &str) -> Vec<String> {
    vec![path.to_string(), node_path(Path::new(path))]
}

/// Send TEST UNIT READY directly: no transport, no reset, no side effects. cd(4) asks too when a
/// program uses its node, and a medium change reported to it is not reported again here.
pub(super) fn presence_probe(path: &Path) -> Result<super::PresenceProbe> {
    let (drive, _) = find(path)?;
    let cdb = [super::SCSI_TEST_UNIT_READY, 0, 0, 0, 0, 0];
    super::tur_disc_presence(|| drive.device.simple(&cdb, super::TUR_TIMEOUT_MS))
}

#[cfg(test)]
#[path = "freebsd_tests.rs"]
mod tests;
