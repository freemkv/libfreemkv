//! Linux SCSI transport via synchronous blocking SG_IO ioctl.
//!
//! `execute()` is one syscall: `ioctl(fd, SG_IO, &hdr)` blocks until the
//! kernel completes the command (success, error, or its own timeout). No
//! userspace abort or SG_SCSI_RESET: the kernel mid-layer runs its own error
//! ladder. On a transport-level failure the fd is replaced (on detached threads, see
//! `fd_handoff`), so it is NOT stable across one. The device may be gone for seconds and
//! return under another number: `reopen` decides which drive is the same one.

use super::fd_handoff::{
    AtomicBool, AtomicI32, DropUnlock, await_recovered_fd, claim_for_teardown, drop_unlock_fd,
    drop_unlock_plan, publish_recovered_fd, release_recovery_slot, reserve_recovery_slot,
    take_recovered_fd,
};
use super::reopen::{ReopenTarget, SeenDrive, reopen_budget, reopen_within};
use super::{DataDirection, ScsiResult, ScsiTransport};
use crate::error::{Error, Result};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

const SG_IO: u32 = 0x2285;
const SG_DXFER_NONE: i32 = -1;
const SG_DXFER_TO_DEV: i32 = -2;
const SG_DXFER_FROM_DEV: i32 = -3;
const SG_FLAG_Q_AT_HEAD: u32 = 0x20;
// sg(4): size this fd's reserved buffer, which a command no larger than it reuses.
const SG_SET_RESERVED_SIZE: u32 = 0x2275;
/// Upper bound for the reserved buffer and detected read transfer limit.
const SG_RESERVED_BYTES: libc::c_int = 1 << 20;

/// Width of `sg_io_hdr.cmdp` as far as SG_IO is concerned: `cmd_len` is a
/// single byte and every SPC-4/MMC command this crate issues is 6, 10, 12 or
/// 16 bytes. Matches `K_MAX_CDB_SIZE` in the macOS and Windows backends.
const K_MAX_CDB_SIZE: usize = 16;

/// SPC-4 PREVENT ALLOW MEDIUM REMOVAL (0x1E) with PREVENT=0. Sent by `Drop` so
/// the tray is not left locked; a six-byte group-0 CDB.
const ALLOW_MEDIUM_REMOVAL: [u8; 6] = [0x1E, 0, 0, 0, 0, 0];
/// PREVENT field values (CDB byte 4 bits 1:0) tracked for the Drop unlock.
const ALLOW: u8 = 0b00;
const PREVENT: u8 = 0b01;

/// Cap on detached fd-recovery threads outstanding at once (process-wide).
/// A sustained bridge wedge would otherwise spawn a thread per failed ioctl
/// with no bound; past the cap, recovery runs inline instead of spawning.
const MAX_RECOVERY_THREADS: usize = 8;
static RECOVERY_THREADS: AtomicUsize = AtomicUsize::new(0);

/// How long teardown waits for the last ALLOW, so that a process which exits right after it still
/// sends the command; a wedged drive must not hold the caller longer.
const DROP_UNLOCK_WAIT: Duration = Duration::from_secs(1);

// Run `job`, then `after`, on a thread of their own. Whether `job` ended within `wait`.
fn run_bounded(
    wait: Duration,
    job: impl FnOnce() + Send + 'static,
    after: impl FnOnce() + Send + 'static,
) -> std::io::Result<bool> {
    let (done, ended) = std::sync::mpsc::channel();
    std::thread::Builder::new().spawn(move || {
        job();
        let _ = done.send(());
        after();
    })?;
    Ok(ended.recv_timeout(wait).is_ok())
}

#[repr(C)]
#[allow(non_camel_case_types)]
struct sg_io_hdr {
    interface_id: i32,
    dxfer_direction: i32,
    cmd_len: u8,
    mx_sb_len: u8,
    iovec_count: u16,
    dxfer_len: u32,
    dxferp: *mut u8,
    cmdp: *const u8,
    sbp: *mut u8,
    timeout: u32,
    flags: u32,
    pack_id: i32,
    usr_ptr: *mut libc::c_void,
    status: u8,
    masked_status: u8,
    msg_status: u8,
    sb_len_wr: u8,
    host_status: u16,
    driver_status: u16,
    resid: i32,
    duration: u32,
    info: u32,
}

// Compile-time validation: sg_io_hdr must match the kernel's layout.
// 88 bytes on 64-bit, 64 bytes on 32-bit (pointer-size dependent).
#[cfg(target_pointer_width = "64")]
const _: () = assert!(std::mem::size_of::<sg_io_hdr>() == 88);
#[cfg(target_pointer_width = "32")]
const _: () = assert!(std::mem::size_of::<sg_io_hdr>() == 64);

/// Where the kernel describes its devices.
const SYSFS: &str = "/sys";

// The SG_IO header of one command; `data` is direction, length and buffer. Every pointer must
// stay valid until the ioctl returns.
fn sg_header(
    cdb: &[u8],
    cmd_len: u8,
    data: (i32, u32, *mut u8),
    sense: &mut [u8; 32],
    timeout_ms: u32,
) -> sg_io_hdr {
    // SAFETY: all-zero is a valid sg_io_hdr (integers and raw pointers).
    let mut hdr: sg_io_hdr = unsafe { std::mem::zeroed() };
    hdr.interface_id = b'S' as i32;
    hdr.dxfer_direction = data.0;
    hdr.cmd_len = cmd_len;
    hdr.mx_sb_len = sense.len() as u8;
    hdr.dxfer_len = data.1;
    hdr.dxferp = data.2;
    hdr.cmdp = cdb.as_ptr();
    hdr.sbp = sense.as_mut_ptr();
    hdr.timeout = timeout_ms;
    hdr.flags = SG_FLAG_Q_AT_HEAD;
    hdr
}

// An ioctl(SG_IO) errno that says the handle's device is gone or was reset: a USB drive that
// resets often fails the ioctl itself instead of reporting a host_status.
fn device_is_gone(errno: i32) -> bool {
    matches!(errno, libc::ENODEV | libc::ENXIO | libc::EIO)
}

// A device number, and whether it is a block device's.
type DeviceNo = (bool, libc::dev_t);

// The device an open handle is on.
fn device_of(fd: i32) -> Option<DeviceNo> {
    let mut st: libc::stat = unsafe { std::mem::zeroed() };
    // SAFETY: fstat only writes `st`, which outlives the call.
    if unsafe { libc::fstat(fd, &mut st) } != 0 {
        return None;
    }
    match st.st_mode & libc::S_IFMT {
        libc::S_IFCHR => Some((false, st.st_rdev)),
        libc::S_IFBLK => Some((true, st.st_rdev)),
        _ => None,
    }
}

// The device a node names now, found out without opening it.
fn device_at(path: &Path) -> Option<DeviceNo> {
    use std::os::unix::fs::{FileTypeExt, MetadataExt};
    let meta = std::fs::metadata(path).ok()?;
    let kind = meta.file_type();
    (kind.is_char_device() || kind.is_block_device()).then(|| (kind.is_block_device(), meta.rdev()))
}

// The sysfs directory of a device number. By number, not by node name: a container can map a
// node under any name.
fn sysfs_node((block, dev): DeviceNo, sys: &Path) -> Option<PathBuf> {
    let class = if block { "block" } else { "char" };
    let number = format!("{}:{}", libc::major(dev), libc::minor(dev));
    std::fs::canonicalize(sys.join("dev").join(class).join(number)).ok()
}

// The drive sysfs has behind a device number.
fn drive_behind(device: DeviceNo, sys: &Path) -> Option<SeenDrive> {
    let node = sysfs_node(device, sys)?;
    seen_drive(node.file_name()?.to_str()?, &node.join("device"))
}

// The optical drives sysfs lists now; `None` without sysfs: a bare node says nothing about the
// drive behind it, and a bridge that just faulted is not sent an INQUIRY.
fn present_drives(sys: &Path) -> Option<Vec<SeenDrive>> {
    let class = sys.join("class");
    let (names, from_sysfs) = enumerate_sg_names(&class, Path::new("/dev"));
    if !from_sysfs {
        return None;
    }
    let seen = names
        .iter()
        .filter_map(|name| {
            let kind = if name.starts_with("sr") {
                "block"
            } else {
                "scsi_generic"
            };
            seen_drive(name, &class.join(kind).join(name).join("device"))
        })
        .collect();
    Some(seen)
}

// What sysfs says of the SCSI device directory `device` behind the node `name`: the kernel's
// own INQUIRY answers from when it found the drive.
fn seen_drive(name: &str, device: &Path) -> Option<SeenDrive> {
    let device = std::fs::canonicalize(device).ok()?;
    let read = |field: &str| sysfs_text(&device.join(field));
    Some(SeenDrive {
        node: name.to_string(),
        entry: attachment_of(&device),
        place: port_of(&device).unwrap_or_default(),
        vendor: read("vendor"),
        model: read("model"),
        firmware: read("rev"),
        serial: serial_of(&device),
    })
}

// The kernel's number for this device directory. It counts them up (since 4.14), so a drive
// that went away and is back has another one.
fn attachment_of(device: &Path) -> String {
    use std::os::unix::fs::MetadataExt;
    std::fs::metadata(device)
        .map(|m| m.ino().to_string())
        .unwrap_or_default()
}

fn sysfs_text(file: &Path) -> String {
    std::fs::read_to_string(file)
        .map(|s| s.trim().to_string())
        .unwrap_or_default()
}

// The port a SCSI device hangs on: its sysfs path up to the host adapter (for USB, the bus
// port), then channel:target:lun. The hostN between them is a number the kernel reuses.
fn port_of(device: &Path) -> Option<String> {
    let is_host = |part: &str| {
        part.strip_prefix("host")
            .is_some_and(|n| !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit()))
    };
    let path = device.to_str()?;
    let parts: Vec<&str> = path.split('/').collect();
    let host = parts.iter().position(|part| is_host(part))?;
    let (_, address) = parts.last()?.split_once(':')?;
    Some(format!("{}/{address}", parts[..host].join("/")))
}

// The drive's serial number: its own (VPD page 80h as the kernel read it: a 4-byte header,
// then text), else that of the USB device it is or sits behind, never of a hub above it.
fn serial_of(device: &Path) -> String {
    let page = std::fs::read(device.join("vpd_pg80")).unwrap_or_default();
    let own = String::from_utf8_lossy(page.get(4..).unwrap_or_default())
        .trim_matches(|c: char| c == '\0' || c.is_whitespace())
        .to_string();
    if !own.is_empty() {
        return own;
    }
    device
        .ancestors()
        .find(|dir| dir.join("idVendor").exists())
        .map(|usb| sysfs_text(&usb.join("serial")))
        .unwrap_or_default()
}

/// The node a transport's drive is on now, for the Drive above it.
#[cfg(feature = "rip")]
#[derive(Clone)]
pub(crate) struct CurrentNode(Arc<Mutex<Whereabouts>>);

#[cfg(feature = "rip")]
impl CurrentNode {
    pub(crate) fn path(&self) -> PathBuf {
        whereabouts(&self.0).path.clone()
    }
}

pub struct SgIoTransport {
    // Private: execute()/Drop close whatever these hold, so safe code outside
    // must never be able to plant a descriptor it does not own (I/O safety).
    fd: i32,
    /// Where the drive is and what tells it from any other.
    whereabouts: Arc<Mutex<Whereabouts>>,
    /// Single-slot mailbox a background recovery thread publishes a freshly
    /// opened fd into. Drained by `execute()`, or claimed by `Drop` if the
    /// transport dies first. The protocol — and the memory ordering that makes
    /// it leak-free — lives in `super::fd_handoff`.
    fd_recovery: Arc<AtomicI32>,
    /// A PREVENT MEDIUM REMOVAL was issued and not yet cleared by an ALLOW;
    /// only then does `Drop` unlock the tray (enumeration probes never do).
    prevent_held: bool,
    /// The last ALLOW died on the transport: Drop must not retry it.
    allow_transport_failed: bool,
    /// Set to `true` by `Drop` before it claims the slot. A recovery thread
    /// that publishes after that point sees it and closes its own fd, since
    /// nothing will ever drain the slot again.
    dead: Arc<AtomicBool>,
    /// Reopen threads still running; the next command waits on them, not ENODEV.
    reopen_pending: Arc<AtomicUsize>,
    /// The wait for a faulted drive ran out; until it is back, a command tries only once.
    reopen_spent: bool,
    /// The last command's sense-key specific progress indication (§2.11).
    last_progress: Option<u16>,
}

/// The node the handle was opened by, and the drive behind it.
struct Whereabouts {
    path: PathBuf,
    target: ReopenTarget,
    /// The drive left the bus and was found again; `prepare` has not said so yet.
    came_back: bool,
    /// The largest transfer sent in one command: the device queue's limit, at most 1 MiB.
    max_transfer: usize,
}

impl Whereabouts {
    // The drive was found again at `path`, whose queue may take less than the old one did.
    fn found_at(&mut self, path: PathBuf, max_transfer: usize, drive: SeenDrive) {
        self.path = path;
        self.max_transfer = max_transfer;
        self.came_back |= self.target.came_back(&drive);
        self.target.moved_to(drive);
    }
}

/// What a reopen thread needs of the transport it works for.
#[derive(Clone)]
struct Reopener {
    whereabouts: Arc<Mutex<Whereabouts>>,
    slot: Arc<AtomicI32>,
    dead: Arc<AtomicBool>,
    pending: Arc<AtomicUsize>,
}

impl Reopener {
    // One attempt. `faulted` is the handle a fault just ended, which this closes; without it
    // the device was found gone before, and the drive is looked for.
    fn run(self, faulted: Option<i32>) {
        // First of all, as the open below can block: who else is there now?
        if faulted.is_some() {
            let present = present_drives(Path::new(SYSFS));
            let mut w = whereabouts(&self.whereabouts);
            w.target.note_present(present.as_deref());
        }
        let reopened = match faulted {
            Some(old) => self.reopen_same_device(old),
            None => self.reopen_found_drive(),
        };
        // Hand the fd to the transport. Comes back to us only if nobody there will ever close
        // it: another recovery thread won the slot, or Drop already tore the transport down.
        if let Some(fd) = reopened
            && let Some(orphan) = publish_recovered_fd(&self.slot, &self.dead, fd)
        {
            unsafe { libc::close(orphan) };
        }
        // After the publish: a waiter that sees zero re-checks the slot.
        self.pending.fetch_sub(1, Ordering::AcqRel);
        // Last, as closing a wedged handle can block.
        if let Some(old) = faulted {
            unsafe { libc::close(old) };
        }
    }

    // The node again, while `old` still holds its device: the kernel gives a device number to
    // another drive only once every handle on the old one is closed, so what opens here under
    // the same number is the same drive. Once that one is gone the open fails (ENODEV).
    fn reopen_same_device(&self, old: i32) -> Option<i32> {
        let path = whereabouts(&self.whereabouts).path.clone();
        let fd = SgIoTransport::reopen_fd(&path);
        if fd < 0 {
            return None;
        }
        if device_of(fd).is_some() && device_of(fd) == device_of(old) {
            return Some(fd);
        }
        tracing::warn!(
            target: "freemkv::scsi",
            device = %path.display(),
            "the node now is another device; not reopening it"
        );
        unsafe { libc::close(fd) };
        None
    }

    // The drive, wherever sysfs now has it. Checked once more on the open handle, which holds
    // the device number: between the listing and the open it could go to another drive.
    fn reopen_found_drive(&self) -> Option<i32> {
        let sys = Path::new(SYSFS);
        let present = present_drives(sys)?;
        let (drive, old_path) = {
            let mut w = whereabouts(&self.whereabouts);
            (w.target.find(&present)?, w.path.clone())
        };
        // The node name aside: the open one may be the drive's sr node.
        let is_it = |device: Option<DeviceNo>| {
            device
                .and_then(|d| drive_behind(d, sys))
                .is_some_and(|mut d| {
                    d.node.clone_from(&drive.node);
                    d == drive
                })
        };
        for path in reopen_paths(&old_path, &drive.node, sys, Path::new("/dev")) {
            if !is_it(device_at(&path)) {
                continue;
            }
            let fd = SgIoTransport::open_fd(&path);
            if fd < 0 {
                tracing::warn!(
                    target: "freemkv::scsi",
                    device = %path.display(),
                    errno = std::io::Error::last_os_error().raw_os_error().unwrap_or(0),
                    "the drive was found again but could not be opened"
                );
                continue;
            }
            if !is_it(device_of(fd)) {
                unsafe { libc::close(fd) };
                continue;
            }
            reserve_sg_buffer(fd);
            tracing::info!(
                target: "freemkv::scsi",
                old = %old_path.display(),
                new = %path.display(),
                "drive reopened after a transport fault"
            );
            let max_transfer = detect_transfer_limit(sys, device_of(fd));
            whereabouts(&self.whereabouts).found_at(path, max_transfer, drive);
            return Some(fd);
        }
        None
    }
}

// The nodes a drive that came back may be opened by: the old path first, as a container can have
// its own name for it, then the kernel's sg node and the sr node behind it.
fn reopen_paths(old: &Path, node: &str, sys: &Path, dev: &Path) -> Vec<PathBuf> {
    let block = display_name(&sys.join("class/scsi_generic"), node, "");
    let mut paths = vec![old.to_path_buf()];
    for name in [
        Some(std::ffi::OsStr::new(node)),
        Path::new(&block).file_name(),
    ] {
        if let Some(path) = name.map(|n| dev.join(n))
            && !paths.contains(&path)
        {
            paths.push(path);
        }
    }
    paths
}

// Never held while a device is opened, so a wedged reopen cannot block a command here.
fn whereabouts(shared: &Mutex<Whereabouts>) -> MutexGuard<'_, Whereabouts> {
    shared.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Conservative fallback when Linux does not expose a queue limit.
const FALLBACK_TRANSFER_BYTES: usize = 120 * 1024;

/// The largest transfer for `device`: its queue's limit, at most 1 MiB, or the fallback
/// where sysfs does not say.
fn detect_transfer_limit(sys: &Path, device: Option<DeviceNo>) -> usize {
    device
        .and_then(|device| queue_limit(sys, device))
        .unwrap_or(FALLBACK_TRANSFER_BYTES)
        .min(SG_RESERVED_BYTES as usize)
}

// The smaller of the two limits of the block queue behind `device`, in bytes. An sg (char)
// device has its queue under the block device of the same SCSI device.
fn queue_limit(sys: &Path, device: DeviceNo) -> Option<usize> {
    let node = sysfs_node(device, sys)?;
    let (is_block, _) = device;
    let queue = if is_block {
        node.join("queue")
    } else {
        let entry = std::fs::read_dir(node.join("device/block"))
            .ok()?
            .flatten()
            .next()?;
        entry.path().join("queue")
    };

    ["max_hw_sectors_kb", "max_sectors_kb"]
        .iter()
        .filter_map(|field| std::fs::read_to_string(queue.join(field)).ok())
        .filter_map(|value| value.trim().parse::<usize>().ok())
        .filter(|&kb| kb >= 2)
        .filter_map(|kb| kb.checked_mul(1024))
        .min()
}

impl SgIoTransport {
    // Shared by cancellable Drive preparation and token-free raw execution.
    // Once claimed, an fd immediately becomes transport-owned, even if Stop
    // races publication; Drive performs the final check before SG_IO dispatch.
    fn prepare_fd(&mut self, timeout_ms: u32, halt: Option<&crate::halt::Halt>) -> Result<()> {
        if let Some(halt) = halt {
            halt.check()?;
        }
        // Check if a background recovery has produced a new fd.
        if let Some(recovered) = take_recovered_fd(&self.fd_recovery) {
            // Close the old fd if it's still valid.
            if self.fd >= 0 {
                unsafe { libc::close(self.fd) };
            }
            self.fd = recovered;
        }
        if self.fd >= 0 {
            return Ok(());
        }
        let t0 = std::time::Instant::now();
        let mut spent = self.reopen_spent;
        let budget = reopen_budget(timeout_ms);
        let found = reopen_within(budget, &mut spent, halt, |limit| {
            self.try_reopen(limit, halt)
        })?;
        self.reopen_spent = spent && found.is_none();
        let Some(fd) = found else {
            let path = whereabouts(&self.whereabouts).path.display().to_string();
            tracing::warn!(
                target: "freemkv::scsi",
                device = %path,
                waited_ms = t0.elapsed().as_millis() as u64,
                "no device handle after a transport fault; the drive was not found again or could not be opened"
            );
            return Err(Error::DeviceNotFound { path });
        };
        self.fd = fd;
        Ok(())
    }

    // One attempt at a new handle, for up to `limit`: the reopen still running, else a new one.
    fn try_reopen(&self, limit: Duration, halt: Option<&crate::halt::Halt>) -> Result<Option<i32>> {
        if self.reopen_pending.load(Ordering::Acquire) == 0 {
            if let Some(fd) = take_recovered_fd(&self.fd_recovery) {
                return Ok(Some(fd));
            }
            self.start_reopen(None);
        }
        await_recovered_fd(&self.fd_recovery, &self.reopen_pending, limit, halt)
    }

    // Records what tells this drive from the others present, while all of them are.
    fn remember_drive(&self, sys: &Path) {
        if let Some(drive) = device_of(self.fd).and_then(|d| drive_behind(d, sys)) {
            let present = present_drives(sys);
            let mut target = ReopenTarget::new(drive, present.as_deref().unwrap_or_default());
            target.note_present(present.as_deref());
            whereabouts(&self.whereabouts).target = target;
        }
    }

    #[cfg(feature = "rip")]
    pub(crate) fn current_node(&self) -> CurrentNode {
        CurrentNode(self.whereabouts.clone())
    }

    /// Open a SCSI device for use.
    pub fn open(device: &Path) -> Result<Self> {
        let transport = Self::open_with_errno(device).map_err(|(e, _)| e)?;
        transport.remember_drive(Path::new(SYSFS));
        Ok(transport)
    }

    // `open`, also handing back the failed open(2)'s errno. Such a transport does not know its
    // drive: after a fault it is reopened only while the device never went away.
    fn open_with_errno(device: &Path) -> std::result::Result<Self, (Error, Option<i32>)> {
        let device = Self::resolve_to_sg(device);
        let fd = Self::open_fd(&device);
        if fd < 0 {
            let err = std::io::Error::last_os_error();
            return Err((Self::map_open_error(&err, &device), err.raw_os_error()));
        }
        reserve_sg_buffer(fd);
        let max_transfer = detect_transfer_limit(Path::new(SYSFS), device_of(fd));
        Ok(SgIoTransport {
            fd,
            whereabouts: Arc::new(Mutex::new(Whereabouts {
                path: device,
                target: ReopenTarget::default(),
                came_back: false,
                max_transfer,
            })),
            fd_recovery: Arc::new(AtomicI32::new(super::fd_handoff::EMPTY)),
            prevent_held: false,
            allow_transport_failed: false,
            dead: Arc::new(AtomicBool::new(false)),
            reopen_pending: Arc::new(AtomicUsize::new(0)),
            reopen_spent: false,
            last_progress: None,
        })
    }

    // open(2) the sg node the way every path here does; negative on failure.
    fn open_fd(device: &Path) -> i32 {
        let c_path = Self::to_c_path(device);
        unsafe {
            libc::open(
                c_path.as_ptr() as *const libc::c_char,
                libc::O_RDWR | libc::O_NONBLOCK | libc::O_CLOEXEC,
            )
        }
    }

    // `open_fd` for the reopen after a transport failure; a failure is logged.
    fn reopen_fd(device: &Path) -> i32 {
        let fd = Self::open_fd(device);
        if fd < 0 {
            tracing::warn!(
                target: "freemkv::scsi",
                errno = std::io::Error::last_os_error().raw_os_error().unwrap_or(0),
                "reopen after transport failure failed"
            );
        } else {
            reserve_sg_buffer(fd);
        }
        fd
    }

    // Give the faulted fd up and reopen its device in the background, if it is still there.
    fn schedule_reopen(&mut self) {
        let old = std::mem::replace(&mut self.fd, -1);
        self.reopen_spent = false;
        self.start_reopen((old >= 0).then_some(old));
    }

    // Run one reopen attempt on a detached thread, as open(2) and close(2) on a wedged device
    // can block. Past the cap (a sustained wedge would spawn without bound), or when the spawn
    // fails (a resource limit), it runs inline.
    fn start_reopen(&self, faulted: Option<i32>) {
        let job = Reopener {
            whereabouts: self.whereabouts.clone(),
            slot: self.fd_recovery.clone(),
            dead: self.dead.clone(),
            pending: self.reopen_pending.clone(),
        };
        job.pending.fetch_add(1, Ordering::AcqRel);
        if reserve_recovery_slot(&RECOVERY_THREADS, MAX_RECOVERY_THREADS) {
            let on_thread = job.clone();
            let spawned = std::thread::Builder::new().spawn(move || {
                on_thread.run(faulted);
                release_recovery_slot(&RECOVERY_THREADS);
            });
            if spawned.is_ok() {
                return;
            }
            release_recovery_slot(&RECOVERY_THREADS);
        }
        job.run(faulted);
    }

    // The error of a failed ioctl(SG_IO). EPERM: the kernel does not let this user send this
    // command to a block node. Every other errno stops the pass, as a lost drive does.
    fn ioctl_error(err: std::io::Error, device: &Path) -> Error {
        match err.raw_os_error() {
            Some(libc::EPERM) => Error::DevicePermission {
                path: device.display().to_string(),
            },
            _ => Error::IoError { source: err },
        }
    }

    // Map errno from a failed open(): EACCES -> DevicePermission, ENOENT/ENXIO/
    // ENODEV -> DeviceNotFound, else (EMFILE, EIO, EBUSY) IoError, so the real
    // cause is not reported as an unplug. No English text (app layer localizes).
    fn open_error<T>(device: &Path) -> Result<T> {
        Err(Self::map_open_error(
            &std::io::Error::last_os_error(),
            device,
        ))
    }

    fn map_open_error(err: &std::io::Error, device: &Path) -> Error {
        if err.kind() == std::io::ErrorKind::PermissionDenied {
            Error::DevicePermission {
                path: device.display().to_string(),
            }
        } else if err.kind() == std::io::ErrorKind::NotFound
            || matches!(err.raw_os_error(), Some(libc::ENXIO | libc::ENODEV))
        {
            Error::DeviceNotFound {
                path: device.display().to_string(),
            }
        } else {
            Error::IoError {
                source: match err.raw_os_error() {
                    Some(code) => std::io::Error::from_raw_os_error(code),
                    None => std::io::Error::new(err.kind(), err.to_string()),
                },
            }
        }
    }

    /// Send a no-data SCSI command on a bare fd, for callers with no transport
    /// to route through `execute()`: `Drop`'s tray unlock and `disc_presence`.
    /// The CDB goes through the shared [`super::checked_cdb_len`] guard.
    fn raw_command(fd: i32, cdb: &[u8], timeout_ms: u32) -> Result<()> {
        let cmd_len = super::checked_cdb_len(cdb, K_MAX_CDB_SIZE)?;
        let mut sense = [0u8; 32];
        let data = (SG_DXFER_NONE, 0, std::ptr::null_mut());
        let mut hdr = sg_header(cdb, cmd_len, data, &mut sense, timeout_ms);

        let ret = unsafe { libc::ioctl(fd, SG_IO as _, &mut hdr as *mut sg_io_hdr) };
        if ret < 0 {
            return Err(Error::IoError {
                source: std::io::Error::last_os_error(),
            });
        }
        // Mask DRIVER_SENSE (0x08): it only flags "sense data present", not
        // a failure — matches execute()'s driver_status_real handling so a
        // benign CHECK CONDITION isn't misread as a transport error.
        let driver_status_real = hdr.driver_status & !super::DRIVER_SENSE;
        if hdr.host_status != 0 || driver_status_real != 0 {
            // No SCSI status was delivered: same synthesised sentinel and same
            // `sense: None` that `execute()` reports for a transport wedge.
            return Err(Error::ScsiError {
                opcode: cdb[0],
                status: super::SCSI_STATUS_TRANSPORT_FAILURE,
                sense: None,
            });
        }
        if hdr.status != 0 {
            return Err(Error::ScsiError {
                opcode: cdb[0],
                status: hdr.status,
                sense: super::sense_for_status(hdr.status, &sense, hdr.sb_len_wr),
            });
        }
        Ok(())
    }

    // The tray unlock at teardown.
    fn unlock_on_drop(fd: i32) {
        if let Err(e) = Self::raw_command(fd, &ALLOW_MEDIUM_REMOVAL, 3_000) {
            tracing::warn!(target: "freemkv::scsi", phase = "drop_unlock", error = %e, "the tray could not be unlocked; it may stay locked until the drive is power-cycled");
        }
    }

    // The end of a transport: unlock the tray through `unlock`, then close `owned`. `slot`: a
    // recovery thread is reserved for it.
    fn finish(unlock: Option<i32>, slot: bool, owned: Vec<i32>) {
        match drop_unlock_plan(unlock, slot) {
            DropUnlock::Skip => {
                if unlock.is_some() {
                    tracing::warn!(target: "freemkv::scsi", phase = "drop_unlock", "too many commands are stuck to unlock the tray; it may stay locked until the drive is power-cycled");
                }
                close_bounded(owned);
            }
            DropUnlock::Detached(fd) => {
                let fds = owned.clone();
                let sent = run_bounded(
                    DROP_UNLOCK_WAIT,
                    move || Self::unlock_on_drop(fd),
                    move || {
                        close_all(&fds);
                        release_recovery_slot(&RECOVERY_THREADS);
                    },
                );
                match sent {
                    Ok(true) => {}
                    Ok(false) => {
                        tracing::warn!(target: "freemkv::scsi", phase = "drop_unlock", "the drive has not answered the tray unlock yet; the tray may stay locked");
                    }
                    // Spawn failed: the slot is ours to give back, and the lock still needs
                    // clearing (closing the fd does not release PREVENT).
                    Err(_) => {
                        release_recovery_slot(&RECOVERY_THREADS);
                        Self::unlock_on_drop(fd);
                        close_all(&owned);
                    }
                }
            }
        }
    }

    fn to_c_path(device: &Path) -> Vec<u8> {
        use std::os::unix::ffi::OsStrExt;
        let path_bytes = device.as_os_str().as_bytes();
        let mut c_path = Vec::with_capacity(path_bytes.len() + 1);
        c_path.extend_from_slice(path_bytes);
        c_path.push(0);
        c_path
    }

    /// The sg node to open for `device`: links and /dev/sr* are resolved. The sr node itself where
    /// its sg node is not there, and `device` as given if it is neither.
    fn resolve_to_sg(device: &Path) -> std::path::PathBuf {
        Self::resolve_to_sg_in(device, Path::new(SYSFS), Path::new("/dev"))
    }

    fn resolve_to_sg_in(device: &Path, sys: &Path, dev: &Path) -> std::path::PathBuf {
        let is_node = |p: &Path, kind: &str| {
            p.file_name()
                .and_then(|n| n.to_str())
                .and_then(|n| n.strip_prefix(kind))
                .is_some_and(|n| !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit()))
        };
        // A bare node name (`sr0`, `sg3`) is that node under /dev, as `/dev/sr0` is.
        let device = match device.parent() == Some(Path::new("")) {
            true => dev.join(device),
            false => device.to_path_buf(),
        };
        if is_node(&device, "sg") {
            return device;
        }
        let node = match is_node(&device, "sr") {
            true => device.clone(),
            false => std::fs::canonicalize(&device).unwrap_or_else(|_| device.clone()),
        };
        if is_node(&node, "sg") {
            return node;
        }
        if !is_node(&node, "sr") {
            return device;
        }
        // By number where the node is a device: a container can map one under any name.
        let drive = match device_at(&node) {
            Some(number) => sysfs_node(number, sys),
            None => Some(
                sys.join("class/block")
                    .join(node.file_name().unwrap_or_default()),
            ),
        };
        let Some(drive) = drive else {
            return node;
        };
        // The sg node by that name must be the same drive's too.
        let is_its_sg = |p: &Path| match device_at(p) {
            Some(number) => sysfs_node(number, sys).is_some_and(|n| n.file_name() == p.file_name()),
            None => true,
        };
        std::fs::read_dir(drive.join("device/scsi_generic"))
            .into_iter()
            .flatten()
            .flatten()
            .map(|e| dev.join(e.file_name()))
            .find(|p| is_its_sg(p) && can_open(p))
            .unwrap_or(node)
    }
}

impl Drop for SgIoTransport {
    fn drop(&mut self) {
        // A failed execute() spawns a thread that opens a fresh fd into
        // fd_recovery, normally drained at the top of the next execute(). If
        // dropped first (abort-on-wedge), claim it here.
        let recovered = claim_for_teardown(&self.fd_recovery, &self.dead);
        let owned: Vec<i32> = [Some(self.fd), recovered]
            .into_iter()
            .flatten()
            .filter(|&f| f >= 0)
            .collect();
        let unlock = drop_unlock_fd(
            self.prevent_held,
            self.allow_transport_failed,
            self.fd,
            recovered,
        );
        // Cap full = SG_IO calls already stuck: close without ALLOW rather than
        // block here on the kernel EH ladder. Only a failed spawn (a resource
        // limit, not a wedge) sends ALLOW inline.
        let slot =
            unlock.is_some() && reserve_recovery_slot(&RECOVERY_THREADS, MAX_RECOVERY_THREADS);
        Self::finish(unlock, slot, owned);
    }
}

impl ScsiTransport for SgIoTransport {
    fn max_transfer_bytes(&self) -> usize {
        whereabouts(&self.whereabouts).max_transfer
    }

    fn prepare(&mut self, timeout_ms: u32, halt: Option<&crate::halt::Halt>) -> Result<()> {
        self.prepare_fd(timeout_ms, halt)?;
        match std::mem::take(&mut whereabouts(&self.whereabouts).came_back) {
            true => Err(super::came_back()),
            false => Ok(()),
        }
    }

    fn last_sense_progress(&self) -> Option<u16> {
        self.last_progress
    }

    // Execute via one synchronous SG_IO ioctl; errors map to IoError/ScsiError.
    fn execute(
        &mut self,
        cdb: &[u8],
        direction: DataDirection,
        data: &mut [u8],
        timeout_ms: u32,
    ) -> Result<ScsiResult> {
        // Validate CDB length before indexing `cdb[0]`: `ScsiTransport` is
        // pub, so an external caller could pass an empty or over-length
        // CDB. Shared helper keeps the check identical across platforms.
        let cmd_len = super::checked_cdb_len(cdb, K_MAX_CDB_SIZE)?;
        self.last_progress = None;
        let exec_t0 = std::time::Instant::now();
        let opcode = cdb[0];
        // Held from the moment a PREVENT is attempted: its outcome may be unknown.
        let removal = super::prevent_allow_request(cdb);
        match removal {
            Some(PREVENT) => {
                self.prevent_held = true;
                self.allow_transport_failed = false;
            }
            Some(ALLOW) => self.allow_transport_failed = false,
            _ => {}
        }
        tracing::trace!(
            target: "freemkv::scsi",
            phase = "enter",
            opcode = opcode,
            timeout_ms,
            data_len = data.len(),
            fd = self.fd,
            "SgIoTransport::execute"
        );

        // Direct raw callers intentionally wait without an operation token.
        self.prepare_fd(timeout_ms, None)?;

        if data.len() > u32::MAX as usize {
            return Err(Error::ScsiError {
                opcode: cdb[0],
                status: super::SCSI_STATUS_TRANSPORT_FAILURE,
                sense: None,
            });
        }

        let dxfer_direction = match direction {
            DataDirection::None => SG_DXFER_NONE,
            DataDirection::FromDevice => SG_DXFER_FROM_DEV,
            DataDirection::ToDevice => SG_DXFER_TO_DEV,
        };
        // Only pass a data buffer when transferring data; matches macOS/Windows.
        let (dxfer_len, dxferp) = if direction == DataDirection::None {
            (0u32, std::ptr::null_mut())
        } else {
            (data.len() as u32, data.as_mut_ptr())
        };
        let mut sense = [0u8; 32];
        let mut hdr = sg_header(
            cdb,
            cmd_len,
            (dxfer_direction, dxfer_len, dxferp),
            &mut sense,
            super::effective_timeout_ms(timeout_ms),
        );

        // The single blocking syscall: returns on response, kernel timeout,
        // or after the kernel's own error-recovery escalation. <100ms on a
        // healthy read; up to `timeout_ms` on a hung drive (host_status set).
        let ret = unsafe { libc::ioctl(self.fd, SG_IO as _, &mut hdr as *mut sg_io_hdr) };
        let exec_elapsed_ms = exec_t0.elapsed().as_millis() as u64;

        if ret < 0 {
            let errno = std::io::Error::last_os_error();
            let raw_errno = errno.raw_os_error().unwrap_or(0);
            tracing::warn!(
                target: "freemkv::scsi",
                phase = "ioctl_err",
                opcode = opcode,
                errno = raw_errno,
                exec_elapsed_ms,
                "ioctl(SG_IO) returned <0"
            );
            // Give the detached handle up, so that later commands can find the drive again.
            if device_is_gone(raw_errno) {
                if removal == Some(ALLOW) {
                    self.allow_transport_failed = true;
                }
                self.schedule_reopen();
            }
            let device = whereabouts(&self.whereabouts).path.clone();
            return Err(Self::ioctl_error(errno, &device));
        }

        // Transport-level failure (timeout, bridge wedge, bus error);
        // status may be 0, so surface 0xFF for `drive_has_disc` to detect.
        // Mask DRIVER_SENSE (0x08) first — it only flags sense-present.
        let driver_status_real = hdr.driver_status & !super::DRIVER_SENSE;
        if hdr.host_status != 0 || driver_status_real != 0 {
            tracing::warn!(
                target: "freemkv::scsi",
                phase = "transport_err",
                opcode = opcode,
                host_status = hdr.host_status,
                driver_status = hdr.driver_status,
                status = hdr.status,
                timeout_ms = hdr.timeout,
                exec_elapsed_ms,
                "transport-level failure (timeout / bridge wedge)"
            );

            if removal == Some(ALLOW) {
                self.allow_transport_failed = true;
            }
            self.schedule_reopen();

            return Err(Error::ScsiError {
                opcode: cdb[0],
                status: super::SCSI_STATUS_TRANSPORT_FAILURE,
                sense: None,
            });
        }

        // SCSI-level failure: non-zero status (typically CHECK CONDITION).
        // Parse the full SPC-4 sense triple so callers can route on
        // `ScsiSense::is_medium_error()` etc.
        if hdr.status != 0 {
            let parsed = super::sense_for_status(hdr.status, &sense, hdr.sb_len_wr);
            self.last_progress =
                parsed.and_then(|_| super::parse_sense_progress(&sense, hdr.sb_len_wr));
            tracing::trace!(
                target: "freemkv::scsi",
                phase = "scsi_err",
                opcode = opcode,
                status = hdr.status,
                sense_key = parsed.map_or(0, |s| s.sense_key),
                asc = parsed.map_or(0, |s| s.asc),
                ascq = parsed.map_or(0, |s| s.ascq),
                exec_elapsed_ms,
                "SCSI status non-zero"
            );
            return Err(Error::ScsiError {
                opcode: cdb[0],
                status: hdr.status,
                sense: parsed,
            });
        }

        // Compute in usize so 2-4 GiB transfers don't wrap through an i32
        // cast and report a large read as ~0 bytes. Negative resid is
        // clamped to 0 before subtracting.
        if removal == Some(ALLOW) {
            self.prevent_held = false;
        }
        let resid = hdr.resid.max(0) as usize;
        let bytes_transferred = (dxfer_len as usize).saturating_sub(resid);
        tracing::trace!(
            target: "freemkv::scsi",
            phase = "ok",
            opcode = opcode,
            bytes_transferred,
            exec_elapsed_ms,
            "execute() success"
        );
        Ok(ScsiResult {
            status: hdr.status,
            bytes_transferred,
            sense,
        })
    }
}

// Discovery + presence (Linux): `list_drives` walks sysfs type-5 nodes with an
// INQUIRY each; without sysfs it keeps every sg node `keep_unfiltered_node` keeps.
// `disc_presence` sends TEST UNIT READY; a wedge (0xFF, no sense) bubbles up.

/// SCSI peripheral type 5 = "CD-ROM device" (covers DVD, BD-ROM, BD-RE, etc.).
/// Stored in `/sys/class/scsi_generic/sgN/device/type` as ASCII decimal.
const SCSI_TYPE_OPTICAL: &str = "5";

/// The optical drives of this system, with their identity. Without sysfs every `/dev/sgN` is
/// probed and left out if it is no optical drive, is not there, or may not be opened by this
/// process.
pub(super) fn list_drives() -> Vec<super::DriveInfo> {
    let mut out = Vec::new();
    let (names, type_filtered) = enumerate_sg_names(Path::new("/sys/class"), Path::new("/dev"));
    for name in names {
        let Some(path) = usable_node(Path::new(SYSFS), Path::new("/dev"), &name) else {
            continue;
        };

        // Read sysfs-cached identity first: the kernel's own INQUIRY at
        // probe time, stashed under `.../sgN/device/`. Survives even when
        // the drive is wedged below the USB bridge and our INQUIRY times out.
        let (sysfs_vendor, sysfs_model, sysfs_firmware) = sysfs_identity(&name);
        let display_name = display_name(std::path::Path::new(SG_CLASS), &name, &path);

        // INQUIRY only: open the transport (which sends the drive nothing), ask, drop.
        let probed = SgIoTransport::open_with_errno(std::path::Path::new(&path))
            .map(|mut t| super::inquiry(&mut t));
        if !type_filtered {
            let probe = match &probed {
                Ok(Ok(r)) if super::is_optical_peripheral(&r.raw) => super::NodeProbe::Optical,
                Ok(Ok(_)) => super::NodeProbe::NotOptical,
                Ok(Err(_)) => super::NodeProbe::Unresponsive,
                Err((_, errno)) => super::open_failure_probe(*errno),
            };
            if !super::keep_unfiltered_node(probe) {
                continue;
            }
        }
        let info = match probed {
            Ok(Ok(r)) => super::DriveInfo {
                path: path.clone(),
                display_name,
                vendor: pick_identity(r.vendor_id, &sysfs_vendor),
                model: pick_identity(r.model, &sysfs_model),
                firmware: pick_identity(r.firmware, &sysfs_firmware),
            },
            // Present but unresponsive (wedged, busy, or sysfs-typed but denied):
            // listed from what sysfs knows, so autorip reports it, not an unplug.
            _ => super::DriveInfo {
                path: path.clone(),
                display_name,
                vendor: sysfs_vendor,
                model: sysfs_model,
                firmware: sysfs_firmware,
            },
        };
        out.push(info);
    }
    out
}

// Every name `list_drives` may have for the drive that `path` opens.
pub(super) fn names_of(path: &str) -> Vec<String> {
    let node = Path::new("/dev").join(path);
    let mut names = vec![path.to_string(), node.display().to_string()];
    let sg = SgIoTransport::resolve_to_sg(Path::new(path));
    names.push(sg.display().to_string());
    let real = std::fs::canonicalize(&node).ok();
    names.extend(real.map(|p| p.display().to_string()));
    names
}

/// Prefer the live INQUIRY answer over the sysfs-cached one, but fall
/// back to sysfs when the live answer is empty (wedge / bridge bug).
fn pick_identity(live: String, sysfs: &str) -> String {
    let trimmed = live.trim();
    if trimmed.is_empty() {
        sysfs.to_string()
    } else {
        live
    }
}

const SG_CLASS: &str = "/sys/class/scsi_generic";

// Whether this process may open the node for commands.
fn can_open(node: &Path) -> bool {
    let path = SgIoTransport::to_c_path(node);
    // SAFETY: `to_c_path` gives a NUL-terminated path that outlives the call.
    unsafe { libc::access(path.as_ptr().cast(), libc::R_OK | libc::W_OK) == 0 }
}

// The first node that can be opened, else the first: a drive that refuses us is still listed.
fn first_usable(nodes: &[PathBuf], can_open: impl Fn(&Path) -> bool) -> Option<&PathBuf> {
    nodes.iter().find(|n| can_open(n)).or(nodes.first())
}

/// The node to open the drive `name` by: its own, else that of its block device (a user or a
/// container may be given `/dev/srN` alone), else any node of this drive under another name.
/// `None` if there is none. A node known to be another drive's is never taken.
fn usable_node(sys: &Path, dev: &Path, name: &str) -> Option<String> {
    let class = if name.starts_with("sr") {
        "block"
    } else {
        "scsi_generic"
    };
    let device = sys.join("class").join(class).join(name).join("device");
    let drive = std::fs::canonicalize(device).ok();
    let behind =
        |node: &Path| std::fs::canonicalize(sysfs_node(device_at(node)?, sys)?.join("device")).ok();
    let block = display_name(&sys.join("class/scsi_generic"), name, "");
    let mut nodes: Vec<PathBuf> = [
        Some(std::ffi::OsStr::new(name)),
        Path::new(&block).file_name(),
    ]
    .into_iter()
    .flatten()
    .map(|n| dev.join(n))
    .filter(|p| p.exists())
    .filter(|p| drive.is_none() || behind(p).is_none_or(|d| Some(d) == drive))
    .collect();
    if drive.is_some() {
        for prefix in ["sg", "sr"] {
            let mut names = dev_nodes(dev, prefix);
            names.sort_by_key(|n| node_number(n));
            for node in names.into_iter().map(|n| dev.join(n)) {
                if !nodes.contains(&node) && behind(&node) == drive {
                    nodes.push(node);
                }
            }
        }
    }
    first_usable(&nodes, can_open).map(|p| p.display().to_string())
}

/// The `/dev/srN` users know for `sgN`, from `<sg_class>/sgN/device/block/`;
/// `path` when the node is already `srN` or sysfs has no block device for it.
fn display_name(sg_class: &std::path::Path, name: &str, path: &str) -> String {
    if name.starts_with("sr") {
        return path.to_string();
    }
    std::fs::read_dir(sg_class.join(name).join("device/block"))
        .into_iter()
        .flatten()
        .flatten()
        .map(|entry| entry.file_name().to_string_lossy().into_owned())
        .find(|block| block.starts_with("sr"))
        .map_or_else(|| path.to_string(), |sr| format!("/dev/{sr}"))
}

/// Read the kernel's cached INQUIRY identity strings for `sgN` from
/// `/sys/class/scsi_generic/sgN/device/{vendor,model,rev}`. Empty strings
/// when sysfs is unavailable (minimal container, non-Linux filesystem).
fn sysfs_identity(name: &str) -> (String, String, String) {
    let class = if name.starts_with("sr") {
        "block"
    } else {
        "scsi_generic"
    };
    let read = |field: &str| -> String {
        std::fs::read_to_string(format!("/sys/class/{class}/{name}/device/{field}"))
            .map(|s| super::printable(s.trim()))
            .unwrap_or_default()
    };
    (read("vendor"), read("model"), read("rev"))
}

/// Optical names from the kernel's lists under `sys_class`, and whether they are
/// type-filtered: type-5 `sg*` plus `sr*` with no sg node (SG_IO works on it). The
/// `scsi_generic` class is missing while the `sg` module is not loaded; then only `sr*`
/// is listed. Without sysfs, every `sg*` node in `dev`, unfiltered for INQUIRY checks.
pub(crate) fn enumerate_sg_names(sys_class: &Path, dev: &Path) -> (Vec<String>, bool) {
    let optical = |device: &Path| {
        std::fs::read_to_string(device.join("type")).is_ok_and(|t| t.trim() == SCSI_TYPE_OPTICAL)
    };
    let sg_class = sys_class.join("scsi_generic");
    let block_class = sys_class.join("block");
    let (sg_entries, block_entries) = (
        std::fs::read_dir(&sg_class),
        std::fs::read_dir(&block_class),
    );
    if sg_entries.is_err() && block_entries.is_err() {
        let mut names = dev_nodes(dev, "sg");
        names.sort_by_key(|name| node_number(name));
        return (names, false);
    }
    let mut names = Vec::new();
    for entry in sg_entries.into_iter().flatten().flatten() {
        let name = entry.file_name().to_string_lossy().to_string();
        // A non-optical or unreadable `type` (teardown race) is skipped.
        if name.starts_with("sg") && optical(&sg_class.join(&name).join("device")) {
            names.push(name);
        }
    }
    for entry in block_entries.into_iter().flatten().flatten() {
        let name = entry.file_name().to_string_lossy().to_string();
        let device = block_class.join(&name).join("device");
        let has_sg =
            std::fs::read_dir(device.join("scsi_generic")).is_ok_and(|mut e| e.next().is_some());
        if name.starts_with("sr") && !has_sg && optical(&device) {
            names.push(name);
        }
    }
    names.sort_by_key(|name| (name.starts_with("sr"), node_number(name)));
    (names, true)
}

/// `dev` entries named `<prefix><digits>`.
fn dev_nodes(dev: &Path, prefix: &str) -> Vec<String> {
    std::fs::read_dir(dev)
        .map(|entries| {
            entries
                .flatten()
                .map(|e| e.file_name().to_string_lossy().to_string())
                .filter(|name| {
                    name.strip_prefix(prefix)
                        .is_some_and(|n| !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit()))
                })
                .collect()
        })
        .unwrap_or_default()
}

fn node_number(name: &str) -> u32 {
    name.trim_start_matches(|c: char| c.is_ascii_alphabetic())
        .parse()
        .unwrap_or(u32::MAX)
}

// Request a reserve covering the maximum supported read, so reads can reuse it
// instead of allocating kernel pages per command. Best effort: a non-sg node refuses it.
fn reserve_sg_buffer(fd: i32) -> bool {
    let size: libc::c_int = SG_RESERVED_BYTES;
    // SAFETY: SG_SET_RESERVED_SIZE reads one int through the pointer during the call only.
    let ok =
        unsafe { libc::ioctl(fd, SG_SET_RESERVED_SIZE as _, &size as *const libc::c_int) } == 0;
    if !ok {
        tracing::trace!(target: "freemkv::scsi", fd, "SG_SET_RESERVED_SIZE refused");
    }
    ok
}

/// Send TEST UNIT READY directly — no transport, no reset, no side effects.
pub(super) fn disc_presence(path: &Path) -> Result<super::PresenceProbe> {
    let device = SgIoTransport::resolve_to_sg(path);
    let fd = SgIoTransport::open_fd(&device);
    if fd < 0 {
        return SgIoTransport::open_error(&device);
    }
    let cdb = [crate::scsi::SCSI_TEST_UNIT_READY, 0, 0, 0, 0, 0];
    let r = super::tur_disc_presence(|| {
        SgIoTransport::raw_command(fd, &cdb, crate::scsi::TUR_TIMEOUT_MS)
    });
    close_bounded(vec![fd]);
    r
}

/// Open a block device read-only (no O_DIRECT). Negative on failure. O_NONBLOCK: a blocking open
/// of an optical drive closes an open tray, fails while no disc is ready, and then unlocks the
/// tray. Reads on the handle block as usual.
pub(crate) fn open_block_ro(path: &str) -> i32 {
    let mut bytes = path.as_bytes().to_vec();
    bytes.push(0);
    // SAFETY: bytes is NUL-terminated and outlives the call.
    let fd = unsafe {
        libc::open(
            bytes.as_ptr() as *const libc::c_char,
            libc::O_RDONLY | libc::O_NONBLOCK | libc::O_CLOEXEC,
        )
    };
    if fd >= 0 {
        // Only the pages asked for: readahead would send a damaged disc many more reads.
        // SAFETY: fd was just opened; fadvise passes no pointers.
        let _ = unsafe { libc::posix_fadvise(fd, 0, 0, libc::POSIX_FADV_RANDOM) };
    }
    fd
}

/// Whether the open block node `fd` is on the same drive as the node `opened`. By device number:
/// a container can map a node under any name. True where sysfs does not know one of them.
pub(crate) fn is_same_drive(opened: &Path, fd: i32) -> bool {
    match (device_at(opened), device_of(fd)) {
        (Some(a), Some(b)) => same_drive(a, b, Path::new(SYSFS)),
        _ => true,
    }
}

/// [`is_same_drive`] of two nodes, asked before either is opened.
pub(crate) fn names_same_drive(a: &Path, b: &Path) -> bool {
    match (device_at(a), device_at(b)) {
        (Some(a), Some(b)) => same_drive(a, b, Path::new(SYSFS)),
        _ => true,
    }
}

fn same_drive(a: DeviceNo, b: DeviceNo, sys: &Path) -> bool {
    let drive = |n: DeviceNo| std::fs::canonicalize(sysfs_node(n, sys)?.join("device")).ok();
    match (drive(a), drive(b)) {
        (Some(a), Some(b)) => a == b,
        _ => true,
    }
}

/// Close a block fd opened by [`open_block_ro`]; the caller must not reuse it. The last close of
/// a node makes the kernel unlock the tray, which a wedged drive can hold up for a long time, so
/// the wait is bounded.
pub(crate) fn close_block_fd(fd: i32) {
    close_bounded(vec![fd]);
}

fn close_all(fds: &[i32]) {
    for &fd in fds {
        // SAFETY: the caller owns each fd and hands it over exactly once.
        unsafe { libc::close(fd) };
    }
}

// Close `fds` without waiting longer than `DROP_UNLOCK_WAIT` for a wedged drive.
fn close_bounded(fds: Vec<i32>) {
    if fds.is_empty() {
        return;
    }
    let theirs = fds.clone();
    match run_bounded(DROP_UNLOCK_WAIT, move || close_all(&theirs), || {}) {
        Ok(true) => {}
        Ok(false) => {
            tracing::warn!(target: "freemkv::scsi", phase = "block_close", "the drive holds up the close of its device; going on without waiting");
        }
        // No thread was started, so nothing is closed yet.
        Err(_) => close_all(&fds),
    }
}

// The range widened to whole pages, as (offset, length): posix_fadvise(2) ignores a request to
// drop part of a page.
fn page_range(offset: i64, len: usize, page: usize) -> (i64, i64) {
    let page = page as i64;
    let start = offset - offset % page;
    let end = (offset + len as i64 + page - 1) / page * page;
    (start, end - start)
}

/// Drop the page cache for every page the range touches, then `pread` into `buf` at `offset`.
/// Returns the byte count, or a negative value on error (errno set).
pub(crate) fn pread_uncached(fd: i32, buf: &mut [u8], offset: i64) -> isize {
    // SAFETY: sysconf has no preconditions.
    let page = usize::try_from(unsafe { libc::sysconf(libc::_SC_PAGESIZE) });
    let page = page.ok().filter(|&p| p > 0).unwrap_or(4096);
    let (start, whole) = page_range(offset, buf.len(), page);
    // SAFETY: fd is a live block fd; fadvise passes no pointers.
    let _ = unsafe { libc::posix_fadvise(fd, start, whole, libc::POSIX_FADV_DONTNEED) };
    // SAFETY: buf is a valid writable slice of buf.len() bytes.
    unsafe { libc::pread(fd, buf.as_mut_ptr() as *mut libc::c_void, buf.len(), offset) }
}

#[cfg(test)]
#[path = "linux_recovery_device_tests.rs"]
mod recovery_device_tests;

#[cfg(test)]
#[path = "linux_drive_identity_tests.rs"]
mod drive_identity_tests;

// ── CDB guard wiring ───────────────────────────────────────────────────────
#[cfg(test)]
#[path = "linux_open_error_tests.rs"]
mod open_error_tests;

#[cfg(test)]
#[path = "linux_raw_command_cdb_guard_tests.rs"]
mod raw_command_cdb_guard_tests;

#[cfg(test)]
#[path = "linux_enumerate_tests.rs"]
mod enumerate_tests;

#[cfg(test)]
#[path = "linux_reserve_tests.rs"]
mod reserve_tests;

#[cfg(test)]
#[path = "linux_transfer_limit_tests.rs"]
mod transfer_limit_tests;
