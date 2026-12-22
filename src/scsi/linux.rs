//! Linux SCSI transport via synchronous blocking SG_IO ioctl.
//!
//! `execute()` is one syscall: `ioctl(fd, SG_IO, &hdr)` blocks until the
//! kernel completes the command (success, error, or its own timeout). No
//! userspace abort or SG_SCSI_RESET: the kernel mid-layer runs its own error
//! ladder. On a transport-level failure the fd is closed and reopened (on
//! detached threads, see `fd_handoff`), so the fd is NOT stable across one.

use super::fd_handoff::{
    AtomicBool, AtomicI32, DropUnlock, await_recovered_fd, claim_for_teardown, drop_unlock_fd,
    drop_unlock_plan, publish_recovered_fd, release_recovery_slot, reserve_recovery_slot,
    take_recovered_fd,
};
use super::{DataDirection, ScsiResult, ScsiTransport};
use crate::error::{Error, Result};
use std::path::Path;
use std::sync::Arc;

const SG_IO: u32 = 0x2285;
const SG_DXFER_NONE: i32 = -1;
const SG_DXFER_TO_DEV: i32 = -2;
const SG_DXFER_FROM_DEV: i32 = -3;
const SG_FLAG_Q_AT_HEAD: u32 = 0x10;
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
/// A sustained bridge wedge would otherwise spawn 2 threads per failed ioctl
/// with no bound; past the cap, recovery runs inline instead of spawning.
const MAX_RECOVERY_THREADS: usize = 8;
static RECOVERY_THREADS: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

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

pub struct SgIoTransport {
    // Private: execute()/Drop close whatever these hold, so safe code outside
    // must never be able to plant a descriptor it does not own (I/O safety).
    fd: i32,
    device_path: std::path::PathBuf,
    max_transfer: usize,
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
    reopen_pending: Arc<std::sync::atomic::AtomicUsize>,
    /// The last command's sense-key specific progress indication (§2.11).
    last_progress: Option<u16>,
}

/// Conservative fallback when Linux does not expose a queue limit.
const FALLBACK_TRANSFER_BYTES: usize = 120 * 1024;

/// Resolve the block queue behind an SG or block device and read its limits.
fn detect_transfer_limit(sys: &Path, device: &Path) -> usize {
    let Some(name) = device.file_name().and_then(|n| n.to_str()) else {
        return FALLBACK_TRANSFER_BYTES;
    };

    let block = if name.starts_with("sg") {
        let dir = sys
            .join("class/scsi_generic")
            .join(name)
            .join("device/block");
        std::fs::read_dir(dir)
            .ok()
            .and_then(|entries| entries.flatten().next())
            .map(|entry| entry.file_name())
    } else {
        Some(std::ffi::OsString::from(name))
    };

    let Some(block) = block else {
        return FALLBACK_TRANSFER_BYTES;
    };

    let queue = sys.join("block").join(block).join("queue");

    ["max_hw_sectors_kb", "max_sectors_kb"]
        .iter()
        .filter_map(|field| std::fs::read_to_string(queue.join(field)).ok())
        .filter_map(|value| value.trim().parse::<usize>().ok())
        .filter(|&kb| kb >= 2)
        .filter_map(|kb| kb.checked_mul(1024))
        .min()
        .unwrap_or(FALLBACK_TRANSFER_BYTES)
        .min(SG_RESERVED_BYTES as usize)
}

impl SgIoTransport {
    // Shared by cancellable Drive preparation and token-free raw execution.
    // Once claimed, an fd immediately becomes transport-owned, even if Stop
    // races publication; Drive performs the final check before SG_IO dispatch.
    fn prepare_fd(&mut self, timeout_ms: u32, halt: Option<&crate::halt::Halt>) -> Result<()> {
        if let Some(halt) = halt {
            halt.check()?;
        }
        let t0 = std::time::Instant::now();
        // Check if a background recovery has produced a new fd.
        if let Some(recovered) = take_recovered_fd(&self.fd_recovery) {
            // Close the old fd if it's still valid.
            if self.fd >= 0 {
                unsafe { libc::close(self.fd) };
            }
            self.fd = recovered;
        } else if self.fd < 0 {
            // A transport fault reopens on a thread: wait for it (up to this
            // command's timeout) rather than fail the next command as an unplug.
            let budget = std::time::Duration::from_millis(u64::from(super::effective_timeout_ms(
                timeout_ms,
            )));
            match await_recovered_fd(&self.fd_recovery, &self.reopen_pending, budget, halt)? {
                Some(recovered) => self.fd = recovered,
                None => {
                    tracing::warn!(
                        target: "freemkv::scsi",
                        device = %self.device_path.display(),
                        waited_ms = t0.elapsed().as_millis() as u64,
                        "no device handle after a transport fault; the reopen did not complete"
                    );
                    return Err(Error::DeviceNotFound {
                        path: self.device_path.display().to_string(),
                    });
                }
            }
        }

        Ok(())
    }

    /// Open a SCSI device for use.
    pub fn open(device: &Path) -> Result<Self> {
        Self::open_with_errno(device).map_err(|(e, _)| e)
    }

    // `open`, also handing back the failed open(2)'s errno.
    fn open_with_errno(device: &Path) -> std::result::Result<Self, (Error, Option<i32>)> {
        let device = Self::resolve_to_sg(device);
        let fd = Self::open_fd(&device);
        if fd < 0 {
            let err = std::io::Error::last_os_error();
            return Err((Self::map_open_error(&err, &device), err.raw_os_error()));
        }
        reserve_sg_buffer(fd);
        let max_transfer = detect_transfer_limit(Path::new("/sys"), &device);
        Ok(SgIoTransport {
            max_transfer,
            fd,
            device_path: device,
            fd_recovery: Arc::new(AtomicI32::new(super::fd_handoff::EMPTY)),
            prevent_held: false,
            allow_transport_failed: false,
            dead: Arc::new(AtomicBool::new(false)),
            reopen_pending: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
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

    // Close the dead/detached fd and reopen in the background (with inline fallback
    // if the recovery-thread cap is reached or spawning fails).
    fn schedule_reopen(&mut self) {
        let old_fd = self.fd;
        self.fd = -1;
        let path = self.device_path.clone();
        let recovery = self.fd_recovery.clone();
        let dead = self.dead.clone();

        // Cap outstanding recovery threads (past MAX a sustained wedge spawns
        // unbounded threads); the atomic reservation lives in `fd_handoff`. A
        // failed spawn (resource limit) gives the slot back and works inline.
        let closed_async = reserve_recovery_slot(&RECOVERY_THREADS, MAX_RECOVERY_THREADS) && {
            let spawned = std::thread::Builder::new().spawn(move || {
                if old_fd >= 0 {
                    unsafe { libc::close(old_fd) };
                }
                release_recovery_slot(&RECOVERY_THREADS);
            });
            if spawned.is_err() {
                release_recovery_slot(&RECOVERY_THREADS);
            }
            spawned.is_ok()
        };
        if !closed_async && old_fd >= 0 {
            unsafe { libc::close(old_fd) };
        }

        let reopened_async = reserve_recovery_slot(&RECOVERY_THREADS, MAX_RECOVERY_THREADS) && {
            let thread_path = path.clone();
            let pending = self.reopen_pending.clone();
            pending.fetch_add(1, std::sync::atomic::Ordering::AcqRel);
            let thread_pending = pending.clone();
            let spawned = std::thread::Builder::new().spawn(move || {
                let new_fd = Self::reopen_fd(&thread_path);
                if new_fd >= 0 {
                    // Hand the fd to the transport. Comes back to us only if
                    // nobody there will ever close it: another recovery thread
                    // won the slot, or Drop already tore the transport down.
                    if let Some(orphan) = publish_recovered_fd(&recovery, &dead, new_fd) {
                        unsafe { libc::close(orphan) };
                    }
                }
                // After the publish: a waiter that sees zero re-checks the slot.
                thread_pending.fetch_sub(1, std::sync::atomic::Ordering::AcqRel);
                release_recovery_slot(&RECOVERY_THREADS);
            });
            if spawned.is_err() {
                pending.fetch_sub(1, std::sync::atomic::Ordering::AcqRel);
                release_recovery_slot(&RECOVERY_THREADS);
            }
            spawned.is_ok()
        };
        if !reopened_async {
            // Over the cap or no thread: reopen inline (blocking this call
            // briefly); a failure leaves fd < 0 (DeviceNotFound from then on).
            let new_fd = Self::reopen_fd(&path);
            if new_fd >= 0 {
                self.fd = new_fd;
            }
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
        let mut hdr: sg_io_hdr = unsafe { std::mem::zeroed() };
        hdr.interface_id = b'S' as i32;
        hdr.dxfer_direction = SG_DXFER_NONE;
        hdr.cmd_len = cmd_len;
        hdr.mx_sb_len = sense.len() as u8;
        hdr.dxfer_len = 0;
        hdr.dxferp = std::ptr::null_mut();
        hdr.cmdp = cdb.as_ptr();
        hdr.sbp = sense.as_mut_ptr();
        hdr.timeout = timeout_ms;
        hdr.flags = SG_FLAG_Q_AT_HEAD;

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

    fn to_c_path(device: &Path) -> Vec<u8> {
        use std::os::unix::ffi::OsStrExt;
        let path_bytes = device.as_os_str().as_bytes();
        let mut c_path = Vec::with_capacity(path_bytes.len() + 1);
        c_path.extend_from_slice(path_bytes);
        c_path.push(0);
        c_path
    }

    /// Resolve /dev/sr* -> /dev/sg* via sysfs. If already sg, returns as-is.
    /// Falls back to the original path if resolution fails.
    fn resolve_to_sg(device: &Path) -> std::path::PathBuf {
        // A bare node name (`sr0`, `sg3`) is that node under /dev, as `/dev/sr0` is.
        let dev_path;
        let device = if device.parent() == Some(Path::new("")) {
            dev_path = Path::new("/dev").join(device);
            dev_path.as_path()
        } else {
            device
        };
        let dev_name = match device.file_name().and_then(|n| n.to_str()) {
            Some(n) => n,
            None => return device.to_path_buf(),
        };

        if dev_name.starts_with("sg") {
            return device.to_path_buf();
        }

        if dev_name.starts_with("sr") {
            let sg_dir = format!("/sys/class/block/{}/device/scsi_generic", dev_name);
            if let Ok(mut entries) = std::fs::read_dir(&sg_dir)
                && let Some(Ok(entry)) = entries.next()
            {
                let sg_name = entry.file_name();
                return std::path::PathBuf::from(format!("/dev/{}", sg_name.to_string_lossy()));
            }
        }

        device.to_path_buf()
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
        let close_all = move |fds: &[i32]| {
            for &f in fds {
                unsafe { libc::close(f) };
            }
        };
        let unlock = drop_unlock_fd(
            self.prevent_held,
            self.allow_transport_failed,
            self.fd,
            recovered,
        );
        let unlock_inline = |fd: i32| {
            let _ = Self::raw_command(fd, &ALLOW_MEDIUM_REMOVAL, 3_000);
            close_all(&owned);
        };
        // Cap full = SG_IO calls already stuck: close without ALLOW rather than
        // block here on the kernel EH ladder. Only a failed spawn (a resource
        // limit, not a wedge) sends ALLOW inline.
        let slot =
            unlock.is_some() && reserve_recovery_slot(&RECOVERY_THREADS, MAX_RECOVERY_THREADS);
        match drop_unlock_plan(unlock, slot) {
            DropUnlock::Skip => close_all(&owned),
            DropUnlock::Detached(fd) => {
                let fds = owned.clone();
                let spawned = std::thread::Builder::new().spawn(move || {
                    let _ = Self::raw_command(fd, &ALLOW_MEDIUM_REMOVAL, 3_000);
                    close_all(&fds);
                    release_recovery_slot(&RECOVERY_THREADS);
                });
                // Spawn failed: the slot is ours to give back, and the lock still
                // needs clearing (closing the fd does not release PREVENT).
                if spawned.is_err() {
                    release_recovery_slot(&RECOVERY_THREADS);
                    unlock_inline(fd);
                }
            }
        }
    }
}

impl ScsiTransport for SgIoTransport {
    fn max_transfer_bytes(&self) -> usize {
        self.max_transfer
    }

    fn prepare(&mut self, timeout_ms: u32, halt: Option<&crate::halt::Halt>) -> Result<()> {
        self.prepare_fd(timeout_ms, halt)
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
            Some(PREVENT) => self.prevent_held = true,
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
        let mut hdr: sg_io_hdr = unsafe { std::mem::zeroed() };
        hdr.interface_id = b'S' as i32;
        hdr.dxfer_direction = dxfer_direction;
        hdr.cmd_len = cmd_len;
        hdr.mx_sb_len = sense.len() as u8;
        hdr.dxfer_len = dxfer_len;
        hdr.dxferp = dxferp;
        hdr.cmdp = cdb.as_ptr();
        hdr.sbp = sense.as_mut_ptr();
        hdr.timeout = super::effective_timeout_ms(timeout_ms);
        hdr.flags = SG_FLAG_Q_AT_HEAD;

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
            // A USB drive reset/re-enumeration often fails ioctl(SG_IO) directly with
            // ENODEV/ENXIO/EIO rather than returning 0 with host_status != 0. Close the
            // detached fd and schedule reopen so subsequent commands can recover cleanly.
            if matches!(raw_errno, libc::ENODEV | libc::ENXIO | libc::EIO) {
                if removal == Some(ALLOW) {
                    self.allow_transport_failed = true;
                }
                self.schedule_reopen();
            }
            return Err(Error::IoError { source: errno });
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

/// Maximum sg index probed in the fallback path when sysfs is unavailable.
/// Linux assigns `/dev/sgN` sequentially per host adapter; 16 covers any
/// realistic homelab (typical PERC + USB optical = ≤8 nodes).
pub(super) fn list_drives() -> Vec<super::DriveInfo> {
    let mut out = Vec::new();
    let (names, type_filtered) = enumerate_sg_names(Path::new("/sys/class"), Path::new("/dev"));
    for name in names {
        let path = format!("/dev/{name}");
        if !std::path::Path::new(&path).exists() {
            continue;
        }

        // Read sysfs-cached identity first: the kernel's own INQUIRY at
        // probe time, stashed under `.../sgN/device/`. Survives even when
        // the drive is wedged below the USB bridge and our INQUIRY times out.
        let (sysfs_vendor, sysfs_model, sysfs_firmware) = sysfs_identity(&name);
        let display_name = display_name(std::path::Path::new(SG_CLASS), &name, &path);

        // INQUIRY-only probe — open transport, run INQUIRY, drop. No
        // identify, no init, no firmware reset preamble's secondary
        // commands beyond what `SgIoTransport::open` already does.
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
            .map(|s| s.trim().to_string())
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
    unsafe { libc::close(fd) };
    r
}

/// Open a block device read-only (no O_DIRECT). Negative on failure.
pub(crate) fn open_block_ro(path: &str) -> i32 {
    let mut bytes = path.as_bytes().to_vec();
    bytes.push(0);
    // SAFETY: bytes is NUL-terminated and outlives the call.
    unsafe {
        libc::open(
            bytes.as_ptr() as *const libc::c_char,
            libc::O_RDONLY | libc::O_CLOEXEC,
        )
    }
}

/// Close a block fd opened by [`open_block_ro`]; the caller must not reuse it.
pub(crate) fn close_block_fd(fd: i32) {
    // SAFETY: the caller owns fd and passes it here exactly once.
    unsafe { libc::close(fd) };
}

/// Drop the page cache for the range, then `pread` into `buf` at `offset`.
/// Returns the byte count, or a negative value on error (errno set).
pub(crate) fn pread_uncached(fd: i32, buf: &mut [u8], offset: i64) -> isize {
    // SAFETY: fd is a live block fd; fadvise passes no pointers.
    let _ = unsafe { libc::posix_fadvise(fd, offset, buf.len() as i64, libc::POSIX_FADV_DONTNEED) };
    // SAFETY: buf is a valid writable slice of buf.len() bytes.
    unsafe { libc::pread(fd, buf.as_mut_ptr() as *mut libc::c_void, buf.len(), offset) }
}

#[cfg(test)]
#[path = "linux_recovery_device_tests.rs"]
mod recovery_device_tests;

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
