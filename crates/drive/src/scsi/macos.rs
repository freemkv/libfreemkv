//! macOS SCSI transport: IOKit SCSITaskDeviceInterface with exclusive access.
//!
//! Single dispatch path: **all** CDBs go through `SCSITaskDeviceInterface::ExecuteTaskSync`,
//! 1:1 with the Linux SG_IO backend. The C shim (`macos_shim.c`) unmounts, opens, and obtains
//! exclusive access before dispatch.
//!
//! Drive enumeration and the media-presence probe use the IOKit registry directly and never
//! take exclusive access.

use super::hold_mark::{HoldMark, RELEASE_SETTLE};
use super::reopen::{ReopenTarget, SeenDrive, reopen_budget, reopen_within};
use super::{DataDirection, ScsiResult, ScsiTransport};
use crate::error::{Error, Result};
use crate::halt::Halt;
use std::ffi::c_void;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

// Native calls run on the operation thread, retaining its diagnostic subscriber.
#[unsafe(no_mangle)]
extern "C" fn freemkv_macos_diagnostic(message: *const std::ffi::c_char) {
    if message.is_null() {
        return;
    }
    // Never unwind through the C ABI, including if a subscriber panics.
    let _ = std::panic::catch_unwind(|| {
        let message = unsafe { std::ffi::CStr::from_ptr(message) }.to_string_lossy();
        // The text has device names in it: escaped, so none can forge a line or drive a terminal.
        tracing::debug!(
            target: "drive::scsi::macos",
            message = %message.escape_debug(),
            "macOS transport"
        );
    });
}

const K_SENSE_DATA_SIZE: usize = 32;

/// Max CDB length the SCSI commands this library issues ever use. An
/// over-length CDB is rejected (never clamped) before the `cdb_len` reaches
/// the shim, so a pathological >255-byte slice can't wrap a `u8`.
const K_MAX_CDB_SIZE: usize = 16;

// The C shim uses a single global IOKit handle, so only one MacScsiTransport may exist at a
// time — a second open() would race the shared handle with the first drop().
static OPEN: AtomicBool = AtomicBool::new(false);

// The drive held or let go last, for `disc_presence`. Never locked across a shim call.
static HOLD: Mutex<HoldMark> = Mutex::new(HoldMark::new());

fn hold() -> MutexGuard<'static, HoldMark> {
    HOLD.lock().unwrap_or_else(PoisonError::into_inner)
}

// Serializes the tests that read or take the process-global OPEN bit and shim handle.
#[cfg(test)]
pub(super) static SHIM_TEST_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

#[repr(C)]
#[derive(Copy, Clone)]
struct ShimDriveInfo {
    device_selector: [u8; 32],
    vendor: [u8; 32],
    model: [u8; 48],
    firmware: [u8; 16],
    bsd_name: [u8; 32],
}

// shim_open_exclusive's result when the cancel byte was set (`SHIM_CANCELLED` in the shim).
const SHIM_CANCELLED: i32 = -6;

// Apple SCSITask.h: only TASK_COMPLETE (2) and LINK_COMMAND_COMPLETE (3) carry an
// SPC-4 SCSI status; SERVICE_DELIVERY_OR_TARGET_FAILURE (1) puts a delivery error (1..=5)
// in task_status (e.g. 4 = kSCSITaskStatus_DeviceNotPresent).
const K_SCSI_SERVICE_RESPONSE_TASK_COMPLETE: u8 = 2;
const K_SCSI_SERVICE_RESPONSE_LINK_COMMAND_COMPLETE: u8 = 3;

unsafe extern "C" {
    fn shim_open_exclusive(bsd_name: *const u8, cancel: *const u8) -> i32;
    fn shim_open_quick(bsd_name: *const u8) -> i32;
    fn shim_open_within(bsd_name: *const u8, cancel: *const u8, budget_ms: u32) -> i32;
    fn shim_close();
    fn shim_last_open_kr() -> i32;
    fn shim_execute(
        cdb: *const u8,
        cdb_len: u8,
        buf: *mut u8,
        buf_len: u32,
        data_in: i32,
        sense_out: *mut u8,
        sense_len: u32,
        task_status_out: *mut u8,
        service_response_out: *mut u8,
        transfer_count: *mut u64,
        timeout_ms: u32,
    ) -> i32;
    fn shim_list_drives(out: *mut ShimDriveInfo, max_entries: i32, incomplete: *mut i32) -> i32;
    fn shim_media_present(bsd_name: *const u8) -> i32;
    fn shim_drive_serial(selector: *const u8, out: *mut u8, out_len: usize) -> i32;
    fn shim_drive_port(selector: *const u8, out: *mut u32) -> i32;
    fn shim_diskutil(verb: *const std::ffi::c_char, bsd_name: *const std::ffi::c_char);
    fn shim_is_mounted(bsd_name: *const std::ffi::c_char) -> i32;
    fn shim_disk_events_begin() -> *mut c_void;
    fn shim_disk_events_wait(events: *mut c_void, ms: u32) -> i32;
    fn shim_disk_events_end(events: *mut c_void);
}

// Strip the /dev/ (or raw-device /dev/r) prefix off a device path,
// yielding the BSD name the shim's IOKit lookups take. Shared by
// MacScsiTransport::open and disc_presence so they can't disagree.
fn bsd_name_of(device: &Path) -> Result<&str> {
    let dev_str = device.to_str().ok_or_else(|| Error::DeviceNotFound {
        path: device.display().to_string(),
    })?;
    Ok(dev_str
        .strip_prefix("/dev/r")
        .or_else(|| dev_str.strip_prefix("/dev/"))
        .unwrap_or(dev_str))
}

// The token's flag as the shim's `const volatile uint8_t *` cancel byte; valid while `halt` is.
fn cancel_byte(halt: &Halt) -> *const u8 {
    halt.as_arc().as_ptr().cast_const().cast()
}

// Maps a shim_open_exclusive failure sentinel (negative rc, not an IOReturn) to its typed Error
// variant; `kr` is the IOReturn behind it. Standalone so the mapping can be unit-tested.
fn map_shim_open_error(rc: i32, path: String, kr: u32) -> Error {
    match rc {
        // The caller's token was cancelled during an open wait (§2.9 M2).
        SHIM_CANCELLED => Error::Halted,
        // -2/-3/-4: IOCreatePlugInInterfaceForService /
        // QueryInterface MMCDeviceInterface /
        // GetSCSITaskDeviceInterface failed.
        -4..=-2 => Error::IoKitPluginFailed { path, kr },
        // -5: ObtainExclusiveAccess failed.
        -5 => match kr {
            // kIOReturnNoDevice, kIOReturnOffline, kIOReturnNotAttached, MACH_SEND_INVALID_DEST:
            // the drive went away meanwhile.
            0xE000_02C0 | 0xE000_02D7 | 0xE000_02D9 | 0x1000_0003 => Error::DeviceNotFound { path },
            // kIOReturnNotPrivileged.
            0xE000_02C1 => Error::DevicePermission { path },
            // Held by another process.
            _ => Error::DeviceLocked { path, kr },
        },
        // -1 and anything else: device not present.
        _ => Error::DeviceNotFound { path },
    }
}

// Opens the held drive again as `node`. The mark comes first, as in `open`: the shim hides the
// medium while it works. A failed open leaves the mark as it was.
fn reopen_marked(node: &str, open: impl FnOnce() -> i32) -> i32 {
    let before = {
        let mut mark = hold();
        let before = mark.clone();
        mark.retake(node);
        before
    };
    let rc = open();
    match rc {
        0 => {}
        // Hidden from now on, not since the fault.
        SHIM_CANCELLED => hold().release(Instant::now()),
        _ => hold().put_back(before),
    }
    rc
}

// The drives present, as the reopen after a fault compares them; `None` if IOKit cannot say.
fn seen_drives() -> Option<Vec<SeenDrive>> {
    let (drives, complete) = listed_drives();
    complete.then(|| drives.iter().map(seen_drive).collect())
}

fn seen_drive(d: &super::DriveInfo) -> SeenDrive {
    let node = bsd_name_of(Path::new(&d.path)).unwrap_or(&d.path);
    // A registry entry is never reused; a `diskN` name goes to the next disc mounted.
    let entry = if node.starts_with("ioreg:") { node } else { "" };
    SeenDrive {
        entry: entry.to_string(),
        place: drive_port(node),
        node: node.to_string(),
        vendor: d.vendor.clone(),
        model: d.model.clone(),
        firmware: d.firmware.clone(),
        serial: drive_serial(node),
    }
}

// The USB serial number of the drive behind an `ioreg:` selector; empty when it has none.
fn drive_serial(selector: &str) -> String {
    let mut selector = selector.as_bytes().to_vec();
    selector.push(0);
    let mut serial = [0u8; 128];
    // SAFETY: `selector` is NUL-terminated and the shim writes at most `serial.len()` bytes,
    // both only during the call.
    unsafe { shim_drive_serial(selector.as_ptr(), serial.as_mut_ptr(), serial.len()) };
    cstr_to_str(&serial).trim().to_string()
}

// The USB port the drive behind an `ioreg:` selector is plugged into: the same after it was
// away, when its registry entry is a new one. Empty for a drive that is not on USB.
fn drive_port(selector: &str) -> String {
    let mut selector = selector.as_bytes().to_vec();
    selector.push(0);
    let mut location = 0u32;
    // SAFETY: `selector` is NUL-terminated and the shim writes one u32, both during the call.
    match unsafe { shim_drive_port(selector.as_ptr(), &mut location) } {
        1 => format!("usb:{location:08x}"),
        _ => String::new(),
    }
}

// What tells the drive `selector` names from the others present. A drive the listing does not
// show leaves nothing to find it by again. Also every name it goes by, and whether the system
// shows a disc in it.
fn capture_reopen_target(selector: &str) -> (ReopenTarget, Vec<String>, bool) {
    let drives = list_drives();
    let present: Vec<SeenDrive> = drives.iter().map(seen_drive).collect();
    drives
        .iter()
        .zip(&present)
        .find(|(d, seen)| d.path == selector || d.display_name == selector || seen.node == selector)
        .map_or_else(
            || {
                let names = vec![selector.to_string()];
                (ReopenTarget::default(), names, false)
            },
            |(d, seen)| {
                let names = vec![selector.to_string(), d.path.clone(), d.display_name.clone()];
                let disc_seen = d.display_name != d.path;
                (ReopenTarget::new(seen.clone(), &present), names, disc_seen)
            },
        )
}

fn delivery_status_name(task_status: u8) -> &'static str {
    match task_status {
        1 => "TaskTimeoutOccurred",
        2 => "ProtocolTimeoutOccurred",
        3 => "DeviceNotResponding",
        4 => "DeviceNotPresent",
        5 => "DeliveryFailure",
        0xFF => "NoStatus",
        _ => "Unknown",
    }
}

pub struct MacScsiTransport {
    /// The last command's sense-key specific progress indication (§2.11).
    last_progress: Option<u16>,
    /// Target identity for reopen-after-fault (`None` for selftest fake devices).
    reopen_target: Option<ReopenTarget>,
    /// True after a transport fault closed the IOKit handle; cleared once reopened.
    handle_dead: bool,
    /// True once a bounded reopen wait timed out, preventing repeated multi-second
    /// stalls on subsequent commands while the drive remains gone.
    reopen_exhausted: bool,
    /// The drive left the bus and was found again; `prepare` has not said so yet.
    came_back: bool,
    /// The shim's result and IOReturn for the last reopen that failed.
    last_reopen_error: Option<(i32, i32)>,
}

impl MacScsiTransport {
    /// Open `device`; every wait inside the shim's open ends within a slice of `halt`
    /// being cancelled, and a cancelled open is [`Error::Halted`] (stop design §2.9 M2).
    pub fn open(device: &Path, halt: &Halt) -> Result<Self> {
        let bsd_name = bsd_name_of(device)?;
        let (reopen_target, names, disc_seen) = capture_reopen_target(bsd_name);

        // Enforce single-instance: the shim's global handle can't back two
        // live transports safely. Bail rather than corrupt shared state.
        if OPEN.swap(true, Ordering::Acquire) {
            return Err(Error::DeviceLocked {
                path: bsd_name.to_string(),
                kr: 0,
            });
        }

        // Before the shim takes the drive, which hides its medium.
        let before = {
            let mut mark = hold();
            let before = mark.clone();
            mark.take(names, disc_seen, Instant::now());
            before
        };

        let mut bsd_c = bsd_name.as_bytes().to_vec();
        bsd_c.push(0);

        let rc = unsafe { shim_open_exclusive(bsd_c.as_ptr(), cancel_byte(halt)) };
        if rc != 0 {
            // Before the flag: the next open overwrites it.
            let kr = unsafe { shim_last_open_kr() } as u32;
            if rc == SHIM_CANCELLED {
                // The drive may have been held already, and its medium is hidden for a while.
                hold().release(Instant::now());
            } else {
                hold().put_back(before);
            }
            // Release the single-instance lock taken by the OPEN.swap above;
            // a failed open must not leave it held or every later open wedges.
            OPEN.store(false, Ordering::Release);
            return Err(map_shim_open_error(rc, bsd_name.to_string(), kr));
        }

        Ok(MacScsiTransport {
            last_progress: None,
            reopen_target: Some(reopen_target),
            handle_dead: false,
            reopen_exhausted: false,
            came_back: false,
            last_reopen_error: None,
        })
    }

    fn mark_faulted(&mut self) {
        let Some(target) = self.reopen_target.as_mut() else {
            return;
        };
        // First of all: who else is there now?
        target.note_present(seen_drives().as_deref());
        unsafe { shim_close() };
        hold().release(Instant::now());
        self.handle_dead = true;
        self.reopen_exhausted = false;
        self.last_reopen_error = None;
    }

    /// One attempt to find the drive again and reopen it. With a token it is the full open
    /// (unmount, exclusive-access retries) within `limit`, every wait ended by a Stop. Without
    /// one nothing could end those waits, so it is the shim's quick open, which waits for
    /// nothing and fails while the disc is mounted or another process holds the drive.
    fn try_reopen_once(&mut self, limit: Duration, halt: Option<&Halt>) -> Result<bool> {
        if let Some(h) = halt {
            h.check()?;
        }
        let Some(target) = self.reopen_target.as_mut() else {
            return Ok(false);
        };
        let Some(drive) = seen_drives().and_then(|present| target.find(&present)) else {
            return Ok(false);
        };
        let mut sel_c = drive.node.as_bytes().to_vec();
        sel_c.push(0);
        let budget_ms = u32::try_from(limit.as_millis()).unwrap_or(u32::MAX);
        let rc = reopen_marked(&drive.node, || match halt {
            Some(h) => unsafe { shim_open_within(sel_c.as_ptr(), cancel_byte(h), budget_ms) },
            None => unsafe { shim_open_quick(sel_c.as_ptr()) },
        });
        if rc == SHIM_CANCELLED {
            return Err(Error::Halted);
        }
        if rc == 0 {
            tracing::info!(
                target: "drive::scsi::macos",
                old_selector = target.node(),
                new_selector = %drive.node,
                "macOS drive reopened after transport fault"
            );
            self.came_back |= target.came_back(&drive);
            target.moved_to(drive);
            self.handle_dead = false;
            self.reopen_exhausted = false;
            self.last_reopen_error = None;
            return Ok(true);
        }
        // SAFETY: a plain read of the static the open above wrote.
        let kr = unsafe { shim_last_open_kr() };
        tracing::debug!(
            target: "drive::scsi::macos",
            selector = %drive.node,
            rc,
            kr,
            "macOS drive found again but not opened"
        );
        self.last_reopen_error = Some((rc, kr));
        Ok(false)
    }

    /// Wait up to `budget` for a faulted drive to re-enumerate and reopen it.
    /// Called from [`ScsiTransport::prepare`] with the active op token so Stop
    /// cancels within one `WAIT_SLICE` and teardown/Drop never stalls for 8 s.
    fn recover_with_budget(&mut self, budget: Duration, halt: Option<&Halt>) -> Result<()> {
        if !self.handle_dead || self.reopen_target.is_none() {
            return Ok(());
        }
        // Teardown/raw callers (no token) try once without waiting. An already-exhausted wait
        // is not repeated either: one attempt, which a Stop still ends.
        if halt.is_some() && !self.reopen_exhausted {
            tracing::warn!(
                target: "drive::scsi::macos",
                budget_ms = budget.as_millis() as u64,
                "macOS transport fault: waiting for drive re-enumeration to reopen"
            );
        }
        let started = Instant::now();
        let mut spent = self.reopen_exhausted;
        let found = reopen_within(budget, &mut spent, halt, |limit| {
            Ok(self.try_reopen_once(limit, halt)?.then_some(()))
        })?;
        if spent && !self.reopen_exhausted && found.is_none() {
            tracing::warn!(
                target: "drive::scsi::macos",
                elapsed_ms = started.elapsed().as_millis() as u64,
                last_error = ?self.last_reopen_error,
                "macOS drive did not reappear, or could not be opened, within the reopen budget"
            );
        }
        self.reopen_exhausted = spent && found.is_none();
        Ok(())
    }
}

impl Drop for MacScsiTransport {
    fn drop(&mut self) {
        unsafe { shim_close() };
        // The selftests' fake devices have no target and hold no drive.
        if self.reopen_target.is_some() {
            hold().release(Instant::now());
        }
        OPEN.store(false, Ordering::Release);
    }
}

impl ScsiTransport for MacScsiTransport {
    fn prepare(&mut self, timeout_ms: u32, halt: Option<&Halt>) -> Result<()> {
        if let Some(h) = halt {
            h.check()?;
        }
        self.recover_with_budget(reopen_budget(timeout_ms), halt)?;
        match std::mem::take(&mut self.came_back) {
            true => Err(super::came_back()),
            false => Ok(()),
        }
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
        self.last_progress = None;
        // Match the Linux guard: a >=4 GiB buffer would wrap when cast to
        // u32 for the shim, producing a short transfer reported as success
        // with the wrong byte count.
        if data.len() > u32::MAX as usize {
            return Err(Error::transport(cdb.first().copied().unwrap_or(0)));
        }

        let data_in = match direction {
            DataDirection::FromDevice => 1,
            DataDirection::ToDevice | DataDirection::None => 0,
        };
        // The shim picks the transfer direction from the length: None never transfers.
        let buf_len = if direction == DataDirection::None {
            0
        } else {
            data.len() as u32
        };

        let mut sense = [0u8; K_SENSE_DATA_SIZE];
        let mut task_status: u8 = 0xFF;
        let mut service_response: u8 = K_SCSI_SERVICE_RESPONSE_TASK_COMPLETE;
        let mut transfer_count: u64 = 0;

        // Reject an over-length CDB rather than truncating it; the guard
        // lives in `scsi::checked_cdb_len`, shared with Linux and Windows
        // so it cannot drift per platform again.
        let cdb_len = super::checked_cdb_len(cdb, K_MAX_CDB_SIZE)?;

        // If a previous fault left the handle closed, try one quick reopen that waits for
        // nothing (raw callers skip `prepare()`; there is no token here) before fast-failing.
        // A drive found here after it left the bus fails this one command: `prepare` says it.
        if self.handle_dead && (!self.try_reopen_once(Duration::ZERO, None)? || self.came_back) {
            return Err(Error::transport(cdb.first().copied().unwrap_or(0)));
        }

        let exec_t0 = Instant::now();
        let kr = unsafe {
            shim_execute(
                cdb.as_ptr(),
                cdb_len,
                data.as_mut_ptr(),
                buf_len,
                data_in,
                sense.as_mut_ptr(),
                K_SENSE_DATA_SIZE as u32,
                &mut task_status,
                &mut service_response,
                &mut transfer_count,
                // SCSITaskLib.h SetTimeoutDuration: zero is "Wait Forever", so 0 becomes the default.
                super::effective_timeout_ms(timeout_ms),
            )
        };
        let exec_elapsed_ms = exec_t0.elapsed().as_millis() as u64;

        let opcode = cdb.first().copied().unwrap_or(0);
        if kr != 0 {
            // Log the IOKit return before collapsing it — `execute()` used
            // to discard `kr` with no tracing, unlike Linux/Windows, leaving
            // resource contention and a real hardware wedge indistinguishable.
            tracing::warn!(
                target: "drive::scsi",
                opcode,
                kr,
                exec_elapsed_ms,
                "shim_execute failed"
            );
            self.mark_faulted();
            return Err(Error::transport(opcode));
        }

        // SERVICE_DELIVERY_OR_TARGET_FAILURE (1) returns kIOReturnSuccess with an Apple
        // delivery-error enum (1..=5, e.g. 4 = DeviceNotPresent) in task_status, not SPC-4.
        if service_response != K_SCSI_SERVICE_RESPONSE_TASK_COMPLETE
            && service_response != K_SCSI_SERVICE_RESPONSE_LINK_COMMAND_COMPLETE
        {
            tracing::warn!(
                target: "drive::scsi",
                opcode,
                service_response,
                task_status,
                delivery_reason = delivery_status_name(task_status),
                exec_elapsed_ms,
                "macOS SCSI service delivery failure (device disconnected or bus reset)"
            );
            self.mark_faulted();
            return Err(Error::transport(opcode));
        }

        if task_status != 0 {
            let parsed = super::sense_for_status(task_status, &sense, K_SENSE_DATA_SIZE as u8);
            self.last_progress =
                parsed.and_then(|_| super::parse_sense_progress(&sense, K_SENSE_DATA_SIZE as u8));
            return Err(Error::ScsiError {
                opcode,
                status: task_status,
                sense: parsed,
            });
        }

        // START STOP UNIT (MMC-6): LoEj 1 with Start 0 ejects.
        if opcode == super::SCSI_START_STOP_UNIT && cdb.get(4).is_some_and(|b| b & 0b11 == 0b10) {
            hold().eject();
        }
        // GOOD to these only with a disc in the drive.
        if matches!(
            opcode,
            super::SCSI_TEST_UNIT_READY | super::SCSI_READ_10 | super::SCSI_READ_12
        ) {
            hold().note_disc();
        }

        Ok(ScsiResult {
            status: 0,
            // Clamp to the buffer length (matches Linux's structural bound)
            // so a lying drive/shim can't produce a bytes_transferred that
            // exceeds the buffer a future caller might slice with.
            bytes_transferred: (transfer_count as usize).min(buf_len as usize),
            sense,
        })
    }
}

pub(super) fn open(device: &Path, halt: &Halt) -> Result<Box<dyn ScsiTransport>> {
    Ok(Box::new(MacScsiTransport::open(device, halt)?))
}

// ── Drive enumeration (registry-based, no exclusive access) ──────────────

pub(super) fn list_drives() -> Vec<super::DriveInfo> {
    listed_drives().0
}

// Every name `list_drives` may have for the drive that `path` opens. Of the names of a drive of
// ours only those in the registry: its `diskN` can be another drive's by now.
pub(super) fn names_of(path: &str) -> Vec<String> {
    let mut names = vec![path.to_string()];
    if let Ok(bsd) = bsd_name_of(Path::new(path)) {
        names.push(bsd.to_string());
        let mark = hold();
        let ours = mark.names_with(bsd).into_iter();
        let ours = ours.filter(|n| n.starts_with("ioreg:"));
        // A held drive shows no disk, so its `diskN` is another's if it is listed at all.
        let at = if mark.holds(bsd) { 0 } else { names.len() };
        drop(names.splice(at..at, ours));
    }
    names
}

// `list_drives`, and whether the IOKit registry could be read in full.
fn listed_drives() -> (Vec<super::DriveInfo>, bool) {
    let empty = ShimDriveInfo {
        device_selector: [0; 32],
        vendor: [0; 32],
        model: [0; 48],
        firmware: [0; 16],
        bsd_name: [0; 32],
    };
    // The shim stops at the buffer size; a full buffer means there may be more.
    let mut capacity = 16usize;
    loop {
        let mut buf = vec![empty; capacity];
        let mut incomplete = 0;
        let count = unsafe { shim_list_drives(buf.as_mut_ptr(), buf.len() as i32, &mut incomplete) }
            .max(0) as usize;
        if count < capacity || capacity >= 4096 {
            let listed = buf.iter().take(count.min(capacity));
            let drives = listed.filter_map(drive_info_from_shim).collect();
            return (drives, incomplete == 0);
        }
        capacity *= 2;
    }
}

fn drive_info_from_shim(info: &ShimDriveInfo) -> Option<super::DriveInfo> {
    let selector = cstr_to_str(&info.device_selector);
    if selector.is_empty() {
        return None;
    }
    let path = selector.to_string();
    let bsd_name = cstr_to_str(&info.bsd_name);
    Some(super::DriveInfo {
        display_name: if bsd_name.is_empty() {
            path.clone()
        } else {
            bsd_name.to_string()
        },
        path,
        vendor: super::printable(cstr_to_str(&info.vendor)),
        model: super::printable(cstr_to_str(&info.model)),
        firmware: super::printable(cstr_to_str(&info.firmware)),
    })
}

fn cstr_to_str(bytes: &[u8]) -> &str {
    let end = bytes.iter().position(|&b| b == 0).unwrap_or(bytes.len());
    std::str::from_utf8(&bytes[..end]).unwrap_or("")
}

// ── A disc that the system has mounted ───────────────────────────────────

// How long a disc may take to be mounted again after its drive was let go.
const MOUNT_WAIT: Duration = Duration::from_secs(30);

// `disk4` of `/dev/disk4s1` or `/dev/rdisk4`.
fn whole_disk(device: &Path) -> Option<&str> {
    let name = bsd_name_of(device).ok()?;
    let digits = name.strip_prefix("disk")?;
    let len = digits.bytes().take_while(u8::is_ascii_digit).count();
    (len > 0).then(|| &name[.."disk".len() + len])
}

// The drive with the disc that is `device`, by its name in the registry; `None` for another disk.
pub(super) fn drive_of_disk(device: &Path) -> Option<PathBuf> {
    let disk = whole_disk(device)?;
    let mut drives = list_drives().into_iter();
    drives
        .find(|drive| drive.display_name == disk)
        .map(|drive| drive.path.into())
}

// The disk of the disc in `drive`, if it is mounted.
pub(super) fn mounted_disk(drive: &Path) -> Option<String> {
    disk_in(drive).filter(|disk| is_mounted(disk))
}

// `None` while the system does not show the disc.
fn disk_in(drive: &Path) -> Option<String> {
    let mut drives = list_drives().into_iter();
    let name = drives.find(|d| Path::new(&d.path) == drive)?.display_name;
    name.starts_with("disk").then_some(name)
}

fn is_mounted(disk: &str) -> bool {
    let disk = std::ffi::CString::new(disk).unwrap_or_default();
    // SAFETY: a C string that outlives the call.
    unsafe { shim_is_mounted(disk.as_ptr()) == 1 }
}

fn diskutil(verb: &std::ffi::CStr, disk: &str) {
    let disk = std::ffi::CString::new(disk).unwrap_or_default();
    // SAFETY: two C strings that outlive the call.
    unsafe { shim_diskutil(verb.as_ptr(), disk.as_ptr()) }
}

// Unmounts all of `disk`, unless a program uses it.
pub(super) fn unmount(disk: &str) -> Result<()> {
    diskutil(c"unmountDisk", disk);
    if is_mounted(disk) {
        let path = disk.to_string();
        return Err(Error::DeviceLocked { path, kr: 0 });
    }
    Ok(())
}

// What DiskArbitration tells about the disks of this computer, from its making on.
struct DiskEvents(std::ptr::NonNull<c_void>);

impl DiskEvents {
    fn listen() -> Option<DiskEvents> {
        // SAFETY: takes nothing; null is its failure.
        std::ptr::NonNull::new(unsafe { shim_disk_events_begin() }).map(DiskEvents)
    }

    // Whether a disk came, went or was mounted since the last call, or does within `limit`.
    fn wait(&self, limit: Duration) -> bool {
        let ms = u32::try_from(limit.as_millis()).unwrap_or(u32::MAX);
        // SAFETY: made by `shim_disk_events_begin` and not ended before the drop.
        unsafe { shim_disk_events_wait(self.0.as_ptr(), ms) == 1 }
    }
}

impl Drop for DiskEvents {
    fn drop(&mut self) {
        // SAFETY: as in `wait`, and nothing uses it after this.
        unsafe { shim_disk_events_end(self.0.as_ptr()) }
    }
}

// Mounts the disc in `drive` when the system shows it again, unless it was taken out.
pub(super) fn mount_again(drive: &Path) {
    let end = Instant::now() + MOUNT_WAIT;
    // Before the first look, so that nothing happens unseen between a look and a wait.
    let events = DiskEvents::listen();
    while disc_presence(drive).is_ok_and(|seen| seen != super::DiscPresence::Absent) {
        if let Some(disk) = disk_in(drive) {
            // The system may have mounted it by itself.
            if !is_mounted(&disk) {
                diskutil(c"mountDisk", &disk);
            }
            if is_mounted(&disk) {
                return;
            }
        }
        let left = end.saturating_duration_since(Instant::now());
        let Some(events) = events.as_ref().filter(|_| !left.is_zero()) else {
            break;
        };
        // No news of a disc taken out while the drive was held: its absence counts after this.
        events.wait(left.min(RELEASE_SETTLE));
    }
    tracing::warn!(target: "drive::scsi::macos", "the disc is not mounted again");
}

// IOKit reports no medium change.
pub(super) fn presence_probe(path: &Path) -> Result<super::PresenceProbe> {
    Ok(super::PresenceProbe {
        presence: disc_presence(path)?,
        medium_changed: false,
    })
}

// Media-presence probe via IOKit only — no exclusive access, no unmount, no SCSI
// command (open() force-unmounts the disc; a probe documented as side-effect-free must never do
// that).
fn disc_presence(path: &Path) -> Result<super::DiscPresence> {
    let bsd_name = bsd_name_of(path)?;
    // A drive of ours shows no medium, so the registry's disk of that name is another one.
    if !bsd_name.starts_with("ioreg:") && hold().holds(bsd_name) {
        return Ok(super::DiscPresence::Settling);
    }
    let mut bsd_c = bsd_name.as_bytes().to_vec();
    bsd_c.push(0);
    let seen = match unsafe { shim_media_present(bsd_c.as_ptr()) } {
        1 => super::DiscPresence::Present,
        0 => super::DiscPresence::Absent,
        // Held exclusively: macOS hides the medium then, so nothing says whether a disc is in.
        2 => super::DiscPresence::Settling,
        // IOKit is unavailable, or the selector names no optical drive (unplugged): not "no disc".
        _ => {
            return Err(Error::DeviceNotFound {
                path: bsd_name.to_string(),
            });
        }
    };
    Ok(hold().answer(bsd_name, seen, Instant::now()))
}

#[cfg(test)]
#[path = "macos_tests.rs"]
mod tests;
