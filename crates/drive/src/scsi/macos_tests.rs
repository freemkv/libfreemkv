use super::super::hold_mark::HoldMark;
use super::{
    K_MAX_CDB_SIZE, MacScsiTransport, OPEN, ReopenTarget, SHIM_CANCELLED, SeenDrive, ShimDriveInfo,
    bsd_name_of, cancel_byte, cstr_to_str, disc_presence, drive_info_from_shim, drive_port,
    drive_serial, hold, map_shim_open_error, reopen_marked, seen_drive, shim_open_exclusive,
    shim_open_quick,
};
use crate::error::Error;
use crate::halt::{Halt, WAIT_SLICE};
use crate::scsi::{DataDirection, DiscPresence, ScsiTransport};
use std::path::Path;
use std::sync::atomic::Ordering;
use std::thread;
use std::time::{Duration, Instant};

fn shim_globals() -> std::sync::MutexGuard<'static, ()> {
    super::SHIM_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner())
}

#[test]
fn bsd_name_strips_dev_and_raw_dev_prefixes() {
    assert_eq!(bsd_name_of(Path::new("/dev/disk4")).unwrap(), "disk4");
    assert_eq!(bsd_name_of(Path::new("/dev/rdisk4")).unwrap(), "disk4");
    assert_eq!(bsd_name_of(Path::new("disk4")).unwrap(), "disk4");
    assert_eq!(
        bsd_name_of(Path::new("ioreg:4294967295")).unwrap(),
        "ioreg:4294967295"
    );
}

fn shim_drive(selector: &[u8], vendor: &[u8], model: &[u8], firmware: &[u8]) -> ShimDriveInfo {
    let mut info = ShimDriveInfo {
        device_selector: [0; 32],
        vendor: [0; 32],
        model: [0; 48],
        firmware: [0; 16],
        bsd_name: [0; 32],
    };
    info.device_selector[..selector.len()].copy_from_slice(selector);
    info.vendor[..vendor.len()].copy_from_slice(vendor);
    info.model[..model.len()].copy_from_slice(model);
    info.firmware[..firmware.len()].copy_from_slice(firmware);
    info
}

#[test]
fn shim_drive_record_maps_the_selector_and_identity_fields() {
    let info = shim_drive(b"ioreg:4295000001", b"HL-DT-ST", b"BD-RE BU40N", b"1.03");
    let mapped = drive_info_from_shim(&info).expect("non-empty selector");
    assert_eq!(mapped.path, "ioreg:4295000001");
    assert_eq!(mapped.vendor, "HL-DT-ST");
    assert_eq!(mapped.model, "BD-RE BU40N");
    assert_eq!(mapped.firmware, "1.03");
}

#[test]
fn shim_drive_text_has_no_control_characters() {
    let info = shim_drive(b"ioreg:1", b"AC\x07ME", b"\x1b[2JX", b"1");
    let mapped = drive_info_from_shim(&info).expect("registry selector");
    assert_eq!(mapped.vendor, "AC?ME");
    assert_eq!(mapped.model, "?[2JX");
}

#[test]
fn shim_drive_record_keeps_empty_tray_registry_selector() {
    let info = shim_drive(
        b"ioreg:18446744073709551615",
        b"HL-DT-ST",
        b"BD-RE BU40N",
        b"1.03",
    );
    let mapped = drive_info_from_shim(&info).expect("registry selector");
    assert_eq!(mapped.path, "ioreg:18446744073709551615");
    assert_eq!(mapped.display_name, "ioreg:18446744073709551615");
    assert_eq!(mapped.vendor, "HL-DT-ST");
    assert_eq!(mapped.model, "BD-RE BU40N");
    assert_eq!(mapped.firmware, "1.03");
}

#[test]
fn shim_drive_record_shows_mounted_bsd_name_but_keeps_registry_selector() {
    let mut info = shim_drive(b"ioreg:4295000001", b"HL-DT-ST", b"BD-RE BU40N", b"1.03");
    info.bsd_name[..5].copy_from_slice(b"disk4");
    let mapped = drive_info_from_shim(&info).expect("registry selector");
    assert_eq!(mapped.path, "ioreg:4295000001");
    assert_eq!(mapped.display_name, "disk4");
}

#[test]
fn shim_drive_record_with_empty_selector_is_skipped() {
    let info = shim_drive(b"", b"HL-DT-ST", b"BD-RE BU40N", b"1.03");
    assert!(drive_info_from_shim(&info).is_none());
}

// Shim fixed-width fields are NUL-terminated C strings with garbage
// after the terminator; cstr_to_str must stop at the first NUL, not
// read the full width, and never panic on a non-UTF-8 tail.
#[test]
fn cstr_to_str_stops_at_first_nul() {
    let mut bytes = [0xAAu8; 8]; // 0xAA is not valid UTF-8 on its own
    bytes[..5].copy_from_slice(b"BU40N");
    bytes[5] = 0; // terminator; bytes[6..8] remain 0xAA "garbage"
    assert_eq!(cstr_to_str(&bytes), "BU40N");
}

#[test]
fn cstr_to_str_no_nul_uses_whole_buffer() {
    let bytes = *b"HL-DT-ST";
    assert_eq!(cstr_to_str(&bytes), "HL-DT-ST");
}

#[test]
fn cstr_to_str_invalid_utf8_returns_empty_not_panic() {
    let bytes = [0xFFu8, 0xFE, 0x00, 0x00];
    assert_eq!(cstr_to_str(&bytes), "");
}

// Regression test: the presence probe used to open a FULL exclusive transport (force-unmount +
// 500ms sleep) on every poll tick. Checks it now answers Absent fast with no lock held.
#[test]
fn presence_probe_does_not_open_a_transport() {
    let path = Path::new("/dev/freemkv-no-such-device");
    let _globals = shim_globals();
    // A transport opened on this path would begin an unmount.
    let _fake = FakeOptical::on();
    let unmounts = unsafe { shim_selftest_unmounts() };
    // Snapshot rather than assume `false`: OPEN is a process-global bit any
    // concurrent test's live transport can hold, so compare the delta — it
    // scopes the check to this call, can't flake, still catches a held lock.
    let open_before = OPEN.load(Ordering::Acquire);
    let t0 = std::time::Instant::now();
    let r = disc_presence(path);
    let elapsed = t0.elapsed();

    assert!(
        matches!(r, Ok(crate::scsi::DiscPresence::Absent)),
        "a device with no IOMedia must report absent media, got {r:?}"
    );
    assert!(
        elapsed < std::time::Duration::from_millis(250),
        "probe took {elapsed:?}: it must answer without opening the transport \
             (force-unmount, exclusive-access retries)"
    );
    assert_eq!(
        OPEN.load(Ordering::Acquire),
        open_before,
        "the probe must not change the exclusive-transport lock state"
    );
    assert_eq!(unsafe { shim_selftest_unmounts() }, unmounts);
}

// Every negative shim_open_exclusive sentinel must map to its own typed
// error, not collapse into DeviceNotFound: -2..=-4 (IOKit plugin chain)
// and -5 (exclusive access held elsewhere) are the two at risk.
#[test]
fn map_shim_open_error_distinguishes_every_sentinel() {
    for rc in [-2, -3, -4] {
        match map_shim_open_error(rc, "disk4".into(), 0xE00002C7) {
            Error::IoKitPluginFailed { path, kr } => {
                assert_eq!(path, "disk4");
                assert_eq!(kr, 0xE00002C7, "the real IOReturn is carried, not 0");
            }
            other => panic!("rc={rc}: expected IoKitPluginFailed, got {other:?}"),
        }
    }
    match map_shim_open_error(-5, "disk4".into(), 0xE00002C5) {
        Error::DeviceLocked { path, kr } => {
            assert_eq!(path, "disk4");
            assert_eq!(kr, 0xE00002C5);
        }
        other => panic!("expected DeviceLocked, got {other:?}"),
    }
    // The drive went away meanwhile.
    for kr in [0xE000_02C0, 0xE000_02D7, 0xE000_02D9, 0x1000_0003] {
        let e = map_shim_open_error(-5, "disk4".into(), kr);
        assert!(matches!(e, Error::DeviceNotFound { .. }), "{kr:#x}: {e:?}");
    }
    let e = map_shim_open_error(-5, "disk4".into(), 0xE000_02C1);
    assert!(matches!(e, Error::DevicePermission { .. }), "{e:?}");
    let e = map_shim_open_error(-5, "disk4".into(), 0xE000_02D5);
    assert!(matches!(e, Error::DeviceLocked { .. }), "{e:?}");
    for rc in [-1, -7, i32::MIN] {
        match map_shim_open_error(rc, "disk4".into(), 0) {
            Error::DeviceNotFound { path } => assert_eq!(path, "disk4"),
            other => panic!("rc={rc}: expected DeviceNotFound, got {other:?}"),
        }
    }
}

// A CDB longer than K_MAX_CDB_SIZE must be rejected with
// InvalidCdbLength before the shim is called; exercises the real
// guard MacScsiTransport::execute uses, without opening an IOKit handle.
#[test]
fn oversized_cdb_returns_invalid_cdb_length() {
    // Build a CDB one byte over the limit.
    let long_cdb = [0u8; K_MAX_CDB_SIZE + 1];
    match crate::scsi::checked_cdb_len(&long_cdb, K_MAX_CDB_SIZE) {
        Err(Error::InvalidCdbLength { len, max }) => {
            assert_eq!(len, K_MAX_CDB_SIZE + 1);
            assert_eq!(max, K_MAX_CDB_SIZE);
        }
        other => panic!("expected InvalidCdbLength, got {other:?}"),
    }
}

/// `execute` itself rejects an over-length CDB; the fake device would accept
/// it if the guard were bypassed and the length truncated.
#[test]
fn execute_rejects_an_oversized_cdb_before_the_shim() {
    let _globals = FakeDeviceGuard(shim_globals());
    assert!(
        !OPEN.swap(true, Ordering::Acquire),
        "OPEN held outside SHIM_GLOBALS"
    );
    assert_eq!(unsafe { shim_selftest_install_fake_device() }, 0);
    let mut transport = MacScsiTransport {
        last_progress: None,
        reopen_target: None,
        handle_dead: false,
        reopen_exhausted: false,
        came_back: false,
        last_reopen_error: None,
    };
    for len in [K_MAX_CDB_SIZE + 1, 256 + 6] {
        let r = transport.execute(&vec![0u8; len], DataDirection::None, &mut [], 1_000);
        assert!(
            matches!(r, Err(Error::InvalidCdbLength { .. })),
            "{len}-byte CDB: {r:?}"
        );
    }
}

/// A CDB exactly at the limit must not trigger the guard, and its length
/// reaches the shim verbatim.
#[test]
fn max_length_cdb_does_not_trigger_guard() {
    let cdb = [0u8; K_MAX_CDB_SIZE];
    assert_eq!(
        crate::scsi::checked_cdb_len(&cdb, K_MAX_CDB_SIZE).ok(),
        Some(K_MAX_CDB_SIZE as u8),
        "CDB of exactly K_MAX_CDB_SIZE should not trigger guard"
    );
}

// ── shim_selftest (stop design §5.1 LM1; qa release-tests on macOS, D6) ──

unsafe extern "C" {
    fn shim_selftest_wait_slice_ms() -> i32;
    fn shim_selftest_sleep(ms: u32, cancel: *const u8) -> i32;
    fn shim_selftest_sem_wait(ms: u32, signalled: i32, cancel: *const u8) -> i32;
    fn shim_selftest_run_and_reap(
        path: *const u8,
        arg: *const u8,
        budget_ms: u32,
        cancel: *const u8,
        pid_out: *mut i32,
    ) -> i32;
    fn shim_selftest_reaped(pid: i32) -> i32;
    fn shim_selftest_install_fake_device() -> i32;
    fn shim_selftest_last_timeout_ms() -> u32;
    fn shim_selftest_set_execute(kr: i32, status: u8, count: u64, sense: *const u8);
    fn shim_selftest_set_service_response(sr: u8);
    fn shim_selftest_set_sg_result(kr: i32);
    fn shim_selftest_fake_optical(on: i32);
    fn shim_selftest_wedge_unmount(on: i32);
    fn shim_selftest_unmounts() -> i32;
    fn shim_selftest_obtain_busy(quick: i32, budget_ms: u32, cancel: *const u8) -> i32;
    fn shim_selftest_media_of_root(held: i32) -> i32;
    fn shim_selftest_mount_refused(bsd_name: *const u8) -> i32;
    fn shim_selftest_hold_name(bsd_name: *const u8);
}

#[test]
fn a_disk_that_is_no_optical_drive_has_no_presence() {
    let _globals = shim_globals();
    let r = disc_presence(Path::new("/dev/disk0"));
    assert!(matches!(r, Err(Error::DeviceNotFound { .. })), "{r:?}");
}

#[test]
fn an_unplugged_drive_is_not_an_empty_one() {
    let r = disc_presence(Path::new("ioreg:18446744073709551615"));
    assert!(matches!(r, Err(Error::DeviceNotFound { .. })), "{r:?}");
}

/// Exclusive access hides the medium, so a drive this process holds is not "empty".
#[test]
fn a_drive_held_exclusively_is_not_reported_empty() {
    let _globals = shim_globals();
    assert_eq!(unsafe { shim_selftest_media_of_root(1) }, 2);
    assert_eq!(unsafe { shim_selftest_media_of_root(0) }, 0);
}

#[test]
fn the_last_attempt_is_not_waited_after() {
    let t0 = Instant::now();
    assert_eq!(
        unsafe { shim_selftest_obtain_busy(0, 0, std::ptr::null()) },
        10
    );
    let took = t0.elapsed();
    assert!(took < Duration::from_millis(4_990), "{took:?}");
}

/// A wait that is never cancelled would run this long; every cancelled wait must end far sooner.
const LONG_MS: u32 = 10_000;
/// Cancel lands this long after the wait starts.
const CANCEL_AFTER: Duration = Duration::from_millis(50);
/// The unmount child is spawned well before a cancel this late, even on a loaded runner.
const SPAWN_CANCEL_AFTER: Duration = Duration::from_millis(500);
/// A cancelled wait returns within this of the cancel: a few 20 ms slices plus a kill and
/// reap, with a 5× margin over a 200 ms scheduler stall, and far under `LONG_MS` (§3.2).
const WAKE_BOUND: Duration = Duration::from_secs(1);

// Run `wait` against a token cancelled CANCEL_AFTER in; returns its result and the time
// from the cancel to its return.
fn cancel_during(wait: impl FnOnce(*const u8) -> i32) -> (i32, Duration) {
    cancel_after(CANCEL_AFTER, wait)
}

// `cancel_during` with the cancel landing `after` into the wait.
fn cancel_after(after: Duration, wait: impl FnOnce(*const u8) -> i32) -> (i32, Duration) {
    let halt = Halt::new();
    let canceller = {
        let halt = halt.clone();
        thread::spawn(move || {
            thread::sleep(after);
            let at = Instant::now();
            halt.cancel();
            at
        })
    };
    let rc = wait(cancel_byte(&halt));
    let returned = Instant::now();
    let cancelled_at = canceller.join().expect("canceller thread");
    (rc, returned.saturating_duration_since(cancelled_at))
}

/// Per design §2.9 M2 ("every wait is sliced at ≤ 20 ms") and §2.1 `WAIT_SLICE`: the shim's
/// slice is the library's. Guard; do not change without a design citation.
#[test]
fn shim_selftest_wait_slice_is_the_library_wait_slice() {
    let slice = unsafe { shim_selftest_wait_slice_ms() };
    assert!(slice <= 20, "shim slice {slice} ms exceeds the 20 ms bound");
    assert_eq!(Duration::from_millis(slice as u64), WAIT_SLICE);
}

/// §2.9 M2: the ObtainExclusiveAccess retry sleep ends within a slice of a cancel.
#[test]
fn shim_selftest_cancel_ends_the_settle_sleep() {
    let (rc, wake) = cancel_during(|c| unsafe { shim_selftest_sleep(LONG_MS, c) });
    assert_eq!(rc, SHIM_CANCELLED);
    assert!(
        wake <= WAKE_BOUND,
        "settle sleep woke {wake:?} after the cancel"
    );

    let halt = Halt::new();
    halt.cancel();
    let t0 = Instant::now();
    let rc = unsafe { shim_selftest_sleep(LONG_MS, cancel_byte(&halt)) };
    assert_eq!(
        rc, SHIM_CANCELLED,
        "a token cancelled before the wait ends it at once"
    );
    assert!(t0.elapsed() <= WAKE_BOUND);

    let t0 = Instant::now();
    let rc = unsafe { shim_selftest_sleep(60, cancel_byte(&Halt::new())) };
    assert_eq!(rc, 0, "an uncancelled sleep runs out normally");
    assert!(t0.elapsed() >= Duration::from_millis(60));
}

/// §2.9 M2: the DiskArbitration claim wait (5 s) is sliced and ends on a cancel.
/// Apple dispatch/semaphore.h: "Returns zero on success, or non-zero if the timeout occurred."
#[test]
fn shim_selftest_cancel_ends_the_da_claim_wait() {
    let (rc, wake) = cancel_during(|c| unsafe { shim_selftest_sem_wait(LONG_MS, 0, c) });
    assert_eq!(rc, SHIM_CANCELLED);
    assert!(
        wake <= WAKE_BOUND,
        "DA claim wait woke {wake:?} after the cancel"
    );

    let never = Halt::new();
    let rc = unsafe { shim_selftest_sem_wait(60, 0, cancel_byte(&never)) };
    assert_eq!(rc, 1, "an unsignalled, uncancelled wait times out");
    let t0 = Instant::now();
    let rc = unsafe { shim_selftest_sem_wait(LONG_MS, 1, cancel_byte(&never)) };
    assert_eq!(rc, 0, "a signalled claim is taken");
    assert!(t0.elapsed() <= WAKE_BOUND);
}

/// §2.9 M2: "On cancel, diskutil is killed and reaped". The child is `sleep` standing in for
/// a wedged `diskutil unmountDisk`, run through the same spawn-and-reap path.
#[test]
fn shim_selftest_cancel_kills_and_reaps_the_unmount() {
    let mut pid = 0;
    let (rc, wake) = cancel_after(SPAWN_CANCEL_AFTER, |c| unsafe {
        shim_selftest_run_and_reap(
            c"/bin/sleep".as_ptr().cast(),
            c"30".as_ptr().cast(),
            LONG_MS,
            c,
            &mut pid,
        )
    });
    assert_eq!(rc, SHIM_CANCELLED);
    assert!(
        wake <= WAKE_BOUND,
        "unmount wait woke {wake:?} after the cancel"
    );
    assert!(pid > 0, "the child was spawned");
    // wait(2) ECHILD: "The process specified by pid does not exist or is not a child of
    // the calling process" — the shim reaped it, leaving no zombie.
    assert_eq!(
        unsafe { shim_selftest_reaped(pid) },
        1,
        "child {pid} not reaped"
    );
}

/// The unmount budget still kills and reaps a wedged child with no cancel, and a child
/// that exits on its own is reaped as a normal exit.
#[test]
fn shim_selftest_unmount_budget_and_normal_exit_reap() {
    let never = Halt::new();
    let mut pid = 0;
    let rc = unsafe {
        shim_selftest_run_and_reap(
            c"/bin/sleep".as_ptr().cast(),
            c"30".as_ptr().cast(),
            60,
            cancel_byte(&never),
            &mut pid,
        )
    };
    assert_eq!(rc, 1, "a wedged child is killed when the budget is spent");
    assert_eq!(
        unsafe { shim_selftest_reaped(pid) },
        1,
        "child {pid} not reaped"
    );

    let rc = unsafe {
        shim_selftest_run_and_reap(
            c"/bin/sleep".as_ptr().cast(),
            c"0".as_ptr().cast(),
            LONG_MS,
            cancel_byte(&never),
            &mut pid,
        )
    };
    assert_eq!(rc, 0, "a child that exits is a normal exit");
    assert_eq!(
        unsafe { shim_selftest_reaped(pid) },
        1,
        "child {pid} not reaped"
    );
}

/// §2.9 M2: `SHIM_CANCELLED` → `Halted`. A cancelled open is `Halted` before any side
/// effect, and the single-instance lock is released.
#[test]
fn shim_selftest_cancelled_open_is_halted() {
    assert!(matches!(
        map_shim_open_error(SHIM_CANCELLED, "disk4".into(), 0),
        Error::Halted
    ));

    let _globals = shim_globals();
    let halt = Halt::new();
    halt.cancel();
    let t0 = Instant::now();
    let r = MacScsiTransport::open(Path::new("/dev/freemkv-no-such-device"), &halt);
    assert!(
        matches!(r, Err(Error::Halted)),
        "expected Halted, got {:?}",
        r.err()
    );
    assert!(
        t0.elapsed() <= WAKE_BOUND,
        "cancelled open took {:?}",
        t0.elapsed()
    );
    assert!(
        !OPEN.load(Ordering::Acquire),
        "a cancelled open left OPEN held"
    );
}

/// A selector that is not an optical drive is refused before anything is unmounted: the
/// open fails at once (no diskutil) and releases the lock.
#[test]
fn open_of_a_non_optical_selector_is_refused_before_any_unmount() {
    let _globals = shim_globals();
    let t0 = Instant::now();
    let r = MacScsiTransport::open(Path::new("/dev/freemkv-no-such-device"), &Halt::new());
    assert!(
        matches!(r, Err(Error::DeviceNotFound { .. })),
        "expected DeviceNotFound, got {:?}",
        r.err()
    );
    assert!(
        t0.elapsed() < Duration::from_millis(450),
        "refusal took {:?}: it waited on an unmount",
        t0.elapsed()
    );
    assert!(
        !OPEN.load(Ordering::Acquire),
        "a failed open left OPEN held"
    );
}

/// §2.9 M2 end to end: a resolved drive's open hands its token to the unmount, so a Stop
/// raised before the open ends it `Halted` before the drive is claimed (the unmount's wait,
/// or the check as it returns, sees the token).
#[test]
fn shim_selftest_cancel_mid_open_is_halted() {
    let _globals = shim_globals();
    let _fake = FakeOptical::on();
    let _wedge = WedgedUnmount::on();
    let halt = Halt::new();
    let canceller = halt.clone();
    let canceller = thread::spawn(move || {
        thread::sleep(SPAWN_CANCEL_AFTER);
        canceller.cancel();
        Instant::now()
    });
    let unmounts = unsafe { shim_selftest_unmounts() };
    let r = MacScsiTransport::open(Path::new("/dev/freemkv-no-such-device"), &halt);
    let done = Instant::now();
    let cancelled_at = canceller.join().expect("canceller");
    assert!(
        matches!(r, Err(Error::Halted)),
        "expected Halted, got {:?}",
        r.err()
    );
    let wake = done.saturating_duration_since(cancelled_at);
    assert!(wake <= WAKE_BOUND, "cancelled open took {wake:?}");
    assert_eq!(unsafe { shim_selftest_unmounts() }, unmounts + 1);
    assert!(
        !OPEN.load(Ordering::Acquire),
        "a cancelled open left OPEN held"
    );
}

/// A resolved drive's open goes straight from the unmount to claiming the drive: no fixed
/// settle sleep after `diskutil` (a drive not yet released is waited for by the
/// ObtainExclusiveAccess retries). The fake optical service is no MMC device, so the open
/// fails at the plugin, well inside the 500 ms the settle sleep alone used to cost.
#[test]
fn shim_selftest_open_has_no_post_unmount_settle() {
    let _globals = shim_globals();
    let _fake = FakeOptical::on();
    let t0 = Instant::now();
    let r = MacScsiTransport::open(Path::new("/dev/freemkv-no-such-device"), &Halt::new());
    let took = t0.elapsed();
    assert!(r.is_err(), "the fake optical service is no MMC device");
    assert!(
        !matches!(r, Err(Error::Halted)),
        "nothing cancelled the open: {:?}",
        r.err()
    );
    assert!(
        took < Duration::from_millis(450),
        "open took {took:?}: a settle sleep ran after the unmount"
    );
    assert!(
        !OPEN.load(Ordering::Acquire),
        "a failed open left OPEN held"
    );
}

// The open's unmount step is a command that does not end by itself.
struct WedgedUnmount;

impl WedgedUnmount {
    fn on() -> Self {
        unsafe { shim_selftest_wedge_unmount(1) };
        WedgedUnmount
    }
}

impl Drop for WedgedUnmount {
    fn drop(&mut self) {
        unsafe { shim_selftest_wedge_unmount(0) };
    }
}

// The shim resolves any selector to a stand-in optical service while held; off on drop
// (panic included).
struct FakeOptical;

impl FakeOptical {
    fn on() -> Self {
        unsafe { shim_selftest_fake_optical(1) };
        FakeOptical
    }
}

impl Drop for FakeOptical {
    fn drop(&mut self) {
        unsafe { shim_selftest_fake_optical(0) };
    }
}

/// §2.9 M1: "`timeout_ms` is passed through to the shim", reaching the task unchanged.
/// Apple SCSITaskLib.h SetTimeoutDuration: "The timeout duration is counted in milliseconds."
#[test]
fn shim_selftest_timeout_ms_is_passed_through() {
    let _globals = shim_globals();
    assert!(
        !OPEN.swap(true, Ordering::Acquire),
        "OPEN held outside SHIM_GLOBALS"
    );
    assert_eq!(unsafe { shim_selftest_install_fake_device() }, 0);
    let mut transport = MacScsiTransport {
        last_progress: None,
        reopen_target: None,
        handle_dead: false,
        reopen_exhausted: false,
        came_back: false,
        last_reopen_error: None,
    };
    for timeout_ms in [1, 5_000, 10_000, 12_345, 60_000] {
        let r = transport.execute(&[0u8; 6], DataDirection::None, &mut [], timeout_ms);
        assert!(r.is_ok(), "fake task failed: {:?}", r.err());
        assert_eq!(unsafe { shim_selftest_last_timeout_ms() }, timeout_ms);
    }
    // SCSITaskLib.h SetTimeoutDuration: "A value of zero is equivalent to "Wait Forever"",
    // so 0 must never reach the task; it becomes Linux SG_IO's 60 s default.
    let r = transport.execute(&[0u8; 6], DataDirection::None, &mut [], 0);
    assert!(r.is_ok(), "fake task failed: {:?}", r.err());
    assert_eq!(unsafe { shim_selftest_last_timeout_ms() }, 60_000);
    drop(transport);
    assert!(!OPEN.load(Ordering::Acquire), "drop released OPEN");
}

// Holds SHIM_GLOBALS for a test that scripts the fake device, and puts the knob back to
// its defaults on drop (panic included) before the lock is released.
struct FakeDeviceGuard(#[allow(dead_code)] std::sync::MutexGuard<'static, ()>);
impl Drop for FakeDeviceGuard {
    fn drop(&mut self) {
        unsafe { shim_selftest_set_execute(0, 0, 0, std::ptr::null()) };
    }
}

// Runs `execute` on the fake device after `shim_selftest_set_execute(kr, status, count, sense)`.
fn execute_on_fake(
    kr: i32,
    status: u8,
    count: u64,
    sense: Option<&[u8; 32]>,
    data: &mut [u8],
) -> (
    MacScsiTransport,
    crate::error::Result<crate::scsi::ScsiResult>,
) {
    assert!(
        !OPEN.swap(true, Ordering::Acquire),
        "OPEN held outside SHIM_GLOBALS"
    );
    assert_eq!(unsafe { shim_selftest_install_fake_device() }, 0);
    unsafe {
        shim_selftest_set_execute(
            kr,
            status,
            count,
            sense.map_or(std::ptr::null(), |s| s.as_ptr()),
        )
    };
    let mut transport = MacScsiTransport {
        last_progress: None,
        reopen_target: None,
        handle_dead: false,
        reopen_exhausted: false,
        came_back: false,
        last_reopen_error: None,
    };
    let r = transport.execute(&[0u8; 6], DataDirection::FromDevice, data, 1_000);
    (transport, r)
}

/// CHECK CONDITION is an error carrying the parsed sense and its progress indication;
/// any other nonzero status is an error with no sense.
#[test]
fn shim_selftest_check_condition_and_other_statuses_are_errors() {
    let _globals = FakeDeviceGuard(shim_globals());
    // Fixed format, NOT READY / 04h 01h (becoming ready), SKSV set, progress 0x1234.
    let mut sense = [0u8; 32];
    sense[0] = 0x70;
    sense[2] = 0x02;
    sense[12] = 0x04;
    sense[13] = 0x01;
    sense[15] = 0x80;
    sense[16..18].copy_from_slice(&0x1234u16.to_be_bytes());
    let (t, r) = execute_on_fake(0, 0x02, 0, Some(&sense), &mut [0u8; 8]);
    match r {
        Err(Error::ScsiError {
            status: 0x02,
            sense: Some(s),
            ..
        }) => assert_eq!((s.sense_key, s.asc, s.ascq), (2, 0x04, 0x01)),
        other => panic!("expected CHECK CONDITION with sense, got {other:?}"),
    }
    assert_eq!(t.last_sense_progress(), Some(0x1234));
    drop(t);

    // BUSY (08h) carries no sense on the wire, and no progress.
    let (t, r) = execute_on_fake(0, 0x08, 0, Some(&sense), &mut [0u8; 8]);
    assert!(matches!(
        r,
        Err(Error::ScsiError {
            status: 0x08,
            sense: None,
            ..
        })
    ));
    assert_eq!(t.last_sense_progress(), None);
}

/// A failing IOKit return is a transport failure, whatever status the task reported.
#[test]
fn shim_selftest_iokit_failure_is_a_transport_failure() {
    let _globals = FakeDeviceGuard(shim_globals());
    let (_t, r) = execute_on_fake(0x2c2, 0, 8, None, &mut [0u8; 8]);
    assert!(matches!(
        r,
        Err(Error::ScsiError {
            status: crate::scsi::SCSI_STATUS_TRANSPORT_FAILURE,
            sense: None,
            ..
        })
    ));
}

/// `bytes_transferred` is what the device moved, never more than the buffer holds.
#[test]
fn shim_selftest_transfer_count_is_clamped_to_the_buffer() {
    let _globals = FakeDeviceGuard(shim_globals());
    for (count, want) in [(100u64, 100usize), (512, 512), (4096, 512), (u64::MAX, 512)] {
        let (_t, r) = execute_on_fake(0, 0, count, None, &mut [0u8; 512]);
        assert_eq!(r.expect("GOOD").bytes_transferred, want, "count {count}");
    }
}

/// Apple SCSITask.h: ExecuteTaskSync returns kIOReturnSuccess even when
/// serviceResponse == kSCSIServiceResponse_SERVICE_DELIVERY_OR_TARGET_FAILURE (1)
/// and task_status == kSCSITaskStatus_DeviceNotPresent (4). That must classify
/// as SCSI_STATUS_TRANSPORT_FAILURE (0xFF), never as a drive-returned status 4.
#[test]
fn shim_selftest_service_delivery_failure_classifies_as_transport_failure() {
    let _globals = FakeDeviceGuard(shim_globals());
    for delivery_status in [1u8, 2, 3, 4, 5] {
        assert!(
            !OPEN.swap(true, Ordering::Acquire),
            "OPEN held outside SHIM_GLOBALS"
        );
        assert_eq!(unsafe { shim_selftest_install_fake_device() }, 0);
        unsafe {
            shim_selftest_set_execute(0, delivery_status, 0, std::ptr::null());
            // kSCSIServiceResponse_SERVICE_DELIVERY_OR_TARGET_FAILURE = 1
            shim_selftest_set_service_response(1);
        }
        let mut transport = MacScsiTransport {
            last_progress: None,
            reopen_target: None,
            handle_dead: false,
            reopen_exhausted: false,
            came_back: false,
            last_reopen_error: None,
        };
        let r = transport.execute(
            &[0x3B, 0x02, 0x93, 0, 0, 0, 0, 0, 4, 0],
            DataDirection::ToDevice,
            &mut [0u8; 4],
            1_000,
        );
        match r {
            Err(
                err @ Error::ScsiError {
                    opcode: 0x3B,
                    status: crate::scsi::SCSI_STATUS_TRANSPORT_FAILURE,
                    sense: None,
                },
            ) => assert!(err.is_scsi_transport_failure()),
            other => panic!(
                "delivery_status={delivery_status}: expected transport failure, got {other:?}"
            ),
        }
        drop(transport);
    }
}

// A registry entry names one attachment for as long as the system runs; a BSD name goes to the
// next disc mounted, so it does not. Neither of these is a drive, so neither has a port.
#[test]
fn only_a_registry_entry_names_an_attachment() {
    let listed = |path: &str| {
        seen_drive(&crate::scsi::DriveInfo {
            path: path.into(),
            display_name: "disk4".into(),
            vendor: "VENDOR".into(),
            model: "BD-RW TEST-A".into(),
            firmware: "1.02".into(),
        })
    };
    let by_entry = listed("ioreg:1001");
    assert_eq!(by_entry.node, "ioreg:1001");
    assert_eq!(by_entry.entry, "ioreg:1001");
    assert_eq!(by_entry.place, "");
    assert_eq!(by_entry.model, "BD-RW TEST-A");
    let by_name = listed("/dev/disk4");
    assert_eq!(by_name.node, "disk4");
    assert_eq!(by_name.entry, "");
    assert_eq!(by_name.place, "");
}

// Asking for the serial number or the port of what is no drive is answered with none.
#[test]
fn a_selector_that_names_no_drive_has_no_serial_and_no_port() {
    for selector in [
        "ioreg:0",
        "ioreg:18446744073709551615",
        "disk4",
        "",
        "ioreg:x",
    ] {
        assert_eq!(drive_serial(selector), "", "{selector:?}");
        assert_eq!(drive_port(selector), "", "{selector:?}");
    }
}

// ── Reopen after a fault ───────────────────────────────────────────────────

// A transport over the fake device that may reopen a drive no machine has: the reopen path
// runs up to the registry search, which finds nothing. Holds SHIM_GLOBALS's OPEN bit.
fn reopenable_transport() -> MacScsiTransport {
    assert!(
        !OPEN.swap(true, Ordering::Acquire),
        "OPEN held outside SHIM_GLOBALS"
    );
    assert_eq!(unsafe { shim_selftest_install_fake_device() }, 0);
    MacScsiTransport {
        last_progress: None,
        reopen_target: Some(ReopenTarget::new(
            SeenDrive {
                node: "ioreg:18446744073709551615".into(),
                entry: "ioreg:18446744073709551615".into(),
                place: String::new(),
                vendor: "FREEMKV".into(),
                model: "NO SUCH DRIVE".into(),
                firmware: "0".into(),
                serial: String::new(),
            },
            &[],
        )),
        handle_dead: false,
        reopen_exhausted: false,
        came_back: false,
        last_reopen_error: None,
    }
}

fn is_transport_failure<T>(r: &crate::error::Result<T>) -> bool {
    matches!(r, Err(e) if e.is_scsi_transport_failure())
}

/// A fault closes the handle, and no later command is issued on it while the drive stays
/// gone, even if a device answers there again: only a reopen may clear it.
#[test]
fn shim_selftest_a_fault_closes_the_handle_until_a_reopen() {
    let _globals = FakeDeviceGuard(shim_globals());
    let mut t = reopenable_transport();
    unsafe { shim_selftest_set_execute(0x2c2, 0, 0, std::ptr::null()) };
    let r = t.execute(&[0u8; 6], DataDirection::None, &mut [], 1_000);
    assert!(is_transport_failure(&r), "{r:?}");
    assert!(t.handle_dead, "the fault must mark the handle dead");
    assert!(!t.reopen_exhausted, "a new fault gets its full reopen wait");

    // Installing succeeds only because the fault closed the old handle.
    assert_eq!(unsafe { shim_selftest_install_fake_device() }, 0);
    let r = t.execute(&[0u8; 6], DataDirection::None, &mut [], 1_000);
    assert!(is_transport_failure(&r), "{r:?}");
    assert!(t.handle_dead);
}

/// That a drive was away and is back is said once, before a command is sent; the commands are
/// then sent as ever.
#[test]
fn shim_selftest_a_drive_that_came_back_says_so_once() {
    let _globals = FakeDeviceGuard(shim_globals());
    let mut t = reopenable_transport();
    unsafe { shim_selftest_set_execute(0, 0, 0, std::ptr::null()) };
    t.came_back = true;
    let halt = Halt::new();
    let r = t.prepare(1_000, Some(&halt));
    assert!(
        matches!(&r, Err(e) if crate::scsi::reports_reset(e)),
        "{r:?}"
    );
    assert!(t.prepare(1_000, Some(&halt)).is_ok());
    let r = t.execute(&[0u8; 6], DataDirection::None, &mut [], 1_000);
    assert!(!matches!(&r, Err(e) if crate::scsi::reports_reset(e)));
}

/// The reopen wait ends at its budget and is not repeated while the drive stays gone; a new
/// fault starts it afresh.
#[test]
fn shim_selftest_the_reopen_wait_is_spent_once_per_fault() {
    let _globals = FakeDeviceGuard(shim_globals());
    let mut t = reopenable_transport();
    let halt = Halt::new();
    t.recover_with_budget(Duration::from_secs(30), Some(&halt))
        .expect("nothing to recover");
    t.mark_faulted();

    let budget = Duration::from_millis(300);
    let t0 = Instant::now();
    t.recover_with_budget(budget, Some(&halt)).expect("spent");
    assert!(t0.elapsed() >= budget, "gave up after {:?}", t0.elapsed());
    assert!(t.handle_dead && t.reopen_exhausted);

    let t0 = Instant::now();
    t.recover_with_budget(Duration::from_secs(30), Some(&halt))
        .expect("one attempt");
    assert!(
        t0.elapsed() < Duration::from_secs(10),
        "waited again: {:?}",
        t0.elapsed()
    );
    assert!(t.handle_dead);

    t.mark_faulted();
    assert!(!t.reopen_exhausted, "a new fault gets a new wait");
}

/// A Stop ends the reopen wait `Halted`, whether it lands before or during it.
#[test]
fn shim_selftest_a_stop_ends_the_reopen_wait() {
    let _globals = FakeDeviceGuard(shim_globals());
    let mut t = reopenable_transport();
    t.mark_faulted();
    let halt = Halt::new();
    let canceller = {
        let halt = halt.clone();
        thread::spawn(move || {
            thread::sleep(CANCEL_AFTER);
            halt.cancel();
        })
    };
    let t0 = Instant::now();
    let r = t.recover_with_budget(Duration::from_secs(30), Some(&halt));
    assert!(matches!(r, Err(Error::Halted)), "{r:?}");
    assert!(
        t0.elapsed() < Duration::from_secs(10),
        "took {:?}",
        t0.elapsed()
    );
    canceller.join().expect("canceller thread");
    assert!(!t.reopen_exhausted, "a Stop is not a spent wait");
    let r = t.prepare(1_000, Some(&halt));
    assert!(matches!(r, Err(Error::Halted)), "{r:?}");
}

/// The reopen inside `execute` has no token to stop it, so it waits for nothing: it begins no
/// unmount of a drive it resolved, where the full open does.
#[test]
fn shim_selftest_a_quick_open_begins_no_unmount() {
    let _globals = shim_globals();
    let _fake = FakeOptical::on();
    let selector = c"freemkv-no-such-device".as_ptr().cast::<u8>();
    let before = unsafe { shim_selftest_unmounts() };
    // The stand-in is no MMC device: both opens end at the plugin (-2), past the unmount step.
    assert_eq!(unsafe { shim_open_quick(selector) }, -2);
    assert_eq!(unsafe { shim_selftest_unmounts() }, before);
    let halt = Halt::new();
    assert_eq!(
        unsafe { shim_open_exclusive(selector, cancel_byte(&halt)) },
        -2
    );
    assert_eq!(unsafe { shim_selftest_unmounts() }, before + 1);
}

/// A drive another process holds costs a quick open one attempt and no retry sleep; the full
/// open's retries end on a Stop.
#[test]
fn shim_selftest_a_quick_open_tries_exclusive_access_once() {
    let _globals = shim_globals();
    let t0 = Instant::now();
    let quick = unsafe { shim_selftest_obtain_busy(1, 0, std::ptr::null()) };
    assert_eq!(quick, 1);
    assert!(
        t0.elapsed() < Duration::from_millis(450),
        "slept between attempts: {:?}",
        t0.elapsed()
    );
    let (rc, wake) = cancel_during(|c| unsafe { shim_selftest_obtain_busy(0, 0, c) });
    assert_eq!(rc, SHIM_CANCELLED);
    assert!(wake <= WAKE_BOUND, "retries woke {wake:?} after the cancel");
}

#[test]
fn shim_selftest_access_retries_end_with_the_budget() {
    let _globals = shim_globals();
    let t0 = Instant::now();
    let attempts = unsafe { shim_selftest_obtain_busy(0, 1_000, std::ptr::null()) };
    assert!((1..=2).contains(&attempts), "{attempts} attempts");
    assert!(t0.elapsed() < Duration::from_secs(3), "{:?}", t0.elapsed());
}

#[test]
fn shim_selftest_only_the_held_disk_is_refused_a_mount() {
    let _globals = shim_globals();
    assert_eq!(
        unsafe { shim_selftest_mount_refused(c"disk0".as_ptr().cast()) },
        0
    );
    // No such medium: the name is still the held drive's.
    assert_eq!(
        unsafe { shim_selftest_mount_refused(c"disk9999".as_ptr().cast()) },
        1
    );
}

/// A disc the system had not published yet at the open, but that the drive answered for, is
/// still in the drive after the release.
#[test]
fn shim_selftest_a_disc_the_drive_answered_for_is_not_absent() {
    let _globals = FakeDeviceGuard(shim_globals());
    let t0 = Instant::now();
    super::hold().take(vec!["ioreg:77".into()], false, t0);
    let (transport, r) = execute_on_fake(0, 0, 0, None, &mut [0u8; 8]);
    assert!(r.is_ok(), "{r:?}");
    drop(transport);
    super::hold().release(t0);
    let seen = super::hold().answer("ioreg:77", DiscPresence::Absent, t0);
    super::hold().take(Vec::new(), false, t0);
    assert_eq!(seen, DiscPresence::Settling);
}

#[test]
fn a_raw_disk_path_is_looked_up_by_its_names() {
    let _globals = shim_globals();
    let t0 = Instant::now();
    super::hold().take(vec!["ioreg:42".into(), "disk98".into()], false, t0);
    let names = super::names_of("/dev/rdisk98");
    super::hold().take(Vec::new(), false, t0);
    for want in ["disk98", "ioreg:42"] {
        assert!(names.iter().any(|n| n == want), "{want}: {names:?}");
    }
}

/// The `diskN` of a held drive goes to the next disc attached, which can be in another drive.
#[test]
fn a_registry_name_is_not_looked_up_by_an_old_disk_name() {
    let _globals = shim_globals();
    let t0 = Instant::now();
    super::hold().take(vec!["ioreg:43".into(), "disk97".into()], false, t0);
    super::hold().retake("ioreg:44");
    let names = super::names_of("ioreg:43");
    super::hold().take(Vec::new(), false, t0);
    assert!(names.iter().any(|n| n == "ioreg:44"), "{names:?}");
    assert!(!names.iter().any(|n| n == "disk97"), "{names:?}");
}

// The shim hides the medium while it opens a drive, so the mark has to be there before it.
#[test]
fn a_drive_being_reopened_is_not_reported_empty() {
    let _globals = shim_globals();
    let long_ago = Instant::now()
        .checked_sub(Duration::from_secs(60))
        .expect("uptime");
    let ask = || hold().answer("ioreg:7", DiscPresence::Absent, Instant::now());
    for (rc, after) in [(0, DiscPresence::Settling), (-5, DiscPresence::Absent)] {
        *hold() = HoldMark::new();
        hold().take(vec!["ioreg:7".into()], true, long_ago);
        hold().release(long_ago);
        let mut during = None;
        let got = reopen_marked("ioreg:7", || {
            during = Some(ask());
            rc
        });
        assert_eq!(got, rc);
        assert_eq!(during, Some(DiscPresence::Settling));
        assert_eq!(ask(), after);
    }
    *hold() = HoldMark::new();
}

/// A task that did not take its buffer must not be run: it would answer GOOD over nothing.
#[test]
fn a_task_without_its_buffer_is_not_sent() {
    let _globals = FakeDeviceGuard(shim_globals());
    assert!(
        !OPEN.swap(true, Ordering::Acquire),
        "OPEN held outside SHIM_GLOBALS"
    );
    assert_eq!(unsafe { shim_selftest_install_fake_device() }, 0);
    let mut transport = MacScsiTransport {
        last_progress: None,
        reopen_target: None,
        handle_dead: false,
        reopen_exhausted: false,
        came_back: false,
        last_reopen_error: None,
    };
    unsafe { shim_selftest_set_sg_result(0xE000_02BD_u32 as i32) };
    let cdb = [0x55, 0, 0, 0, 0, 0, 0, 0, 4, 0];
    let r = transport.execute(&cdb, DataDirection::ToDevice, &mut [0u8; 4], 1_000);
    assert!(
        matches!(&r, Err(e) if e.is_scsi_transport_failure()),
        "{r:?}"
    );
}

// A held drive's `diskN` goes to the next disk attached, here the system disk.
#[test]
fn a_held_drive_s_old_disk_name_is_still_its_own() {
    let _globals = FakeDeviceGuard(shim_globals());
    assert!(
        !OPEN.swap(true, Ordering::Acquire),
        "OPEN held outside SHIM_GLOBALS"
    );
    assert_eq!(unsafe { shim_selftest_install_fake_device() }, 0);
    // Its drop closes the fake handle, which clears the name.
    let _transport = MacScsiTransport {
        last_progress: None,
        reopen_target: None,
        handle_dead: false,
        reopen_exhausted: false,
        came_back: false,
        last_reopen_error: None,
    };
    unsafe { shim_selftest_hold_name(c"disk0".as_ptr().cast()) };
    let r = disc_presence(Path::new("/dev/disk0"));
    assert!(matches!(r, Ok(DiscPresence::Settling)), "{r:?}");
}

#[test]
fn a_failed_reopen_keeps_what_was_seen_of_another_drive() {
    let _globals = shim_globals();
    let now = Instant::now();
    *hold() = HoldMark::new();
    hold().take(vec!["ioreg:8".into()], true, now);
    hold().release(now);
    hold().take(vec!["ioreg:7".into()], false, now);
    reopen_marked("ioreg:7", || {
        hold().answer("ioreg:8", DiscPresence::Present, now);
        -5
    });
    let got = hold().answer("ioreg:8", DiscPresence::Absent, now);
    assert_eq!(got, DiscPresence::Absent);
    *hold() = HoldMark::new();
}

#[test]
fn a_held_drive_is_found_by_its_registry_name_first() {
    let _globals = shim_globals();
    let now = Instant::now();
    *hold() = HoldMark::new();
    hold().take(vec!["ioreg:42".into(), "disk98".into()], true, now);
    let drive = |path: &str, display_name: &str| crate::scsi::DriveInfo {
        path: path.into(),
        display_name: display_name.into(),
        vendor: String::new(),
        model: String::new(),
        firmware: String::new(),
    };
    let found = || {
        let drives = vec![drive("ioreg:50", "disk98"), drive("ioreg:42", "ioreg:42")];
        crate::scsi::drive_named(drives, &super::names_of("/dev/disk98")).map(|d| d.path)
    };
    assert_eq!(found().as_deref(), Some("ioreg:42"));
    hold().release(now);
    assert_eq!(found().as_deref(), Some("ioreg:50"));
    *hold() = HoldMark::new();
}

// A reopened drive has a new registry name, and is still the disk the caller named.
#[test]
fn a_held_drive_keeps_its_disk_name_after_a_reopen() {
    let _globals = shim_globals();
    let now = std::time::Instant::now();
    super::hold().take(vec!["ioreg:42".into(), "disk0".into()], true, now);
    super::hold().release(now);
    super::hold().retake("ioreg:44");
    let r = disc_presence(Path::new("/dev/disk0"));
    *super::hold() = HoldMark::new();
    assert!(
        matches!(r, Ok(crate::scsi::DiscPresence::Settling)),
        "{r:?}"
    );
}

#[test]
fn a_disk_is_known_by_its_number_alone() {
    let of = |device| super::whole_disk(Path::new(device));
    assert_eq!(of("/dev/disk4"), Some("disk4"));
    assert_eq!(of("/dev/rdisk12s1"), Some("disk12"));
    assert_eq!(of("/dev/disk"), None);
    assert_eq!(of("devfs"), None);
}

// Both the check before an unmount and the one after it ask this.
#[test]
fn the_disk_of_the_system_is_mounted_and_in_no_optical_drive() {
    let volumes = std::process::Command::new("/bin/df").arg("/").output();
    let volumes = String::from_utf8(volumes.expect("df").stdout).expect("text");
    let volume = volumes.lines().nth(1).and_then(|l| l.split(' ').next());
    let volume = Path::new(volume.expect("the volume of /"));
    let disk = super::whole_disk(volume).expect("a disk");
    assert!(super::is_mounted(disk));
    assert!(!super::is_mounted("disk98765"));
    assert_eq!(super::drive_of_disk(volume), None);
}

/// A disc that went out of sight comes back with an event, not at a moment to be guessed: the
/// system names the disks it has to whoever begins to listen, and a wait without news ends.
#[test]
fn disk_events_wake_the_wait_and_silence_ends_it() {
    let events = super::DiskEvents::listen().expect("DiskArbitration");
    assert!(
        events.wait(Duration::from_secs(30)),
        "this computer has a disk"
    );
    let limit = Duration::from_millis(100);
    let quiet = (0..100).any(|_| {
        let begun = Instant::now();
        !events.wait(limit) && begun.elapsed() >= limit
    });
    assert!(quiet, "a wait without news ends at its limit");
}
