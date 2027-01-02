//! Stop design §5.1 "Drive" tests (LD1–LD16) and the `wait_ready` guards (G4, G5),
//! run against `test_util::FakeTransport` with scaled durations.

use super::*;
use crate::scsi::{DataDirection, ScsiResult, ScsiSense};
use crate::test_util::{FakeMode, FakeTransport};
use std::sync::Mutex;
use std::time::Instant;

type Answer = Box<dyn FnMut(&[u8], &mut [u8]) -> Result<ScsiResult> + Send>;

// A transport answering every CDB from a closure (the drive "behind" the fake).
struct Script(Answer, Option<u16>, Arc<Mutex<Option<u16>>>);

impl Script {
    fn new(f: impl FnMut(&[u8], &mut [u8]) -> Result<ScsiResult> + Send + 'static) -> Self {
        Script(Box::new(f), None, Arc::default())
    }
    // A script that also reports a progress indication set through the returned cell.
    fn with_progress(
        f: impl FnMut(&[u8], &mut [u8]) -> Result<ScsiResult> + Send + 'static,
    ) -> (Self, Arc<Mutex<Option<u16>>>) {
        let cell: Arc<Mutex<Option<u16>>> = Arc::default();
        (Script(Box::new(f), None, cell.clone()), cell)
    }
}

impl ScsiTransport for Script {
    fn execute(
        &mut self,
        cdb: &[u8],
        _: DataDirection,
        d: &mut [u8],
        _: u32,
    ) -> Result<ScsiResult> {
        let r = (self.0)(cdb, d);
        self.1 = *self.2.lock().unwrap();
        r
    }
    fn last_sense_progress(&self) -> Option<u16> {
        self.1
    }
}

fn good(d: &[u8]) -> Result<ScsiResult> {
    Ok(ScsiResult {
        status: 0,
        bytes_transferred: d.len(),
        sense: [0u8; 32],
    })
}

fn not_ready(asc: u8, ascq: u8) -> Error {
    Error::ScsiError {
        opcode: SCSI_TEST_UNIT_READY,
        status: 2,
        sense: Some(ScsiSense {
            sense_key: crate::scsi::SENSE_KEY_NOT_READY,
            asc,
            ascq,
        }),
    }
}

fn fault() -> Error {
    Error::ScsiError {
        opcode: SCSI_TEST_UNIT_READY,
        status: crate::scsi::SCSI_STATUS_TRANSPORT_FAILURE,
        sense: None,
    }
}

const TUR: [u8; 6] = [0, 0, 0, 0, 0, 0];
const MS: fn(u64) -> Duration = Duration::from_millis;

fn is_read(c: &[u8]) -> bool {
    c[0] == crate::scsi::SCSI_READ_10
}

// T6 scaled, keeping production's poll:window ratio (500 ms : 60 s = 1 : 120) so the
// old 60-poll cap (~30 s, half the window) shows up; polls never exceed 10 ms.
fn timing(window: Duration, dead_bus: Duration) -> WaitReadyTiming {
    WaitReadyTiming {
        poll: (window / 120).min(MS(10)),
        window,
        dead_bus,
        ceiling: Duration::from_secs(600),
    }
}

/// LD1: a cancelled op issues no CDB at all.
#[test]
fn exec_precheck_refuses_after_cancel() {
    let h = Halt::new();
    let (t, fake) = FakeTransport::new();
    let mut d = Drive::from_transport_with(Box::new(t.watch(&h)), &h);
    h.cancel();
    let r = d.exec(&TUR, DataDirection::None, &mut [], 5_000);
    assert!(matches!(r, Err(Error::Halted)), "{r:?}");
    assert!(fake.log().is_empty(), "zero CDBs reach the transport");
}

/// LD2: every Drive CDB goes through `exec`: after a cancel none of these issue one.
#[test]
fn every_drive_cdb_goes_through_exec() {
    let h = Halt::new();
    let (t, fake) = FakeTransport::new();
    let mut d = Drive::from_transport_with(Box::new(t.watch(&h)), &h);
    h.cancel();
    let identify = crate::identity::DriveId::identify(&mut |c, dir, b, t| d.exec(c, dir, b, t));
    assert!(matches!(identify, Err(Error::Halted)), "inquiry");
    assert!(matches!(
        crate::disc::Disc::identify(&mut d),
        Err(Error::Halted)
    ));
    d.set_speed(0xFFFF);
    assert!(matches!(d.read_capacity(), Err(Error::Halted)));
    d.lock_tray();
    assert!(matches!(d.spin_cycle(), Err(Error::Halted)));
    let _ = d.drive_status();
    assert!(d.get_config_feature(0x010C).is_none());
    assert!(d.mode_sense_page(0x2A).is_none());
    assert!(d.read_buffer(2, 0xF1, 16).is_none());
    assert!(d.report_key_rpc_state().is_none());
    assert!(matches!(d.disc_is_dvd(), Err(Error::Halted)));
    assert!(d.select_recovered_error_reporting().is_none());
    assert!(matches!(d.eject(), Err(Error::Halted)));
    assert!(matches!(
        d.scsi_execute(&TUR, DataDirection::None, &mut [], 5_000),
        Err(Error::Halted)
    ));
    assert!(d.init().is_err());
    // eject's ALLOW is the one clean-up CDB a Stop leaves legal (§2.4 row 1, #75).
    assert_eq!(
        fake.cdbs(),
        vec![vec![0x1E, 0, 0, 0, 0, 0]],
        "only the ALLOW"
    );
}

/// LD2 (structural): no raw transport call outside `Drive::dispatch` in drive/mod.rs,
/// and none in identity.rs outside `DriveId::from_drive`.
#[test]
fn no_raw_execute_outside_dispatch() {
    let src = include_str!("mod.rs");
    let body = src;
    let raw = body.matches(".execute(").count();
    assert_eq!(raw, 1, "only `dispatch` calls the transport's execute");
    let id = include_str!("../identity.rs");
    let id = &id[..id.find("#[cfg(test)]").unwrap()];
    assert_eq!(
        id.matches("transport.execute(").count(),
        1,
        "from_drive only"
    );
}

/// LD2 (structural): transport preparation and execution stay inside dispatch;
/// only sense progress and max transfer may access it elsewhere in drive/mod.rs.
/// No sibling submodule may reach the transport field.
#[test]
fn transport_field_is_not_reachable_outside_dispatch() {
    let count = |src: &str, cut: &str| {
        let end = src.find(cut).unwrap_or(src.len());
        src[..end].matches("self.scsi.").count()
    };
    let cut = "#[cfg(test)]\nmod halt_tests";
    let src = include_str!("mod.rs");
    assert_eq!(count(src, cut), 4, "mod.rs");
    let dispatch = src.split("    fn dispatch(").nth(1).unwrap();
    let dispatch = dispatch.split("    fn note_ledger(").next().unwrap();
    assert_eq!(
        dispatch.matches("self.scsi.").count(),
        2,
        "prepare and execute only"
    );
    assert_eq!(src.matches(".prepare(").count(), 1, "one preparation seam");
    assert_eq!(
        dispatch.matches(".prepare(").count(),
        1,
        "preparation stays inside dispatch"
    );
    assert_eq!(
        count(include_str!("allow.rs"), "#[cfg(test)]"),
        0,
        "allow.rs must go through Drive::exec"
    );
}

/// LD3: a READ that completes after a cancel is discarded: `Halted`, not good data.
#[test]
fn read_postcheck_discards_after_cancel() {
    let h = Halt::new();
    let (t, fake) = FakeTransport::new();
    let t = t.rule(is_read, FakeMode::Stall).scale(1);
    let mut d = Drive::from_transport_with(Box::new(t), &h);
    let f2 = fake.clone();
    let h2 = h.clone();
    let stopper = std::thread::spawn(move || {
        assert!(f2.wait_for(1, is_read, Duration::from_secs(5)));
        h2.cancel();
        f2.release();
    });
    let mut buf = vec![0u8; 2048];
    let r = d.read(0, 1, &mut buf, false);
    stopper.join().unwrap();
    assert!(matches!(r, Err(Error::Halted)), "{r:?}");
    assert_eq!(
        fake.count(is_read),
        1,
        "the in-flight READ ran to completion"
    );
}

/// LD3: every READ-class opcode is checked again on completion, not only READ(10).
#[test]
fn read_class_covers_every_read_opcode() {
    for op in [crate::scsi::SCSI_READ_10, 0xA8, 0x88, 0xBE, 0xB9] {
        assert!(is_read_class(&[op, 0, 0]), "{op:#04x}");
    }
    for op in [SCSI_TEST_UNIT_READY, 0x1E, 0x46, 0x25] {
        assert!(!is_read_class(&[op, 0, 0]), "{op:#04x}");
    }
    assert!(!is_read_class(&[]));
}

/// LD4 (Drive half): after a cancel `exec_cleanup` admits an ALLOW, locked or not,
/// and refuses anything else outside the ledger.
#[test]
fn exec_cleanup_follows_the_drive_ledger() {
    let allow = [0x1E, 0, 0, 0, 0, 0];
    let prevent = [0x1E, 0, 0, 0, 1, 0];
    let h = Halt::new();
    let (t, fake) = FakeTransport::new();
    let mut d = Drive::from_transport_with(Box::new(t.watch(&h)), &h);
    h.cancel();
    let r = d.exec_cleanup(
        &allow,
        DataDirection::None,
        &mut [],
        5_000,
        CleanupCtx::Plain,
    );
    assert!(
        r.is_ok(),
        "ALLOW is legal after a cancel, locked or not (#75): {r:?}"
    );
    assert_eq!(fake.log().len(), 1);

    let h = Halt::new();
    let (t, fake) = FakeTransport::new();
    let mut d = Drive::from_transport_with(Box::new(t.watch(&h)), &h);
    d.lock_tray();
    h.cancel();
    let r = d.exec_cleanup(
        &prevent,
        DataDirection::None,
        &mut [],
        5_000,
        CleanupCtx::Plain,
    );
    assert!(matches!(r, Err(Error::Halted)), "never a PREVENT");
    let r = d.exec_cleanup(
        &allow,
        DataDirection::None,
        &mut [],
        5_000,
        CleanupCtx::Plain,
    );
    assert!(r.is_ok(), "locked: the ALLOW is sent");
    assert_eq!(fake.cdbs(), vec![prevent.to_vec(), allow.to_vec()]);
}

/// LD5 (per evidence SS-7): a successful REPORT KEY format 0 sets bit `resp[7] >> 6`;
/// format 3Fh clears bit `cdb[10] >> 6`; a failed format 0 sets nothing.
#[test]
fn agid_ledger_set_and_clear() {
    assert!(
        crate::spec::stop::SS_7_AGID_INVALIDATE
            .text
            .contains("*agid = (buf[7] & 0xff) >> 6;")
    );
    let fail = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let f2 = fail.clone();
    let t = Script::new(move |c, d| {
        if c[0] == 0xA4 && c[10] & 0x3F == 0 {
            if f2.load(std::sync::atomic::Ordering::Relaxed) {
                return Err(not_ready(0x04, 0x01));
            }
            d[7] = 2 << 6;
        }
        good(d)
    });
    let mut d = Drive::from_transport(Box::new(t));
    let mut alloc = [0u8; 12];
    alloc[0] = 0xA4;
    alloc[7] = 0x02;
    let mut buf = [0u8; 8];
    d.exec(&alloc, DataDirection::FromDevice, &mut buf, 5_000)
        .unwrap();
    assert_eq!(d.ledger().agids, 1 << 2);
    let mut release = alloc;
    release[10] = (2 << 6) | 0x3F;
    d.exec(&release, DataDirection::FromDevice, &mut buf, 5_000)
        .unwrap();
    assert_eq!(d.ledger().agids, 0);
    fail.store(true, std::sync::atomic::Ordering::Relaxed);
    let mut buf = [0u8; 8];
    assert!(
        d.exec(&alloc, DataDirection::FromDevice, &mut buf, 5_000)
            .is_err()
    );
    assert_eq!(d.ledger().agids, 0, "a failed allocation holds nothing");
}

/// LD6: `lock_tray` after a cancel sends no PREVENT; the close still sends its ALLOW.
#[test]
fn lock_tray_after_cancel_sends_nothing() {
    let h = Halt::new();
    let (t, fake) = FakeTransport::new();
    let mut d = Drive::from_transport_with(Box::new(t.watch(&h)), &h);
    h.cancel();
    d.lock_tray();
    assert!(!fake.tray_locked());
    drop(d);
    let log: Vec<_> = fake.log().into_iter().map(|c| c.cdb).collect();
    assert_eq!(
        log,
        vec![vec![0x1E, 0, 0, 0, 0, 0]],
        "no PREVENT, one ALLOW on drop"
    );
}

/// LD7 (GUARD): a locked Drive dropped after a cancel issues exactly one ALLOW.
#[test]
fn drop_after_cancel_releases_prevent() {
    let h = Halt::new();
    let (t, fake) = FakeTransport::new();
    let mut d = Drive::from_transport_with(Box::new(t.watch(&h)), &h);
    d.lock_tray();
    assert!(fake.tray_locked());
    h.cancel();
    drop(d);
    let after: Vec<_> = fake.log().into_iter().filter(|c| c.after_cancel).collect();
    assert_eq!(after.len(), 1, "{after:02x?}");
    assert_eq!(after[0].cdb, vec![0x1E, 0, 0, 0, 0, 0]);
    assert!(!fake.tray_locked());
    assert_eq!(fake.live_handles(), 0);
}

/// LD8: `open_with` shares the token; attach/detach; a detached `exec` is a debug
/// panic; the own token comes back after the `ScanOptions.halt` alias, unwind included.
#[test]
fn slot_open_with_attach_detach() {
    let h = Halt::new();
    let (t, _fake) = FakeTransport::new();
    let mut d = Drive::from_transport_with(Box::new(t), &h);
    assert!(Arc::ptr_eq(d.token().unwrap().as_arc(), h.as_arc()));
    h.cancel();
    assert!(matches!(
        d.exec(&TUR, DataDirection::None, &mut [], 5_000),
        Err(Error::Halted)
    ));
    let h2 = Halt::new();
    d.attach(&h2);
    assert!(d.exec(&TUR, DataDirection::None, &mut [], 5_000).is_ok());
    let back = d.detach().expect("attached");
    assert!(Arc::ptr_eq(back.as_arc(), h2.as_arc()));
    assert!(d.token().is_none());
    let r = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _ = d.exec(&TUR, DataDirection::None, &mut [], 5_000);
    }));
    assert_eq!(
        r.is_err(),
        cfg!(debug_assertions),
        "a detached exec panics in debug"
    );

    let (t, _fake) = FakeTransport::new();
    let mut d = Drive::from_transport(Box::new(t));
    let own = d.token().unwrap().clone();
    let alias = Halt::new();
    {
        let g = d.alias(Some(&alias));
        assert!(Arc::ptr_eq(g.token().unwrap().as_arc(), alias.as_arc()));
    }
    assert!(
        Arc::ptr_eq(d.token().unwrap().as_arc(), own.as_arc()),
        "restored"
    );
    let r = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _g = d.alias(Some(&alias));
        panic!("unwind through the alias");
    }));
    assert!(r.is_err());
    assert!(
        Arc::ptr_eq(d.token().unwrap().as_arc(), own.as_arc()),
        "restored on unwind"
    );
}

/// LD9: over a caller-attached token the alias does not replace it, and is logged.
#[test]
fn foreign_attached_token_wins_over_alias() {
    let h = Halt::new();
    let (t, _fake) = FakeTransport::new();
    let mut d = Drive::from_transport_with(Box::new(t), &h);
    let other = Halt::new();
    let (same, events) = crate::testlog::capture(|| {
        let g = d.alias(Some(&other));
        Arc::ptr_eq(g.token().unwrap().as_arc(), h.as_arc())
    });
    assert!(same, "the attached token wins");
    assert!(
        events
            .iter()
            .any(|e| e.level == tracing::Level::WARN && e.field("phase") == Some("halt_alias")),
        "{events:?}"
    );
    let (_, quiet) = crate::testlog::capture(|| drop(d.alias(Some(&h))));
    assert!(
        quiet.iter().all(|e| e.field("phase") != Some("halt_alias")),
        "same token: no warn"
    );
}

// A drive whose TUR answers 04/01 (`ascq`) until `start` START UNITs, then GOOD.
fn becoming_ready(ascq: u8) -> Script {
    Script::new(move |c, d| match c[0] {
        SCSI_TEST_UNIT_READY => Err(not_ready(0x04, ascq)),
        _ => good(d),
    })
}

/// LD10 (GUARD): a Stop during an in-flight TUR, or START UNIT, returns `Halted`
/// within 1 s of that CDB completing.
#[test]
fn wait_ready_stop_during_poll_and_start_unit() {
    for (stalled, ascq) in [(SCSI_TEST_UNIT_READY, 0x01u8), (SCSI_START_STOP_UNIT, 0x02)] {
        let h = Halt::new();
        let (t, fake) = FakeTransport::new();
        let t = t
            .with_inner(Box::new(becoming_ready(ascq)))
            .rule_n(move |c| c[0] == stalled, FakeMode::Stall, 1)
            .scale(1);
        let mut d = Drive::from_transport_with(Box::new(t), &h);
        let (f2, h2) = (fake.clone(), h.clone());
        let stopper = std::thread::spawn(move || {
            assert!(f2.wait_for(1, |c| c[0] == stalled, Duration::from_secs(5)));
            h2.cancel();
            std::thread::sleep(MS(100));
            f2.release();
            Instant::now()
        });
        let r = d.wait_ready_with(timing(Duration::from_secs(60), MS(5_000)));
        let released = stopper.join().unwrap();
        assert!(matches!(r, Err(Error::Halted)), "{stalled:#x}: {r:?}");
        assert!(released.elapsed() < Duration::from_secs(1), "{stalled:#x}");
    }
}

/// LD11a (GUARD, T5, #75): a single transport hiccup is ridden out — silence for the
/// budget, then one re-check that the drive answers — and each later hiccup gets the
/// same single re-check, never a burst of polls into the faulted bus.
#[test]
fn transport_hiccup_settles_then_rechecks_once() {
    let budget = MS(200);
    // fault, answer, fault, answer, ready: two hiccups, each followed by a drive answer.
    let calls: Arc<Mutex<Vec<Instant>>> = Arc::default();
    let c2 = calls.clone();
    let t = Script::new(move |_, d| {
        let mut c = c2.lock().unwrap();
        c.push(Instant::now());
        match c.len() {
            1 | 3 => Err(fault()),
            2 | 4 => Err(not_ready(0x04, 0x01)),
            _ => good(d),
        }
    });
    let mut d = Drive::from_transport(Box::new(t));
    let r = d.wait_ready_with(timing(Duration::from_secs(60), budget));
    assert!(r.is_ok(), "{r:?}");
    let c = calls.lock().unwrap();
    assert_eq!(c.len(), 5, "one re-check per hiccup, nothing more");
    for i in [0, 2] {
        assert!(
            c[i + 1] - c[i] >= budget,
            "no command for the budget after the fault at TUR {}",
            i + 1
        );
    }
}

/// LD11b / G5 (GUARD, #75): a fault, the silence, then a second fault is a dead bus:
/// exactly two TURs reach the faulted bus (1.8.4 sent one every 500 ms for 5 s+).
#[test]
fn dead_bus_fails_on_the_recheck() {
    let budget = MS(100);
    let calls: Arc<Mutex<Vec<Instant>>> = Arc::default();
    let c2 = calls.clone();
    let t = Script::new(move |_, _| {
        c2.lock().unwrap().push(Instant::now());
        Err(fault())
    });
    let mut d = Drive::from_transport(Box::new(t));
    let r = d.wait_ready_with(timing(Duration::from_secs(60), budget));
    assert!(
        matches!(&r, Err(e) if e.is_scsi_transport_failure()),
        "{r:?}"
    );
    let c = calls.lock().unwrap();
    assert_eq!(c.len(), 2, "the fault and one re-check");
    assert!(c[1] - c[0] >= budget, "silence before the re-check");
}

/// LD11c (GUARD, #75): a Stop during the post-fault silence ends the wait as `Halted`
/// with no further command.
#[test]
fn stop_during_post_fault_silence_sends_nothing() {
    let h = Halt::new();
    let (t, fake) = FakeTransport::new();
    let t = t.with_inner(Box::new(Script::new(|_, _| Err(fault()))));
    let mut d = Drive::from_transport_with(Box::new(t), &h);
    let h2 = h.clone();
    let stopper = std::thread::spawn(move || {
        std::thread::sleep(MS(100));
        h2.cancel();
    });
    let r = d.wait_ready_with(timing(Duration::from_secs(60), Duration::from_secs(30)));
    stopper.join().unwrap();
    assert!(matches!(r, Err(Error::Halted)), "{r:?}");
    assert_eq!(
        fake.log().len(),
        1,
        "only the faulted TUR: {:?}",
        fake.log()
    );
}

/// LD12a: 04/01 with a progress indication rising every 0.25 × window for 3 windows,
/// then ready → `Ok`. Corroborated by SS-1: the field is "a percent complete indication".
#[test]
fn wait_ready_rides_out_progressing_spin_up() {
    let window = Duration::from_secs(1);
    let t0 = Instant::now();
    let cell: Arc<Mutex<Option<u16>>> = Arc::default();
    let c2 = cell.clone();
    let t = Script(
        Box::new(move |_, d| {
            let at = t0.elapsed();
            if at >= window * 3 {
                return good(d);
            }
            let step = (at.as_millis() / (window.as_millis() / 4)) as u16;
            *c2.lock().unwrap() = Some(1000 * (step + 1));
            Err(not_ready(0x04, 0x01))
        }),
        None,
        cell,
    );
    let mut d = Drive::from_transport(Box::new(t));
    let r = d.wait_ready_with(timing(window, MS(5_000)));
    assert!(r.is_ok(), "a progressing spin-up is not a stall: {r:?}");
    assert!(t0.elapsed() >= window * 2, "ran past two windows");
}

/// LD12b: the same 04/01 with no (or stuck) progress gives up at the window, not before.
#[test]
fn wait_ready_gives_up_after_60s_without_progress() {
    for stuck in [None, Some(4096u16)] {
        let window = MS(300);
        let (t, cell) = Script::with_progress(|_, _| Err(not_ready(0x04, 0x01)));
        *cell.lock().unwrap() = stuck;
        let mut d = Drive::from_transport(Box::new(t));
        let t0 = Instant::now();
        let r = d.wait_ready_with(timing(window, MS(5_000)));
        let took = t0.elapsed();
        assert!(matches!(r, Err(Error::DeviceNotReady { .. })), "{r:?}");
        assert!(took >= window, "not before the window: {took:?}");
        assert!(
            took < window + Duration::from_secs(1),
            "at the window: {took:?}"
        );
    }
}

/// LD12c: a not-yet-seen answer is progress; two known answers alternating is not.
/// (The stricter reading of "the answer changes", §2.11; the user may overrule it.)
#[test]
fn wait_ready_new_answer_is_progress_flapping_is_not() {
    let window = Duration::from_secs(2);
    let fresh = [0x00u8, 0x01, 0x04, 0x07, 0x08, 0x09, 0x0A, 0x11, 0x22];
    // A new answer a quarter-window of wall time after the last one: 8 answers outlast
    // the window, and each lands a window-minus-quarter before it would expire, however
    // late a slow runner wakes the polls.
    let mut step = 0usize;
    let mut last = Instant::now();
    let t = Script::new(move |_, d| {
        if last.elapsed() >= window / 4 {
            step += 1;
            last = Instant::now();
        }
        match fresh.get(step) {
            Some(&q) if step < 8 => Err(not_ready(0x04, q)),
            _ => good(d),
        }
    });
    let mut d = Drive::from_transport(Box::new(t));
    let t0 = Instant::now();
    let r = d.wait_ready_with(timing(window, MS(5_000)));
    assert!(r.is_ok(), "new answers re-arm the window: {r:?}");
    assert!(t0.elapsed() > window, "the run outlasted one window");

    let mut n = 0u32;
    let t = Script::new(move |_, _| {
        n += 1;
        Err(not_ready(
            0x04,
            if n.is_multiple_of(2) { 0x00 } else { 0x01 },
        ))
    });
    let mut d = Drive::from_transport(Box::new(t));
    let t0 = Instant::now();
    let r = d.wait_ready_with(timing(window, MS(5_000)));
    assert!(matches!(r, Err(Error::DeviceNotReady { .. })), "{r:?}");
    assert!(t0.elapsed() < window + Duration::from_secs(5));
}

/// LD12d (GUARD): a Stop mid-wait, with and without progress, ends the wait at once.
/// The Stop lands after a few polls, long before the window could expire.
#[test]
fn wait_ready_stop_always_interrupts() {
    let window = Duration::from_secs(60);
    for progressing in [false, true] {
        let h = Halt::new();
        let polls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let p2 = polls.clone();
        let mut q = 0u8;
        let t = Script::new(move |_, _| {
            p2.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            if progressing {
                q = q.wrapping_add(1) % 0x30;
            }
            Err(not_ready(0x04, if q == 2 { 0x03 } else { q }))
        });
        let mut d = Drive::from_transport_with(Box::new(t), &h);
        let h2 = h.clone();
        let stopper = std::thread::spawn(move || {
            let deadline = Instant::now() + Duration::from_secs(30);
            while polls.load(std::sync::atomic::Ordering::SeqCst) < 5 {
                assert!(Instant::now() < deadline, "the wait never polled");
                std::thread::sleep(MS(1));
            }
            h2.cancel();
            Instant::now()
        });
        let r = d.wait_ready_with(timing(window, MS(5_000)));
        let at = stopper.join().unwrap();
        assert!(matches!(r, Err(Error::Halted)), "{r:?}");
        assert!(at.elapsed() < Duration::from_secs(5));
    }
}

/// G4 (GUARD): 10 × 3A with no 04/01 is the empty drive; 30/xx fails at once; 04/02
/// sends exactly one START UNIT. Per spec SS-3 MMC-6 Table F.3.
#[test]
fn wait_ready_terminal_answers_unchanged() {
    let f3 = crate::spec::stop::SS_3_READINESS_ERRORS.text;
    assert!(f3.contains("2 3A 00 MEDIUM NOT PRESENT"));
    assert!(f3.contains("2 30 00 INCOMPATIBLE MEDIUM INSTALLED"));
    assert!(f3.contains("2 04 02 LOGICAL UNIT NOT READY, INITIALIZING CMD. REQUIRED"));
    let slow = timing(Duration::from_secs(60), MS(5_000));
    let polls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let p2 = polls.clone();
    let t = Script::new(move |c, d| {
        if c[0] != SCSI_TEST_UNIT_READY {
            return good(d); // the close's ALLOW
        }
        p2.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Err(not_ready(0x3A, 0x00))
    });
    let r = Drive::from_transport(Box::new(t)).wait_ready_with(slow);
    assert!(
        matches!(&r, Err(e) if e.scsi_sense().is_some_and(|s| s.asc == 0x3A)),
        "{r:?}"
    );
    assert_eq!(polls.load(std::sync::atomic::Ordering::Relaxed), 10);

    let t = Script::new(|_, _| Err(not_ready(0x30, 0x00)));
    let r = Drive::from_transport(Box::new(t)).wait_ready_with(slow);
    assert!(
        matches!(&r, Err(e) if e.scsi_sense().is_some_and(|s| s.asc == 0x30)),
        "{r:?}"
    );

    let (t, fake) = FakeTransport::new();
    let mut tur = 0;
    let t = t.with_inner(Box::new(Script::new(move |c, d| match c[0] {
        SCSI_TEST_UNIT_READY if tur < 3 => {
            tur += 1;
            Err(not_ready(0x04, 0x02))
        }
        _ => good(d),
    })));
    assert!(
        Drive::from_transport(Box::new(t))
            .wait_ready_with(slow)
            .is_ok()
    );
    assert_eq!(fake.count(|c| c[0] == SCSI_START_STOP_UNIT), 1);
}

/// LD13: a Stop during the drive-prep unlock is `Halted`, not the unlock's dead bus.
#[test]
fn drive_init_stop_is_halted_not_unlock_error() {
    let h = Halt::new();
    let (t, fake) = FakeTransport::new();
    // Cancel on the first unlock CDB (the freemkv IDENTITY knock); every later one is
    // refused, so the unlockers see a dead bus.
    let t = t.cancel_on(|_| true, &h).watch(&h);
    let mut d = Drive::from_transport_with(Box::new(t), &h);
    let r = d.init();
    assert!(matches!(r, Err(Error::Halted)), "{r:?}");
    assert_eq!(fake.log().len(), 1, "nothing after the cancel");
}

/// LD16a (GUARD, T1): 200 READs each at 0.8 × the fast timeout all succeed, however
/// long they take together.
#[test]
fn slow_reads_within_cdb_timeout_never_fail_op() {
    let (t, fake) = FakeTransport::new();
    // Scale 1000: the 10 s fast READ times out at 10 ms; each takes 8 ms.
    let t = t
        .with_image(vec![0u8; 2048 * 4])
        .rule(is_read, FakeMode::Complete(MS(8)));
    let mut d = Drive::from_transport(Box::new(t));
    let mut buf = vec![0u8; 2048];
    for _ in 0..200 {
        d.read(1, 1, &mut buf, false)
            .expect("a slow READ inside its timeout is good");
    }
    assert_eq!(fake.count(is_read), 200);
}

/// LD16b (GUARD, T1): a READ stalled past its timeout fails that CDB only; the next
/// READ is still issued.
#[test]
fn stalled_read_fails_only_that_cdb() {
    let (t, fake) = FakeTransport::new();
    let t = t
        .with_image(vec![0u8; 2048 * 4])
        .rule_n(is_read, FakeMode::Stall, 1);
    let mut d = Drive::from_transport(Box::new(t));
    let mut buf = vec![0u8; 2048];
    let err = d.read(1, 1, &mut buf, false).unwrap_err();
    assert!(
        err.is_scsi_transport_failure(),
        "stalled READ must surface as transport failure (not dirty-disc E6000), got {err:?}"
    );
    assert!(d.read(2, 1, &mut buf, false).is_ok());
    assert_eq!(fake.count(is_read), 2);
}

/// G21 (GUARD): `ScsiSense` keeps exactly its three public fields (consumers build it
/// with a struct literal); the progress indication rides a side channel instead.
#[test]
fn scsi_sense_keeps_three_fields() {
    let s = ScsiSense {
        sense_key: 2,
        asc: 4,
        ascq: 1,
    };
    let ScsiSense {
        sense_key,
        asc,
        ascq,
    } = s;
    assert_eq!((sense_key, asc, ascq), (2, 4, 1));
}

/// §2.2 T29 feed: `attach_progress` bumps on every CDB completion and is busy while
/// one is in flight.
#[test]
fn attached_progress_bumps_per_cdb_and_is_busy_in_flight() {
    let p = crate::halt::Liveness::new();
    let p2 = p.clone();
    let t = Script::new(move |_, d| {
        assert!(p2.is_busy(), "busy mid-CDB");
        good(d)
    });
    let mut d = Drive::from_transport(Box::new(t));
    d.attach_progress(&p);
    d.exec(&TUR, DataDirection::None, &mut [], 5_000).unwrap();
    d.exec(&TUR, DataDirection::None, &mut [], 5_000).unwrap();
    assert_eq!(p.get(), 2);
}

/// SP5: per spec SS-3 (MMC-6 Table F.3), each named readiness answer maps to its
/// `wait_ready` action: 04/01 keep polling, 04/02 one START UNIT, 30/00 fail at once,
/// 3A/00 count toward the empty drive.
#[test]
fn asc_ascq_classification_table() {
    #[derive(Debug, PartialEq)]
    enum Action {
        Continue,
        StartUnitOnce,
        FailFast,
        EmptyCount,
    }
    let f3 = crate::spec::stop::SS_3_READINESS_ERRORS.text;
    let table = [
        (
            "2 04 01 LOGICAL UNIT IS IN PROCESS OF BECOMING READY",
            0x04,
            0x01,
            Action::Continue,
        ),
        (
            "2 04 02 LOGICAL UNIT NOT READY, INITIALIZING CMD. REQUIRED",
            0x04,
            0x02,
            Action::StartUnitOnce,
        ),
        (
            "2 30 00 INCOMPATIBLE MEDIUM INSTALLED",
            0x30,
            0x00,
            Action::FailFast,
        ),
        ("2 3A 00 MEDIUM NOT PRESENT", 0x3A, 0x00, Action::EmptyCount),
    ];
    for (row, asc, ascq, want) in table {
        assert!(f3.contains(row), "SS-3 quotes {row:?}");
        // Answer (asc, ascq) for 12 polls, then GOOD.
        let (t, fake) = FakeTransport::new();
        let mut n = 0;
        let t = t.with_inner(Box::new(Script::new(move |c, d| match c[0] {
            SCSI_TEST_UNIT_READY if n < 12 => {
                n += 1;
                Err(not_ready(asc, ascq))
            }
            _ => good(d),
        })));
        let r = Drive::from_transport(Box::new(t))
            .wait_ready_with(timing(Duration::from_secs(60), MS(5_000)));
        let turs = fake.count(|c| c[0] == SCSI_TEST_UNIT_READY);
        let starts = fake.count(|c| c[0] == SCSI_START_STOP_UNIT);
        let got = match (&r, turs, starts) {
            (Ok(()), 13, 0) => Action::Continue,
            (Ok(()), 13, 1) => Action::StartUnitOnce,
            (Err(_), 1, 0) => Action::FailFast,
            (Err(_), 10, 0) => Action::EmptyCount,
            other => panic!("{row}: unexpected {other:?}"),
        };
        assert_eq!(got, want, "{row}");
    }
}

/// What the LD drive in [`ld_init_with_a_calibration_fault`] does after its fault.
#[derive(Clone, Copy, Debug, PartialEq)]
enum AfterFault {
    /// The bus recovers and the drive still answers unlocked.
    StillUnlocked,
    /// The bus recovers but the drive lost the firmware (no unlock markers).
    LostFirmware,
}

/// Every CDB with the time it reached the drive.
type TimedLog = Vec<(Instant, Vec<u8>)>;

/// `Drive::init` on a catalogued LD (MT1959) drive whose first speed-calibration
/// probe faults at the transport. Returns init's result, the drive, and every CDB
/// with the time it reached the drive. Pauses run 1000× faster.
fn ld_init_with_a_calibration_fault(after: AfterFault) -> (Result<()>, Drive, TimedLog, Vec<u8>) {
    let fu_id = freemkv_unlock::DriveId {
        vendor_id: "HL-DT-ST".into(),
        product_revision: "1.01".into(),
        vendor_specific: "NM00100".into(),
        firmware_date: "211711202000".into(),
        ..Default::default()
    };
    let m = freemkv_unlock::ld::profile(&fu_id).expect("a bundled LD profile");
    let sig = m.profile.signature;
    // The fixture profile's OEM VID read: READ BUFFER sub-command 10h, 36 bytes.
    let vid_cdb = vec![0x3C, 0x01, 0x44, 0x10, 0xE1, 0xED, 0x00, 0x00, 0x24, 0x00];
    let log: Arc<Mutex<TimedLog>> = Arc::default();
    let (l2, vid2) = (log.clone(), vid_cdb.clone());
    let mut faulted = false;
    let t = Script::new(move |c, d| {
        l2.lock().unwrap().push((Instant::now(), c.to_vec()));
        d.fill(0);
        let unlock_read = c[0] == 0x3C && matches!(c[2], 0x44 | 0x77) && c[3] == 0 && c[8] == 64;
        if c[0] == 0x3C && c[3] == 0x14 && !faulted {
            faulted = true;
            return Err(fault());
        }
        if unlock_read {
            d[0..4].copy_from_slice(&sig);
            if !(faulted && after == AfterFault::LostFirmware) {
                d[12..16].copy_from_slice(&[0x4D, 0x4D, 0x6B, 0x76]);
                d[16..20].copy_from_slice(&[0x4C, 0x62, 0x44, 0x72]);
            }
        } else if c == vid2.as_slice() {
            d[..3].copy_from_slice(&[0x00, 0x22, 0x00]);
            d[4..20].fill(0x5A);
        }
        good(d)
    });
    let mut d = Drive::from_transport(Box::new(t));
    d.drive_id.vendor_id = fu_id.vendor_id.clone();
    d.drive_id.product_revision = fu_id.product_revision.clone();
    d.drive_id.vendor_specific = fu_id.vendor_specific.clone();
    d.drive_id.firmware_date = fu_id.firmware_date.clone();
    d.scale_time_for_test(1_000);
    let r = d.init();
    let log = log.lock().unwrap().clone();
    (r, d, log, vid_cdb)
}

/// #75: after a transport fault during the unlock, `init` sends no SET CD SPEED and no
/// MODE SENSE / MODE SELECT. The drive gets the unlocker's silence (5 s, scaled) and
/// its one re-confirm read (plus the VID read when the unlock held), then nothing.
#[test]
fn init_after_an_unlock_fault_skips_speed_and_mode_select() {
    for after in [AfterFault::StillUnlocked, AfterFault::LostFirmware] {
        let (r, d, log, vid_cdb) = ld_init_with_a_calibration_fault(after);
        r.unwrap_or_else(|e| panic!("{after:?}: {e:?}"));
        let at = log
            .iter()
            .position(|(_, c)| c[0] == 0x3C && c[3] == 0x14)
            .expect("calibration ran");
        let rest: Vec<String> = log[at + 1..]
            .iter()
            .map(|(_, c)| match c {
                c if c[0] == 0x3C && c[3] == 0 && c[8] == 64 => "unlock".into(),
                c if *c == vid_cdb => "vid".into(),
                c => format!("{c:02X?}"),
            })
            .collect();
        let want: &[&str] = match after {
            AfterFault::StillUnlocked => &["unlock", "vid"],
            AfterFault::LostFirmware => &["unlock"],
        };
        assert_eq!(rest, want, "{after:?}: nothing after the re-confirm");
        assert!(
            log[at + 1].0 - log[at].0 >= MS(5),
            "{after:?}: silence before the re-confirm"
        );
        let unlocked = (after == AfterFault::StillUnlocked).then_some("LD");
        assert_eq!(d.unlocked_by(), unlocked, "{after:?}");
    }
}

/// #75 guard: an init with no transport fault still raises the speed and asks for
/// recovered-error reporting.
#[test]
fn init_without_a_fault_still_sets_speed_and_error_reporting() {
    let log: Arc<Mutex<Vec<u8>>> = Arc::default();
    let l2 = log.clone();
    let t = Script::new(move |c, d| {
        l2.lock().unwrap().push(c[0]);
        d.fill(0);
        good(d)
    });
    let mut d = Drive::from_transport(Box::new(t));
    d.init().expect("init");
    let ops = log.lock().unwrap().clone();
    assert!(ops.contains(&0xBB), "SET CD SPEED: {ops:02x?}");
    assert!(ops.contains(&0x5A), "MODE SENSE: {ops:02x?}");
}

/// #75: SET STREAMING ending on a transport fault is the drive's last command in `init`:
/// no SET CD SPEED and no MODE SENSE / MODE SELECT follow it.
#[test]
fn init_sends_nothing_after_set_streaming_hits_a_transport_fault() {
    let log: Arc<Mutex<Vec<u8>>> = Arc::default();
    let l2 = log.clone();
    let t = Script::new(move |c, d| {
        l2.lock().unwrap().push(c[0]);
        d.fill(0);
        if c[0] == crate::scsi::SCSI_SET_STREAMING {
            return Err(fault());
        }
        good(d)
    });
    let mut d = Drive::from_transport(Box::new(t));
    d.init().expect("init");
    let ops = log.lock().unwrap().clone();
    let at = (ops.iter())
        .position(|&op| op == crate::scsi::SCSI_SET_STREAMING)
        .expect("SET STREAMING sent");
    assert!(ops[at + 1..].is_empty(), "after the fault: {ops:02x?}");
}

// Cancel in userspace preparation: the final check must cover every opcode,
// including non-READ commands which have no completion check.
struct StopInPreparation {
    halt: Halt,
    progress: crate::halt::Liveness,
    calls: Arc<Mutex<Vec<&'static str>>>,
}
impl ScsiTransport for StopInPreparation {
    fn prepare(&mut self, _: u32, halt: Option<&Halt>) -> Result<()> {
        assert!(self.progress.is_busy(), "busy while preparing transport");
        self.calls.lock().unwrap().push(if halt.is_some() {
            "prepare cancellable"
        } else {
            "prepare raw"
        });
        self.halt.cancel();
        Ok(())
    }
    fn execute(
        &mut self,
        _: &[u8],
        _: DataDirection,
        data: &mut [u8],
        _: u32,
    ) -> Result<ScsiResult> {
        assert!(self.progress.is_busy());
        self.calls.lock().unwrap().push("execute");
        good(data)
    }
}

#[test]
fn recovery_stop_during_preparation_prevents_ordinary_and_disallowed_cleanup_dispatch() {
    for cleanup in [false, true] {
        let h = Halt::new();
        let p = crate::halt::Liveness::new();
        let calls = Arc::new(Mutex::new(Vec::new()));
        let t = StopInPreparation {
            halt: h.clone(),
            progress: p.clone(),
            calls: calls.clone(),
        };
        let mut d = Drive::from_transport_with(Box::new(t), &h);
        d.attach_progress(&p);
        let r = if cleanup {
            d.exec_cleanup(&TUR, DataDirection::None, &mut [], 5_000, CleanupCtx::Plain)
        } else {
            d.exec(&TUR, DataDirection::None, &mut [], 5_000)
        };
        assert!(matches!(r, Err(Error::Halted)), "{r:?}");
        let seen = calls.lock().unwrap().clone();
        assert_eq!(seen, ["prepare cancellable"]);
        assert!(!p.is_busy());
        assert_eq!(p.get(), 1, "preparation completion counted once");
    }
}

#[test]
fn recovery_stop_keeps_critical_and_permitted_cleanup_token_free() {
    for cleanup in [false, true] {
        let h = Halt::new();
        let p = crate::halt::Liveness::new();
        let calls = Arc::new(Mutex::new(Vec::new()));
        let t = StopInPreparation {
            halt: h.clone(),
            progress: p.clone(),
            calls: calls.clone(),
        };
        let mut d = Drive::from_transport_with(Box::new(t), &h);
        d.attach_progress(&p);
        h.cancel();
        let r = if cleanup {
            d.exec_cleanup(
                &[0x1e, 0, 0, 0, 0, 0],
                DataDirection::None,
                &mut [],
                5_000,
                CleanupCtx::Plain,
            )
        } else {
            d.exec_uncancellable(&TUR, DataDirection::None, &mut [], 5_000)
        };
        assert!(r.is_ok(), "{r:?}");
        let seen = calls.lock().unwrap().clone();
        assert_eq!(seen, ["prepare raw", "execute"]);
        assert!(!p.is_busy());
        assert_eq!(p.get(), 1);
    }
}

#[test]
fn recovery_stop_before_dispatch_keeps_agid_available_for_cleanup() {
    let h = Halt::new();
    let p = crate::halt::Liveness::new();
    let calls = Arc::new(Mutex::new(Vec::new()));
    let t = StopInPreparation {
        halt: h.clone(),
        progress: p.clone(),
        calls: calls.clone(),
    };
    let mut d = Drive::from_transport_with(Box::new(t), &h);
    d.attach_progress(&p);
    // An already allocated AGID remains ours until an invalidation is attempted.
    d.agids = 1;
    let mut invalidate = [0; 12];
    invalidate[0] = allow::REPORT_KEY;
    invalidate[10] = allow::KEY_FORMAT_INVALIDATE_AGID;
    let r = d.exec(&invalidate, DataDirection::None, &mut [], 5_000);
    assert!(matches!(r, Err(Error::Halted)), "{r:?}");
    assert_eq!(
        d.ledger().agids,
        1,
        "nothing was dispatched to release the AGID"
    );
    let r = d.exec_cleanup(
        &invalidate,
        DataDirection::None,
        &mut [],
        5_000,
        CleanupCtx::Plain,
    );
    assert!(
        r.is_ok(),
        "the still-held AGID can be released after Stop: {r:?}"
    );
    assert_eq!(d.ledger().agids, 0);
    let seen = calls.lock().unwrap().clone();
    assert_eq!(seen, ["prepare cancellable", "prepare raw", "execute"]);
}

/// A Stop that lands during a best-effort command of `init` still ends it as `Halted`.
#[test]
fn a_stop_during_the_speed_command_ends_init() {
    let h = Halt::new();
    let h2 = h.clone();
    let t = Script::new(move |c, d| {
        d.fill(0);
        if c[0] == crate::scsi::SCSI_SET_STREAMING {
            h2.cancel();
        }
        good(d)
    });
    let mut d = Drive::from_transport_with(Box::new(t), &h);
    let r = d.init();
    assert!(matches!(r, Err(Error::Halted)), "{r:?}");
}

// A [`Script`] whose transport says once, while the flag is up, that the drive was away.
struct Returned(Script, Arc<std::sync::atomic::AtomicBool>);

impl ScsiTransport for Returned {
    fn prepare(&mut self, _: u32, _: Option<&Halt>) -> Result<()> {
        if !self.1.swap(false, std::sync::atomic::Ordering::SeqCst) {
            return Ok(());
        }
        Err(Error::ScsiError {
            opcode: 0,
            status: 2,
            sense: Some(ScsiSense {
                sense_key: crate::scsi::SENSE_KEY_UNIT_ATTENTION,
                asc: 0x29,
                ascq: 0x00,
            }),
        })
    }

    fn execute(
        &mut self,
        cdb: &[u8],
        dir: DataDirection,
        data: &mut [u8],
        timeout_ms: u32,
    ) -> Result<ScsiResult> {
        self.0.execute(cdb, dir, data, timeout_ms)
    }
}

/// LD goes on after a fault on its last SET CD SPEED without asking the drive again. A drive
/// that left the bus there, lost its firmware and shows no Volume ID is not unlocked.
#[test]
fn an_unlock_lost_on_the_last_calibration_command_is_not_reported() {
    let fu_id = freemkv_unlock::DriveId {
        vendor_id: "HL-DT-ST".into(),
        product_revision: "1.01".into(),
        vendor_specific: "NM00100".into(),
        firmware_date: "211711202000".into(),
        ..Default::default()
    };
    let sig = freemkv_unlock::ld::profile(&fu_id)
        .expect("a bundled LD profile")
        .profile
        .signature;
    let away = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let raise = away.clone();
    let mut faulted = false;
    let t = Script::new(move |c, d| {
        d.fill(0);
        if c[0] == crate::scsi::SCSI_SET_CD_SPEED && !faulted {
            faulted = true;
            raise.store(true, std::sync::atomic::Ordering::SeqCst);
            return Err(fault());
        }
        if c[0] == 0x3C && matches!(c[2], 0x44 | 0x77) && c[3] == 0 && c[8] == 64 {
            d[0..4].copy_from_slice(&sig);
            if !faulted {
                d[12..16].copy_from_slice(&[0x4D, 0x4D, 0x6B, 0x76]);
                d[16..20].copy_from_slice(&[0x4C, 0x62, 0x44, 0x72]);
            }
        } else if c == [0x3C, 0x01, 0x44, 0x10, 0xE1, 0xED, 0x00, 0x00, 0x24, 0x00] {
            // The OEM VID read, refused by a drive without its firmware.
            return Err(Error::ScsiError {
                opcode: c[0],
                status: 2,
                sense: Some(ScsiSense {
                    sense_key: crate::scsi::SENSE_KEY_ILLEGAL_REQUEST,
                    asc: 0x24,
                    ascq: 0x00,
                }),
            });
        }
        good(d)
    });
    let mut d = Drive::from_transport(Box::new(Returned(t, away)));
    d.drive_id.vendor_id = fu_id.vendor_id.clone();
    d.drive_id.product_revision = fu_id.product_revision.clone();
    d.drive_id.vendor_specific = fu_id.vendor_specific.clone();
    d.drive_id.firmware_date = fu_id.firmware_date.clone();
    d.scale_time_for_test(1_000);
    d.init().expect("init");
    assert_eq!(d.unlocked_by(), None);
}

/// A drive an unlocker claims and does not unlock runs in stock mode, and the log says so.
#[test]
fn a_claimed_drive_that_was_not_unlocked_is_reported() {
    for (after, want) in [
        (AfterFault::LostFirmware, 1),
        (AfterFault::StillUnlocked, 0),
    ] {
        let (_, events) = crate::testlog::capture(|| ld_init_with_a_calibration_fault(after));
        let warned = events.iter().filter(|e| {
            e.level == tracing::Level::WARN
                && e.field("phase") == Some("init_not_unlocked")
                && e.field("unlocker") == Some("LD")
        });
        assert_eq!(warned.count(), want, "{after:?}: {events:?}");
    }
}

/// #75: a START UNIT that fails at the transport is a fault like a TUR's: silence, then one
/// re-check.
#[test]
fn a_fault_on_start_unit_is_followed_by_silence() {
    let log: Arc<Mutex<TimedLog>> = Arc::default();
    let l2 = log.clone();
    let mut turs = 0;
    let t = Script::new(move |c, d| {
        l2.lock().unwrap().push((Instant::now(), c.to_vec()));
        match c[0] {
            SCSI_TEST_UNIT_READY => {
                turs += 1;
                Err(if turs == 1 {
                    not_ready(0x04, 0x02)
                } else {
                    fault()
                })
            }
            SCSI_START_STOP_UNIT => Err(fault()),
            _ => good(d),
        }
    });
    let mut d = Drive::from_transport(Box::new(t));
    let r = d.wait_ready_with(timing(MS(2_000), MS(200)));
    assert!(
        matches!(&r, Err(e) if e.is_scsi_transport_failure()),
        "{r:?}"
    );
    let log = log.lock().unwrap().clone();
    let ops: Vec<u8> = log.iter().map(|(_, c)| c[0]).collect();
    assert_eq!(
        ops,
        [
            SCSI_TEST_UNIT_READY,
            SCSI_START_STOP_UNIT,
            SCSI_TEST_UNIT_READY
        ]
    );
    assert!(log[2].0 - log[1].0 >= MS(200), "silence after the fault");
}

/// #75: nothing follows a GET EVENT STATUS that failed at the transport.
#[test]
fn drive_status_leaves_a_faulted_bus_alone() {
    let log: Arc<Mutex<Vec<u8>>> = Arc::default();
    let l2 = log.clone();
    let t = Script::new(move |c, _| {
        l2.lock().unwrap().push(c[0]);
        Err(fault())
    });
    let mut d = Drive::from_transport(Box::new(t));
    assert_eq!(d.drive_status(), DriveStatus::Unknown);
    assert_eq!(*log.lock().unwrap(), [SCSI_GET_EVENT_STATUS]);
}

/// #75: a speed command that fails at the transport is the last one sent.
#[test]
fn nothing_follows_a_speed_command_that_hit_a_transport_fault() {
    let log: Arc<Mutex<Vec<u8>>> = Arc::default();
    let l2 = log.clone();
    let t = Script::new(move |c, d| {
        l2.lock().unwrap().push(c[0]);
        d.fill(0);
        if c[0] == crate::scsi::SCSI_SET_STREAMING {
            return Err(fault());
        }
        good(d)
    });
    let mut d = Drive::from_transport(Box::new(t));
    d.scale_time_for_test(1_000);
    let r = d.raise_speed();
    assert!(matches!(r, Ok(None)), "{r:?}");
    let last = log.lock().unwrap().last().copied();
    assert_eq!(last, Some(crate::scsi::SCSI_SET_STREAMING));
}

fn is_unlock_read(c: &[u8]) -> bool {
    c[0] == 0x3C && matches!(c[2], 0x44 | 0x77) && c[3] == 0 && c[8] == 64
}

// 06/29/01, POWER ON OCCURRED.
fn power_on(opcode: u8) -> Error {
    Error::ScsiError {
        opcode,
        status: 2,
        sense: Some(ScsiSense {
            sense_key: crate::scsi::SENSE_KEY_UNIT_ATTENTION,
            asc: 0x29,
            ascq: 0x01,
        }),
    }
}

/// `Drive::init` on a catalogued LD (MT1959) drive. SET STREAMING is sent only by `init`, never
/// by the unlocker: from the first one on `tune` sees every CDB and may answer it with an error.
/// After such an error a drive that does not keep its firmware gives no markers and no VID.
fn ld_tuning(
    tune: impl FnMut(&[u8], &mut [u8]) -> Option<Error> + Send + 'static,
    keeps_firmware: bool,
) -> (Result<()>, Drive, Vec<Vec<u8>>) {
    ld_tuning_under(&Halt::new(), tune, keeps_firmware)
}

// A catalogued LD (MT1959) drive's identity.
fn ld_drive_id() -> freemkv_unlock::DriveId {
    freemkv_unlock::DriveId {
        vendor_id: "HL-DT-ST".into(),
        product_revision: "1.01".into(),
        vendor_specific: "NM00100".into(),
        firmware_date: "211711202000".into(),
        ..Default::default()
    }
}

fn identify_as(d: &mut Drive, id: &freemkv_unlock::DriveId) {
    d.drive_id.vendor_id = id.vendor_id.clone();
    d.drive_id.product_revision = id.product_revision.clone();
    d.drive_id.vendor_specific = id.vendor_specific.clone();
    d.drive_id.firmware_date = id.firmware_date.clone();
}

// `ld_tuning` under the op token `halt`.
fn ld_tuning_under(
    halt: &Halt,
    mut tune: impl FnMut(&[u8], &mut [u8]) -> Option<Error> + Send + 'static,
    keeps_firmware: bool,
) -> (Result<()>, Drive, Vec<Vec<u8>>) {
    let fu_id = ld_drive_id();
    let sig = freemkv_unlock::ld::profile(&fu_id)
        .expect("a bundled LD profile")
        .profile
        .signature;
    let log: Arc<Mutex<Vec<Vec<u8>>>> = Arc::default();
    let l2 = log.clone();
    let (mut tuning, mut failed) = (false, false);
    let t = Script::new(move |c, d| {
        l2.lock().unwrap().push(c.to_vec());
        // What MODE SELECT sends is left for `tune` to read.
        if c[0] != SCSI_MODE_SELECT {
            d.fill(0);
        }
        let answers = keeps_firmware || !failed;
        if is_unlock_read(c) {
            d[0..4].copy_from_slice(&sig);
            if answers {
                d[12..16].copy_from_slice(&[0x4D, 0x4D, 0x6B, 0x76]);
                d[16..20].copy_from_slice(&[0x4C, 0x62, 0x44, 0x72]);
            }
        } else if c == [0x3C, 0x01, 0x44, 0x10, 0xE1, 0xED, 0x00, 0x00, 0x24, 0x00] && answers {
            d[..3].copy_from_slice(&[0x00, 0x22, 0x00]);
            d[4..20].fill(0x5A);
        }
        tuning |= c[0] == crate::scsi::SCSI_SET_STREAMING;
        if tuning && let Some(e) = tune(c, d) {
            failed = true;
            return Err(e);
        }
        good(d)
    });
    let mut d = Drive::from_transport_with(Box::new(t), halt);
    identify_as(&mut d, &fu_id);
    d.scale_time_for_test(1_000);
    let r = d.init();
    let log = log.lock().unwrap().clone();
    (r, d, log)
}

// A power-on reported for the first SET STREAMING alone.
fn one_power_on() -> impl FnMut(&[u8], &mut [u8]) -> Option<Error> + Send + 'static {
    let mut lost = false;
    move |c, _| {
        if c[0] != crate::scsi::SCSI_SET_STREAMING || lost {
            return None;
        }
        lost = true;
        Some(power_on(c[0]))
    }
}

fn speed_requests(log: &[Vec<u8>]) -> usize {
    log.iter()
        .filter(|c| c[0] == crate::scsi::SCSI_SET_STREAMING)
        .count()
}

#[test]
fn a_power_loss_after_the_unlock_repeats_it_once() {
    let (r, d, log) = ld_tuning(one_power_on(), true);
    r.expect("init");
    let at = (log.iter())
        .position(|c| c[0] == crate::scsi::SCSI_SET_STREAMING)
        .expect("SET STREAMING sent");
    assert!(
        log[at + 1..].iter().any(|c| is_unlock_read(c)),
        "{log:02x?}"
    );
    assert_eq!(speed_requests(&log), 2);
    assert_eq!(d.unlocked_by(), Some("LD"));
}

#[test]
fn an_unlock_lost_to_a_power_loss_is_not_reported() {
    let (r, d, _) = ld_tuning(one_power_on(), false);
    r.expect("init");
    assert_eq!(d.unlocked_by(), None);
    assert_eq!(d.oem_vid(), None);
}

#[test]
fn a_drive_that_keeps_losing_power_is_unlocked_twice_at_most() {
    let tune =
        |c: &[u8], _: &mut [u8]| (c[0] == crate::scsi::SCSI_SET_STREAMING).then(|| power_on(c[0]));
    let (r, d, log) = ld_tuning(tune, true);
    r.expect("init");
    assert_eq!(speed_requests(&log), 2);
    assert_eq!(d.unlocked_by(), None);
}

#[test]
fn no_second_unlock_after_a_fault() {
    let mut lost = one_power_on();
    let mut faulted = false;
    let tune = move |c: &[u8], d: &mut [u8]| {
        if c[0] == crate::scsi::SCSI_SET_CD_SPEED && !faulted {
            faulted = true;
            return Some(fault());
        }
        lost(c, d)
    };
    let (r, d, log) = ld_tuning(tune, true);
    r.expect("init");
    let last = log.last().expect("commands sent");
    assert_eq!(last[0], crate::scsi::SCSI_SET_CD_SPEED, "{last:02x?}");
    assert_eq!(d.unlocked_by(), None);
}

/// A drive that reports a power-on after a speed command and keeps PER lost nothing.
#[test]
fn a_power_on_report_without_a_power_loss_keeps_the_unlock() {
    let mut per = 0u8;
    let tune = move |c: &[u8], d: &mut [u8]| {
        match c[0] {
            crate::scsi::SCSI_SET_STREAMING => return Some(power_on(c[0])),
            SCSI_MODE_SELECT => per = d.get(10).map_or(0, |flags| flags & ERP_FLAG_PER),
            SCSI_MODE_SENSE if c[2] & 0x3F == MODE_PAGE_ERROR_RECOVERY => {
                d[1] = 18;
                d[8] = MODE_PAGE_ERROR_RECOVERY;
                d[9] = 0x0A;
                d[10] = if c[2] & 0xC0 == 0x80 { 0 } else { per };
            }
            _ => {}
        }
        None
    };
    let (r, d, log) = ld_tuning(tune, true);
    r.expect("init");
    assert_eq!(speed_requests(&log), 2);
    assert_eq!(d.unlocked_by(), Some("LD"));
}

#[test]
fn an_unlock_that_hit_a_transport_fault_leaves_the_drive_not_unlocked() {
    let t = Script::new(|c, d| {
        if c[0] == 0x3C {
            return Err(fault());
        }
        d.fill(0);
        good(d)
    });
    let mut d = Drive::from_transport(Box::new(t));
    identify_as(&mut d, &ld_drive_id());
    // As an earlier init left it.
    d.set_unlocker_name_for_test("LD");
    d.scale_time_for_test(1_000);
    let r = d.init();
    assert!(r.is_err(), "{r:?}");
    assert_eq!(d.unlocked_by(), None);
}

// The power is lost under the first speed command, and the op is stopped before `init` ends.
#[test]
fn a_stop_after_a_power_loss_does_not_pass_for_a_kept_unlock() {
    let halt = Halt::new();
    let stop = halt.clone();
    let (mut per, mut lost, mut sensed) = (0u8, false, 0);
    let tune = move |c: &[u8], d: &mut [u8]| {
        match c[0] {
            crate::scsi::SCSI_SET_STREAMING if !lost => {
                lost = true;
                return Some(power_on(c[0]));
            }
            SCSI_MODE_SELECT => per = d.get(10).map_or(0, |flags| flags & ERP_FLAG_PER),
            SCSI_MODE_SENSE if c[2] & 0x3F == MODE_PAGE_ERROR_RECOVERY => {
                d[1] = 18;
                d[8] = MODE_PAGE_ERROR_RECOVERY;
                d[9] = 0x0A;
                d[10] = if c[2] & 0xC0 == 0x80 { 0 } else { per };
                if c[2] & 0xC0 == 0 {
                    sensed += 1;
                    if sensed == 2 {
                        stop.cancel();
                    }
                }
            }
            _ => {}
        }
        None
    };
    let (r, mut d, _) = ld_tuning_under(&halt, tune, true);
    assert!(matches!(r, Err(Error::Halted)), "{r:?}");
    d.attach(&Halt::new());
    let r = d.read(100, 1, &mut [0u8; 2048], false);
    assert!(matches!(r, Err(Error::DeviceNotFound { .. })), "{r:?}");
}

// ── The block device fallback ────────────────────────────────────────────

// The node a transport opened on `path` is on. A regular file named `srN` opens as one.
#[cfg(target_os = "linux")]
fn node_of(path: &Path) -> crate::scsi::linux::CurrentNode {
    crate::scsi::linux::SgIoTransport::open(path)
        .expect("open")
        .current_node()
}

// 101 sectors of `byte`.
#[cfg(target_os = "linux")]
fn disc_file(path: &Path, byte: u8) {
    std::fs::write(path, vec![byte; 101 * 2048]).expect("write");
}

// A drive whose every READ(10) is answered with `sense` (key, ASC, ASCQ).
#[cfg(target_os = "linux")]
fn drive_failing_reads(sense: (u8, u8, u8)) -> Drive {
    let t = Script::new(move |c, d| {
        if is_read(c) {
            return Err(Error::ScsiError {
                opcode: c[0],
                status: 2,
                sense: Some(ScsiSense {
                    sense_key: sense.0,
                    asc: sense.1,
                    ascq: sense.2,
                }),
            });
        }
        d.fill(0);
        good(d)
    });
    Drive::from_transport(Box::new(t))
}

// A drive that cannot read any sector.
#[cfg(target_os = "linux")]
fn unreadable_drive() -> Drive {
    drive_failing_reads((crate::scsi::SENSE_KEY_MEDIUM_ERROR, 0x11, 0x05))
}

#[cfg(target_os = "linux")]
#[test]
fn a_block_node_that_could_not_be_opened_is_tried_again() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("sr97");
    disc_file(&path, 0xA5);
    let node = node_of(&path);
    std::fs::remove_file(&path).unwrap();
    let mut d = unreadable_drive();
    d.use_block_node(node);
    disc_file(&path, 0xA5);
    let mut buf = [0u8; 2048];
    let r = d.read(100, 1, &mut buf, true);
    assert!(matches!(r, Ok(2048)), "{r:?}");
    assert!(buf.iter().all(|&b| b == 0xA5));
}

// The kernel's size of the device can be from before the disc was ready.
#[cfg(target_os = "linux")]
#[test]
fn a_block_device_that_was_too_small_is_opened_again() {
    let dir = tempfile::tempdir().unwrap();
    let (path, full) = (dir.path().join("sr97"), dir.path().join("full"));
    std::fs::write(&path, []).unwrap();
    let mut d = unreadable_drive();
    d.use_block_node(node_of(&path));
    let mut buf = [0u8; 2048];
    let r = d.read(100, 1, &mut buf, true);
    assert!(matches!(r, Err(Error::DiscRead { .. })), "{r:?}");
    disc_file(&full, 0xA5);
    std::fs::rename(&full, &path).unwrap();
    let r = d.read(100, 1, &mut buf, true);
    assert!(matches!(r, Ok(2048)), "{r:?}");
}

// Not ready, so no sector failed: the READ's answer stands. 04/3E is a bad sector's answer.
#[cfg(target_os = "linux")]
#[test]
fn a_drive_that_is_not_ready_is_not_read_around() {
    use std::os::fd::IntoRawFd;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("block");
    disc_file(&path, 0xA5);
    let read = |sense| {
        let mut d = drive_failing_reads(sense);
        // The Drive closes it.
        d.block_dev_fd = Some(std::fs::File::open(&path).unwrap().into_raw_fd());
        d.read(100, 1, &mut [0u8; 2048], true)
    };
    let not_ready = crate::scsi::SENSE_KEY_NOT_READY;
    for (asc, ascq) in [(0x04, 0x01), (0x3A, 0x00)] {
        let r = read((not_ready, asc, ascq));
        let told = r.as_ref().err().and_then(Error::scsi_sense);
        assert!(
            matches!(r, Err(Error::DiscRead { .. }))
                && told.is_some_and(|s| (s.sense_key, s.asc, s.ascq) == (not_ready, asc, ascq)),
            "{r:?}"
        );
    }
    let r = read((not_ready, 0x04, 0x3E));
    assert!(matches!(r, Ok(2048)), "{r:?}");
}

// The path the drive was opened by can name another node by now.
#[cfg(target_os = "linux")]
#[test]
fn the_block_fallback_reads_the_node_the_transport_is_on() {
    let dir = tempfile::tempdir().unwrap();
    let (on, opened) = (dir.path().join("sr97"), dir.path().join("sr98"));
    disc_file(&on, 0xA5);
    disc_file(&opened, 0x5A);
    let mut d = unreadable_drive();
    d.device_path = opened.display().to_string();
    d.use_block_node(node_of(&on));
    let mut buf = [0u8; 2048];
    let r = d.read(100, 1, &mut buf, true);
    assert!(matches!(r, Ok(2048)), "{r:?}");
    assert!(buf.iter().all(|&b| b == 0xA5));
}

/// A Stop that lands in a block-device read which then fails ends it as the Stop.
#[cfg(target_os = "linux")]
#[test]
fn a_stop_during_a_failed_block_read_is_a_stop() {
    let h = Halt::new();
    let t = Script::new(|_, d| good(d));
    let mut d = Drive::from_transport_with(Box::new(t), &h);
    let r = d.read_block(|| {
        h.cancel();
        -1
    });
    assert!(matches!(r, Err(Error::Halted)), "{r:?}");
}

#[test]
fn a_drive_that_never_gets_ready_is_logged_with_its_answer() {
    let t = Script::new(|_, _| Err(not_ready(0x04, 0x03)));
    let mut d = Drive::from_transport(Box::new(t));
    let (r, events) = crate::testlog::capture(|| d.wait_ready_with(timing(MS(50), MS(100))));
    assert!(matches!(r, Err(Error::DeviceNotReady { .. })), "{r:?}");
    let gave_up = events
        .iter()
        .find(|e| {
            e.level == tracing::Level::WARN && e.field("last_sense") == Some("Some((2, 4, 3))")
        })
        .unwrap_or_else(|| panic!("{events:?}"));
    assert_eq!(gave_up.field("distinct_answers"), Some("1"), "{events:?}");
    let attempts: u64 = gave_up
        .field("attempts")
        .and_then(|a| a.parse().ok())
        .unwrap_or(0);
    assert!(attempts > 1, "{events:?}");
}
