//! What the drive does with this crate around it: the unlockers' run in `init`, and the reads
//! through [`SectorSource`].

use super::*;
use crate::disc::Disc;
use crate::halt::Halt;
use crate::scsi::{
    DataDirection, SCSI_SET_CD_SPEED, SCSI_SET_STREAMING, ScsiResult, ScsiSense, ScsiTransport,
};
use crate::sector::bus_removal::BusMap;
use crate::test_util::FakeTransport;
use ::drive::{Error, Result};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

const MS: fn(u64) -> Duration = Duration::from_millis;
const SCSI_MODE_SENSE: u8 = 0x5A;
const SCSI_MODE_SELECT: u8 = 0x55;
// The Read-Write Error Recovery mode page, and its flag to report recovered reads.
const MODE_PAGE_ERROR_RECOVERY: u8 = 0x01;
const ERP_FLAG_PER: u8 = 0x04;

// `init_drive`, with the drive's own error.
fn init(d: &mut Drive) -> Result<()> {
    d.init(&mut crate::unlock_bridge::run_features)
}

type Answer = Box<dyn FnMut(&[u8], &mut [u8]) -> Result<ScsiResult> + Send>;

// A transport answering every CDB from a closure.
struct Script(Answer);

impl Script {
    fn new(f: impl FnMut(&[u8], &mut [u8]) -> Result<ScsiResult> + Send + 'static) -> Self {
        Script(Box::new(f))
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
        (self.0)(cdb, d)
    }
}

fn good(d: &[u8]) -> Result<ScsiResult> {
    Ok(ScsiResult {
        status: 0,
        bytes_transferred: d.len(),
        sense: [0u8; 32],
    })
}

fn fault() -> Error {
    Error::transport(0)
}

// A drive that answers every command with `payload`.
fn drive_with(payload: Vec<u8>) -> Drive {
    Drive::from_transport(Box::new(Script::new(move |_, d| {
        let n = payload.len().min(d.len());
        d[..n].copy_from_slice(&payload[..n]);
        good(&d[..n])
    })))
}

// Sectors as a bus encryption finds them: copy permission bits set on every head.
fn clear_bus_content(sectors: usize) -> Vec<u8> {
    let mut v: Vec<u8> = (0..sectors * 2048)
        .map(|i| (i as u8).wrapping_mul(31).wrapping_add(7))
        .collect();
    for sector in v.chunks_mut(2048) {
        sector[0] |= 0xC0;
    }
    v
}

/// LD2 for a scan: after a cancel `Disc::identify` sends nothing.
#[test]
fn identify_sends_nothing_after_a_cancel() {
    let h = Halt::new();
    let (t, fake) = FakeTransport::new();
    let mut d = Drive::from_transport_with(Box::new(t.watch(&h)), &h);
    h.cancel();
    let r = Disc::identify(&mut d);
    assert!(matches!(r, Err(crate::Error::Halted)));
    assert!(fake.cdbs().is_empty());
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
    let r = crate::init_drive(&mut d);
    assert!(matches!(r, Err(crate::Error::Halted)), "{r:?}");
    assert_eq!(fake.log().len(), 1, "nothing after the cancel");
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
    let r = init(&mut d);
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
        if c[0] == SCSI_SET_CD_SPEED && !faulted {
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
    init(&mut d).expect("init");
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
        tuning |= c[0] == SCSI_SET_STREAMING;
        if tuning && let Some(e) = tune(c, d) {
            failed = true;
            return Err(e);
        }
        good(d)
    });
    let mut d = Drive::from_transport_with(Box::new(t), halt);
    identify_as(&mut d, &fu_id);
    d.scale_time_for_test(1_000);
    let r = init(&mut d);
    let log = log.lock().unwrap().clone();
    (r, d, log)
}

// A power-on reported for the first SET STREAMING alone.
fn one_power_on() -> impl FnMut(&[u8], &mut [u8]) -> Option<Error> + Send + 'static {
    let mut lost = false;
    move |c, _| {
        if c[0] != SCSI_SET_STREAMING || lost {
            return None;
        }
        lost = true;
        Some(power_on(c[0]))
    }
}

fn speed_requests(log: &[Vec<u8>]) -> usize {
    log.iter().filter(|c| c[0] == SCSI_SET_STREAMING).count()
}

#[test]
fn a_power_loss_after_the_unlock_repeats_it_once() {
    let (r, d, log) = ld_tuning(one_power_on(), true);
    r.expect("init");
    let at = (log.iter())
        .position(|c| c[0] == SCSI_SET_STREAMING)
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
    let tune = |c: &[u8], _: &mut [u8]| (c[0] == SCSI_SET_STREAMING).then(|| power_on(c[0]));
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
        if c[0] == SCSI_SET_CD_SPEED && !faulted {
            faulted = true;
            return Some(fault());
        }
        lost(c, d)
    };
    let (r, d, log) = ld_tuning(tune, true);
    r.expect("init");
    let last = log.last().expect("commands sent");
    assert_eq!(last[0], SCSI_SET_CD_SPEED, "{last:02x?}");
    assert_eq!(d.unlocked_by(), None);
}

/// A drive that reports a power-on after a speed command and keeps PER lost nothing.
#[test]
fn a_power_on_report_without_a_power_loss_keeps_the_unlock() {
    let mut per = 0u8;
    let tune = move |c: &[u8], d: &mut [u8]| {
        match c[0] {
            SCSI_SET_STREAMING => return Some(power_on(c[0])),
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
    let r = init(&mut d);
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
            SCSI_SET_STREAMING if !lost => {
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

/// `SectorSource for Drive` must actually forward to `Drive`'s own
/// methods, not silently become a no-op / stub return.
#[test]
fn sector_source_impl_forwards_to_drive_methods() {
    let cdb: Arc<Mutex<Vec<u8>>> = Arc::default();
    let last = cdb.clone();
    let mut d = Drive::from_transport(Box::new(Script::new(move |c, d| {
        *last.lock().unwrap() = c.to_vec();
        good(d)
    })));
    let mut buf = vec![0u8; 2048];
    let n = SectorSource::read_sectors(&mut d, 0, 1, &mut buf, false).unwrap();
    assert_eq!(n, 2048, "read_sectors must forward to Drive::read");
    assert_eq!(cdb.lock().unwrap()[0], crate::scsi::SCSI_READ_10);

    let n2 = SectorSource::read_sectors_fua(&mut d, 0, 1, &mut buf, false, true).unwrap();
    assert_eq!(n2, 2048, "read_sectors_fua must forward to Drive::read_fua");
    assert_eq!(
        cdb.lock().unwrap()[1],
        0x08,
        "fua=true must reach the CDB via the trait method"
    );

    SectorSource::set_speed(&mut d, 0xFFFF);
    assert_eq!(
        cdb.lock().unwrap()[0],
        SCSI_SET_CD_SPEED,
        "SectorSource::set_speed must forward to Drive::set_speed"
    );
}

// scan()'s handshake→bus_stage wiring, via the `wire_bus_removal` seam. CERT
// route: a Some(rdk) handshake arms AacsHostKey + installs the content map, so
// an in-range bus-encrypted sector is de-bussed to plaintext.
#[test]
fn wire_bus_removal_cert_route_arms_host_key_and_ranges() {
    let rdk = [0x6Bu8; 16];
    let clear = clear_bus_content(1);
    let mut wire = clear.clone();
    ::aacs::content::encrypt_bus(&mut wire, &rdk);
    let mut d = drive_with(wire);
    Disc::wire_bus_removal(&mut d, Some(rdk), BusMap::from_ranges(&[(300, 3)]));
    let mut got = vec![0u8; clear.len()];
    d.read_sectors(300, 1, &mut got, false).unwrap();
    assert_eq!(
        got, clear,
        "Some(read_data_key) must arm AacsHostKey + ranges so content is de-bussed"
    );
}

// FIRMWARE/vendor route: a None handshake maps to Passthrough, so even an
// in-range sector is NOT de-bussed. MUTATION: mapping None to AacsHostKey
// would corrupt these bytes here.
#[test]
fn wire_bus_removal_firmware_route_is_passthrough() {
    let rdk = [0x6Bu8; 16];
    let clear = clear_bus_content(1);
    let mut wire = clear.clone();
    ::aacs::content::encrypt_bus(&mut wire, &rdk); // still bus-encrypted on the wire
    let mut d = drive_with(wire.clone());
    Disc::wire_bus_removal(&mut d, None, BusMap::from_ranges(&[(300, 3)]));
    let mut got = vec![0u8; clear.len()];
    d.read_sectors(300, 1, &mut got, false).unwrap();
    assert_eq!(
        got, wire,
        "None must map to Passthrough — no host-side de-bus, bytes returned verbatim"
    );
}
