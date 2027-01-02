//! Live-scan command order: UDF and the AACS files are read before any AACS
//! CDB, and the handshake's failures land where they belong.

use super::*;
use crate::drive::drive_error;
use crate::scsi::{DataDirection, ScsiResult, ScsiSense};
use crate::udf::fixture::*;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

// A real AACS1 host keypair (pubkey = d·G on the AACS1 curve; T0 guards it) in a certificate
// signed by the synthetic authority.
fn test_hc() -> crate::aacs::types::HostCert {
    let mut cert = vec![0u8; 92];
    cert[0] = 0x02;
    cert[3] = 92;
    cert[4..10].copy_from_slice(&[0xF7, 0xEE, 0x00, 0x00, 0x00, 0x01]);
    cert[12..32].copy_from_slice(&hex20("603c6514caab3f999bdd5790624434741fb875cf"));
    cert[32..52].copy_from_slice(&hex20("1cc0b11e2c894c62ba253f7e268eac2ca9a1f30b"));
    ::aacs::login::test_util::sign(&mut cert);
    crate::aacs::types::HostCert {
        private_key: *b"freemkv-test-hc-key!",
        certificate: cert,
        private_key_v2: None,
        certificate_v2: None,
    }
}

fn hex20(s: &str) -> [u8; 20] {
    let mut out = [0u8; 20];
    for (i, b) in out.iter_mut().enumerate() {
        *b = u8::from_str_radix(&s[i * 2..i * 2 + 2], 16).unwrap();
    }
    out
}

type Log = Arc<Mutex<Vec<Vec<u8>>>>;
type Pred = fn(&[u8]) -> bool;
type ReadFail = Box<dyn Fn(u32, u16, &[Vec<u8>]) -> Option<Error> + Send>;
type HaltOn = Box<dyn Fn(&[u8]) -> bool + Send>;

// AACS READ DISC STRUCTURE formats are 80h..86h (MMC-6 Table 383); 00h is the layer read.
fn is_aacs_cdb(c: &[u8]) -> bool {
    matches!(c[0], 0xA3 | 0xA4) || (c[0] == 0xAD && c[7] >= 0x80)
}
fn is_read10(c: &[u8]) -> bool {
    c[0] == crate::scsi::SCSI_READ_10
}
fn is_aacs_agid_alloc(c: &[u8]) -> bool {
    c[0] == 0xA4 && c[7] == 0x02 && c[10] & 0x3F == 0x00
}
fn is_send_host_cert(c: &[u8]) -> bool {
    c[0] == 0xA3 && c[10] & 0x3F == 0x01
}
fn is_css_agid_alloc(c: &[u8]) -> bool {
    c[0] == 0xA4 && c[7] == 0x00 && c[10] & 0x3F == 0x00
}
fn is_drive_mkb_read(c: &[u8]) -> bool {
    c[0] == 0xAD && c[7] == 0x83
}
fn read_range(c: &[u8]) -> (u32, u32) {
    let lba = u32::from_be_bytes([c[2], c[3], c[4], c[5]]);
    (lba, u16::from_be_bytes([c[7], c[8]]) as u32)
}
fn check(sense_key: u8, asc: u8, ascq: u8, opcode: u8) -> Error {
    Error::ScsiError {
        opcode,
        status: 2,
        sense: Some(ScsiSense {
            sense_key,
            asc,
            ascq,
        }),
    }
}
fn transport_fault(opcode: u8) -> Error {
    Error::ScsiError {
        opcode,
        status: crate::scsi::SCSI_STATUS_TRANSPORT_FAILURE,
        sense: None,
    }
}

// A CDB-logging drive over a MemDisc: SEND KEY host cert → 05/6F/00, so the AKE
// really issues REPORT/SEND KEY but can never complete.
struct AkeMemTransport {
    mem: MemDisc,
    log: Log,
    profile: u16,
    fail_read: Option<ReadFail>,
    fault_on: Option<Pred>,
    refuse_on: Option<Pred>,
    // Take the host certificate and answer with a drive certificate of this type and no
    // valid signature.
    drive_cert_type: Option<u8>,
    halt_on: Option<HaltOn>,
    halt: Arc<Mutex<Option<Arc<AtomicBool>>>>,
    mkb_pack: Option<Vec<u8>>,
    // READ DISC STRUCTURE format 00h's answer (layer layout); zeros when None.
    layer_answer: Option<Vec<u8>>,
}

impl crate::scsi::ScsiTransport for AkeMemTransport {
    fn execute(
        &mut self,
        cdb: &[u8],
        _dir: DataDirection,
        data: &mut [u8],
        _timeout_ms: u32,
    ) -> ::drive::Result<ScsiResult> {
        let history = self.log.lock().unwrap().clone();
        self.log.lock().unwrap().push(cdb.to_vec());
        if self.halt_on.as_ref().is_some_and(|p| p(cdb))
            && let Some(h) = self.halt.lock().unwrap().as_ref()
        {
            h.store(true, Ordering::Relaxed);
        }
        if self.fault_on.is_some_and(|p| p(cdb)) {
            return Err(drive_error(transport_fault(cdb[0])));
        }
        if self.refuse_on.is_some_and(|p| p(cdb)) {
            return Err(drive_error(check(5, 0x24, 0, cdb[0])));
        }
        data.fill(0);
        match cdb[0] {
            crate::scsi::SCSI_READ_10 => {
                let (lba, count) = read_range(cdb);
                if let Some(f) = &self.fail_read
                    && let Some(e) = f(lba, count as u16, &history)
                {
                    return Err(drive_error(e));
                }
                let read = self.mem.read_sectors(lba, count as u16, data, false);
                read.map_err(drive_error)?;
            }
            crate::scsi::SCSI_READ_CAPACITY => {
                data[..4].copy_from_slice(&9_999u32.to_be_bytes());
                data[4..8].copy_from_slice(&2048u32.to_be_bytes());
            }
            0x46 if data.len() >= 8 => data[6..8].copy_from_slice(&self.profile.to_be_bytes()),
            0xA3 if is_send_host_cert(cdb) && self.drive_cert_type.is_none() => {
                return Err(drive_error(check(5, 0x6F, 0, 0xA3)));
            }
            0xA4 if cdb[7] == 0x02 && cdb[10] & 0x3F == 0x01 && data.len() >= 116 => {
                // 4-byte header, 20-byte nonce, then the certificate.
                data[24] = self.drive_cert_type.unwrap_or(0);
            }
            0xAD if cdb[7] == 0x00 => {
                if let Some(a) = &self.layer_answer {
                    data[..a.len()].copy_from_slice(a);
                }
            }
            0xAD if cdb[7] == 0x83 => {
                if let Some(m) = &self.mkb_pack {
                    data[..2].copy_from_slice(&((m.len() + 2) as u16).to_be_bytes());
                    data[3] = 1;
                    data[4..4 + m.len()].copy_from_slice(m);
                }
            }
            _ => {}
        }
        Ok(ScsiResult {
            status: 0,
            bytes_transferred: data.len(),
            sense: [0u8; 32],
        })
    }
}

fn mkb_gen(version: u32) -> Vec<u8> {
    let mut v = vec![0x10, 0x00, 0x00, 0x10, 0, 0, 0, 0];
    v.extend_from_slice(&version.to_be_bytes());
    v.extend_from_slice(&[0u8; 4]);
    v
}

fn cert(bee: bool) -> Vec<u8> {
    let mut c = vec![0u8; 20];
    c[0] = 0x10;
    c[1] = if bee { 0x80 } else { 0x00 };
    c
}

fn mpls_2h() -> Vec<u8> {
    let mut b = b"MPLS0200".to_vec();
    b.extend_from_slice(&40u32.to_be_bytes());
    b.extend_from_slice(&[0u8; 28]);
    let pl = b.len();
    b.extend_from_slice(&[0u8; 4]);
    b.extend_from_slice(&[0, 0, 0, 1, 0, 0]);
    let mut item = b"00001M2TS".to_vec();
    item.extend_from_slice(&[0, 0, 0]);
    item.extend_from_slice(&0u32.to_be_bytes());
    item.extend_from_slice(&(7200u32 * 45_000).to_be_bytes());
    item.extend_from_slice(&[0u8; 12]);
    item.extend_from_slice(&[0, 14, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0]);
    b.extend_from_slice(&(item.len() as u16).to_be_bytes());
    b.extend_from_slice(&item);
    let len = (b.len() - pl - 4) as u32;
    b[pl..pl + 4].copy_from_slice(&len.to_be_bytes());
    let marks = b.len() as u32;
    b[12..16].copy_from_slice(&marks.to_be_bytes());
    b.extend_from_slice(&2u32.to_be_bytes());
    b.extend_from_slice(&0u16.to_be_bytes());
    b
}

fn clpi() -> Vec<u8> {
    let mut d = vec![0u8; 60];
    d[0..4].copy_from_slice(b"HDMV");
    d[4..8].copy_from_slice(b"0200");
    d[56..60].copy_from_slice(&4000u32.to_be_bytes());
    d
}

const UK_LBA: u32 = PART_START + 600;
const CERT_LBA: u32 = PART_START + 610;
const MKB_LBA: u32 = PART_START + 620;

fn bd_disc(aacs: Option<bool>) -> MemDisc {
    bd_disc_with(aacs, Vec::new())
}

// A BD with one 2 h title; `aacs` adds /AACS (Unit_Key_RO.inf, Content000.cer, MKB_RO.inf).
// `extra` adds directories under /BDMV.
fn bd_disc_with(aacs: Option<bool>, extra: Vec<DirSpec>) -> MemDisc {
    let mut bdmv = dir(
        "BDMV",
        22,
        vec![file_with(
            "index.bdmv",
            43,
            630,
            b"INDX0200".to_vec(),
            false,
        )],
        vec![
            dir(
                "PLAYLIST",
                24,
                vec![file_with("00800.mpls", 44, 700, mpls_2h(), false)],
                vec![],
            ),
            dir(
                "CLIPINF",
                26,
                vec![file_with("00001.clpi", 45, 720, clpi(), false)],
                vec![],
            ),
            dir(
                "STREAM",
                28,
                vec![file("00001.m2ts", 46, 5_000, 1_000 * 2048, true)],
                vec![],
            ),
        ],
    );
    bdmv.subdirs.extend(extra);
    let mut subdirs = vec![bdmv];
    if let Some(bee) = aacs {
        subdirs.push(dir(
            "AACS",
            20,
            vec![
                file_with("Unit_Key_RO.inf", 40, 600, vec![0xAB; 64], false),
                file_with("Content000.cer", 41, 610, cert(bee), false),
                file_with("MKB_RO.inf", 42, 620, mkb_gen(70), false),
            ],
            vec![],
        ));
    }
    let root = dir("", 10, vec![], subdirs);
    volume(&root)
}

// A drive over an unencrypted BD that scans successfully.
pub(crate) fn scannable_drive() -> Drive {
    Rig::new(bd_disc(None), |_| {}).drive
}

struct Rig {
    drive: Drive,
    log: Log,
}

impl Rig {
    fn new(mem: MemDisc, f: impl FnOnce(&mut AkeMemTransport)) -> Self {
        let log: Log = Arc::default();
        let halt: Arc<Mutex<Option<Arc<AtomicBool>>>> = Arc::default();
        let mut t = AkeMemTransport {
            mem,
            log: log.clone(),
            profile: 0x0040,
            fail_read: None,
            fault_on: None,
            refuse_on: None,
            drive_cert_type: None,
            halt_on: None,
            halt: halt.clone(),
            mkb_pack: Some(mkb_gen(70)),
            layer_answer: None,
        };
        f(&mut t);
        let drive = Drive::from_transport(Box::new(t));
        *halt.lock().unwrap() = Some(drive.halt_flag());
        Rig { drive, log }
    }
    fn cdbs(&self) -> Vec<Vec<u8>> {
        self.log.lock().unwrap().clone()
    }
    fn count(&self, p: Pred) -> usize {
        self.cdbs().iter().filter(|c| p(c)).count()
    }
}

fn with_hc() -> ScanOptions {
    ScanOptions {
        credentials: Some(crate::DriveCredentials {
            host_certs: vec![test_hc()],
        }),
        ..Default::default()
    }
}

fn touches(c: &[u8], lbas: &[u32]) -> bool {
    is_read10(c) && {
        let (lba, n) = read_range(c);
        lbas.iter().any(|x| (lba..lba + n).contains(x))
    }
}

// AACS-path WARN+ events (the drive's per-CDB read diagnostics are out of scope).
// Warnings but the drive's own, and the one for the fixture's index.bdmv, which is only a magic.
fn aacs_warns(ev: &[crate::testlog::CapturedEvent]) -> Vec<&crate::testlog::CapturedEvent> {
    ev.iter()
        .filter(|e| e.level <= tracing::Level::WARN && !e.target.ends_with("drive"))
        .filter(|e| !e.message().starts_with("bdnav:"))
        .collect()
}

fn verdicts(ev: &[crate::testlog::CapturedEvent]) -> Vec<&crate::testlog::CapturedEvent> {
    ev.iter()
        .filter(|e| e.field("phase") == Some("aacs_verdict"))
        .collect()
}

const KEY_FILE_CODE: u16 = crate::error::E_AACS_KEY_FILE_UNREADABLE;

#[test]
fn test_hc_is_a_valid_aacs1_pairing() {
    let hc = test_hc();
    assert!(::aacs::login::aacs1_keypair_matches(
        &hc.private_key,
        &hc.certificate
    ));
}

#[test]
fn scan_reads_udf_and_aacs_files_before_any_aacs_scsi() {
    let mut rig = Rig::new(bd_disc(Some(true)), |_| {});
    let _ = Disc::scan(&mut rig.drive, &with_hc());
    let cdbs = rig.cdbs();
    let first_aacs = cdbs.iter().position(|c| is_aacs_cdb(c)).expect("AACS CDBs");
    let last_file = cdbs
        .iter()
        .rposition(|c| touches(c, &[UK_LBA, CERT_LBA, MKB_LBA]))
        .expect("AACS file reads");
    assert!(
        first_aacs > last_file,
        "first AACS CDB #{first_aacs} precedes the last AACS file read #{last_file}"
    );
    assert!(rig.count(is_aacs_agid_alloc) >= 1 && rig.count(is_send_host_cert) >= 1);
}

#[test]
fn unencrypted_bd_issues_no_aacs_scsi() {
    let mut rig = Rig::new(bd_disc(None), |_| {});
    let d = Disc::scan(&mut rig.drive, &with_hc()).expect("scan");
    assert!(d.aacs.is_none() && d.aacs_error.is_none());
    assert_eq!(rig.count(is_aacs_cdb), 0, "{:02x?}", rig.cdbs());
}

#[test]
fn live_unreadable_uk_ro_is_recorded_scan_continues() {
    for bee in [true, false] {
        // Both copies absent: the file is simply not on the disc.
        let mut mem = bd_disc(Some(bee));
        lay_dir(
            &mut mem,
            &dir(
                "AACS",
                20,
                vec![
                    file_with("Content000.cer", 41, 610, cert(bee), false),
                    file_with("MKB_RO.inf", 42, 620, mkb_gen(70), false),
                ],
                vec![],
            ),
        );
        let mut rig = Rig::new(mem, |_| {});
        let d = Disc::scan(&mut rig.drive, &with_hc()).expect("absent: scan goes on");
        assert!(
            d.aacs.is_none() && !d.titles.is_empty(),
            "absent, bee={bee}"
        );
        assert_eq!(
            d.aacs_error.as_ref().map(|e| e.code()),
            Some(KEY_FILE_CODE),
            "absent, bee={bee}"
        );

        // Present but unreadable.
        let mut rig = Rig::new(bd_disc(Some(bee)), |t| {
            t.fail_read = Some(Box::new(|lba, n, _| {
                (lba..lba + n as u32)
                    .contains(&UK_LBA)
                    .then(|| check(3, 0x11, 0, 0x28))
            }));
        });
        let d = Disc::scan(&mut rig.drive, &with_hc()).expect("read error: scan goes on");
        assert!(
            d.aacs.is_none() && !d.titles.is_empty(),
            "read error, bee={bee}"
        );
        assert_eq!(
            d.aacs_error.as_ref().map(|e| e.code()),
            Some(KEY_FILE_CODE),
            "read error, bee={bee}"
        );
    }
}

#[test]
fn live_unreadable_mkb_is_not_fatal() {
    let mut rig = Rig::new(bd_disc(Some(false)), |t| {
        t.fail_read = Some(Box::new(|lba, n, _| {
            (lba..lba + n as u32)
                .contains(&MKB_LBA)
                .then(|| check(3, 0x11, 0, 0x28))
        }));
    });
    let (r, ev) = crate::testlog::capture(|| Disc::scan(&mut rig.drive, &with_hc()));
    let d = r.expect("a medium error in the MKB: scan goes on");
    assert!(!d.titles.is_empty());
    assert!(
        aacs_warns(&ev)
            .iter()
            .any(|e| e.field("phase") == Some("scan_aacs_mkb") && e.field("error_code").is_some()),
        "the MKB read failure must be visible: {ev:?}"
    );
}

#[test]
fn live_unreadable_cert_is_logged_and_not_fatal() {
    let mut rig = Rig::new(bd_disc(Some(false)), |t| {
        t.fail_read = Some(Box::new(|lba, n, _| {
            (lba..lba + n as u32)
                .contains(&CERT_LBA)
                .then(|| check(3, 0x11, 0, 0x28))
        }));
    });
    let (r, ev) = crate::testlog::capture(|| Disc::scan(&mut rig.drive, &with_hc()));
    let d = r.expect("a medium error in the cert: scan goes on");
    assert!(!d.titles.is_empty());
    assert!(
        aacs_warns(&ev)
            .iter()
            .any(|e| e.field("phase") == Some("aacs_capture")),
        "the cert read failure must be visible: {ev:?}"
    );
}

#[test]
fn failed_handshake_cannot_poison_uk_ro_read() {
    let mut rig = Rig::new(bd_disc(Some(false)), |t| {
        t.fail_read = Some(Box::new(|lba, n, hist| {
            (hist.iter().any(|c| is_aacs_agid_alloc(c)) && (lba..lba + n as u32).contains(&UK_LBA))
                .then(|| check(3, 0x11, 0, 0x28))
        }));
    });
    let d = Disc::scan(&mut rig.drive, &with_hc()).expect("scan");
    assert!(d.aacs.is_some(), "{:?}", d.aacs_error);
    assert!(d.aacs_error.is_none(), "{:?}", d.aacs_error);
}

#[test]
fn handshake_issues_no_drive_mkb_read() {
    let mut rig = Rig::new(bd_disc(Some(true)), |_| {});
    let _ = Disc::scan(&mut rig.drive, &with_hc());
    assert_eq!(rig.count(is_drive_mkb_read), 0);
}

#[test]
fn non_bus_failed_handshake_is_info_only() {
    let mut rig = Rig::new(bd_disc(Some(false)), |_| {});
    let (r, ev) = crate::testlog::capture(|| Disc::scan(&mut rig.drive, &with_hc()));
    let d = r.expect("scan");
    assert!(d.aacs_error.is_none(), "{:?}", d.aacs_error);
    assert!(aacs_warns(&ev).is_empty(), "{:?}", aacs_warns(&ev));
    let v = verdicts(&ev);
    assert_eq!(v.len(), 1, "{ev:?}");
    assert_eq!(v[0].level, tracing::Level::INFO);
}

#[test]
fn bus_disc_failed_handshake_lists_titles_one_error_refuses_keys() {
    let mut rig = Rig::new(bd_disc(Some(true)), |_| {});
    let (r, ev) = crate::testlog::capture(|| Disc::scan(&mut rig.drive, &with_hc()));
    let d = r.expect("scan");
    assert!(!d.titles.is_empty());
    assert!(
        matches!(d.aacs_error, Some(Error::AacsHostCertRejected)),
        "{:?}",
        d.aacs_error
    );
    let w = aacs_warns(&ev);
    assert_eq!(w.len(), 1, "{w:?}");
    assert_eq!(w[0].field("phase"), Some("aacs_verdict"));
    assert!(matches!(
        crate::keys::check_decryptable(&d, false, None, &crate::keys::KeyScope::WholeDisc),
        Err(Error::AacsHostCertRejected)
    ));
}

// Why the login failed is the error the scan records, and the one the key gate repeats.
#[test]
fn each_login_failure_is_recorded_as_its_own_error() {
    use crate::error::{
        E_AACS_BUS_KEY_UNAVAILABLE, E_AACS_CERT_VERIFY, E_AACS_NO_HOST_CERT,
        E_AACS_NO_USABLE_HOST_CERT,
    };
    let mut unsigned = test_hc();
    unsigned.certificate[91] ^= 1;
    type Break = fn(&mut AkeMemTransport);
    let cases: [(Vec<_>, Break, u16, usize); 4] = [
        (vec![], |_| {}, E_AACS_NO_HOST_CERT, 0),
        (vec![unsigned], |_| {}, E_AACS_NO_USABLE_HOST_CERT, 0),
        (
            vec![test_hc()],
            |t| t.drive_cert_type = Some(0x01),
            E_AACS_CERT_VERIFY,
            1,
        ),
        (
            vec![test_hc()],
            |t| t.refuse_on = Some(is_aacs_agid_alloc),
            E_AACS_BUS_KEY_UNAVAILABLE,
            0,
        ),
    ];
    for (host_certs, drive, want, sent) in cases {
        let mut rig = Rig::new(bd_disc(Some(true)), drive);
        let opts = ScanOptions {
            credentials: Some(crate::DriveCredentials { host_certs }),
            ..Default::default()
        };
        let d = Disc::scan(&mut rig.drive, &opts).expect("scan");
        assert_eq!(d.aacs_error.as_ref().map(Error::code), Some(want));
        assert_eq!(rig.count(is_send_host_cert), sent, "E{want}");
        let gate =
            crate::keys::check_decryptable(&d, false, None, &crate::keys::KeyScope::WholeDisc);
        assert_eq!(gate.unwrap_err().code(), want);
    }
}

// A transport fault mid-AKE is a failed handshake, as in 1.7 (BU40N field report): the
// scan completes and a key source may still supply the key. The drive never judged the host
// certificate, so the recorded cause is the missing bus key, not a rejected certificate.
#[test]
fn transport_fault_mid_ake_is_a_failed_handshake() {
    for bee in [true, false] {
        let mut rig = Rig::new(bd_disc(Some(bee)), |t| t.fault_on = Some(is_send_host_cert));
        let (r, ev) = crate::testlog::capture(|| Disc::scan(&mut rig.drive, &with_hc()));
        let d = r.unwrap_or_else(|e| panic!("bee={bee}: {e:?}"));
        assert!(!d.titles.is_empty(), "bee={bee}");
        assert!(
            ev.iter().any(|e| e.level == tracing::Level::WARN
                && e.field("phase") == Some("cert_handshake_transport_fault")),
            "bee={bee}: {ev:?}"
        );
        if bee {
            assert!(
                matches!(d.aacs_error, Some(Error::AacsBusKeyUnavailable)),
                "{:?}",
                d.aacs_error
            );
        }
    }
}

// A bus that dies in the AKE ends the scan with the bus error, whether or not anything is left
// to read from the disc.
#[test]
fn a_bus_that_dies_mid_ake_ends_the_scan() {
    for bee in [true, false] {
        let mut rig = Rig::new(bd_disc(Some(bee)), |t| {
            t.fault_on = Some(is_send_host_cert);
            t.fail_read = Some(Box::new(|_, _, before| {
                before
                    .iter()
                    .any(|c| is_send_host_cert(c))
                    .then(|| transport_fault(0x28))
            }));
        });
        let r = Disc::scan(&mut rig.drive, &with_hc());
        assert!(
            matches!(&r, Err(e) if e.is_scsi_transport_failure()),
            "bee={bee}: {:?}",
            r.map(|d| d.aacs_error)
        );
    }
}

fn dvd_disc() -> MemDisc {
    let root = dir("", 10, vec![], vec![dir("VIDEO_TS", 20, vec![], vec![])]);
    volume(&root)
}

#[test]
fn css_transport_fault_aborts_scan() {
    let mut rig = Rig::new(dvd_disc(), |t| {
        t.profile = 0x0010;
        t.fault_on = Some(is_css_agid_alloc);
    });
    let r = Disc::scan(&mut rig.drive, &ScanOptions::default());
    assert!(
        matches!(
            r,
            Err(Error::ScsiError {
                status: 0xFF,
                sense: None,
                ..
            })
        ),
        "{:?}",
        r.map(|d| d.titles.len())
    );
    assert_eq!(rig.count(is_read10), 0);
}

#[test]
fn dvd_css_bus_auth_precedes_the_first_udf_read() {
    let mut rig = Rig::new(dvd_disc(), |t| t.profile = 0x0010);
    let _ = Disc::scan(&mut rig.drive, &ScanOptions::default());
    let cdbs = rig.cdbs();
    let css = cdbs.iter().position(|c| is_css_agid_alloc(c)).expect("CSS");
    let read = cdbs.iter().position(|c| is_read10(c)).expect("READ");
    assert!(css < read);
}

// A DVD carrying /AACS is a DVD: no AACS state or error, and no AACS handshake.
#[test]
fn a_dvd_with_an_aacs_folder_scans_as_a_dvd() {
    let mut mem = dvd_disc();
    lay_dir(
        &mut mem,
        &dir(
            "",
            10,
            vec![],
            vec![
                dir("VIDEO_TS", 20, vec![], vec![]),
                dir(
                    "AACS",
                    22,
                    vec![file_with("Content000.cer", 41, 610, cert(true), false)],
                    vec![],
                ),
            ],
        ),
    );
    let mut rig = Rig::new(mem, |t| t.profile = 0x0010);
    let d = Disc::scan(&mut rig.drive, &with_hc()).expect("scan");
    assert!(d.aacs.is_none());
    assert!(d.aacs_error.is_none(), "{:?}", d.aacs_error);
    assert!(!d.encrypted && d.keys_per_title());
    let mut plain = Rig::new(dvd_disc(), |t| t.profile = 0x0010);
    let plain = Disc::scan(&mut plain.drive, &with_hc()).expect("scan");
    assert_eq!(d.protection_label(), plain.protection_label());
    let aacs_class =
        |c: &[u8]| (c[0] == 0xAD && c[7] >= 0x80) || (matches!(c[0], 0xA3 | 0xA4) && c[7] == 0x02);
    assert_eq!(rig.count(aacs_class), 0, "{:02x?}", rig.cdbs());
}

#[test]
fn stop_during_ake_returns_halted() {
    let mut rig = Rig::new(bd_disc(Some(true)), |t| {
        t.halt_on = Some(Box::new(is_aacs_agid_alloc))
    });
    let r = Disc::scan(&mut rig.drive, &with_hc());
    assert!(
        matches!(r, Err(Error::Halted)),
        "{:?}",
        r.map(|d| d.aacs_error)
    );
}

#[derive(Clone, Default)]
struct SpySource(Arc<Mutex<Vec<Option<u32>>>>);
impl crate::KeySource for SpySource {
    fn get_unit_keys(
        &self,
        _ctx: &dyn crate::keysource::ResolveCtx,
    ) -> Result<Vec<crate::aacs::types::UnitKey>> {
        Ok(Vec::new())
    }
    fn host_certs(&self, mkb: Option<u32>) -> Vec<crate::aacs::types::HostCert> {
        self.0.lock().unwrap().push(mkb);
        vec![test_hc()]
    }
}

#[test]
fn cert_sources_receive_no_mkb_hint() {
    let spy = SpySource::default();
    let mut rig = Rig::new(bd_disc(Some(true)), |_| {});
    let opts = ScanOptions {
        key_sources: vec![Box::new(spy.clone())],
        ..Default::default()
    };
    let _ = Disc::scan(&mut rig.drive, &opts);
    let seen = spy.0.lock().unwrap().clone();
    assert!(!seen.is_empty());
    assert!(seen.iter().all(Option::is_none), "{seen:?}");
}

#[test]
fn pre_ake_read_refusal_is_a_plain_scan_error() {
    let mut rig = Rig::new(bd_disc(Some(true)), |t| {
        t.fail_read = Some(Box::new(|_, _, hist| {
            (!hist.iter().any(|c| c[0] == 0xA4)).then(|| check(5, 0x21, 0, 0x28))
        }));
    });
    let r = Disc::scan(&mut rig.drive, &with_hc());
    let Err(e) = r else { panic!("scan must fail") };
    let s = e.scsi_sense().copied();
    assert!(
        s.is_some_and(|s| s.sense_key == 5 && s.asc == 0x21),
        "{e:?}"
    );
    assert_eq!(rig.count(|c| matches!(c[0], 0xA3 | 0xA4)), 0);
}

// 64 video packs, each flagged scrambled (`[HD]` §4.3.2) or each clear (a decrypted rip).
fn evo(scrambled: bool) -> Vec<u8> {
    (0..64u8)
        .flat_map(|i| {
            let mut p = crate::aacs::test_util::video_pack(i);
            if scrambled {
                p[20] |= 0x10;
            }
            p
        })
        .collect()
}

fn hddvd_disc() -> MemDisc {
    hddvd_disc_with(true)
}

fn hddvd_disc_with(scrambled: bool) -> MemDisc {
    let root = dir(
        "",
        10,
        vec![],
        vec![
            dir(
                "HVDVD_TS",
                20,
                vec![file_with("MAIN.EVO", 100, 5_000, evo(scrambled), true)],
                vec![],
            ),
            dir(
                "AACS!",
                22,
                vec![
                    file_with("MKBROM.AACS", 101, 900, mkb_gen(70), false),
                    file_with("VTKF000.AACS", 102, 910, vec![0xAB; 64], false),
                ],
                vec![],
            ),
        ],
    );
    volume(&root)
}

const VTKF_LBA: u32 = PART_START + 910;

// An HD DVD's `X!` AACS dir is an AACS dir: identified as encrypted, its VTKF captured
// before the handshake, and a keyless rip refused instead of writing ciphertext.
#[test]
fn hddvd_aacs_dir_is_captured_and_handshaked() {
    let mut rig = Rig::new(hddvd_disc(), |_| {});
    assert!(Disc::identify(&mut rig.drive).expect("identify").encrypted);
    let d = Disc::scan(&mut rig.drive, &with_hc()).expect("scan");
    assert!(d.encrypted && !d.titles.is_empty());
    let a = d.aacs.as_ref().expect("HD DVD AACS state");
    assert!(
        !a.bus_encryption && d.aacs_error.is_none(),
        "{:?}",
        d.aacs_error
    );
    assert!(matches!(
        crate::keys::check_decryptable(&d, false, None, &crate::keys::KeyScope::WholeDisc),
        Err(Error::NoDiscKey { .. })
    ));
    let cdbs = rig.cdbs();
    let first_aacs = cdbs.iter().position(|c| is_aacs_cdb(c)).expect("AACS CDBs");
    let vtkf = cdbs.iter().rposition(|c| touches(c, &[VTKF_LBA]));
    assert!(vtkf.is_some_and(|i| i < first_aacs), "{cdbs:02x?}");
}

// The disc of `mem` in a drive that plays the AACS login to its end and gives its secrets only
// as those of the kind of disc it has.
struct LoginDrive {
    mem: AkeMemTransport,
    emu: ::aacs::login::test_util::DriveEmu,
}

impl crate::scsi::ScsiTransport for LoginDrive {
    fn execute(
        &mut self,
        cdb: &[u8],
        dir: DataDirection,
        data: &mut [u8],
        timeout_ms: u32,
    ) -> ::drive::Result<ScsiResult> {
        use ::aacs::login::{DataDirection as Way, ScsiTransport as _};
        if !is_aacs_cdb(cdb) {
            return crate::scsi::ScsiTransport::execute(&mut self.mem, cdb, dir, data, timeout_ms);
        }
        let way = match dir {
            DataDirection::ToDevice => Way::ToDevice,
            _ => Way::FromDevice,
        };
        let r = self.emu.execute(cdb, way, data, timeout_ms);
        let r = r.map_err(|_| drive_error(transport_fault(cdb[0])))?;
        if r.status != 0 {
            let refusal = check(r.sense[2], r.sense[12], r.sense[13], cdb[0]);
            return Err(drive_error(refusal));
        }
        Ok(ScsiResult {
            status: r.status,
            bytes_transferred: r.bytes_transferred,
            sense: r.sense,
        })
    }
}

/// The scan tells the login what kind of disc it found, and so does the read of the serial
/// number: a drive gives both only for the kind of disc it has.
#[test]
fn an_hd_dvd_is_logged_in_to_as_an_hd_dvd() {
    for (mem, profile) in [(hddvd_disc(), 0x0050), (bd_disc(Some(false)), 0x0040)] {
        let mut emu = ::aacs::login::test_util::DriveEmu::with_bec(false);
        (emu.profile, emu.serial) = (profile, Some([0x53; 16]));
        let volume_id = emu.vid;
        let mut drive = Drive::from_transport(Box::new(LoginDrive {
            mem: ake(mem, profile),
            emu,
        }));
        let cert = ::aacs::login::test_util::host_cert([0, 0, 0, 0, 0, 9], true);
        let opts = ScanOptions {
            credentials: Some(crate::DriveCredentials {
                host_certs: vec![cert],
            }),
            ..Default::default()
        };
        let d = Disc::scan(&mut drive, &opts).expect("scan");
        let found = d.aacs.as_ref().map(|a| a.volume_id);
        assert_eq!(found, Some(volume_id), "{profile:#x}: {:?}", d.aacs_error);
        let number = d.read_media_serial(&mut drive, &opts);
        assert!(number.is_some(), "{profile:#x}");
    }
}

#[test]
fn hddvd_image_aacs_dir_is_captured() {
    let mut mem = hddvd_disc();
    let d = Disc::scan_image(&mut mem, 9_999, &ScanOptions::default()).expect("scan");
    assert!(d.encrypted && d.aacs.is_some() && d.aacs_error.is_none());
}

// A rip keeps a renamed AACS dir (`AACS!` here) over clear EVOs: encryption follows the packs'
// scrambling flags, not the directory, for the fast identify and the full scan alike.
#[test]
fn hddvd_rip_with_an_aacs_dir_over_clear_packs_is_not_encrypted() {
    let mut rig = Rig::new(hddvd_disc_with(false), |_| {});
    assert!(!Disc::identify(&mut rig.drive).expect("identify").encrypted);
    let mut mem = hddvd_disc_with(false);
    let d = Disc::scan_image(&mut mem, 9_999, &ScanOptions::default()).expect("scan");
    assert!(!d.encrypted && d.aacs.is_none() && !d.titles.is_empty());
}

#[test]
fn halted_during_capture_propagates() {
    for lba in [CERT_LBA, MKB_LBA] {
        let mut rig = Rig::new(bd_disc(Some(true)), |t| {
            t.halt_on = Some(Box::new(move |c: &[u8]| touches(c, &[lba])));
        });
        let r = Disc::scan(&mut rig.drive, &with_hc());
        assert!(
            matches!(r, Err(Error::Halted)),
            "lba {lba}: {:?}",
            r.map(|d| d.aacs_error)
        );
    }
}

// A source whose reads covering `lba` fail with `Halted`, as a stopped drive's do.
struct HaltAt {
    mem: MemDisc,
    lba: u32,
}
impl crate::sector::SectorSource for HaltAt {
    fn read_sectors(&mut self, lba: u32, n: u16, buf: &mut [u8], rec: bool) -> Result<usize> {
        if (lba..lba + n as u32).contains(&self.lba) {
            return Err(Error::Halted);
        }
        self.mem.read_sectors(lba, n, buf, rec)
    }
}

// No later check may mask a Stop swallowed by one of capture's own reads.
#[test]
fn capture_propagates_a_stop_from_every_key_file_read() {
    use super::encrypt::{CaptureFrom, capture};
    for lba in [UK_LBA, CERT_LBA, MKB_LBA] {
        for from in [CaptureFrom::Image, CaptureFrom::Live] {
            let mut src = HaltAt {
                mem: bd_disc(Some(true)),
                lba,
            };
            let udf = crate::udf::read_filesystem(&mut src).expect("udf");
            let r = capture(&mut src, &udf, from);
            assert!(matches!(r, Err(Error::Halted)), "lba {lba}");
        }
    }
}

#[test]
fn no_unlocker_runs_cert_route_and_issues_ake() {
    let mut rig = Rig::new(bd_disc(Some(true)), |_| {});
    let d = Disc::scan(&mut rig.drive, &with_hc()).expect("scan");
    assert!(rig.count(is_aacs_agid_alloc) >= 1 && rig.count(is_send_host_cert) >= 1);
    assert_eq!(rig.count(|c| c[0] == 0xAD && c[7] >= 0x80), 0);
    assert!(matches!(d.aacs_error, Some(Error::AacsHostCertRejected)));
}

#[test]
fn image_unreadable_uk_ro_is_recorded_not_fatal() {
    let mut mem = bd_disc(Some(false));
    lay_dir(
        &mut mem,
        &dir(
            "AACS",
            20,
            vec![file_with("Content000.cer", 41, 610, cert(false), false)],
            vec![],
        ),
    );
    let d = Disc::scan_image(&mut mem, 9_999, &ScanOptions::default()).expect("scan");
    assert!(d.aacs.is_none());
    assert!(
        matches!(d.aacs_error, Some(Error::AacsNoKeys)),
        "{:?}",
        d.aacs_error
    );
}

// ── Stop design §5.1 "Scan" (LS1–LS6), over `test_util::FakeTransport` ──

fn ake(mem: MemDisc, profile: u16) -> AkeMemTransport {
    AkeMemTransport {
        mem,
        log: Arc::default(),
        profile,
        fail_read: None,
        fault_on: None,
        refuse_on: None,
        drive_cert_type: None,
        halt_on: None,
        halt: Arc::default(),
        mkb_pack: Some(mkb_gen(70)),
        layer_answer: None,
    }
}

fn with_halt(h: &crate::halt::Halt) -> ScanOptions {
    ScanOptions {
        halt: Some(h.clone()),
        ..with_hc()
    }
}

// The `n`th (1-based) CDB matching `p`.
fn nth(n: usize, p: Pred) -> impl Fn(&[u8]) -> bool + Send + 'static {
    let seen = std::sync::atomic::AtomicUsize::new(0);
    move |c| p(c) && seen.fetch_add(1, Ordering::Relaxed) + 1 == n
}

/// LS1 (D5): a Stop during a recovery-timeout UDF metadata READ waits for that CDB,
/// issues nothing after it, and ends the scan `Halted`.
#[test]
fn stop_during_udf_metadata_read_waits_for_inflight_cdb() {
    use crate::test_util::{FakeMode, FakeTransport};
    let h = crate::halt::Halt::new();
    let (t, fake) = FakeTransport::new();
    let t = t
        .with_inner(Box::new(ake(bd_disc(Some(true)), 0x0040)))
        .rule_n(nth(1, is_read10), FakeMode::Stall, 1)
        .scale(100)
        .watch(&h);
    let mut drive = Drive::from_transport(Box::new(t));
    let (f2, h2) = (fake.clone(), h.clone());
    let stopper = std::thread::spawn(move || {
        assert!(f2.wait_for(1, is_read10, std::time::Duration::from_secs(5)));
        h2.cancel();
        std::thread::sleep(std::time::Duration::from_millis(20));
        f2.release();
    });
    let r = Disc::scan(&mut drive, &with_halt(&h));
    stopper.join().unwrap();
    assert!(
        matches!(r, Err(Error::Halted)),
        "{:?}",
        r.map(|d| d.titles.len())
    );
    let log = fake.log();
    let at = log.iter().position(|c| is_read10(&c.cdb)).unwrap();
    assert_eq!(
        log[at].timeout_ms, 60_000,
        "D5: a recovery READ has 60 s, not 10"
    );
    assert_eq!(
        at + 1,
        log.len(),
        "zero CDBs after the in-flight READ: {:02x?}",
        fake.cdbs()
    );
}

/// LS2 / G1 (GUARD, D5): a metadata READ slower than the fast 10 s timeout but inside
/// the 60 s recovery one (30 s, scaled) still scans.
#[test]
fn scan_survives_metadata_read_slower_than_fast_timeout() {
    use crate::test_util::{FakeMode, FakeTransport};
    let (t, fake) = FakeTransport::new();
    // Scale 1000: fast READ times out at 10 ms, recovery at 60 ms; this one takes 30.
    let t = t.with_inner(Box::new(ake(bd_disc(None), 0x0040))).rule_n(
        nth(1, is_read10),
        FakeMode::Complete(std::time::Duration::from_millis(30)),
        1,
    );
    let mut drive = Drive::from_transport(Box::new(t));
    let d = Disc::scan(&mut drive, &with_hc()).expect("a slow recovery READ is not a failure");
    assert!(!d.titles.is_empty());
    assert!(fake.count(is_read10) > 1);
}

/// LS4: AACS and CSS bus steps both observe the op token (the `ScanOptions.halt`
/// alias, not the drive's own) through `bus_step_guard`.
#[test]
fn bus_step_stop_and_transport_share_bus_step_guard() {
    use crate::test_util::FakeTransport;
    for (mem, profile, alloc) in [
        (bd_disc(Some(true)), 0x0040, is_aacs_agid_alloc as Pred),
        (dvd_disc(), 0x0010, is_css_agid_alloc as Pred),
    ] {
        let h = crate::halt::Halt::new();
        let (t, fake) = FakeTransport::new();
        let t = t
            .with_inner(Box::new(ake(mem, profile)))
            .cancel_on(nth(1, alloc), &h)
            .watch(&h);
        let mut drive = Drive::from_transport(Box::new(t));
        let r = Disc::scan(&mut drive, &with_halt(&h));
        assert!(
            matches!(r, Err(Error::Halted)),
            "{profile:#x}: {:?}",
            r.map(|d| d.titles.len())
        );
        assert!(
            !drive.is_halted(),
            "the drive's own token was never cancelled"
        );
        // After the Stop only the §2.4 clean-up: the allocated AGID's one release.
        let cdbs = fake.cdbs();
        let at = cdbs.iter().position(|c| alloc(c)).unwrap();
        let after = &cdbs[at + 1..];
        let release = |c: &Vec<u8>| c[0] == crate::scsi::SCSI_REPORT_KEY && c[10] & 0x3F == 0x3F;
        assert!(
            after.len() <= 1 && after.iter().all(release),
            "{profile:#x}: {after:02x?}"
        );
    }
    let enc = include_str!("encrypt.rs");
    // Comment lines are dropped so a commented-out call cannot satisfy the check.
    let body = |src: &'static str, f: &str| {
        let i = src.find(f).unwrap();
        src[i..i + src[i..]
            .find("\n}\n")
            .or_else(|| src[i..].find("\n    }\n"))
            .unwrap()]
            .lines()
            .filter(|l| !l.trim_start().starts_with("//"))
            .collect::<Vec<_>>()
            .join("\n")
    };
    assert!(body(enc, "pub(super) fn aacs_bus_step(").contains("bus_step_guard("));
    assert!(body(include_str!("mod.rs"), "fn css_bus_step(").contains("bus_step_guard("));
}

/// LS5: a Stop during the metadata prefetch ends `prefetch_ranges` with `Halted`; no
/// READ follows, and no title parse reads on from the cache.
#[test]
fn stop_between_prefetch_ranges_and_title_parses() {
    use crate::test_util::FakeTransport;
    let mpls = PART_START + 700;
    let h = crate::halt::Halt::new();
    let (t, fake) = FakeTransport::new();
    let t = t
        .with_inner(Box::new(ake(bd_disc(None), 0x0040)))
        .cancel_on(move |c| touches(c, &[mpls]), &h)
        .watch(&h);
    let mut drive = Drive::from_transport(Box::new(t));
    let r = Disc::scan(&mut drive, &with_halt(&h));
    assert!(
        matches!(r, Err(Error::Halted)),
        "{:?}",
        r.map(|d| d.titles.len())
    );
    let cdbs = fake.cdbs();
    let at = cdbs.iter().position(|c| touches(c, &[mpls])).unwrap();
    assert_eq!(at + 1, cdbs.len(), "no READ after the Stop: {cdbs:02x?}");
}

/// A Stop while the title files come from the prefetched sectors ends the reading. The drive,
/// which refuses every command after a Stop, sees none of these reads.
#[test]
fn a_stop_ends_a_title_scan_that_reads_nothing_from_the_drive() {
    let parsed = |stop: bool| {
        let mut mem = bd_disc(None);
        mem.put_bytes(PART_START + 700, &[0u8; 2048]);
        let mut rig = Rig::new(mem, |_| {});
        let (capacity, mut buffered, udf) = Disc::read_udf(&mut rig.drive).expect("udf");
        let mut reads = ScanReads::buffered(&mut buffered);
        let ranges = udf
            .metadata_sector_ranges_for(&mut reads, &|p| scan_prefetch_bytes(true, p))
            .expect("ranges");
        buffered.prefetch_ranges(&ranges).expect("prefetch");
        if stop {
            buffered.inner_mut().halt();
        }
        let opts = ScanOptions::default();
        let (got, events) = crate::testlog::capture(|| {
            Disc::live_finish(buffered, capacity, udf, None, &opts).map(|d| d.titles.len())
        });
        // The damaged playlist is named when it is parsed.
        (got, events.iter().any(|e| e.field("playlist").is_some()))
    };
    let (got, seen) = parsed(false);
    assert!(got.is_ok() && seen, "{got:?}");
    let (got, seen) = parsed(true);
    assert!(matches!(got, Err(Error::Halted)), "{got:?}");
    assert!(!seen, "a playlist was read after the Stop");
}

/// LS6: a Stop after the scan's last CDB, before it returns, still ends it `Halted`
/// with no `Disc`.
#[test]
fn scan_with_final_check() {
    use crate::test_util::FakeTransport;
    let (t, fake) = FakeTransport::new();
    let mut drive =
        Drive::from_transport(Box::new(t.with_inner(Box::new(ake(bd_disc(None), 0x0040)))));
    Disc::scan(&mut drive, &with_hc()).expect("dry run scans");
    let last = fake.log().len();
    let h = crate::halt::Halt::new();
    let (t, fake) = FakeTransport::new();
    let t = t
        .with_inner(Box::new(ake(bd_disc(None), 0x0040)))
        .cancel_on(nth(last, |_| true), &h);
    let mut drive = Drive::from_transport(Box::new(t));
    drive.set_bus_stage(crate::sector::bus_removal::BusStage::from_read_data_key(
        Some([7; 16]),
    ));
    let r = Disc::scan(&mut drive, &with_halt(&h));
    assert!(
        matches!(r, Err(Error::Halted)),
        "{:?}",
        r.map(|d| d.titles.len())
    );
    assert_eq!(fake.log().len(), last);
    assert!(matches!(
        drive.take_bus_stage().0,
        crate::sector::bus_removal::BusStage::AacsHostKey(_)
    ));
}

// A key source that records whether the drive's Liveness was busy while it ran.
struct BusyProbe(crate::halt::Liveness, Arc<Mutex<Vec<bool>>>);
impl crate::KeySource for BusyProbe {
    fn get_unit_keys(
        &self,
        _ctx: &dyn crate::keysource::ResolveCtx,
    ) -> Result<Vec<crate::aacs::types::UnitKey>> {
        Ok(Vec::new())
    }
    fn host_certs(&self, _mkb: Option<u32>) -> Vec<crate::aacs::types::HostCert> {
        self.1.lock().unwrap().push(self.0.is_busy());
        vec![test_hc()]
    }
}

/// ST4-2: `bus_step_guard` holds `busy()` on the Drive-attached `Liveness` for the
/// whole bus step, so the first keydb parse (in `host_certs`) is never idle time.
#[test]
fn bus_step_guard_holds_busy_across_host_certs() {
    let p = crate::halt::Liveness::new();
    let seen: Arc<Mutex<Vec<bool>>> = Arc::default();
    let mut rig = Rig::new(bd_disc(Some(true)), |_| {});
    rig.drive.attach_progress(&p);
    let opts = ScanOptions {
        key_sources: vec![Box::new(BusyProbe(p.clone(), seen.clone()))],
        ..Default::default()
    };
    let _ = Disc::scan(&mut rig.drive, &opts);
    let seen = seen.lock().unwrap().clone();
    assert!(!seen.is_empty() && seen.iter().all(|b| *b), "{seen:?}");
    assert!(!p.is_busy(), "released after the step");
}

// ── Stop design §5.1 "Scan" LS7 and the session alias rule (ST-L3) ──

// A `DiscSession` brought up over `t`: under `halt` as `open_with` does, else as `open`.
fn session_over(
    t: crate::test_util::FakeTransport,
    halt: Option<&crate::halt::Halt>,
) -> crate::session::DiscSession {
    let drive = match halt {
        Some(h) => Drive::from_transport_with(Box::new(t), h),
        None => Drive::from_transport(Box::new(t)),
    };
    crate::session::DiscSession::bring_up(drive, Default::default(), halt.cloned())
        .expect("brought up")
}

/// LS7 (the scan half; KU's LK18 covers the library half): a Stop during
/// `scan_with` returns `Halted` and stores no `Disc`, and a key resolution on that
/// session then returns `Halted` too and builds no set.
#[test]
fn cancelled_scan_then_resolve_returns_halted_and_builds_no_set() {
    use crate::test_util::FakeTransport;
    let h = crate::halt::Halt::new();
    let (t, fake) = FakeTransport::new();
    let t = t
        .with_inner(Box::new(ake(bd_disc(None), 0x0040)))
        .cancel_on(nth(1, is_read10), &h)
        .watch(&h);
    let mut s = session_over(t, Some(&h));
    let r = s.scan_with(with_hc()).map(|d| d.titles.len());
    assert!(matches!(r, Err(Error::Halted)), "{r:?}");
    assert!(s.disc().is_none(), "a stopped scan stores no Disc");
    let sources: crate::session::KeySourceFactory = Arc::new(Vec::new);
    let r = s.acquire_keys(
        crate::keys::KeyScope::WholeDisc,
        &sources,
        Default::default(),
        &crate::ctx::Ctx::default(),
    );
    assert!(matches!(r, Err(Error::Halted)), "{:?}", r.err());
    let reads = fake.count(is_read10);
    assert_eq!(
        reads,
        1,
        "nothing read after the Stop: {:02x?}",
        fake.cdbs()
    );
}

/// Guard (LD8/LD9 at the session layer, §2.2 alias rule): a session from `open` (own
/// token) scans under the `ScanOptions.halt` alias and gets its own token back; a
/// session from `open_with` keeps its attached token, which wins over the alias.
#[test]
fn session_scan_with_follows_the_alias_rule() {
    use crate::test_util::FakeTransport;
    let alias = crate::halt::Halt::new();
    let (t, _) = FakeTransport::new();
    let t = t
        .with_inner(Box::new(ake(bd_disc(None), 0x0040)))
        .cancel_on(nth(1, is_read10), &alias);
    let mut own = session_over(t, None);
    let r = own.scan_with(with_halt(&alias)).map(|d| d.titles.len());
    assert!(matches!(r, Err(Error::Halted)), "the alias stops it: {r:?}");
    let drive = own.into_drive().expect("drive");
    let tok = drive.token().expect("own token restored");
    assert!(!Arc::ptr_eq(tok.as_arc(), alias.as_arc()) && !tok.is_cancelled());

    let (op, alias) = (crate::halt::Halt::new(), crate::halt::Halt::new());
    let (t, _) = FakeTransport::new();
    let t = t
        .with_inner(Box::new(ake(bd_disc(None), 0x0040)))
        .cancel_on(nth(1, is_read10), &alias);
    let mut attached = session_over(t, Some(&op));
    let d = attached.scan_with(with_halt(&alias));
    assert!(d.is_ok(), "the attached op token wins over the alias");
}

fn is_layer_read(c: &[u8]) -> bool {
    c[0] == 0xAD && c[7] == 0x00
}

// The one layer read: READ DISC STRUCTURE format 00h, layer 0, for `media`, 4100 bytes.
fn layer_read_cdb(rig: &Rig, media: u8) {
    let reads: Vec<_> = rig
        .cdbs()
        .into_iter()
        .filter(|c| is_layer_read(c))
        .collect();
    assert_eq!(reads.len(), 1, "{reads:02x?}");
    let c = &reads[0];
    assert_eq!((c[1], c[6]), (media, 0), "{c:02x?}");
    assert_eq!(u16::from_be_bytes([c[8], c[9]]), 4100);
}

#[test]
fn live_bd_scan_takes_the_drives_layer_count() {
    let mut di = vec![0u8; 4100];
    di[..2].copy_from_slice(&4098u16.to_be_bytes());
    di[4..6].copy_from_slice(b"DI");
    di[12..15].copy_from_slice(b"BDO");
    di[16] = 0x21;
    let mut rig = Rig::new(bd_disc(None), |t| t.layer_answer = Some(di));
    let d = Disc::scan(&mut rig.drive, &ScanOptions::default()).expect("scan");
    layer_read_cdb(&rig, 0x01);
    assert_eq!(
        d.layer_map,
        Some(LayerMap {
            layers: 2,
            layer_break: None,
            track_path: None
        })
    );
    assert_eq!(
        d.layers, 2,
        "the drive's count overrides the capacity estimate"
    );
}

#[test]
fn live_dvd_scan_takes_the_drives_layer_break() {
    let mut pfi = vec![0u8; 4 + 2048];
    pfi[..2].copy_from_slice(&2050u16.to_be_bytes());
    pfi[6] = 0x31; // two layers, opposite track path
    pfi[8..12].copy_from_slice(&0x30000u32.to_be_bytes());
    pfi[16..20].copy_from_slice(&(0x30000u32 + 4_999).to_be_bytes());
    let mut rig = Rig::new(dvd_disc(), |t| {
        t.profile = 0x0010;
        t.layer_answer = Some(pfi);
    });
    let d = Disc::scan(&mut rig.drive, &ScanOptions::default()).expect("scan");
    assert_eq!(d.format, DiscFormat::Dvd);
    layer_read_cdb(&rig, 0x00);
    assert_eq!(d.layers, 2);
    let m = d.layer_map.expect("layer map");
    assert_eq!(
        (m.layer_break, m.track_path),
        (Some(5_000), Some(TrackPath::Opposite))
    );
}

// A drive that refuses the layer read, or answers nothing parsable, leaves the estimate.
#[test]
fn live_scan_keeps_the_layer_estimate_without_a_drive_answer() {
    let mut rig = Rig::new(bd_disc(None), |t| t.fault_on = Some(is_layer_read));
    let d = Disc::scan(&mut rig.drive, &ScanOptions::default()).expect("scan");
    assert_eq!(
        (d.layer_map, d.layers),
        (None, d.format.layers(d.capacity_sectors))
    );
    let mut rig = Rig::new(bd_disc(None), |_| {});
    let d = Disc::scan(&mut rig.drive, &ScanOptions::default()).expect("scan");
    layer_read_cdb(&rig, 0x01);
    assert_eq!(
        (d.layer_map, d.layers),
        (None, d.format.layers(d.capacity_sectors))
    );
}

// A disc of no known format sends no layer read.
#[test]
fn live_scan_of_an_unknown_format_sends_no_layer_read() {
    let mem = volume(&dir("", 10, vec![], vec![]));
    let mut rig = Rig::new(mem, |_| {});
    let d = Disc::scan(&mut rig.drive, &ScanOptions::default()).expect("scan");
    assert_eq!(d.format, DiscFormat::Unknown);
    assert_eq!(rig.count(is_layer_read), 0);
    assert_eq!(d.layer_map, None);
}

// Image input has no drive to ask: the capacity estimate stands.
#[test]
fn image_scan_has_no_layer_map() {
    let mut mem = bd_disc(None);
    let d = Disc::scan_image(&mut mem, 9_999, &ScanOptions::default()).expect("scan");
    assert_eq!(
        (d.layer_map, d.layers),
        (None, d.format.layers(d.capacity_sectors))
    );
}

fn covers(lba: u32, n: u16, at: &[u32]) -> bool {
    at.iter().any(|x| (lba..lba + u32::from(n)).contains(x))
}

// Every read of the sectors `at` times out and every other one works: sectors that hang the
// drive.
fn hangs_at(at: &'static [u32]) -> Option<ReadFail> {
    Some(Box::new(move |lba, n, _| {
        covers(lba, n, at).then(|| transport_fault(0x28))
    }))
}

// From the first read of the sectors `at` on, every read times out: the bus is dead.
fn dies_at(at: &'static [u32]) -> Option<ReadFail> {
    Some(Box::new(move |lba, n, before| {
        (covers(lba, n, at) || before.iter().any(|c| touches(c, at))).then(|| transport_fault(0x28))
    }))
}

// A key file whose sector hangs the drive is an unreadable key file (E7031), and the disc is
// scanned on. A bus that dies there ends the scan with the bus error: E7031 would send the
// user to clean the disc.
#[test]
fn a_hanging_key_file_is_recorded_and_a_dead_bus_under_it_ends_the_scan() {
    let mut rig = Rig::new(bd_disc(Some(false)), |t| t.fail_read = hangs_at(&[UK_LBA]));
    let d = Disc::scan(&mut rig.drive, &with_hc()).expect("the scan goes on");
    assert!(d.aacs.is_none() && !d.titles.is_empty());
    let recorded = d.aacs_error.as_ref().map(|e| e.code());
    assert_eq!(recorded, Some(KEY_FILE_CODE));

    let mut rig = Rig::new(bd_disc(Some(false)), |t| t.fail_read = dies_at(&[UK_LBA]));
    let r = Disc::scan(&mut rig.drive, &with_hc());
    assert!(
        matches!(&r, Err(e) if e.is_scsi_transport_failure()),
        "{:?}",
        r.map(|d| d.aacs_error)
    );
}

// The same under the content certificate and the MKB. Taken for a missing file, either would
// leave a disc that looks scanned with the wrong bus encryption, key stride or MKB.
#[test]
fn a_hanging_certificate_or_mkb_is_scanned_past_and_a_dead_bus_is_not() {
    let files: [&'static [u32]; 2] = [&[CERT_LBA], &[MKB_LBA]];
    for at in files {
        let mut rig = Rig::new(bd_disc(Some(true)), |t| t.fail_read = hangs_at(at));
        let d = Disc::scan(&mut rig.drive, &with_hc()).expect("the scan goes on");
        assert!(!d.titles.is_empty(), "{at:?}");

        let mut rig = Rig::new(bd_disc(Some(true)), |t| t.fail_read = dies_at(at));
        let r = Disc::scan(&mut rig.drive, &with_hc());
        assert!(
            matches!(&r, Err(e) if e.is_scsi_transport_failure()),
            "{at:?}: {:?}",
            r.map(|d| d.aacs_error)
        );
    }
}

// The fast identify names the format by the MKB: one that hangs the drive leaves the answer of
// a disc without it, a dead bus gives none.
#[test]
fn identify_goes_on_past_a_hanging_mkb_and_ends_on_a_dead_bus() {
    let mut rig = Rig::new(bd_disc(Some(false)), |t| t.fail_read = hangs_at(&[MKB_LBA]));
    let id = Disc::identify(&mut rig.drive).expect("the disc is identified");
    assert_eq!(id.format, DiscFormat::BluRay);

    let mut rig = Rig::new(bd_disc(Some(false)), |t| t.fail_read = dies_at(&[MKB_LBA]));
    let r = Disc::identify(&mut rig.drive);
    assert!(
        matches!(&r, Err(e) if e.is_scsi_transport_failure()),
        "{:?}",
        r.map(|d| d.format)
    );
}

// bd_disc with `files` alone in its AACS directory.
fn bd_disc_with_aacs(files: Vec<FileSpec>) -> MemDisc {
    let mut mem = bd_disc(Some(false));
    lay_dir(&mut mem, &dir("AACS", 20, files, vec![]));
    mem
}

const INDEX_LBA: u32 = PART_START + 630;

// index.bdmv decides the key stride, and for a drive the bus encryption, only when neither the
// certificate nor the MKB says: then a dead bus under it ends the capture. An image's bad
// range is no dead bus: the image is read on without it.
#[test]
fn a_dead_bus_under_the_index_ends_a_capture_that_needs_it() {
    use super::encrypt::{CaptureFrom, capture};
    let uk = || file_with("Unit_Key_RO.inf", 40, 600, vec![0xAB; 64], false);
    let source = |files, fault, sectors| {
        FaultyDisc::new(bd_disc_with_aacs(files), &[INDEX_LBA], fault, sectors)
    };
    for from in [CaptureFrom::Image, CaptureFrom::Live] {
        for fault in BUS_FAULTS {
            let mut src = source(vec![uk()], fault, 0).after(AfterFault::Dead);
            let udf = crate::udf::read_filesystem(&mut src).expect("udf");
            let r = capture(&mut src, &udf, from);
            assert!(matches!(&r, Err(e) if e.code() == fault().code()));
        }
        // The certificate says it all: the index is not needed.
        let cert = file_with("Content000.cer", 41, 610, cert(false), false);
        let mut src = source(vec![uk(), cert], timed_out, 0);
        let udf = crate::udf::read_filesystem(&mut src).expect("udf");
        assert!(capture(&mut src, &udf, from).is_ok());
    }
    let mut image = source(vec![uk()], failed_read_call, 9_999);
    let udf = crate::udf::read_filesystem(&mut image).expect("udf");
    let cap = capture(&mut image, &udf, CaptureFrom::Image).expect("the image is read on");
    assert_eq!(cap.version, 2, "UHD's stride when nothing says");
}

// The key files read for a key service carry the stride too. A certificate that hangs the drive
// leaves it to the MKB; a dead bus is no answer, so none is guessed.
#[test]
fn the_key_input_read_goes_on_past_a_hanging_certificate_only() {
    let read = |after: AfterFault| {
        let mem = bd_disc(Some(false));
        let mut src = FaultyDisc::new(mem, &[CERT_LBA], timed_out, 0).after(after);
        let udf = crate::udf::read_filesystem(&mut src).expect("udf");
        Disc::read_aacs_inputs_from_reader(&mut src, &udf).map(|(inf, _, version)| (inf, version))
    };
    let hang = read(AfterFault::SameSectors);
    assert_eq!(hang.ok(), Some((vec![0xAB; 64], 1)));
    let dead = read(AfterFault::Dead);
    assert!(matches!(&dead, Err(e) if e.is_scsi_transport_failure()));
}

// Whether an HD DVD's packs are scrambled is judged from samples. One timeout costs nothing;
// sectors that hang the drive leave the directory's word (encrypted); a dead bus no verdict.
#[test]
fn the_scramble_samples_survive_a_timeout_and_end_on_a_dead_bus() {
    let in_evo =
        |lba: u32, n: u16| lba < PART_START + 6_000 && lba + u32::from(n) > PART_START + 5_000;
    let identify = move |fail: ReadFail| {
        let mut rig = Rig::new(hddvd_disc_with(false), |t| t.fail_read = Some(fail));
        Disc::identify(&mut rig.drive).map(|id| id.encrypted)
    };
    let evo_read = move |c: &Vec<u8>| {
        is_read10(c) && {
            let (lba, n) = read_range(c);
            in_evo(lba, n as u16)
        }
    };
    let once = identify(Box::new(move |lba, n, before| {
        (in_evo(lba, n) && !before.iter().any(evo_read)).then(|| transport_fault(0x28))
    }));
    assert!(matches!(once, Ok(false)), "{once:?}");
    let hangs = identify(Box::new(move |lba, n, _| {
        in_evo(lba, n).then(|| transport_fault(0x28))
    }));
    assert!(matches!(hangs, Ok(true)), "{hangs:?}");
    let dead = identify(Box::new(move |lba, n, before| {
        (in_evo(lba, n) || before.iter().any(evo_read)).then(|| transport_fault(0x28))
    }));
    assert!(
        matches!(&dead, Err(e) if e.is_scsi_transport_failure()),
        "{dead:?}"
    );
}

// A drive that hangs on a sector is reset for it, and may say so to the next command. The
// report spoils neither the repeat nor the probe that tells the sector from a dead bus: the
// scan goes on, on a drive that init set up too.
#[test]
fn a_hanging_sector_followed_by_a_reset_report_does_not_end_the_scan() {
    for (init, unlocked) in [(false, false), (true, false), (true, true)] {
        let reported = AtomicBool::new(true);
        let mut rig = Rig::new(bd_disc(Some(false)), |t| {
            t.fail_read = Some(Box::new(move |lba, n, _| {
                if !reported.swap(true, Ordering::Relaxed) {
                    return Some(check(6, 0x29, 0, 0x28));
                }
                covers(lba, n, &[UK_LBA]).then(|| {
                    reported.store(false, Ordering::Relaxed);
                    transport_fault(0x28)
                })
            }));
        });
        if init {
            crate::init_drive(&mut rig.drive).expect("init");
        }
        if unlocked {
            rig.drive.set_unlocker_name_for_test("TEST");
        }
        let d = Disc::scan(&mut rig.drive, &with_hc()).expect("the scan goes on");
        assert!(!d.titles.is_empty(), "init {init}, unlocked {unlocked}");
        let recorded = d.aacs_error.as_ref().map(|e| e.code());
        assert_eq!(
            recorded,
            Some(KEY_FILE_CODE),
            "init {init}, unlocked {unlocked}"
        );
    }
}

#[test]
fn a_bdmv_tree_on_dvd_media_gets_the_dvd_layer_read() {
    let mut pfi = vec![0u8; 4 + 2048];
    pfi[..2].copy_from_slice(&2050u16.to_be_bytes());
    pfi[6] = 0x31;
    pfi[8..12].copy_from_slice(&0x30000u32.to_be_bytes());
    pfi[16..20].copy_from_slice(&(0x30000u32 + 4_999).to_be_bytes());
    let mut rig = Rig::new(bd_disc(None), |t| {
        t.profile = 0x002B;
        t.layer_answer = Some(pfi);
    });
    let d = Disc::scan(&mut rig.drive, &ScanOptions::default()).expect("scan");
    layer_read_cdb(&rig, 0x00);
    assert_eq!(d.layers, 2);
}

#[test]
fn a_stop_after_the_title_scan_ends_an_image_scan() {
    // Cancels the Stop token when `lba` is read, and still answers the read.
    struct StopAt(MemDisc, u32, crate::halt::Halt);
    impl SectorSource for StopAt {
        fn read_sectors(&mut self, lba: u32, n: u16, buf: &mut [u8], r: bool) -> Result<usize> {
            if (lba..lba + u32::from(n)).contains(&self.1) {
                self.2.cancel();
            }
            self.0.read_sectors(lba, n, buf, r)
        }
    }
    let xml = b"<x><di:name>Movie</di:name></x>".to_vec();
    let dl = dir(
        "DL",
        52,
        vec![file_with("bdmt_eng.xml", 54, 750, xml, false)],
        vec![],
    );
    let meta = dir("META", 50, vec![], vec![dl]);
    let halt = crate::halt::Halt::new();
    let mut src = StopAt(
        bd_disc_with(None, vec![meta]),
        PART_START + 750,
        halt.clone(),
    );
    let got = Disc::scan_image(&mut src, 500_000, &with_halt(&halt));
    assert!(
        matches!(got, Err(Error::Halted)),
        "{:?}",
        got.map(|d| d.titles.len())
    );
}

// A bus key wired by an earlier scan is another disc's: metadata is never bus-encrypted.
#[test]
fn a_scan_does_not_use_the_last_disc_s_bus_key() {
    let mut fresh = Rig::new(bd_disc(None), |_| {});
    let disc = Disc::scan(&mut fresh.drive, &with_hc()).expect("scan");
    let titles = disc.titles.len();
    assert!(titles > 0);
    let mut rig = Rig::new(bd_disc(None), |_| {});
    let stage = crate::sector::bus_removal::BusStage::from_read_data_key(Some([7; 16]));
    rig.drive.set_bus_stage(stage);
    let disc = Disc::scan(&mut rig.drive, &with_hc()).expect("scan");
    assert_eq!(disc.titles.len(), titles);
}

// A drive or bridge that hangs on GET CONFIGURATION and reads fine is still scanned.
#[test]
fn a_disc_type_the_drive_never_tells_does_not_end_the_scan() {
    let mut rig = Rig::new(bd_disc(None), |t| {
        t.fault_on = Some(|c| c[0] == 0x46 && c[1] == 0x00);
    });
    rig.drive.scale_time_for_test(1_000);
    let disc = Disc::scan(&mut rig.drive, &with_hc()).expect("scan");
    assert!(!disc.titles.is_empty());
}

#[test]
fn identify_and_a_failed_rescan_leave_the_bus_stage_wired() {
    use crate::sector::bus_removal::BusStage;
    let mut rig = Rig::new(bd_disc(None), |_| {});
    let wired = || BusStage::from_read_data_key(Some([7; 16]));
    rig.drive.set_bus_stage(wired());
    Disc::identify(&mut rig.drive).expect("identify");
    assert!(matches!(
        rig.drive.take_bus_stage().0,
        BusStage::AacsHostKey(_)
    ));

    rig.drive.set_bus_stage(wired());
    let halt = crate::halt::Halt::new();
    halt.cancel();
    let mut opts = with_hc();
    opts.halt = Some(halt);
    assert!(Disc::scan(&mut rig.drive, &opts).is_err());
    assert!(matches!(
        rig.drive.take_bus_stage().0,
        BusStage::AacsHostKey(_)
    ));
}

// Answers one TEST UNIT READY with a changed disc while set.
struct ChangeOnTur(AkeMemTransport, Arc<AtomicBool>);

impl crate::scsi::ScsiTransport for ChangeOnTur {
    fn execute(
        &mut self,
        cdb: &[u8],
        dir: DataDirection,
        data: &mut [u8],
        timeout_ms: u32,
    ) -> ::drive::Result<ScsiResult> {
        if cdb[0] == crate::scsi::SCSI_TEST_UNIT_READY && self.1.swap(false, Ordering::SeqCst) {
            return Err(drive_error(check(6, 0x28, 0, cdb[0])));
        }
        crate::scsi::ScsiTransport::execute(&mut self.0, cdb, dir, data, timeout_ms)
    }
}

// An identify tells its caller which disc is in, so a change taken before it is reported.
#[test]
fn a_disc_change_told_before_an_identify_fails_no_read_after_it() {
    let changed = Arc::new(AtomicBool::new(false));
    let t = ChangeOnTur(ake(bd_disc(None), 0x0040), changed.clone());
    let mut d = Drive::from_transport(Box::new(t));
    let mut buf = [0u8; 2048];
    d.read(256, 1, &mut buf, false)
        .expect("a sector of the disc");
    changed.store(true, Ordering::SeqCst);
    d.drive_status();
    assert!(!changed.load(Ordering::SeqCst), "reported");
    Disc::identify(&mut d).expect("identify");
    let r = d.read(256, 1, &mut buf, false);
    assert!(r.is_ok(), "{r:?}");
}

#[test]
fn identify_does_not_use_the_last_disc_s_bus_key() {
    let mut fresh = Rig::new(bd_disc(None), |_| {});
    let want = Disc::identify(&mut fresh.drive).expect("identify");
    let mut rig = Rig::new(bd_disc(None), |_| {});
    let stage = crate::sector::bus_removal::BusStage::from_read_data_key(Some([7; 16]));
    rig.drive.set_bus_stage(stage);
    let id = Disc::identify(&mut rig.drive).expect("identify");
    assert_eq!(id.volume_id, want.volume_id);
    assert_eq!(id.capacity_sectors, want.capacity_sectors);
}

#[test]
fn a_video_ts_tree_on_bd_media_gets_the_bd_layer_read() {
    let mut di = vec![0u8; 4100];
    di[..2].copy_from_slice(&4098u16.to_be_bytes());
    di[4..6].copy_from_slice(b"DI");
    di[12..15].copy_from_slice(b"BDO");
    di[16] = 0x21;
    let mut rig = Rig::new(dvd_disc(), |t| t.layer_answer = Some(di));
    let d = Disc::scan(&mut rig.drive, &ScanOptions::default()).expect("scan");
    layer_read_cdb(&rig, 0x01);
    assert_eq!(d.layers, 2);
}

// bd_disc with sector 256 zeroed and the anchor at the rig's last sector instead.
fn bd_disc_with_a_backup_anchor_only() -> MemDisc {
    let mut mem = bd_disc(Some(false));
    mem.put_bytes(256, &[0u8; 2048]);
    let mut avdp = [0u8; 2048];
    avdp[..2].copy_from_slice(&2u16.to_le_bytes());
    avdp[12..16].copy_from_slice(&9_999u32.to_le_bytes());
    mem.put_bytes(9_999, &avdp);
    mem
}

#[test]
fn the_key_inputs_of_a_disc_without_an_mkb_are_read() {
    let uk = file_with("Unit_Key_RO.inf", 40, 600, vec![0xAB; 64], false);
    let mut mem = bd_disc_with_aacs(vec![uk]);
    let udf = crate::udf::read_filesystem(&mut mem).expect("udf");
    let (inf, mkb, _) = Disc::read_aacs_inputs_from_reader(&mut mem, &udf).expect("key inputs");
    assert_eq!(inf, vec![0xAB; 64]);
    assert!(mkb.is_empty());
}

#[test]
fn an_hd_dvd_gets_one_dvd_layer_read() {
    let mut pfi = vec![0u8; 4 + 2048];
    pfi[..2].copy_from_slice(&2050u16.to_be_bytes());
    pfi[6] = 0x31;
    pfi[8..12].copy_from_slice(&0x30000u32.to_be_bytes());
    pfi[16..20].copy_from_slice(&(0x30000u32 + 4_999).to_be_bytes());
    let mut rig = Rig::new(hddvd_disc_with(false), |t| {
        t.profile = 0x0050;
        t.layer_answer = Some(pfi);
    });
    let d = Disc::scan(&mut rig.drive, &ScanOptions::default()).expect("scan");
    layer_read_cdb(&rig, 0x00);
    assert_eq!(d.layers, 2);
}

// Records every read, and cancels the Stop while serving sector 256.
struct StopAtAnchor {
    mem: MemDisc,
    halt: crate::halt::Halt,
    reads: Vec<(u32, u16)>,
}

impl SectorSource for StopAtAnchor {
    fn capacity_sectors(&self) -> u32 {
        9_999
    }
    fn read_sectors(&mut self, lba: u32, n: u16, buf: &mut [u8], r: bool) -> Result<usize> {
        self.reads.push((lba, n));
        if (lba..lba + u32::from(n)).contains(&256) {
            self.halt.cancel();
        }
        self.mem.read_sectors(lba, n, buf, r)
    }
}

#[test]
fn a_stop_during_an_image_mount_ends_the_scan() {
    let mut src = StopAtAnchor {
        mem: bd_disc(None),
        halt: crate::halt::Halt::new(),
        reads: Vec::new(),
    };
    let opts = with_halt(&src.halt);
    let got = Disc::scan_image(&mut src, 9_999, &opts);
    assert!(matches!(got, Err(Error::Halted)), "{:?}", got.map(|_| ()));
    let at = src
        .reads
        .iter()
        .position(|&(lba, n)| (lba..lba + u32::from(n)).contains(&256))
        .expect("the anchor is read");
    assert_eq!(src.reads.len(), at + 1, "{:?}", src.reads);
}

#[test]
fn a_refused_css_login_is_not_a_bus_route() {
    let mut rig = Rig::new(dvd_disc(), |t| {
        t.profile = 0x0010;
        t.refuse_on = Some(is_css_agid_alloc);
    });
    let d = Disc::scan(&mut rig.drive, &ScanOptions::default()).expect("scan");
    assert!(d.bus_route(&rig.drive).is_none());
}

// A sector 256 that hangs the drive is damage like any other: the mount goes to the backup.
#[test]
fn a_hanging_anchor_mounts_by_the_backup() {
    let rig = |fail: Option<ReadFail>| {
        Rig::new(bd_disc_with_a_backup_anchor_only(), |t| t.fail_read = fail)
    };
    let d = Disc::scan(&mut rig(hangs_at(&[256])).drive, &with_hc()).expect("scan");
    assert!(!d.titles.is_empty());
    let id = Disc::identify(&mut rig(hangs_at(&[256])).drive).expect("identify");
    assert_eq!(id.format, DiscFormat::BluRay);

    let r = Disc::scan(&mut rig(dies_at(&[256])).drive, &with_hc());
    assert!(
        matches!(&r, Err(e) if e.is_scsi_transport_failure()),
        "{:?}",
        r.map(|d| d.titles.len())
    );
}

// `dvd_disc`, with an `AACS` folder holding a certificate and a title key file.
fn dvd_disc_with_an_aacs_folder() -> MemDisc {
    let mut mem = dvd_disc();
    lay_dir(
        &mut mem,
        &dir(
            "",
            10,
            vec![],
            vec![
                dir("VIDEO_TS", 20, vec![], vec![]),
                dir(
                    "AACS",
                    22,
                    vec![
                        file_with("Content000.cer", 41, 610, cert(true), false),
                        file_with("Unit_Key_RO.inf", 40, 600, vec![0xAB; 64], false),
                    ],
                    vec![],
                ),
            ],
        ),
    );
    mem
}

// A DVD's content is CSS: an AACS folder with a sound key file changes nothing.
#[test]
fn a_dvd_with_an_aacs_key_file_is_not_an_aacs_disc() {
    let live = |mem: MemDisc| {
        let mut rig = Rig::new(mem, |t| t.profile = 0x0010);
        Disc::scan(&mut rig.drive, &with_hc()).expect("scan")
    };
    let image = |mut mem: MemDisc| {
        Disc::scan_image(&mut mem, 9_999, &ScanOptions::default()).expect("scan")
    };
    for (d, plain) in [
        (live(dvd_disc_with_an_aacs_folder()), live(dvd_disc())),
        (image(dvd_disc_with_an_aacs_folder()), image(dvd_disc())),
    ] {
        assert!(d.aacs.is_none());
        assert!(d.aacs_error.is_none(), "{:?}", d.aacs_error);
        assert_eq!(d.encrypted, plain.encrypted);
        assert!(d.keys_per_title());
        assert_eq!(d.protection_label(), plain.protection_label());
    }
    let mut rig = Rig::new(dvd_disc_with_an_aacs_folder(), |t| t.profile = 0x0010);
    let id = Disc::identify(&mut rig.drive).expect("identify");
    assert!(!id.encrypted);
}

#[test]
fn a_drive_that_dies_in_the_prefetch_walk_is_asked_no_more() {
    // The File Entry of the first IFO.
    const FE: u32 = PART_START + 500;
    let files = (1..=38u32)
        .map(|n| {
            let icb = 300 + n * 200;
            file_with(
                &format!("VTS_{n:02}_0.IFO"),
                icb,
                icb + 1,
                vec![0; 2048],
                false,
            )
        })
        .collect();
    let mut mem = dvd_disc();
    lay_dir(&mut mem, &dir("VIDEO_TS", 20, files, vec![]));
    let mut rig = Rig::new(mem, |t| {
        t.profile = 0x0010;
        t.fail_read = Some(Box::new(|lba, n, history| {
            let earlier = history.iter().filter(|c| touches(c, &[FE])).count();
            let covers = (lba..lba + u32::from(n)).contains(&FE);
            (earlier >= 1 && (covers || earlier >= 2)).then(|| transport_fault(0x28))
        }));
    });
    let got = Disc::scan(&mut rig.drive, &ScanOptions::default()).map(|d| d.titles.len());
    assert!(
        matches!(&got, Err(e) if e.is_scsi_transport_failure()),
        "{got:?}"
    );
    let cdbs = rig.cdbs();
    let second = cdbs
        .iter()
        .enumerate()
        .filter(|(_, c)| touches(c, &[FE]))
        .nth(1)
        .map(|(i, _)| i)
        .expect("the walk reads the File Entry again");
    let after = cdbs[second + 1..].iter().filter(|c| is_read10(c)).count();
    assert!(after <= 10, "{after} reads after the drive died");
}

// A root list cut before the AACS folder: the drive scan and identify look at the content.
#[test]
fn a_live_disc_with_a_cut_root_list_is_not_taken_as_clear() {
    use crate::test_util::{BdFile, encrypted_bd_image, unit_key_ro};
    let uk_ro = unit_key_ro(crate::aacs::mkb::AacsVersion::V10, &[[0xEE; 16]], &[1]);
    let disc_of = |key: Option<[u8; 16]>| {
        let files = [BdFile::new("BDMV/STREAM/00001.m2ts", 999, key)];
        let img = encrypted_bd_image(&files, &uk_ro);
        let (start, sectors) = img.files[0];
        let at = start as usize * 2048;
        let mut mem = bd_disc(None);
        mem.put_bytes(
            PART_START + 5_000,
            &img.image[at..at + sectors as usize * 2048],
        );
        let mut icb = [0u8; 2048];
        mem.read_sectors(PART_START + 10, 1, &mut icb, false)
            .expect("root");
        icb[56..64].copy_from_slice(&(1u64 << 20).to_le_bytes());
        mem.put_bytes(PART_START + 10, &icb);
        mem
    };
    for (key, encrypted) in [(Some([7; 16]), true), (None, false)] {
        let mut rig = Rig::new(disc_of(key), |_| {});
        let id = Disc::identify(&mut rig.drive).expect("identify");
        assert_eq!(id.encrypted, encrypted, "identify");
        let mut rig = Rig::new(disc_of(key), |_| {});
        let disc = Disc::scan(&mut rig.drive, &with_hc()).expect("scan");
        assert_eq!(disc.encrypted, encrypted, "scan");
    }
}

#[test]
fn a_stop_ends_an_image_scan_at_the_next_read() {
    // Serves `inner`, and asks for a Stop when sector `at` is read.
    struct StopsAt {
        inner: MemDisc,
        at: u32,
        halt: crate::halt::Halt,
        reads: Vec<u32>,
    }
    impl SectorSource for StopsAt {
        fn read_sectors(
            &mut self,
            lba: u32,
            count: u16,
            buf: &mut [u8],
            recovery: bool,
        ) -> Result<usize> {
            self.reads.push(lba);
            if lba == self.at {
                self.halt.cancel();
            }
            self.inner.read_sectors(lba, count, buf, recovery)
        }
    }
    // "Blu-ray" is a placeholder, so the second file is tried.
    let files = [("bdmt_eng.xml", "Blu-ray"), ("bdmt_deu.xml", "Der Film")];
    let files = (0u32..).zip(files).map(|(i, (name, title))| {
        let xml = format!("<x><di:name>{title}</di:name></x>").into_bytes();
        file_with(name, 104 + i, 50000 + 10 * i, xml, false)
    });
    let dl = dir("DL", 30, files.collect(), vec![]);
    let bdmv = dir("BDMV", 20, vec![], vec![dir("META", 28, vec![], vec![dl])]);
    let (disc, udf) = mount(&dir("", 10, vec![], vec![bdmv]));
    let halt = crate::halt::Halt::new();
    let mut src = StopsAt {
        inner: disc,
        at: PART_START + 50000,
        halt: halt.clone(),
        reads: Vec::new(),
    };
    let opts = ScanOptions {
        halt: Some(halt),
        ..Default::default()
    };
    let got = Disc::scan_fs(&mut src, 500_000, &opts, udf);
    assert!(matches!(got, Err(Error::Halted)));
    assert!(!src.reads.contains(&(PART_START + 50010)));
}
