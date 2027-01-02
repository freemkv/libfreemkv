//! Discs in a drive that gives its secrets only to a host that logs in with a certificate.

use super::*;
use ::drive::scsi;
use aacs::login::test_util::{DriveEmu, host_cert};
use aacs::login::{self, ScsiTransport as _};
use aacs::types::HostCert;
use std::sync::Arc;

const BUS_KEY: [u8; 16] = [0xB5; 16];
const HOSTS: [[u8; 6]; 2] = [[0xFF, 0xFF, 0x80, 0, 0, 1], [0xFF, 0xFF, 0x80, 0, 0, 2]];

// The drive of `aacs` as one of the crate `drive`. With `silent` it does not give out its certificate
// without a login.
struct Wire {
    drive: Arc<Mutex<DriveEmu>>,
    silent: bool,
}

impl scsi::ScsiTransport for Wire {
    fn execute(
        &mut self,
        cdb: &[u8],
        direction: scsi::DataDirection,
        data: &mut [u8],
        timeout_ms: u32,
    ) -> ::drive::Result<scsi::ScsiResult> {
        let way = match direction {
            scsi::DataDirection::ToDevice => login::DataDirection::ToDevice,
            _ => login::DataDirection::FromDevice,
        };
        let failed = |status, sense| ::drive::Error::ScsiError {
            opcode: cdb[0],
            status,
            sense,
        };
        // REPORT KEY of the drive's certificate.
        if self.silent && cdb[0] == 0xA4 && cdb[10] & 0x3F == 0x38 {
            return Err(failed(2, None));
        }
        let r = lock(&self.drive).execute(cdb, way, data, timeout_ms);
        let r = r.map_err(|e| failed(e.status, None))?;
        if r.status != 0 {
            let sense = scsi::ScsiSense {
                sense_key: r.sense[2],
                asc: r.sense[12],
                ascq: r.sense[13],
            };
            return Err(failed(r.status, Some(sense)));
        }
        Ok(scsi::ScsiResult {
            status: r.status,
            bytes_transferred: r.bytes_transferred,
            sense: r.sense,
        })
    }
}

// A drive that has the disc of this test, whatever its path is.
fn drive(bus_encryption_capable: bool) -> Arc<Mutex<DriveEmu>> {
    insert(bus_encryption_capable, false)
}

fn insert(bus_encryption_capable: bool, silent: bool) -> Arc<Mutex<DriveEmu>> {
    let mut drive = DriveEmu::with_bec(bus_encryption_capable);
    (drive.vid, drive.read_data_key) = (VOLUME_ID, Some(BUS_KEY));
    let drive = Arc::new(Mutex::new(drive));
    let wire = drive.clone();
    let open = move || -> Box<dyn scsi::ScsiTransport> {
        let drive = wire.clone();
        Box::new(Wire { drive, silent })
    };
    crate::drive::TEST_DRIVE.set(Some(Box::new(open)));
    drive
}

// A key file with the processing key and `certs`, and nothing about the disc.
fn put_keys(test: &Test, title_keys: &str, certs: &[HostCert]) {
    let mut rest = format!("| PK | {}\n", hex(&PROCESSING));
    for cert in certs {
        let (key, cert) = (hex(&cert.private_key), hex(&cert.certificate));
        rest += &format!("| HC | HOST_PRIV_KEY {key} | HOST_CERT {cert}\n");
    }
    test.key_file(title_keys, "", &rest);
}

fn blu_ray(certs: &[HostCert]) -> Test {
    let test = Test::blu_ray();
    put_keys(&test, "disc/AACS/Unit_Key_RO.inf", certs);
    test
}

// The disc asks a drive to encrypt the bus.
fn ask_for_bus_encryption(test: &Test) {
    let mut cert = vec![0u8; 26 + 62];
    (cert[1], cert[25]) = (0x80, 62);
    sign_content_cert(&mut cert);
    test.put("disc/AACS/Content000.cer", &cert);
}

fn structure_reads(drive: &Mutex<DriveEmu>) -> Vec<u8> {
    let drive = lock(drive);
    let reads = drive.cdbs.iter();
    let reads = reads.filter(|cdb| cdb[0] == scsi::SCSI_READ_DISC_STRUCTURE);
    reads.map(|cdb| cdb[1]).collect()
}

#[test]
fn the_volume_id_comes_from_the_drive() {
    let drive = drive(false);
    let test = blu_ray(&[host_cert(HOSTS[0], false)]);
    let aacs = test.opened();
    assert!(plays(&aacs, &UNITS[0], 1));
    let id = bytes(unsafe { aacs_get_vid(aacs.0) }, 16);
    assert_eq!(id, Some(&VOLUME_ID[..]));
    // Asked for once, as a Blu-ray, and kept for the next time.
    assert_eq!(structure_reads(&drive), [1]);
    let asked = lock(&drive).cdbs.len();
    assert!(plays(&test.opened(), &UNITS[0], 1));
    assert_eq!(lock(&drive).cdbs.len(), asked);
}

#[test]
fn an_hd_dvd_is_asked_for_as_one() {
    let drive = drive(false);
    lock(&drive).hd_dvd = true;
    let test = hd_dvd();
    let certs = [host_cert(HOSTS[0], false)];
    put_keys(&test, "disc/AACS/VTKF000.AACS", &certs);
    let aacs = test.opened();
    let id = bytes(unsafe { aacs_get_vid(aacs.0) }, 16);
    assert_eq!(id, Some(&VOLUME_ID[..]));
    assert_eq!(structure_reads(&drive), [0]);
}

#[test]
fn a_certificate_can_be_in_a_file_of_its_own() {
    drive(false);
    let test = blu_ray(&[]);
    let cert = host_cert(HOSTS[0], false);
    let (key, cert) = (hex(&cert.private_key), hex(&cert.certificate));
    let text = format!("{}\n{}\n", &key[2..], &cert[2..]);
    test.put("home/config/aacs/HostKeyCertificate.txt", text.as_bytes());
    test.opened();
}

#[test]
fn a_login_that_fails_says_why() {
    let good = || vec![host_cert(HOSTS[0], false)];
    let unsigned = || {
        let mut certs = good();
        certs[0].certificate[80] ^= 1;
        certs
    };
    type Set = fn(&mut DriveEmu);
    let cases: [(Vec<HostCert>, Set, c_int); 6] = [
        (vec![], |_| (), disc::NO_CERT),
        (unsigned(), |_| (), disc::NO_CERT),
        (
            good(),
            |drive| drive.revoke_cert_sends = 9,
            disc::CERT_REVOKED,
        ),
        (good(), |drive| drive.bad_vid_mac = true, disc::MMC_FAILURE),
        (
            good(),
            |drive| drive.fault_on_vid_read = true,
            disc::MMC_FAILURE,
        ),
        (good(), |drive| drive.cert[60] ^= 1, disc::MMC_FAILURE),
    ];
    for (at, (certs, set, error)) in cases.into_iter().enumerate() {
        let drive = drive(false);
        set(&mut lock(&drive));
        let test = blu_ray(&certs);
        let (aacs, got) = test.open();
        assert_eq!(got, error, "case {at}");
        // It is not tried again: too many logins can hang a drive.
        let asked = lock(&drive).certs_sent.len();
        assert!(unsafe { aacs_get_vid(aacs.0) }.is_null());
        assert_eq!(lock(&drive).certs_sent.len(), asked, "case {at}");
    }
}

#[test]
fn the_certificate_with_the_best_chance_goes_first() {
    let drive = drive(true);
    let certs = [host_cert(HOSTS[0], false), host_cert(HOSTS[1], true)];
    blu_ray(&certs).opened();
    assert_eq!(lock(&drive).certs_sent, [certs[1].certificate.clone()]);

    // The disc says that the second host is revoked.
    let drive = self::drive(true);
    let test = blu_ray(&certs);
    let mut block = mkb(68, &PROCESSING, &MEDIA);
    revoke(&mut block, 0x21, &[(0, HOSTS[1])]);
    test.put("disc/AACS/MKB_RO.inf", &block);
    test.opened();
    assert_eq!(lock(&drive).certs_sent, [certs[0].certificate.clone()]);
}

#[test]
fn the_serial_number_comes_from_the_drive() {
    let drive = drive(false);
    lock(&drive).serial = Some([0x5E; 16]);
    let test = blu_ray(&[host_cert(HOSTS[0], false)]);
    let aacs = test.opened();
    let serial = bytes(unsafe { aacs_get_pmsn(aacs.0) }, 16);
    assert_eq!(serial, Some(&[0x5E; 16][..]));
    lock(&drive).serial = None;
    assert!(unsafe { aacs_get_pmsn(test.opened().0) }.is_null());
}

#[test]
fn the_encryption_of_the_bus_is_undone() {
    drive(true);
    let test = blu_ray(&[host_cert(HOSTS[0], true)]);
    ask_for_bus_encryption(&test);
    let aacs = test.opened();
    assert_eq!(unsafe { aacs_get_bus_encryption(aacs.0) }, 3);
    for (key, title) in UNITS.iter().zip(1..) {
        unsafe { aacs_select_title(aacs.0, title) };
        let (sealed, mut plain) = unit(key, title as u8);
        let mut wire = sealed.clone();
        content::encrypt_bus(&mut wire, &BUS_KEY);
        let mut buf = wire.clone();
        assert_eq!(unsafe { aacs_decrypt_bus(aacs.0, buf.as_mut_ptr()) }, 1);
        assert!(buf == sealed);
        assert_eq!(unsafe { aacs_decrypt_unit(aacs.0, wire.as_mut_ptr()) }, 1);
        assert!(wire == plain);
        // A unit in clear is in clear on the bus too.
        let same = plain.clone();
        unsafe { aacs_decrypt_bus(aacs.0, plain.as_mut_ptr()) };
        unsafe { aacs_decrypt_unit(aacs.0, plain.as_mut_ptr()) };
        assert!(plain == same);
    }
}

#[test]
fn a_bus_is_encrypted_only_when_disc_and_drive_want_it() {
    for (disc_asks, capable, says) in [(true, false, 1), (false, true, 2), (false, false, 0)] {
        drive(capable);
        let test = blu_ray(&[host_cert(HOSTS[0], true)]);
        if disc_asks {
            ask_for_bus_encryption(&test);
        }
        let aacs = test.opened();
        assert_eq!(unsafe { aacs_get_bus_encryption(aacs.0) }, says);
        assert!(plays(&aacs, &UNITS[0], 1));
    }
}

#[test]
fn a_drive_that_does_not_say_whether_it_encrypts_the_bus_is_logged_in_to() {
    for capable in [true, false] {
        insert(capable, true);
        let test = blu_ray(&[host_cert(HOSTS[0], true)]);
        ask_for_bus_encryption(&test);
        let aacs = test.opened();
        let (mut wire, plain) = unit(&UNITS[0], 1);
        if capable {
            content::encrypt_bus(&mut wire, &BUS_KEY);
        }
        unsafe { aacs_select_title(aacs.0, 1) };
        assert_eq!(unsafe { aacs_decrypt_unit(aacs.0, wire.as_mut_ptr()) }, 1);
        assert!(wire == plain, "{capable}");
    }
}

// The key is that of the disc in this drive, so one from an earlier login still fits.
#[test]
fn the_key_of_the_bus_is_kept_for_when_a_login_fails() {
    let drive = drive(true);
    let test = blu_ray(&[host_cert(HOSTS[0], true)]);
    ask_for_bus_encryption(&test);
    test.opened();
    lock(&drive).revoke_cert_sends = 9;
    let aacs = test.opened();
    let (mut wire, plain) = unit(&UNITS[0], 1);
    content::encrypt_bus(&mut wire, &BUS_KEY);
    unsafe { aacs_select_title(aacs.0, 1) };
    assert_eq!(unsafe { aacs_decrypt_unit(aacs.0, wire.as_mut_ptr()) }, 1);
    assert!(wire == plain);

    // Another drive has another key.
    let other = self::drive(true);
    lock(&other).revoke_cert_sends = 9;
    assert_eq!(test.open().1, disc::CERT_REVOKED);
}

// Without its key no unit can be read right, so the disc does not open.
#[test]
fn a_drive_that_keeps_the_key_of_the_bus_is_a_failure() {
    let drive = drive(true);
    let mut emu = lock(&drive);
    (emu.read_data_key, emu.serve_zero_data_keys) = (None, true);
    drop(emu);
    let test = blu_ray(&[host_cert(HOSTS[0], true)]);
    ask_for_bus_encryption(&test);
    assert_eq!(test.open().1, disc::MMC_FAILURE);
}
