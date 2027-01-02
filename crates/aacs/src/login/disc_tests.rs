//! Which kind of disc a login names in its commands. A drive refuses the other kind.

use super::*;
use crate::login::test_util::{self, DriveEmu, host_cert};
use crate::login::{HostCertSupply, SupplyStopped};
use crate::types::HostCert;
use std::result::Result;

const SERIAL: [u8; 16] = [0x53; 16];

/// A drive with a disc that has a serial number.
fn drive(kind: DiscKind, bus_encryption: bool) -> DriveEmu {
    let mut drive = DriveEmu::with_bec(bus_encryption);
    (drive.hd_dvd, drive.serial) = (kind == DiscKind::HdDvd, Some(SERIAL));
    drive.serve_data_keys = true;
    drive
}

/// One source with one certificate.
struct One(Option<HostCert>);
impl One {
    fn new() -> Self {
        One(Some(host_cert([0, 0, 0, 0, 0, 9], true)))
    }
}
impl HostCertSupply for One {
    fn next_source(&mut self) -> Result<Option<Vec<HostCert>>, SupplyStopped> {
        Ok(self.0.take().map(|cert| vec![cert]))
    }
    fn is_revoked(&self, _: &[u8; 6]) -> bool {
        false
    }
}

/// The commands of one login that reads `structure` of a Blu-ray, in every byte.
fn blu_ray_login(structure: u8) -> Vec<[u8; 12]> {
    let key = |command, format, len| [command, 0, 0, 0, 0, 0, 0, 2, 0, len, format, 0];
    vec![
        key(0xA4, 0x3F, 2),
        key(0xA4, 0x7F, 2),
        key(0xA4, 0xBF, 2),
        key(0xA4, 0xFF, 2),
        key(0xA4, 0x00, 8),
        key(0xA3, 0x01, 116),
        key(0xA4, 0x01, 116),
        key(0xA4, 0x02, 84),
        key(0xA3, 0x02, 84),
        [0xAD, 1, 0, 0, 0, 0, 0, structure, 0, 36, 0, 0],
        key(0xA4, 0x3F, 2),
    ]
}

#[test]
fn a_blu_ray_and_a_uhd_get_the_commands_they_always_got() {
    for (bus_encryption, reads) in [(false, &[0x80][..]), (true, &[0x80, 0x84][..])] {
        let mut drive = drive(DiscKind::BluRay, bus_encryption);
        let out = test_util::login().unlock_from(&mut drive, &mut One::new());
        assert_eq!(out.expect("a login").bus_key.is_some(), bus_encryption);
        let want: Vec<_> = reads.iter().flat_map(|r| blu_ray_login(*r)).collect();
        assert_eq!(drive.cdbs, want);

        drive.cdbs.clear();
        let number = test_util::login().read_media_serial(&mut drive, &mut One::new());
        assert_eq!(number, Ok(Some(SERIAL)));
        assert_eq!(drive.cdbs, blu_ray_login(0x81));
    }
}

/// The same commands but for the kind of disc in the read, and all that a login can give.
#[test]
fn an_hd_dvd_gives_its_volume_id_and_its_serial_number() {
    let hd_dvd_login = |structure| {
        let mut commands = blu_ray_login(structure);
        commands[9][1] = 0;
        commands
    };
    let login = test_util::login().disc(DiscKind::HdDvd);
    let mut drive = drive(DiscKind::HdDvd, false);
    let out = login.unlock_from(&mut drive, &mut One::new());
    assert_eq!(out.expect("a login").vid, Some(drive.vid));
    assert_eq!(drive.cdbs, hd_dvd_login(0x80));

    drive.cdbs.clear();
    let certs = [host_cert([0, 0, 0, 0, 0, 9], true)];
    let out = login.unlock(&mut drive, &certs);
    assert_eq!(out.expect("a login").vid, Some(drive.vid));
    assert_eq!(drive.cdbs, hd_dvd_login(0x80));

    drive.cdbs.clear();
    let number = login.read_media_serial(&mut drive, &mut One::new());
    assert_eq!(number, Ok(Some(SERIAL)));
    assert_eq!(drive.cdbs, hd_dvd_login(0x81));
}

#[test]
fn a_drive_refuses_the_reads_for_another_kind_of_disc() {
    let (blu_ray, hd_dvd) = (DiscKind::BluRay, DiscKind::HdDvd);
    for (disc, asked) in [(blu_ray, hd_dvd), (hd_dvd, blu_ray)] {
        let login = test_util::login().disc(asked);
        let mut drive = drive(disc, false);
        assert!(login.unlock_from(&mut drive, &mut One::new()).is_err());
        let number = login.read_media_serial(&mut drive, &mut One::new());
        assert_eq!(number, Ok(None));
    }
}
