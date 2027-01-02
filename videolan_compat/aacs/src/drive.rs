//! What only a drive gives out, to a program that has logged in to it.

use ::drive::scsi;
use aacs::login::{self, CertRouteFailure, DiscKind, HostCertSupply, SupplyStopped, Unlocked};
use aacs::mkb;
use aacs::types::HostCert;
#[cfg(not(test))]
use aacs::{login::Login, signature::Authority};
use std::ffi::c_int;
use std::path::Path;

use crate::disc::{CERT_REVOKED, MMC_FAILURE, MMC_OPEN, NO_CERT};
use crate::log;

/// The drive that a disc is in. The system goes on using it: nothing here locks the disc or lets
/// it go. Only macOS has to unmount it for as long as this is there.
pub struct Drive {
    device: Box<dyn scsi::ScsiTransport>,
    disc: DiscKind,
}

/// The host certificates of the user, and the MKB of the disc with its list of revoked ones.
pub struct Certs<'a> {
    pub all: &'a [HostCert],
    pub mkb: &'a [u8],
}

impl Drive {
    /// The drive with the disc at `path`: its device, or the folder where it is mounted.
    pub fn of(path: Option<&Path>, disc: DiscKind) -> Result<Self, c_int> {
        let Some(mut device) = path.and_then(open) else {
            log::error(format_args!("no drive that takes commands has this disc"));
            return Err(MMC_OPEN);
        };
        // Of a new disc a drive tells once, in place of the answer to a command.
        for _ in 0..3 {
            let none = scsi::DataDirection::None;
            // TEST UNIT READY is nothing but zeros.
            let asked = device.execute(&[0; 6], none, &mut [], 5_000);
            let sense = asked.err().and_then(|e| e.scsi_sense().copied());
            if sense.is_none_or(|sense| sense.sense_key != scsi::SENSE_KEY_UNIT_ATTENTION) {
                break;
            }
        }
        Ok(Drive { device, disc })
    }

    /// Logs in for the volume ID, and for the read data key of a drive that encrypts the bus.
    pub fn log_in(&mut self, certs: Certs) -> Result<Unlocked, c_int> {
        let login = authority().disc(self.disc);
        let found = login.unlock_from(&mut self.device, &mut Supply::new(certs));
        found.map_err(failed)
    }

    /// Logs in for the number of this copy of the disc.
    pub fn serial(&mut self, certs: Certs) -> Result<[u8; 16], c_int> {
        let login = authority().disc(self.disc);
        let found = login.read_media_serial(&mut self.device, &mut Supply::new(certs));
        found.map_err(failed)?.ok_or(MMC_FAILURE)
    }

    /// Its certificate, which says whether it can encrypt what it sends; it does for a disc that
    /// asks for it. `None`: it does not say without a login.
    pub fn certificate(&mut self) -> Option<[u8; 92]> {
        login::drive_certificate(&mut self.device)
    }
}

fn failed(why: CertRouteFailure) -> c_int {
    log::error(format_args!("the login to the drive failed: {why:?}"));
    match why {
        CertRouteFailure::NoHostCert | CertRouteFailure::NoUsableHostCert => NO_CERT,
        CertRouteFailure::HostCertRejected => CERT_REVOKED,
        _ => MMC_FAILURE,
    }
}

// One certificate after the other, as far as the login goes on asking.
struct Supply<'a> {
    left: std::vec::IntoIter<&'a HostCert>,
    mkb: &'a [u8],
}

impl<'a> Supply<'a> {
    fn new(certs: Certs<'a>) -> Self {
        let mut all: Vec<_> = certs.all.iter().collect();
        // A drive that encrypts the bus wants a host that can undo it. Every other takes it too.
        all.sort_by_key(|cert| cert.certificate.get(1).is_none_or(|flags| flags & 1 == 0));
        Supply {
            left: all.into_iter(),
            mkb: certs.mkb,
        }
    }
}

impl HostCertSupply for Supply<'_> {
    fn next_source(&mut self) -> Result<Option<Vec<HostCert>>, SupplyStopped> {
        Ok(self.left.next().map(|cert| vec![cert.clone()]))
    }

    fn is_revoked(&self, host_id: &[u8; 6]) -> bool {
        mkb::host_is_revoked(self.mkb, host_id)
    }
}

#[cfg(not(test))]
fn authority() -> Login {
    Login::new()
}

/// Signs what is on a disc.
#[cfg(not(test))]
pub fn disc_authority() -> Authority {
    Authority::new()
}

// No test can sign for the real authority.
#[cfg(test)]
pub use login::test_util::{authority as disc_authority, login as authority};

#[cfg(test)]
type TestDrive = Box<dyn Fn() -> Box<dyn scsi::ScsiTransport>>;

#[cfg(test)]
thread_local! {
    /// Has the disc of every path.
    pub static TEST_DRIVE: std::cell::RefCell<Option<TestDrive>> = const { std::cell::RefCell::new(None) };
}

fn open(path: &Path) -> Option<Box<dyn scsi::ScsiTransport>> {
    #[cfg(test)]
    {
        let device = TEST_DRIVE.with_borrow(|drive| drive.as_ref().map(|open| open()));
        if device.is_some() {
            return device;
        }
    }
    let opened = scsi::open_mounted(path);
    let opened = opened.inspect_err(|e| log::error(format_args!("cannot open the drive: {e}")));
    opened.ok()
}
