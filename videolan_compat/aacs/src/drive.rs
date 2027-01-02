//! What only a drive gives out, to a program that has logged in to it.

use ::drive::scsi;
use aacs::login::{
    self, CertRouteFailure, DataDirection, HostCertSupply, Login, ScsiError, ScsiResult,
    ScsiTransport, SupplyStopped, Unlocked,
};
use aacs::mkb;
use aacs::types::HostCert;
use std::ffi::c_int;
use std::path::{Path, PathBuf};

use crate::disc::{CERT_REVOKED, MMC_FAILURE, MMC_OPEN, NO_CERT};
use crate::log;
use crate::shared_drive::{open_optical, why_failed};

/// The drive that a disc is in. The system goes on using it: nothing here locks the disc, lets it
/// go or takes it from a player.
pub struct Drive {
    device: Box<dyn scsi::ScsiTransport>,
    hd_dvd: bool,
}

/// The host certificates of the user, and the MKB of the disc with its list of revoked ones.
pub struct Certs<'a> {
    pub all: &'a [HostCert],
    pub mkb: &'a [u8],
}

impl Drive {
    /// The drive with the disc at `path`: its device, or the folder where it is mounted.
    pub fn of(path: Option<&Path>, hd_dvd: bool) -> Result<Self, c_int> {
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
        Ok(Drive { device, hd_dvd })
    }

    /// Logs in for the volume ID, and for the read data key of a drive that encrypts the bus.
    pub fn log_in(&mut self, certs: Certs) -> Result<Unlocked, c_int> {
        let found = authority().unlock_from(self, &mut Supply::new(certs));
        found.map_err(failed)
    }

    /// Logs in for the number of this copy of the disc.
    pub fn serial(&mut self, certs: Certs) -> Result<[u8; 16], c_int> {
        let found = authority().read_media_serial(self, &mut Supply::new(certs));
        found.map_err(failed)?.ok_or(MMC_FAILURE)
    }

    /// Whether it can encrypt what it sends; it does for a disc that asks for it. `None`: it does
    /// not say without a login.
    pub fn encrypts_bus(&mut self) -> Option<bool> {
        login::bus_encryption_capable(self)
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

impl ScsiTransport for Drive {
    fn execute(
        &mut self,
        cdb: &[u8],
        direction: DataDirection,
        data: &mut [u8],
        timeout_ms: u32,
    ) -> Result<ScsiResult, ScsiError> {
        let mut cdb = cdb.to_vec();
        if self.hd_dvd && cdb[0] == scsi::SCSI_READ_DISC_STRUCTURE {
            // The kind of disc: 1 is a Blu-ray, which the login asks for, 0 a DVD or HD DVD.
            cdb[1] = 0;
        }
        let way = match direction {
            DataDirection::FromDevice => scsi::DataDirection::FromDevice,
            DataDirection::ToDevice => scsi::DataDirection::ToDevice,
        };
        match self.device.execute(&cdb, way, data, timeout_ms) {
            Ok(r) => Ok(ScsiResult {
                status: r.status,
                bytes_transferred: r.bytes_transferred,
                sense: r.sense,
            }),
            Err(e) => {
                let (status, sense) = why_failed(&e);
                Err(ScsiError { status, sense })
            }
        }
    }
}

#[cfg(not(test))]
fn authority() -> Login {
    Login::new()
}

// No test can sign for the real authority.
#[cfg(test)]
fn authority() -> Login {
    login::test_util::login()
}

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
    let opened = open_optical(&device_of(path)?);
    let opened = opened.inspect_err(|e| log::error(format_args!("cannot open the drive: {e}")));
    opened.ok()
}

// The optical drive that `path` is, or where the disc is that is mounted there.
#[cfg(target_os = "linux")]
fn device_of(path: &Path) -> Option<PathBuf> {
    use std::os::unix::fs::{FileTypeExt, MetadataExt};
    let meta = std::fs::metadata(path).ok()?;
    let number = match meta.file_type().is_block_device() {
        true => meta.rdev(),
        false => meta.dev(),
    };
    let (major, minor) = (libc::major(number), libc::minor(number));
    let link = std::fs::read_link(format!("/sys/dev/block/{major}:{minor}")).ok()?;
    let name = link.file_name()?;
    let optical = name.as_encoded_bytes().starts_with(b"sr");
    optical.then(|| Path::new("/dev").join(name))
}

#[cfg(target_os = "freebsd")]
fn device_of(path: &Path) -> Option<PathBuf> {
    use std::os::unix::ffi::OsStrExt;
    use std::os::unix::fs::FileTypeExt;
    let path = path.canonicalize().ok()?;
    let device = if path.metadata().ok()?.file_type().is_char_device() {
        path
    } else {
        let name = std::ffi::CString::new(path.as_os_str().as_bytes()).ok()?;
        // SAFETY: a structure of numbers, for which zeros are a value.
        let mut mount: libc::statfs = unsafe { std::mem::zeroed() };
        // SAFETY: a C string, and a structure to fill in.
        if unsafe { libc::statfs(name.as_ptr(), &mut mount) } != 0 {
            return None;
        }
        // SAFETY: the system ends the name with a zero.
        let from = unsafe { std::ffi::CStr::from_ptr(mount.f_mntfromname.as_ptr()) };
        std::ffi::OsStr::from_bytes(from.to_bytes()).into()
    };
    let optical = device.file_name()?.as_bytes().starts_with(b"cd");
    optical.then_some(device)
}

#[cfg(windows)]
fn device_of(path: &Path) -> Option<PathBuf> {
    use std::path::{Component, Prefix};
    let Component::Prefix(start) = path.components().next()? else {
        return None;
    };
    match start.kind() {
        Prefix::Disk(letter) | Prefix::VerbatimDisk(letter) => {
            Some(format!("{}:", char::from(letter)).into())
        }
        _ => None,
    }
}

// macOS has no way to send the commands while the disc is mounted, as the program needs it.
#[cfg(not(any(target_os = "linux", target_os = "freebsd", windows)))]
fn device_of(_path: &Path) -> Option<PathBuf> {
    None
}

// The folders of a test are on no disc.
#[cfg(all(test, unix))]
#[test]
fn a_folder_that_is_on_no_disc_has_no_drive() {
    let here = tempfile::tempdir().expect("folder");
    assert_eq!(device_of(here.path()), None);
    assert_eq!(device_of(Path::new("/dev/null")), None);
    assert_eq!(device_of(&here.path().join("nothing")), None);
}
