//! The drive of a disc that the system has mounted, for a program that knows the disc by its
//! files.

#[cfg(any(target_os = "macos", test))]
use super::{DataDirection, ScsiResult};
use super::{Error, Result, ScsiTransport, inquiry, is_optical_peripheral};
use std::path::{Path, PathBuf};

/// Opens the device at `path` if it is an optical drive.
pub fn open_optical(path: &Path) -> Result<Box<dyn ScsiTransport>> {
    let mut device = super::open(path)?;
    if is_optical_peripheral(&inquiry(&mut *device)?.raw) {
        return Ok(device);
    }
    Err(not_found(path))
}

/// Opens the drive whose disc is mounted at `path`, a folder, or that `path` itself names.
///
/// macOS takes commands only for a disc that is not mounted. There the disc is unmounted first,
/// never by force: [`Error::DeviceLocked`] while a program has a file of it open. It is mounted
/// again when the transport is dropped, and when this fails; both wait for the system.
pub fn open_mounted(path: &Path) -> Result<Box<dyn ScsiTransport>> {
    let device = device_of(path).ok_or_else(|| not_found(path))?;
    #[cfg(target_os = "macos")]
    if let Some(disk) = super::macos::mounted_disk(&device) {
        let drive = device.clone();
        return Borrowed::open(
            || super::macos::unmount(&disk),
            || open_optical(&device),
            move || super::macos::mount_again(&drive),
        );
    }
    open_optical(&device)
}

fn not_found(path: &Path) -> Error {
    Error::DeviceNotFound {
        path: path.to_string_lossy().into_owned(),
    }
}

// A drive whose disc the system gets back. Fields are dropped in order: first the drive is let go.
#[cfg(any(target_os = "macos", test))]
struct Borrowed {
    device: Box<dyn ScsiTransport>,
    _back: GiveBack,
}

#[cfg(any(target_os = "macos", test))]
struct GiveBack(Option<Box<dyn FnOnce() + Send>>);

#[cfg(any(target_os = "macos", test))]
impl Drop for GiveBack {
    fn drop(&mut self) {
        if let Some(mount) = self.0.take() {
            mount();
        }
    }
}

#[cfg(any(target_os = "macos", test))]
impl Borrowed {
    // `mount` runs on every way out, also after an unmount that failed: of a disc with several
    // volumes a part can be unmounted then.
    fn open(
        unmount: impl FnOnce() -> Result<()>,
        open: impl FnOnce() -> Result<Box<dyn ScsiTransport>>,
        mount: impl FnOnce() + Send + 'static,
    ) -> Result<Box<dyn ScsiTransport>> {
        let back = GiveBack(Some(Box::new(mount)));
        unmount()?;
        Ok(Box::new(Borrowed {
            device: open()?,
            _back: back,
        }))
    }
}

#[cfg(any(target_os = "macos", test))]
impl ScsiTransport for Borrowed {
    fn prepare(&mut self, timeout_ms: u32, halt: Option<&crate::halt::Halt>) -> Result<()> {
        self.device.prepare(timeout_ms, halt)
    }

    fn execute(
        &mut self,
        cdb: &[u8],
        direction: DataDirection,
        data: &mut [u8],
        timeout_ms: u32,
    ) -> Result<ScsiResult> {
        self.device.execute(cdb, direction, data, timeout_ms)
    }

    fn max_transfer_bytes(&self) -> usize {
        self.device.max_transfer_bytes()
    }

    fn last_sense_progress(&self) -> Option<u16> {
        self.device.last_sense_progress()
    }
}

// The device that `path` is on, or that it is; FreeBSD and macOS name it with the mount.
#[cfg(any(target_os = "freebsd", target_os = "macos"))]
fn device_name(path: &Path) -> Option<PathBuf> {
    use std::os::unix::ffi::OsStrExt;
    use std::os::unix::fs::FileTypeExt;
    let path = path.canonicalize().ok()?;
    let kind = path.metadata().ok()?.file_type();
    if kind.is_char_device() || kind.is_block_device() {
        return Some(path);
    }
    let name = std::ffi::CString::new(path.as_os_str().as_bytes()).ok()?;
    // SAFETY: a structure of numbers, for which zeros are a value.
    let mut mount: libc::statfs = unsafe { std::mem::zeroed() };
    // SAFETY: a C string, and a structure to fill in.
    if unsafe { libc::statfs(name.as_ptr(), &mut mount) } != 0 {
        return None;
    }
    // SAFETY: the system ends the name with a zero.
    let from = unsafe { std::ffi::CStr::from_ptr(mount.f_mntfromname.as_ptr()) };
    Some(std::ffi::OsStr::from_bytes(from.to_bytes()).into())
}

// The optical drive that `path` is, or whose disc is mounted there.
#[cfg(target_os = "macos")]
fn device_of(path: &Path) -> Option<PathBuf> {
    super::macos::drive_of_disk(&device_name(path)?)
}

#[cfg(target_os = "freebsd")]
fn device_of(path: &Path) -> Option<PathBuf> {
    let device = device_name(path)?;
    let optical = super::is_numbered(device.file_name()?.to_str()?, "cd");
    optical.then_some(device)
}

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
    super::is_numbered(name.to_str()?, "sr").then(|| Path::new("/dev").join(name))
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

#[cfg(not(any(
    target_os = "linux",
    target_os = "freebsd",
    target_os = "macos",
    windows
)))]
fn device_of(_path: &Path) -> Option<PathBuf> {
    None
}

#[cfg(test)]
#[path = "mounted_tests.rs"]
mod tests;
