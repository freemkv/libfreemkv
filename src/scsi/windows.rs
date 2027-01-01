//! Windows SCSI transport via SPTI (SCSI Pass-Through Interface).
//!
//! Sends SCSI commands through DeviceIoControl with IOCTL_SCSI_PASS_THROUGH_DIRECT.
//! Accepts device paths like `D:`, `E:`, `\\.\CdRom0`, or `\\.\D:`.
//!
//! Requires administrator privileges for raw SCSI access.

use super::{DataDirection, ScsiResult, ScsiTransport};
use crate::error::{Error, Result};
use std::path::Path;

// ── Windows constants ──────────────────────────────────────────────────────

const IOCTL_SCSI_PASS_THROUGH_DIRECT: u32 = 0x4D014;
/// IOCTL_STORAGE_QUERY_PROPERTY — CTL_CODE(IOCTL_STORAGE_BASE(0x2D),
/// 0x500, METHOD_BUFFERED(0), FILE_ANY_ACCESS(0)) = 0x002D1400.
const IOCTL_STORAGE_QUERY_PROPERTY: u32 = 0x002D1400;
/// IOCTL_STORAGE_GET_DEVICE_NUMBER — CTL_CODE(0x2D, 0x420, METHOD_BUFFERED, FILE_ANY_ACCESS).
const IOCTL_STORAGE_GET_DEVICE_NUMBER: u32 = 0x002D1080;
/// FILE_DEVICE_CD_ROM, the `DeviceType` of an optical drive.
const FILE_DEVICE_CD_ROM: u32 = 0x02;
/// GetDriveTypeW result for an optical drive letter.
const DRIVE_CDROM: u32 = 5;
const ERROR_INSUFFICIENT_BUFFER: u32 = 122;
/// STORAGE_PROPERTY_ID::StorageAdapterProperty.
const STORAGE_ADAPTER_PROPERTY: u32 = 1;
/// STORAGE_QUERY_TYPE::PropertyStandardQuery.
const PROPERTY_STANDARD_QUERY: u32 = 0;

/// Conservative fallback when the adapter MaximumTransferLength query
/// fails — 64 KiB is universally safe for SPTD on any Windows storage
/// stack. Also the floor we clamp a reported value up to.
const WINDOWS_MIN_TRANSFER_BYTES: usize = 64 * 1024;

const SCSI_IOCTL_DATA_OUT: u8 = 0;
const SCSI_IOCTL_DATA_IN: u8 = 1;
const SCSI_IOCTL_DATA_UNSPECIFIED: u8 = 2;

const GENERIC_READ: u32 = 0x80000000;
const GENERIC_WRITE: u32 = 0x40000000;
const FILE_SHARE_READ: u32 = 0x00000001;
const FILE_SHARE_WRITE: u32 = 0x00000002;
const OPEN_EXISTING: u32 = 3;
const FILE_ATTRIBUTE_NORMAL: u32 = 0x80;
const INVALID_HANDLE_VALUE: isize = -1;

const K_MAX_CDB_SIZE: usize = 16;
const K_SENSE_SIZE: usize = 32;

// ── SCSI_PASS_THROUGH_DIRECT structure ─────────────────────────────────────

#[repr(C)]
#[allow(non_snake_case)]
struct ScsiPassThroughDirect {
    Length: u16,
    ScsiStatus: u8,
    PathId: u8,
    TargetId: u8,
    Lun: u8,
    CdbLength: u8,
    SenseInfoLength: u8,
    DataIn: u8,
    _padding1: [u8; 3],
    DataTransferLength: u32,
    TimeOutValue: u32,
    DataBuffer: *mut u8,
    SenseInfoOffset: u32,
    Cdb: [u8; K_MAX_CDB_SIZE],
}

#[repr(C)]
struct SptwbDirect {
    spt: ScsiPassThroughDirect,
    sense: [u8; K_SENSE_SIZE],
}

// ── STORAGE_QUERY_PROPERTY structures (winioctl.h) ─────────────────────────

/// Input to IOCTL_STORAGE_QUERY_PROPERTY. Mirrors `STORAGE_PROPERTY_QUERY`:
/// `{ PropertyId: u32, QueryType: u32, AdditionalParameters: [u8; 1] }`.
#[repr(C)]
#[allow(non_snake_case)]
struct StoragePropertyQuery {
    PropertyId: u32,
    QueryType: u32,
    AdditionalParameters: [u8; 1],
}

// Prefix of `STORAGE_ADAPTER_DESCRIPTOR` (winioctl.h) up to `MaximumTransferLength`; the driver
// fills the whole thing, we only read this prefix.
#[repr(C)]
#[allow(non_snake_case)]
struct StorageAdapterDescriptor {
    Version: u32,
    Size: u32,
    MaximumTransferLength: u32,
    MaximumPhysicalPages: u32,
    AlignmentMask: u32,
    AdapterUsesPio: u8,
    AdapterScansDown: u8,
    CommandQueueing: u8,
    AcceleratedTransfer: u8,
    // STORAGE_BUS_TYPE is an `int`-sized enum (4 bytes), not a byte: with
    // the preceding BOOLEANs filling 20..24, `BusType` sits at offset 24
    // and the USHORT version fields follow at 28/30, matching winioctl.h.
    BusType: u32,
    BusMajorVersion: u16,
    BusMinorVersion: u16,
}

/// `STORAGE_DEVICE_NUMBER` (winioctl.h): DeviceType, DeviceNumber, PartitionNumber.
#[repr(C)]
struct StorageDeviceNumber {
    device_type: u32,
    device_number: u32,
    _partition_number: u32,
}

// ── Windows FFI ────────────────────────────────────────────────────────────

unsafe extern "system" {
    fn CreateFileW(
        lpFileName: *const u16,
        dwDesiredAccess: u32,
        dwShareMode: u32,
        lpSecurityAttributes: *const std::ffi::c_void,
        dwCreationDisposition: u32,
        dwFlagsAndAttributes: u32,
        hTemplateFile: *const std::ffi::c_void,
    ) -> isize;

    fn CloseHandle(hObject: isize) -> i32;

    fn GetLastError() -> u32;

    fn QueryDosDeviceW(lpDeviceName: *const u16, lpTargetPath: *mut u16, ucchMax: u32) -> u32;

    fn GetLogicalDrives() -> u32;

    fn GetDriveTypeW(lpRootPathName: *const u16) -> u32;

    fn DeviceIoControl(
        hDevice: isize,
        dwIoControlCode: u32,
        lpInBuffer: *mut std::ffi::c_void,
        nInBufferSize: u32,
        lpOutBuffer: *mut std::ffi::c_void,
        nOutBufferSize: u32,
        lpBytesReturned: *mut u32,
        lpOverlapped: *mut std::ffi::c_void,
    ) -> i32;
}

// ── Transport implementation ───────────────────────────────────────────────

pub struct SptiTransport {
    handle: isize,
    /// Adapter MaximumTransferLength in bytes, queried once at open via
    /// IOCTL_STORAGE_QUERY_PROPERTY and clamped to at least
    /// [`WINDOWS_MIN_TRANSFER_BYTES`]. A single READ larger than this fails
    /// `DeviceIoControl` outright, so [`crate::Drive::read`] chunks to it.
    max_transfer: usize,
    /// Adapter `AlignmentMask` (STORAGE_ADAPTER_DESCRIPTOR, ntddscsi.h / winioctl.h), queried
    /// alongside `max_transfer`. `0` (common on USB bridges) means no alignment requirement; a
    /// nonzero mask (SCSI/SAS HBAs) means a misaligned `DataBuffer` makes `DeviceIoControl`
    /// fail. When set and the caller's buffer is misaligned, `execute()` bounces through an
    /// aligned scratch buffer (see there). Sanitized by `sanitize_alignment_mask`.
    alignment_mask: usize,
    /// Reused aligned scratch for misaligned buffers; grows to the largest transfer seen.
    bounce: Vec<u8>,
    /// The last command's sense-key specific progress indication (§2.11).
    last_progress: Option<u16>,
}

// SptiTransport's fields are an isize HANDLE plus owned data: Send+Sync auto-derive;
// `&mut self` on execute() enforces exclusive use, not absence of Sync.

// Normalize a device path to \\.\X: format.
fn normalize_device_path(path: &str) -> String {
    if path.starts_with("\\\\.\\") {
        return path.to_string();
    }
    let trimmed = path.trim_end_matches('\\');
    if trimmed.len() == 2 && trimmed.as_bytes()[1] == b':' {
        return format!("\\\\.\\{}", trimmed);
    }
    // A bare drive letter (`E`) is that drive, as `E:` is.
    if trimmed.len() == 1 && trimmed.as_bytes()[0].is_ascii_alphabetic() {
        return format!("\\\\.\\{trimmed}:");
    }
    format!("\\\\.\\{}", path)
}

// Win32 code of a failed open -> Error, as on Linux: only a missing device is "not found".
fn map_open_error(err: &std::io::Error, path: &str) -> Error {
    let path = path.to_string();
    let code = err.raw_os_error().unwrap_or(0);
    tracing::debug!(target: "freemkv::scsi", path = %path, code, "CreateFileW failed");
    if err.kind() == std::io::ErrorKind::PermissionDenied {
        return Error::DevicePermission { path };
    }
    match code {
        32 | 33 | 170 => Error::DeviceLocked {
            path,
            kr: code as u32,
        },
        2 | 3 | 15 | 20 | 55 | 123 | 161 | 433 | 1167 => Error::DeviceNotFound { path },
        _ => Error::IoError {
            source: std::io::Error::from_raw_os_error(code),
        },
    }
}

// The largest transfer the adapter takes: its length limit, and what its page limit holds with
// one page spared for a buffer that starts inside a page. 0 = not reported.
fn transfer_limit(max_length: u32, max_pages: u32) -> usize {
    const PAGE: usize = 4096;
    let by_length = (max_length as usize).max(WINDOWS_MIN_TRANSFER_BYTES);
    match max_pages {
        0 => by_length,
        n => by_length.min((n as usize - 1).max(1).saturating_mul(PAGE)),
    }
}

impl SptiTransport {
    pub fn open(device: &Path) -> Result<Self> {
        let dev_str = device.to_str().ok_or_else(|| Error::DeviceNotFound {
            path: device.display().to_string(),
        })?;

        // Normalize device path to \\.\X: format
        let win_path = normalize_device_path(dev_str);
        let wide: Vec<u16> = win_path.encode_utf16().chain(std::iter::once(0)).collect();

        let handle = unsafe {
            CreateFileW(
                wide.as_ptr(),
                GENERIC_READ | GENERIC_WRITE,
                FILE_SHARE_READ | FILE_SHARE_WRITE,
                std::ptr::null(),
                OPEN_EXISTING,
                FILE_ATTRIBUTE_NORMAL,
                std::ptr::null(),
            )
        };

        if handle == INVALID_HANDLE_VALUE {
            // Map last-os-error → Error variant; don't embed English hints
            // in the path field (the CLI handles localization).
            let err = std::io::Error::last_os_error();
            return Err(map_open_error(&err, dev_str));
        }

        let (max_transfer, alignment_mask) = query_adapter_descriptor(handle);

        Ok(SptiTransport {
            handle,
            max_transfer,
            alignment_mask: super::sanitize_alignment_mask(alignment_mask),
            bounce: Vec::new(),
            last_progress: None,
        })
    }
}

/// Enumerate optical drives on Windows without guessing device numbers: every
/// `CdRomN` the object manager knows (from `QueryDosDeviceW`, so any N), plus
/// any optical drive letter whose device is not already listed. Each candidate
/// must answer INQUIRY as an optical peripheral (type 0x05).
pub(super) fn list_drives() -> Vec<super::DriveInfo> {
    let names = cdrom_device_names();
    let letters: Vec<(char, Option<u32>)> = optical_drive_letters()
        .into_iter()
        .map(|letter| (letter, device_number(&format!("\\\\.\\{letter}:"))))
        .collect();

    let mut drives = Vec::new();
    for path in candidate_paths(names, &letters) {
        let Some(mut drive) = listed(&path, probe(&path)) else {
            continue;
        };
        drive.display_name = display_name(&drive.path, &letters);
        drives.push(drive);
    }
    drives.sort_by_key(|drive| sort_key(&drive.path, &drive.display_name));
    drives
}

// The list entry for a probed candidate. A drive that is there and does not answer is listed
// without its identity: unlisted, it would read as unplugged.
fn listed(path: &str, probed: Result<Option<super::DriveInfo>>) -> Option<super::DriveInfo> {
    match probed {
        Ok(Some(drive)) => Some(drive),
        Ok(None) => {
            tracing::info!(path = %path, "skipping non-optical device");
            None
        }
        Err(Error::DeviceNotFound { .. }) => {
            tracing::info!(path = %path, "skipping a device that is gone");
            None
        }
        Err(e) => {
            tracing::warn!(path = %path, error = %e, "the optical drive did not answer; listing it without its identity");
            Some(super::DriveInfo {
                display_name: path.to_string(),
                path: normalize_device_path(path),
                vendor: String::new(),
                model: String::new(),
                firmware: String::new(),
            })
        }
    }
}

/// Every `CdRomN` device, plus each optical letter whose `CdRomN` is not among them.
fn candidate_paths(names: Vec<String>, letters: &[(char, Option<u32>)]) -> Vec<String> {
    let listed: Vec<u32> = names.iter().filter_map(|name| cdrom_number(name)).collect();
    let mut candidates: Vec<String> = names
        .into_iter()
        .map(|name| format!("\\\\.\\{name}"))
        .collect();
    for (letter, number) in letters {
        if !number.is_some_and(|n| listed.contains(&n)) {
            candidates.push(format!("\\\\.\\{letter}:"));
        }
    }
    candidates
}

/// The drive letter Explorer shows for `path` (`E:`), else `path` itself.
fn display_name(path: &str, letters: &[(char, Option<u32>)]) -> String {
    let device = path.strip_prefix("\\\\.\\").unwrap_or(path);
    let letter = match cdrom_number(device) {
        Some(n) => letters
            .iter()
            .find(|(_, number)| *number == Some(n))
            .map(|(letter, _)| *letter),
        None => drive_letter(device),
    };
    letter.map_or_else(|| path.to_string(), |letter| format!("{letter}:"))
}

fn drive_letter(device: &str) -> Option<char> {
    let mut chars = device.chars();
    match (chars.next(), chars.next(), chars.next()) {
        (Some(letter), Some(':'), None) if letter.is_ascii_alphabetic() => Some(letter),
        _ => None,
    }
}

/// Lettered drives in letter order, then the rest by `CdRomN`.
fn sort_key(path: &str, display_name: &str) -> (bool, u32, String) {
    if display_name != path {
        return (false, 0, display_name.to_string());
    }
    let device = path.strip_prefix("\\\\.\\").unwrap_or(path);
    (
        true,
        cdrom_number(device).unwrap_or(u32::MAX),
        path.to_string(),
    )
}

fn probe(path: &str) -> Result<Option<super::DriveInfo>> {
    let mut transport = crate::scsi::open(Path::new(path))?;
    let r = match super::inquiry(transport.as_mut()) {
        Ok(r) => r,
        // Some USB bridges reject a non-standard allocation length.
        Err(_) => super::inquiry_standard(transport.as_mut())?,
    };
    Ok(
        super::is_optical_peripheral(&r.raw).then(|| super::DriveInfo {
            path: normalize_device_path(path),
            display_name: normalize_device_path(path),
            vendor: r.vendor_id,
            model: r.model,
            firmware: r.firmware,
        }),
    )
}

/// Every `CdRomN` DOS device name, sorted by N.
fn cdrom_device_names() -> Vec<String> {
    let mut buf = vec![0u16; 64 * 1024];
    loop {
        let len = unsafe { QueryDosDeviceW(std::ptr::null(), buf.as_mut_ptr(), buf.len() as u32) };
        if len != 0 {
            return cdrom_names_from_multi_sz(&buf[..len as usize]);
        }
        if unsafe { GetLastError() } != ERROR_INSUFFICIENT_BUFFER || buf.len() >= 16 * 1024 * 1024 {
            tracing::warn!("QueryDosDeviceW failed; no CdRom devices listed");
            return Vec::new();
        }
        buf.resize(buf.len() * 4, 0);
    }
}

/// Pick the `CdRomN` names out of a `QueryDosDeviceW` multi-string.
fn cdrom_names_from_multi_sz(multi_sz: &[u16]) -> Vec<String> {
    let mut names: Vec<String> = multi_sz
        .split(|&c| c == 0)
        .map(String::from_utf16_lossy)
        .filter(|name| cdrom_number(name).is_some())
        .collect();
    names.sort_by_key(|name| cdrom_number(name));
    names.dedup();
    names
}

fn cdrom_number(name: &str) -> Option<u32> {
    let digits = name.strip_prefix("CdRom")?;
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    digits.parse().ok()
}

/// Drive letters Windows reports as optical.
fn optical_drive_letters() -> Vec<char> {
    let mask = unsafe { GetLogicalDrives() };
    (0..26u32)
        .filter(|bit| mask & (1 << bit) != 0)
        .map(|bit| (b'A' + bit as u8) as char)
        .filter(|letter| {
            let root: Vec<u16> = format!("{letter}:\\").encode_utf16().chain([0]).collect();
            unsafe { GetDriveTypeW(root.as_ptr()) == DRIVE_CDROM }
        })
        .collect()
}

/// The `CdRomN` number behind a device path, when Windows reports one.
fn device_number(path: &str) -> Option<u32> {
    let wide: Vec<u16> = path.encode_utf16().chain([0]).collect();
    // Zero access rights: querying the device number needs no read/write access.
    let handle = unsafe {
        CreateFileW(
            wide.as_ptr(),
            0,
            FILE_SHARE_READ | FILE_SHARE_WRITE,
            std::ptr::null(),
            OPEN_EXISTING,
            0,
            std::ptr::null(),
        )
    };
    if handle == INVALID_HANDLE_VALUE {
        return None;
    }
    let mut number: StorageDeviceNumber = unsafe { std::mem::zeroed() };
    let mut returned = 0u32;
    let ok = unsafe {
        DeviceIoControl(
            handle,
            IOCTL_STORAGE_GET_DEVICE_NUMBER,
            std::ptr::null_mut(),
            0,
            (&mut number as *mut StorageDeviceNumber).cast(),
            std::mem::size_of::<StorageDeviceNumber>() as u32,
            &mut returned,
            std::ptr::null_mut(),
        )
    };
    unsafe { CloseHandle(handle) };
    (ok != 0 && number.device_type == FILE_DEVICE_CD_ROM).then_some(number.device_number)
}

/// TEST UNIT READY probe on Windows. No in-library recovery: the answer is
/// classified by [`super::tur_disc_presence`].
pub(super) fn disc_presence(path: &Path) -> Result<super::PresenceProbe> {
    let mut transport = SptiTransport::open(path)?;
    let cdb = [crate::scsi::SCSI_TEST_UNIT_READY, 0, 0, 0, 0, 0];
    super::tur_disc_presence(|| {
        transport
            .execute(
                &cdb,
                crate::scsi::DataDirection::None,
                &mut [],
                crate::scsi::TUR_TIMEOUT_MS,
            )
            .map(|_| ())
    })
}

impl Drop for SptiTransport {
    fn drop(&mut self) {
        if self.handle != INVALID_HANDLE_VALUE {
            unsafe {
                CloseHandle(self.handle);
            }
        }
    }
}

// Query the adapter descriptor via IOCTL_STORAGE_QUERY_PROPERTY; returns (max_transfer_bytes,
// alignment_mask), both safely defaulted on failure.
fn query_adapter_descriptor(handle: isize) -> (usize, u32) {
    if handle == INVALID_HANDLE_VALUE {
        return (WINDOWS_MIN_TRANSFER_BYTES, 0);
    }
    let query = StoragePropertyQuery {
        PropertyId: STORAGE_ADAPTER_PROPERTY,
        QueryType: PROPERTY_STANDARD_QUERY,
        AdditionalParameters: [0u8; 1],
    };
    let mut desc: StorageAdapterDescriptor = unsafe { std::mem::zeroed() };
    let mut bytes_returned: u32 = 0;
    let ok = unsafe {
        DeviceIoControl(
            handle,
            IOCTL_STORAGE_QUERY_PROPERTY,
            &query as *const _ as *mut std::ffi::c_void,
            std::mem::size_of::<StoragePropertyQuery>() as u32,
            &mut desc as *mut _ as *mut std::ffi::c_void,
            std::mem::size_of::<StorageAdapterDescriptor>() as u32,
            &mut bytes_returned,
            std::ptr::null_mut(),
        )
    };
    // MaximumTransferLength sits at offset 8; need at least that many bytes
    // written for the field to be valid.
    let max_valid = ok != 0
        && bytes_returned as usize
            >= std::mem::offset_of!(StorageAdapterDescriptor, MaximumTransferLength)
                + std::mem::size_of::<u32>();
    let max_length = if max_valid {
        desc.MaximumTransferLength
    } else {
        0
    };
    let pages_valid = ok != 0
        && bytes_returned as usize
            >= std::mem::offset_of!(StorageAdapterDescriptor, MaximumPhysicalPages)
                + std::mem::size_of::<u32>();
    let pages = if pages_valid {
        desc.MaximumPhysicalPages
    } else {
        0
    };
    let max_transfer = transfer_limit(max_length, pages);

    // AlignmentMask sits at offset 16; only trust it if the reply is long
    // enough. Otherwise assume 0 (no alignment requirement).
    let align_valid = ok != 0
        && bytes_returned as usize
            >= std::mem::offset_of!(StorageAdapterDescriptor, AlignmentMask)
                + std::mem::size_of::<u32>();
    let alignment_mask = if align_valid { desc.AlignmentMask } else { 0 };

    let bus_end =
        std::mem::offset_of!(StorageAdapterDescriptor, BusType) + std::mem::size_of::<u8>();
    let bus_valid = ok != 0 && bytes_returned as usize >= bus_end && desc.Size as usize >= bus_end;
    tracing::debug!(
        target: "freemkv::scsi",
        descriptor_bytes = bytes_returned,
        descriptor_ok = ok != 0,
        bus_type = ?bus_valid.then_some(desc.BusType),
        maximum_transfer_bytes = max_transfer,
        maximum_physical_pages = pages,
        alignment_mask,
        "Windows storage adapter metadata (bus type is the adapter-reported path, not proof of bridge identity)"
    );

    (max_transfer, alignment_mask)
}

impl ScsiTransport for SptiTransport {
    fn max_transfer_bytes(&self) -> usize {
        self.max_transfer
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
        let exec_t0 = std::time::Instant::now();
        self.last_progress = None;
        // Zero the data buffer for reads to prevent returning uninitialized data
        // if the driver doesn't fully update DataTransferLength.
        if direction == DataDirection::FromDevice {
            data.fill(0);
        }

        let mut sptwb: SptwbDirect = unsafe { std::mem::zeroed() };

        // Reject an over-length CDB rather than truncating it: SPC-4 fixes
        // a command's length by opcode group code, so a truncated CDB is a
        // DIFFERENT command the drive would execute and answer as GOOD.
        let cdb_len = usize::from(super::checked_cdb_len(cdb, K_MAX_CDB_SIZE)?);
        sptwb.spt.Length = std::mem::size_of::<ScsiPassThroughDirect>() as u16;
        sptwb.spt.CdbLength = cdb_len as u8;
        sptwb.spt.SenseInfoLength = K_SENSE_SIZE as u8;
        sptwb.spt.DataIn = match direction {
            DataDirection::None => SCSI_IOCTL_DATA_UNSPECIFIED,
            DataDirection::FromDevice => SCSI_IOCTL_DATA_IN,
            DataDirection::ToDevice => SCSI_IOCTL_DATA_OUT,
        };
        // Match the macOS/Linux guard: a >=4 GiB buffer would wrap when cast to
        // u32 below, producing a short transfer reported as success with the
        // wrong byte count.
        if data.len() > u32::MAX as usize {
            return Err(Error::ScsiError {
                opcode: cdb.first().copied().unwrap_or(0),
                status: super::SCSI_STATUS_TRANSPORT_FAILURE,
                sense: None,
            });
        }
        let transfer_len = if direction == DataDirection::None {
            0usize
        } else {
            data.len()
        };
        sptwb.spt.DataTransferLength = transfer_len as u32;
        // Round up to the next whole second (SPTI's TimeOutValue has no
        // sub-second resolution) rather than truncating — truncation
        // broke 1500ms fast-reads on Drive::read.
        sptwb.spt.TimeOutValue = super::spti_timeout_secs(timeout_ms);

        // AlignmentMask bounce buffer: `DataBuffer` must satisfy the
        // adapter's `AlignmentMask` (0 on USB — zero-copy; nonzero on
        // SCSI/SAS HBAs, where misalignment fails the IOCTL outright).
        let mask = self.alignment_mask;
        let needs_bounce =
            transfer_len > 0 && mask != 0 && (data.as_mut_ptr() as usize) & mask != 0;
        let data_ptr: *mut u8 = if transfer_len == 0 {
            std::ptr::null_mut()
        } else if needs_bounce {
            // Over-allocate by `mask` so an aligned start exists within. Reused
            // across commands; not resized again until the copy-back below.
            let want = transfer_len + mask;
            if self.bounce.len() < want {
                self.bounce.resize(want, 0);
            }
            let base = self.bounce.as_mut_ptr() as usize;
            let aligned = crate::scsi::align_up(base, mask);
            let aligned_ptr = aligned as *mut u8;
            // For writes (ToDevice) prime the aligned region with the
            // caller's payload before the IOCTL. (FromDevice copies back
            // after.)
            if direction == DataDirection::ToDevice {
                unsafe {
                    std::ptr::copy_nonoverlapping(data.as_ptr(), aligned_ptr, transfer_len);
                }
            }
            aligned_ptr
        } else {
            data.as_mut_ptr()
        };
        sptwb.spt.DataBuffer = data_ptr;
        sptwb.spt.SenseInfoOffset = std::mem::offset_of!(SptwbDirect, sense) as u32;
        sptwb.spt.Cdb[..cdb_len].copy_from_slice(&cdb[..cdb_len]);

        let buf_size = std::mem::size_of::<SptwbDirect>() as u32;
        let mut bytes_returned: u32 = 0;

        let ok = unsafe {
            DeviceIoControl(
                self.handle,
                IOCTL_SCSI_PASS_THROUGH_DIRECT,
                &mut sptwb as *mut _ as *mut std::ffi::c_void,
                buf_size,
                &mut sptwb as *mut _ as *mut std::ffi::c_void,
                buf_size,
                &mut bytes_returned,
                std::ptr::null_mut(),
            )
        };

        let last_error = if ok == 0 {
            unsafe { GetLastError() }
        } else {
            0
        };
        // Preserve driver output even on CHECK CONDITION. The returned length
        // may be unchanged from the request; it does not prove wire acceptance.
        tracing::debug!(
            target: "freemkv::scsi",
            ioctl = "SCSI_PASS_THROUGH_DIRECT",
            ioctl_ok = ok != 0,
            win32_error = last_error,
            ioctl_returned_bytes = bytes_returned,
            scsi_status = sptwb.spt.ScsiStatus,
            direction = ?direction,
            requested_bytes = data.len(),
            returned_data_transfer_length = sptwb.spt.DataTransferLength,
            alignment_mask = mask,
            bounced = needs_bounce,
            "Windows SCSI driver response (reported length is not proof of device acceptance)"
        );

        let exec_elapsed_ms = exec_t0.elapsed().as_millis() as u64;
        if ok == 0 {
            // Capture the Win32 error before returning — this hot path used
            // to omit it, collapsing struct-layout bugs, access-denied, and
            // a genuinely wedged drive into the same status-0xFF with no log.
            tracing::warn!(
                target: "freemkv::scsi",
                opcode = cdb.first().copied().unwrap_or(0),
                last_error,
                exec_elapsed_ms,
                "DeviceIoControl(IOCTL_SCSI_PASS_THROUGH_DIRECT) failed"
            );
            // Driver-level failure. Bubble up; in-library handle recovery
            // was removed in 0.13.20 — the kernel mid-layer already escalated
            // by the time DeviceIoControl returned. Caller surfaces to UX.
            return Err(Error::ScsiError {
                opcode: cdb.first().copied().unwrap_or(0),
                status: super::SCSI_STATUS_TRANSPORT_FAILURE,
                sense: None,
            });
        }

        if sptwb.spt.ScsiStatus != 0 {
            // SPTI doesn't surface a written-bytes count separate from
            // SenseInfoLength; pass the full K_SENSE_SIZE and let
            // parse_sense key off byte 0's response code (fixed vs descriptor).
            let parsed =
                super::sense_for_status(sptwb.spt.ScsiStatus, &sptwb.sense, K_SENSE_SIZE as u8);
            self.last_progress =
                parsed.and_then(|_| super::parse_sense_progress(&sptwb.sense, K_SENSE_SIZE as u8));
            return Err(Error::ScsiError {
                opcode: cdb.first().copied().unwrap_or(0),
                status: sptwb.spt.ScsiStatus,
                sense: parsed,
            });
        }

        // Clamp to the caller's buffer length, matching Linux/macOS: a
        // driver that reports DataTransferLength > data.len() must never let
        // callers read past the buffer they handed in.
        let transferred = (sptwb.spt.DataTransferLength as usize).min(transfer_len);

        // If we bounced a FROM-device read, copy the aligned scratch back
        // into the caller's buffer (only the bytes actually transferred).
        if needs_bounce && direction == DataDirection::FromDevice {
            let aligned_ptr = data_ptr; // points inside `self.bounce`
            unsafe {
                std::ptr::copy_nonoverlapping(aligned_ptr, data.as_mut_ptr(), transferred);
            }
        }

        let mut sense = [0u8; 32];
        sense.copy_from_slice(&sptwb.sense);

        Ok(ScsiResult {
            status: sptwb.spt.ScsiStatus,
            bytes_transferred: transferred,
            sense,
        })
    }
}

#[cfg(test)]
#[path = "windows_tests.rs"]
mod tests;
