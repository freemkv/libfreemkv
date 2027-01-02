//! What the FreeBSD backend makes of CAM's answers: the outcome of a command, which drive a node
//! is, and what tells two drives apart. Nothing here asks the system, so its tests run on every
//! platform.

use super::reopen::SeenDrive;
use super::{DriveInfo, is_numbered, printable};
use crate::error::Error;
use std::path::Path;

/// `struct shim_info` in `freebsd_shim.c`: one pass(4) node, as the kernel describes it.
#[repr(C)]
#[derive(Clone)]
pub(super) struct Info {
    /// Number and creation time of the node. A drive that left the bus gets a new node.
    pub(super) node_device: u64,
    pub(super) node_seconds: i64,
    pub(super) node_nanos: i64,
    pub(super) lun: u64,
    pub(super) max_phys: u64,
    pub(super) max_io: u32,
    pub(super) target: u32,
    pub(super) sim_unit: u32,
    pub(super) device_type: u32,
    pub(super) sim_name: [u8; 32],
    pub(super) disk: [u8; 32],
    pub(super) vendor: [u8; 8],
    pub(super) model: [u8; 16],
    pub(super) firmware: [u8; 8],
    pub(super) serial: [u8; 256],
    pub(super) usb_location: [u8; 256],
    pub(super) usb_ids: [u8; 512],
}
const _: () = assert!(size_of::<Info>() == 1176 && std::mem::offset_of!(Info, usb_ids) == 664);

// SCSI peripheral device type 05h: CD, DVD and BD drives.
const TYPE_OPTICAL: u32 = 5;
// The kernel's DFLTPHYS: the limit of a controller that gives none.
const DEFAULT_MAX_IO: u64 = 64 * 1024;

impl Info {
    pub(super) const EMPTY: Self = Self {
        node_device: 0,
        node_seconds: 0,
        node_nanos: 0,
        lun: 0,
        max_phys: 0,
        max_io: 0,
        target: 0,
        sim_unit: 0,
        device_type: 0,
        sim_name: [0; 32],
        disk: [0; 32],
        vendor: [0; 8],
        model: [0; 16],
        firmware: [0; 8],
        serial: [0; 256],
        usb_location: [0; 256],
        usb_ids: [0; 512],
    };

    pub(super) fn is_optical(&self) -> bool {
        self.device_type == TYPE_OPTICAL
    }

    /// The name of its cd(4) instance (`cd0`); empty when it has none.
    pub(super) fn disk(&self) -> String {
        text(&self.disk)
    }

    /// The most bytes one command may carry: pass(4) refuses more.
    pub(super) fn max_transfer(&self) -> usize {
        let limit = match self.max_io {
            0 => DEFAULT_MAX_IO,
            limit => u64::from(limit),
        };
        let limit = match self.max_phys {
            0 => limit.min(DEFAULT_MAX_IO),
            max => limit.min(max),
        };
        usize::try_from(limit).unwrap_or(usize::MAX)
    }

    /// The drive behind `node` (`pass0`), as the reopen after a fault compares it.
    pub(super) fn seen(&self, node: &str) -> SeenDrive {
        let serial = match text(&self.serial) {
            serial if serial.is_empty() => usb_serial(&text(&self.usb_ids)),
            serial => serial,
        };
        SeenDrive {
            node: node.to_string(),
            entry: format!(
                "{}:{}.{:09}",
                self.node_device, self.node_seconds, self.node_nanos
            ),
            place: self.place(),
            vendor: text(&self.vendor),
            model: text(&self.model),
            firmware: text(&self.firmware),
            serial,
        }
    }

    // The port the drive is plugged into. A umass(4) number goes to the next USB drive, so it is
    // no place; without its USB location such a drive has none.
    fn place(&self) -> String {
        let at = match text(&self.sim_name).as_str() {
            "" => return String::new(),
            "umass-sim" => match usb_port(&text(&self.usb_location)) {
                Some(port) => port,
                None => return String::new(),
            },
            controller => format!("{controller}{}", self.sim_unit),
        };
        format!("{at}:{}:{}", self.target, self.lun)
    }

    pub(super) fn drive_info(&self, node: &str) -> DriveInfo {
        let path = format!("/dev/{node}");
        DriveInfo {
            display_name: match self.disk() {
                disk if disk.is_empty() => path.clone(),
                disk => format!("/dev/{disk}"),
            },
            path,
            vendor: text(&self.vendor),
            model: text(&self.model),
            firmware: text(&self.firmware),
        }
    }
}

// A text field: up to its NUL, without padding or control characters.
fn text(field: &[u8]) -> String {
    let end = field.iter().position(|&b| b == 0).unwrap_or(field.len());
    printable(String::from_utf8_lossy(&field[..end]).trim())
}

// The port in a umass(4) `%location`: `bus=0 hubaddr=1 port=4 devaddr=2 interface=0 ...`. The
// device address is left out, as it is another one after the drive was away.
fn usb_port(location: &str) -> Option<String> {
    let field = |name: &str| {
        location
            .split_ascii_whitespace()
            .find_map(|f| f.strip_prefix(name)?.strip_prefix('='))
    };
    let (bus, hub, port) = (field("bus")?, field("hubaddr")?, field("port")?);
    Some(format!("usb:{bus}/{hub}/{port}"))
}

// The serial number in a umass(4) `%pnpinfo`: `... release=0x0100 sernum="ABC 1" intclass=...`.
fn usb_serial(ids: &str) -> String {
    ids.split_once("sernum=\"")
        .and_then(|(_, rest)| rest.split_once('"'))
        .map(|(serial, _)| serial.trim().to_string())
        .unwrap_or_default()
}

/// `struct shim_reply` in `freebsd_shim.c`: how a command ended.
#[repr(C)]
#[derive(Clone, Default)]
pub(super) struct Reply {
    pub(super) cam_status: u32,
    pub(super) resid: i32,
    pub(super) scsi_status: u8,
    pub(super) sense_size: u8,
    pub(super) sense_resid: u8,
    pub(super) sense: [u8; 32],
}
const _: () = assert!(size_of::<Reply>() == 44);

// `cam_status` values of <cam/cam.h>; the shim checks them against the header.
const CAM_STATUS_MASK: u32 = 0x3F;
const CAM_AUTOSNS_VALID: u32 = 0x80;
const CAM_REQ_CMP: u32 = 0x01;
const CAM_BUSY: u32 = 0x05;
const CAM_SCSI_STATUS_ERROR: u32 = 0x0C;
const CAM_REQUEUE_REQ: u32 = 0x1B;
const CAM_REQ_SOFTTIMEOUT: u32 = 0x1F;
const CAM_RESRC_UNAVAIL: u32 = 0x34;
const CAM_SCSI_BUSY: u32 = 0x3F;

#[derive(Debug, PartialEq, Eq)]
pub(super) enum Outcome {
    /// GOOD, with this many bytes moved.
    Done { bytes: usize },
    /// The drive answered with a status; that many bytes of sense data are its own.
    Status { status: u8, sense_len: u8 },
    /// The controller had no room for the command: it was not sent.
    NotSent,
    /// No answer from the drive: a timeout, a reset, a drive that is gone.
    Failed,
}

impl Reply {
    /// What became of a command that asked to move `asked` bytes.
    pub(super) fn outcome(&self, asked: usize) -> Outcome {
        match self.cam_status & CAM_STATUS_MASK {
            CAM_REQ_CMP | CAM_REQ_SOFTTIMEOUT => Outcome::Done {
                bytes: asked.saturating_sub(usize::try_from(self.resid).unwrap_or(0)),
            },
            CAM_SCSI_STATUS_ERROR if self.scsi_status != 0 => Outcome::Status {
                status: self.scsi_status,
                sense_len: self.sense_len(),
            },
            CAM_BUSY | CAM_REQUEUE_REQ | CAM_RESRC_UNAVAIL | CAM_SCSI_BUSY => Outcome::NotSent,
            _ => Outcome::Failed,
        }
    }

    fn sense_len(&self) -> u8 {
        if self.cam_status & CAM_AUTOSNS_VALID == 0 {
            return 0;
        }
        let sent = self.sense_size.saturating_sub(self.sense_resid);
        sent.min(self.sense.len() as u8)
    }

    /// The CAM status by name, for the log.
    pub(super) fn status_name(&self) -> &'static str {
        match self.cam_status & CAM_STATUS_MASK {
            CAM_REQ_CMP => "completed",
            0x02 | 0x03 => "aborted",
            0x04 => "completed with an error",
            CAM_BUSY | CAM_SCSI_BUSY => "busy",
            0x08 => "no such device",
            0x0A => "device does not respond",
            0x0B => "timed out",
            CAM_SCSI_STATUS_ERROR => "SCSI status",
            0x0E => "bus reset",
            0x10 => "no sense data",
            0x12 => "data overrun",
            0x17 => "device reset",
            CAM_REQUEUE_REQ => "to be sent again",
            CAM_RESRC_UNAVAIL => "no resources",
            _ => "other",
        }
    }
}

/// The node `device` names: a bare name is one under /dev, and a link is followed by `resolve`.
pub(super) fn node_path(device: &str, resolve: impl Fn(&str) -> Option<String>) -> String {
    let device = match device.contains('/') {
        true => device.to_string(),
        false => format!("/dev/{device}"),
    };
    match node_name(&device) {
        Some(_) => device,
        None => resolve(&device).unwrap_or(device),
    }
}

/// `passN` or `cdN` from the path of such a node.
pub(super) fn node_name(path: &str) -> Option<&str> {
    let name = path.rsplit('/').next()?;
    (is_numbered(name, "pass") || is_numbered(name, "cd")).then_some(name)
}

/// The cd(4) nodes `disks` that no pass(4) node that could be opened belongs to.
pub(super) fn unclaimed<'a>(disks: &'a [String], claimed: &[String]) -> Vec<&'a String> {
    disks.iter().filter(|d| !claimed.contains(d)).collect()
}

/// A drive of which only the cd(4) node `disk` is known, as its pass(4) node may not be opened.
pub(super) fn unopened_drive(disk: &str) -> DriveInfo {
    let path = format!("/dev/{disk}");
    DriveInfo {
        display_name: path.clone(),
        path,
        vendor: String::new(),
        model: String::new(),
        firmware: String::new(),
    }
}

/// Why no pass(4) node was found for `device`, which `exists` or not: some node was `refused` to
/// this user, and it may be the drive's.
pub(super) fn not_found(device: &Path, exists: bool, refused: bool) -> Error {
    let path = device.display().to_string();
    match exists && refused {
        true => Error::DevicePermission { path },
        false => Error::DeviceNotFound { path },
    }
}

#[cfg(test)]
#[path = "cam_tests.rs"]
mod tests;
