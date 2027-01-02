//! What sysfs tells of a drive, over a made-up tree laid out as the kernel's.

use super::*;
use std::os::fd::AsRawFd;
use std::os::unix::fs::symlink;

// A drive below `bus` (the sysfs path of its host adapter's parent) with one node.
struct Fake<'a> {
    node: &'a str,
    bus: &'a str,
    host: u32,
    serial: Option<&'a str>,
}

// Lays `drives` out under `sys`: the device directories, the class links and the links by
// device number (sgN is char 21:N, srN is block 11:N).
fn lay_sysfs(sys: &Path, drives: &[Fake<'_>]) {
    for d in drives {
        let h = d.host;
        let bus = sys.join("devices").join(d.bus);
        let device = bus.join(format!("host{h}/target{h}:0:0/{h}:0:0:0"));
        let (class, kind, major) = if d.node.starts_with("sr") {
            ("block", "block", 11)
        } else {
            ("scsi_generic", "char", 21)
        };
        let node = device.join(class).join(d.node);
        std::fs::create_dir_all(&node).unwrap();
        let text = [
            ("type", "5\n"),
            ("vendor", "HL-DT-ST\n"),
            ("model", "BD-RE BU40N     \n"),
            ("rev", "1.03\n"),
        ];
        for (file, contents) in text {
            std::fs::write(device.join(file), contents).unwrap();
        }
        // The bus path ends in the USB interface; its parent is the USB device.
        let usb = bus.parent().unwrap();
        std::fs::write(usb.join("idVendor"), "13fd\n").unwrap();
        if let Some(serial) = d.serial {
            std::fs::write(usb.join("serial"), format!("{serial}\n")).unwrap();
        }
        // The hub above it, as a root hub does, has both a vendor and a serial number.
        let hub = usb.parent().unwrap();
        std::fs::write(hub.join("idVendor"), "1d6b\n").unwrap();
        std::fs::write(hub.join("serial"), "0000:00:14.0\n").unwrap();
        symlink(&device, node.join("device")).unwrap();
        let number = format!("{major}:{}", node_number(d.node));
        for (dir, name) in [
            (sys.join("class").join(class), d.node),
            (sys.join("dev").join(kind), number.as_str()),
        ] {
            std::fs::create_dir_all(&dir).unwrap();
            symlink(&node, dir.join(name)).unwrap();
        }
    }
}

const PORT_1: &str = "pci0000:00/0000:00:14.0/usb1/1-2/1-2:1.0";
const PORT_2: &str = "pci0000:00/0000:00:14.0/usb1/1-3/1-3:1.0";

fn one_drive(node: &str, bus: &str, host: u32, serial: Option<&str>) -> SeenDrive {
    let sys = tempfile::tempdir().unwrap();
    let fake = Fake {
        node,
        bus,
        host,
        serial,
    };
    lay_sysfs(sys.path(), &[fake]);
    let mut seen = present_drives(sys.path()).expect("sysfs");
    assert_eq!(seen.len(), 1, "{seen:?}");
    let mut seen = seen.remove(0);
    // The tree's own place on this machine is no part of the port.
    let root = std::fs::canonicalize(sys.path()).unwrap();
    seen.place = seen.place.replace(root.to_str().unwrap(), "");
    seen
}

#[test]
fn a_drive_is_described_from_sysfs() {
    let seen = one_drive("sg3", PORT_1, 6, Some("0123456789"));
    assert_eq!(seen.node, "sg3");
    assert_eq!(seen.place, format!("/devices/{PORT_1}/0:0:0"));
    assert_eq!(seen.vendor, "HL-DT-ST");
    assert_eq!(seen.model, "BD-RE BU40N");
    assert_eq!(seen.firmware, "1.03");
    assert_eq!(seen.serial, "0123456789");
    assert_ne!(seen.entry, "", "what the kernel calls this attachment");
}

// A drive back on its port gets new host and node numbers and keeps its place; another port
// is another place, whatever the numbers.
#[test]
fn the_place_is_the_port_not_a_number_the_kernel_reuses() {
    let before = one_drive("sg1", PORT_1, 4, None);
    let back = one_drive("sg7", PORT_1, 9, None);
    let twin = one_drive("sg1", PORT_2, 4, None);
    assert_eq!(before.place, back.place);
    assert_ne!(before.place, twin.place);
    assert_eq!(before.serial, "");
}

// The number the kernel read from the drive itself is preferred to the bridge's.
#[test]
fn the_drive_s_own_serial_is_preferred() {
    let sys = tempfile::tempdir().unwrap();
    let fake = Fake {
        node: "sg1",
        bus: PORT_1,
        host: 4,
        serial: Some("BRIDGE"),
    };
    lay_sysfs(sys.path(), &[fake]);
    let device = sys.path().join("class/scsi_generic/sg1/device");
    std::fs::write(device.join("vpd_pg80"), b"\x05\x80\x00\x08 KZ12345").unwrap();
    let serial = || present_drives(sys.path()).expect("sysfs").remove(0).serial;
    assert_eq!(serial(), "KZ12345");
    // A page without text is no number.
    std::fs::write(device.join("vpd_pg80"), b"\x05\x80\x00\x02  ").unwrap();
    assert_eq!(serial(), "BRIDGE");
}

// The drive behind an open handle is found by device number, and is the listed one.
#[test]
fn a_device_number_leads_to_the_listed_drive() {
    let sys = tempfile::tempdir().unwrap();
    let fakes = [
        Fake {
            node: "sg1",
            bus: PORT_1,
            host: 4,
            serial: None,
        },
        Fake {
            node: "sr0",
            bus: PORT_2,
            host: 5,
            serial: None,
        },
    ];
    lay_sysfs(sys.path(), &fakes);
    let listed = present_drives(sys.path()).expect("sysfs");
    assert_eq!(listed.len(), 2, "{listed:?}");
    let sg1 = drive_behind((false, libc::makedev(21, 1)), sys.path());
    assert_eq!(sg1.as_ref(), Some(&listed[0]));
    let sr0 = drive_behind((true, libc::makedev(11, 0)), sys.path());
    assert_eq!(sr0.as_ref(), Some(&listed[1]));
    assert_eq!(
        drive_behind((false, libc::makedev(21, 2)), sys.path()),
        None
    );
}

// A block node is its drive's by device number, whatever name a container gave it.
#[test]
fn a_block_node_of_another_drive_is_told_apart() {
    let sys = tempfile::tempdir().unwrap();
    for (number, drive) in [("char/21:1", "a"), ("block/11:0", "a"), ("block/11:1", "b")] {
        let (node, drive) = (sys.path().join("dev").join(number), sys.path().join(drive));
        std::fs::create_dir_all(&node).unwrap();
        std::fs::create_dir_all(&drive).unwrap();
        symlink(drive, node.join("device")).unwrap();
    }
    let sg1 = (false, libc::makedev(21, 1));
    let sr = |n| (true, libc::makedev(11, n));
    assert!(same_drive(sg1, sr(0), sys.path()));
    assert!(!same_drive(sg1, sr(1), sys.path()));
    assert!(same_drive(sg1, sr(2), sys.path()), "not known to sysfs");
}

// Without sysfs nothing is known of any drive, which is not the same as no drive.
#[test]
fn no_sysfs_is_no_list() {
    let sys = tempfile::tempdir().unwrap();
    assert_eq!(present_drives(sys.path()), None);
    std::fs::create_dir_all(sys.path().join("class/scsi_generic")).unwrap();
    assert_eq!(present_drives(sys.path()), Some(Vec::new()));
}

#[test]
fn a_handle_and_a_node_name_their_device() {
    let null = std::fs::File::open("/dev/null").unwrap();
    let zero = std::fs::File::open("/dev/zero").unwrap();
    let of_null = device_of(null.as_raw_fd());
    assert!(of_null.is_some());
    assert_eq!(of_null, device_at(Path::new("/dev/null")));
    assert_ne!(of_null, device_of(zero.as_raw_fd()));
    // No device at all: a regular file, a directory, a closed handle, a missing node.
    let file = tempfile::NamedTempFile::new().unwrap();
    assert_eq!(device_of(file.as_file().as_raw_fd()), None);
    assert_eq!(device_at(file.path()), None);
    assert_eq!(device_at(Path::new("/")), None);
    assert_eq!(device_of(-1), None);
    assert_eq!(device_at(Path::new("/dev/freemkv-no-such-node")), None);
}

// Only the errnos of a detached or reset device give the handle up: a refused or interrupted
// command must not.
#[test]
fn only_a_lost_device_ends_the_handle() {
    for errno in [libc::ENODEV, libc::ENXIO, libc::EIO] {
        assert!(device_is_gone(errno), "{errno}");
    }
    for errno in [
        0,
        libc::EINTR,
        libc::EINVAL,
        libc::ENOTTY,
        libc::EPERM,
        libc::EACCES,
        libc::ENOMEM,
        libc::EBUSY,
        libc::EAGAIN,
    ] {
        assert!(!device_is_gone(errno), "{errno}");
    }
}
