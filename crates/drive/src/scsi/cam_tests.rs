use super::*;
use crate::scsi::reopen::ReopenTarget;

fn field<const N: usize>(text: &str) -> [u8; N] {
    let mut out = [0u8; N];
    out[..text.len()].copy_from_slice(text.as_bytes());
    out
}

const LOCATION: &str =
    "bus=0 hubaddr=1 port=4 devaddr=7 interface=0 ugen=ugen0.7 handle=\\_SB_.PCI0";
const IDS: &str = "vendor=0x13fd product=0x0840 devclass=0x00 devsubclass=0x00 devproto=0x00 \
                   sernum=\"ABC 12\" release=0x0114 mode=host intclass=0x08 intsubclass=0x02";

fn usb_drive() -> Info {
    Info {
        node_device: 120,
        node_seconds: 1_700_000_000,
        node_nanos: 5,
        max_phys: 1 << 20,
        max_io: 128 * 1024,
        device_type: 5,
        sim_name: field("umass-sim"),
        disk: field("cd0"),
        vendor: field("HL-DT-ST"),
        model: field("BD-RE BU40N     "),
        firmware: field("1.04"),
        usb_location: field(LOCATION),
        usb_ids: field(IDS),
        ..Info::EMPTY
    }
}

fn sata_drive() -> Info {
    Info {
        node_device: 99,
        target: 0,
        sim_name: field("ahcich"),
        sim_unit: 2,
        serial: field("  SATA1 "),
        usb_location: [0; 256],
        usb_ids: [0; 512],
        ..usb_drive()
    }
}

fn reply(cam_status: u32, scsi_status: u8) -> Reply {
    Reply {
        cam_status,
        scsi_status,
        sense_size: 252,
        ..Reply::default()
    }
}

#[test]
fn a_completed_command_moved_what_was_asked_less_the_residual() {
    let done = |resid, asked| {
        let reply = Reply {
            resid,
            ..reply(0x01, 0)
        };
        reply.outcome(asked)
    };
    assert_eq!(done(0, 2048), Outcome::Done { bytes: 2048 });
    assert_eq!(done(2012, 2048), Outcome::Done { bytes: 36 });
    // More than asked for, and less than nothing: no controller is trusted with either.
    assert_eq!(done(4096, 2048), Outcome::Done { bytes: 0 });
    assert_eq!(done(-512, 2048), Outcome::Done { bytes: 2048 });
    // With its flag bits, and past the soft time limit.
    assert_eq!(reply(0x4000_0001, 0).outcome(8), Outcome::Done { bytes: 8 });
    assert_eq!(reply(0x1F, 0).outcome(8), Outcome::Done { bytes: 8 });
}

#[test]
fn a_status_has_only_the_sense_data_that_came_with_it() {
    let status = |flags: u32, sense_size, sense_resid| {
        let reply = Reply {
            sense_size,
            sense_resid,
            ..reply(0x0C | flags, 0x02)
        };
        match reply.outcome(2048) {
            Outcome::Status { status, sense_len } => (status, sense_len),
            other => panic!("{other:?}"),
        }
    };
    assert_eq!(status(0x80, 252, 234), (0x02, 18));
    assert_eq!(status(0x80, 252, 0), (0x02, 32));
    assert_eq!(status(0x80, 18, 20), (0x02, 0));
    // CAM_AUTOSNS_VALID is clear: the buffer holds nothing of the drive's.
    assert_eq!(status(0, 252, 234), (0x02, 0));
    // BUSY is an answer too.
    let busy = reply(0x0C, 0x08).outcome(0);
    let want = Outcome::Status {
        status: 0x08,
        sense_len: 0,
    };
    assert_eq!(busy, want);
}

#[test]
fn a_command_without_an_answer_is_told_from_one_not_sent() {
    for status in [0x05, 0x1B, 0x34, 0x3F] {
        assert_eq!(
            reply(status, 0).outcome(0),
            Outcome::NotSent,
            "{status:#04x}"
        );
    }
    // In progress, aborted, bus error, no device, selection and command timeout, reset, no sense
    // data, overrun, device reset, lost nexus, and a status error without a status.
    for status in [
        0x00, 0x02, 0x04, 0x06, 0x08, 0x0A, 0x0B, 0x0C, 0x0E, 0x10, 0x12, 0x17, 0x1D, 0x20,
    ] {
        assert_eq!(
            reply(status, 0).outcome(0),
            Outcome::Failed,
            "{status:#04x}"
        );
    }
    assert_eq!(reply(0x4B, 0).status_name(), "timed out");
    assert_eq!(reply(0x08, 0).status_name(), "no such device");
}

#[test]
fn one_command_carries_no_more_than_the_driver_lets_through() {
    let limit = |max_io, max_phys| {
        let info = Info {
            max_io,
            max_phys,
            ..Info::EMPTY
        };
        info.max_transfer()
    };
    assert_eq!(limit(128 * 1024, 1 << 20), 128 * 1024);
    assert_eq!(limit(8 << 20, 1 << 20), 1 << 20);
    // A controller that gives no limit has the kernel's default one.
    assert_eq!(limit(0, 1 << 20), 64 * 1024);
    assert_eq!(limit(128 * 1024, 0), 64 * 1024);
}

#[test]
fn a_node_is_found_by_name_path_or_link() {
    let link = |_: &str| Some("/dev/cd1".to_string());
    let none = |_: &str| None;
    assert_eq!(node_path("cd0", none), "/dev/cd0");
    assert_eq!(node_path("pass3", none), "/dev/pass3");
    assert_eq!(node_path("/dev/pass3", link), "/dev/pass3");
    assert_eq!(node_path("/dev/cdrom", link), "/dev/cd1");
    assert_eq!(node_path("/dev/cdrom", none), "/dev/cdrom");

    assert_eq!(node_name("/dev/cd12"), Some("cd12"));
    assert_eq!(node_name("/dev/pass0"), Some("pass0"));
    for other in [
        "/dev/ada0",
        "/dev/cd",
        "/dev/cd0a",
        "/dev/xpt0",
        "/dev/",
        "",
    ] {
        assert_eq!(node_name(other), None, "{other}");
    }
}

#[test]
fn a_drive_is_listed_by_its_pass_node_and_shown_by_its_cd_name() {
    let drive = usb_drive().drive_info("pass2");
    assert_eq!(drive.path, "/dev/pass2");
    assert_eq!(drive.display_name, "/dev/cd0");
    assert_eq!(drive.vendor, "HL-DT-ST");
    assert_eq!(drive.model, "BD-RE BU40N");
    assert_eq!(drive.firmware, "1.04");

    let unnamed = Info {
        disk: [0; 32],
        model: field("BAD\x1b[31m"),
        ..usb_drive()
    };
    let unnamed = unnamed.drive_info("pass2");
    assert_eq!(unnamed.display_name, "/dev/pass2");
    assert_eq!(unnamed.model, "BAD?[31m");

    assert!(usb_drive().is_optical());
    assert!(!Info::EMPTY.is_optical());
}

#[test]
fn a_drive_that_may_not_be_opened_is_still_listed() {
    let disks = ["cd0".to_string(), "cd1".to_string()];
    let claimed = [usb_drive().disk(), String::new()];
    assert_eq!(unclaimed(&disks, &claimed), ["cd1"]);
    let drive = unopened_drive("cd1");
    assert_eq!((&*drive.path, drive.name()), ("/dev/cd1", "/dev/cd1"));
    assert_eq!(drive.model, "");
}

#[test]
fn a_refused_node_is_a_permission_error_only_for_a_drive_that_is_there() {
    let path = Path::new("/dev/cd0");
    let code = |exists, refused| not_found(path, exists, refused);
    assert!(matches!(code(true, true), Error::DevicePermission { path } if path == "/dev/cd0"));
    assert!(matches!(code(true, false), Error::DeviceNotFound { .. }));
    assert!(matches!(code(false, true), Error::DeviceNotFound { .. }));
}

#[test]
fn a_usb_drive_is_placed_by_its_port_and_named_by_its_usb_serial() {
    let seen = usb_drive().seen("pass2");
    assert_eq!(seen.node, "pass2");
    assert_eq!(seen.entry, "120:1700000000.000000005");
    assert_eq!(seen.place, "usb:0/1/4:0:0");
    assert_eq!(seen.serial, "ABC 12");

    let seen = sata_drive().seen("pass0");
    assert_eq!(seen.place, "ahcich2:0:0");
    assert_eq!(seen.serial, "SATA1");

    // A umass number goes to the next USB drive, so alone it is no place.
    let unknown = Info {
        usb_location: field("bus=0 hubaddr=1"),
        usb_ids: field("vendor=0x13fd sernum=\"\" release=0x0114"),
        ..usb_drive()
    };
    assert_eq!(unknown.seen("pass2").place, "");
    assert_eq!(unknown.seen("pass2").serial, "");
}

#[test]
fn a_drive_that_was_away_is_found_under_its_new_node() {
    let (usb, sata) = (usb_drive().seen("pass2"), sata_drive().seen("pass0"));
    let mut target = ReopenTarget::new(usb.clone(), &[usb, sata.clone()]);
    assert_eq!(target.find(std::slice::from_ref(&sata)), None);

    let back = Info {
        node_device: 130,
        usb_location: field(&LOCATION.replace("devaddr=7", "devaddr=9")),
        ..usb_drive()
    };
    let back = back.seen("pass3");
    assert_eq!(target.find(&[sata, back.clone()]), Some(back.clone()));
    assert!(target.came_back(&back));
}
