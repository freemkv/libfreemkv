//! The FreeBSD drive code on a virtual CD drive. ctl(4), the CAM Target Layer, plays a CD-ROM
//! drive with an image in it, and CAM attaches pass(4) and cd(4) to it as to any other drive. So
//! this runs the real path: libcam, the pass driver, and a target that checks each command.
//!
//! It is no proof for a real drive: ctl(4) never fails on its own, has no vendor commands, no
//! AACS or CSS, and is not behind a USB bridge.
//!
//! Setting the drive up takes root, so these tests are ignored by default. The FreeBSD CI job
//! runs them as root, and there a drive that does not appear is a failure.
#![cfg(target_os = "freebsd")]

use libfreemkv::error::Error;
use libfreemkv::scsi::{
    self, DataDirection, DiscPresence, DriveInfo, SCSI_READ_10, SCSI_READ_TOC, ScsiTransport,
};
use libfreemkv::{Disc, Drive, Halt, ScanOptions};
use std::os::unix::process::CommandExt;
use std::path::Path;
use std::process::Command;
use std::time::Duration;

mod udf_image;
use udf_image::{SECTOR_SIZE, minimal_udf_sectors, write_iso};

const TIMEOUT_MS: u32 = 10_000;
// Long enough that one command of any size fits in it more than once.
const SECTORS: u32 = 4_000;
const VENDOR: &str = "FREEMKV";
const TEST_UNIT_READY: [u8; 6] = [0; 6];

// Run a command of the base system; what it printed.
fn run(program: &str, args: &[&str]) -> String {
    let out = Command::new(program).args(args).output().unwrap();
    let text = String::from_utf8_lossy(&out.stdout).into_owned();
    let errors = String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "{program} {args:?}: {text}{errors}");
    text
}

fn wait_until(what: &str, mut done: impl FnMut() -> bool) {
    for _ in 0..150 {
        if done() {
            return;
        }
        Halt::new().wait(Duration::from_millis(100)).unwrap();
    }
    panic!("{what}:\n{}", run("camcontrol", &["devlist", "-v"]));
}

fn listed() -> Option<DriveInfo> {
    scsi::list_drives().into_iter().find(|d| d.vendor == VENDOR)
}

/// The virtual drive, and the image in it. Taken apart again when dropped.
struct VirtualDrive {
    image: Vec<u8>,
    _file: tempfile::NamedTempFile,
    lun: String,
    port: String,
}

impl VirtualDrive {
    fn new() -> Self {
        // Behind the small UDF tree every sector is another one, so a misplaced read shows.
        let mut sectors = minimal_udf_sectors();
        for lba in 600..SECTORS {
            let sector = (0..SECTOR_SIZE as u32 / 4).flat_map(|i| {
                let word = lba.wrapping_mul(0x9E37_79B1) ^ i.wrapping_mul(0x85EB_CA6B);
                word.to_le_bytes()
            });
            sectors.insert(lba, sector.collect());
        }
        let file = write_iso(&sectors);
        let image = std::fs::read(file.path()).unwrap();

        run("kldload", &["-n", "ctl"]);
        let path = format!("file={}", file.path().display());
        let vendor = format!("vendor={VENDOR}");
        #[rustfmt::skip]
        let made = run("ctladm", &[
            "create", "-b", "block", "-t", "5", "-S", "VIRT0001", "-o", &path, "-o", &vendor,
        ]);
        let lun = made.lines().find_map(|l| l.trim().strip_prefix("LUN ID:"));
        let lun = lun.unwrap_or_else(|| panic!("no LUN: {made}"));
        let ports = run("ctladm", &["portlist", "-q", "-f", "camsim"]);
        let port = ports.split_whitespace().next();
        let drive = Self {
            image,
            _file: file,
            lun: lun.trim().to_string(),
            port: port
                .unwrap_or_else(|| panic!("no port: {ports}"))
                .to_string(),
        };
        drive.turn("on");
        drive
    }

    // Attach the drive to the system, or take it away like a pulled cable.
    fn turn(&self, state: &str) {
        run("ctladm", &["port", "-o", state, "-p", &self.port]);
        let on = state == "on";
        let what = format!("the virtual drive is not {state}");
        wait_until(&what, || {
            let drive = listed();
            drive.is_some() == on && drive.is_none_or(|d| d.display_name != d.path)
        });
    }

    fn sectors(&self, lba: u32, count: usize) -> &[u8] {
        &self.image[lba as usize * SECTOR_SIZE..][..count * SECTOR_SIZE]
    }
}

impl Drop for VirtualDrive {
    fn drop(&mut self) {
        let off = ["port", "-o", "off", "-p", &self.port];
        let remove = ["remove", "-b", "block", "-l", &self.lun];
        for args in [&off, &remove] {
            let _ = Command::new("ctladm").args(args).status();
        }
    }
}

type Transport = Box<dyn ScsiTransport>;

fn open(path: &str) -> Transport {
    scsi::open(Path::new(path)).unwrap_or_else(|e| panic!("{path}: {e}"))
}

// A command, past the reports of a reset or a new disc that come first.
fn send(
    scsi: &mut Transport,
    cdb: &[u8],
    buf: &mut [u8],
) -> libfreemkv::error::Result<scsi::ScsiResult> {
    let direction = match buf.is_empty() {
        true => DataDirection::None,
        false => DataDirection::FromDevice,
    };
    for _ in 0..8 {
        match scsi.execute(cdb, direction, buf, TIMEOUT_MS) {
            Err(e) if e.scsi_sense().is_some_and(|s| s.is_unit_attention()) => {}
            other => return other,
        }
    }
    panic!("the drive reports a change without end");
}

fn read10(lba: u32, count: u16) -> [u8; 10] {
    let (a, n) = (lba.to_be_bytes(), count.to_be_bytes());
    [SCSI_READ_10, 0, a[0], a[1], a[2], a[3], 0, n[0], n[1], 0]
}

#[test]
#[ignore = "makes a virtual drive, which takes root"]
fn the_disc_is_listed_scanned_and_read_back() {
    let virt = VirtualDrive::new();
    let drive = listed().unwrap();
    assert!(drive.path.starts_with("/dev/pass"), "{drive:?}");
    assert!(drive.display_name.starts_with("/dev/cd"), "{drive:?}");
    let attached = run("camcontrol", &["devlist"]);
    for node in [&drive.path, &drive.display_name] {
        let node = node.trim_start_matches("/dev/");
        assert!(attached.contains(node), "{node} is not in {attached}");
    }

    for path in [&drive.path, &drive.display_name] {
        let id = scsi::inquiry(&mut *open(path)).unwrap();
        assert_eq!((&*id.vendor_id, &id.model), (VENDOR, &drive.model));
        let presence = scsi::disc_presence(Path::new(path)).unwrap();
        assert_eq!(presence, DiscPresence::Present);
        assert_eq!(scsi::drive_info(path).unwrap().path, drive.path);
    }

    let mut drive = Drive::open(Path::new(&drive.display_name)).unwrap();
    drive.wait_ready().unwrap();
    assert_eq!(drive.read_capacity().unwrap(), SECTORS);
    let disc = Disc::scan(&mut drive, &ScanOptions::default()).unwrap();
    assert_eq!(disc.volume_id, "TEST_DISC");
    assert_eq!(disc.capacity_sectors, SECTORS);
    assert!(!disc.encrypted);

    let mut copy = Vec::new();
    while copy.len() < virt.image.len() {
        let lba = (copy.len() / SECTOR_SIZE) as u32;
        let count = (SECTORS - lba).min(512) as u16;
        let mut buf = vec![0u8; usize::from(count) * SECTOR_SIZE];
        let n = drive.read(lba, count, &mut buf, false).unwrap();
        assert_eq!(n, buf.len(), "short read at {lba}");
        copy.append(&mut buf);
    }
    assert!(copy == virt.image, "the copy differs from the image");
}

#[test]
#[ignore = "makes a virtual drive, which takes root"]
fn short_answers_large_reads_and_sense_data_come_through() {
    let virt = VirtualDrive::new();
    let mut scsi = open(&listed().unwrap().path);

    // As much as one command may carry, into a buffer that starts inside a page.
    let most = scsi.max_transfer_bytes() / SECTOR_SIZE;
    assert!(most >= 32, "{most} sectors");
    let mut buf = vec![0u8; most * SECTOR_SIZE + 1];
    let result = send(&mut scsi, &read10(700, most as u16), &mut buf[1..]).unwrap();
    assert_eq!(result.bytes_transferred, most * SECTOR_SIZE);
    assert!(&buf[1..] == virt.sectors(700, most));

    // The header of the TOC and a few descriptors, far less than asked for.
    let mut toc = [0xAAu8; 2048];
    let cdb = [SCSI_READ_TOC, 0, 0, 0, 0, 0, 0, 8, 0, 0];
    let result = send(&mut scsi, &cdb, &mut toc).unwrap();
    let sent = usize::from(u16::from_be_bytes([toc[0], toc[1]])) + 2;
    assert_eq!(result.bytes_transferred, sent);
    assert!(sent < 64, "{sent}");

    // Past the end of the disc: 05/21/00, LBA OUT OF RANGE.
    let mut sector = [0u8; SECTOR_SIZE];
    let error = send(&mut scsi, &read10(SECTORS, 1), &mut sector).unwrap_err();
    let sense = *error.scsi_sense().unwrap();
    assert_eq!((sense.sense_key, sense.asc, sense.ascq), (5, 0x21, 0));
    // The drive said so itself, so it still works without being opened again.
    send(&mut scsi, &read10(700, 1), &mut sector).unwrap();
    assert!(sector == *virt.sectors(700, 1));

    let error = scsi.execute(&[0; 17], DataDirection::None, &mut [], TIMEOUT_MS);
    assert!(matches!(error, Err(Error::InvalidCdbLength { .. })));
}

#[test]
#[ignore = "makes a virtual drive, which takes root"]
fn a_drive_that_was_away_is_found_again() {
    let virt = VirtualDrive::new();
    let mut scsi = open(&listed().unwrap().path);
    let mut sector = [0u8; SECTOR_SIZE];
    send(&mut scsi, &read10(700, 1), &mut sector).unwrap();

    virt.turn("off");
    send(&mut scsi, &read10(700, 1), &mut sector).unwrap_err();
    let error = scsi.prepare(200, Some(&Halt::new())).unwrap_err();
    assert!(matches!(error, Error::DeviceNotFound { .. }), "{error:?}");
    let stopped = Halt::new();
    stopped.cancel();
    let error = scsi.prepare(TIMEOUT_MS, Some(&stopped)).unwrap_err();
    assert!(matches!(error, Error::Halted), "{error:?}");

    virt.turn("on");
    comes_back_once(&mut scsi);
    send(&mut scsi, &read10(701, 1), &mut sector).unwrap();
    assert!(sector == *virt.sectors(701, 1));

    // Away and back between two commands, under the same names: nobody saw it missing. The
    // next command fails, never succeeds as if the drive still had its setup.
    virt.turn("off");
    virt.turn("on");
    scsi.execute(
        &read10(702, 1),
        DataDirection::FromDevice,
        &mut sector,
        TIMEOUT_MS,
    )
    .unwrap_err();
    comes_back_once(&mut scsi);
    send(&mut scsi, &read10(702, 1), &mut sector).unwrap();
    assert!(sector == *virt.sectors(702, 1));
}

// `prepare` says once that the drive was away, whoever took the drive's own report: a `Drive`
// sets its unlock and bus key up again on that. Then the drive is ready.
fn comes_back_once(scsi: &mut Transport) {
    let error = scsi.prepare(TIMEOUT_MS, Some(&Halt::new())).unwrap_err();
    let sense = *error.scsi_sense().unwrap();
    assert_eq!((sense.sense_key, sense.asc, sense.ascq), (6, 0x29, 0));
    scsi.prepare(TIMEOUT_MS, Some(&Halt::new())).unwrap();
}

#[test]
#[ignore = "makes a virtual drive, which takes root"]
fn a_locked_tray_is_unlocked_when_the_transport_ends() {
    let _virt = VirtualDrive::new();
    let path = listed().unwrap().path;
    let eject = [0x1B, 0, 0, 0, 0b10, 0];
    let prevent = [0x1E, 0, 0, 0, 1, 0];

    let mut holder = open(&path);
    send(&mut holder, &TEST_UNIT_READY, &mut []).unwrap();
    send(&mut holder, &prevent, &mut []).unwrap();
    // 05/53/02, MEDIUM REMOVAL PREVENTED.
    let mut other = open(&path);
    let error = send(&mut other, &eject, &mut []).unwrap_err();
    assert_eq!(error.scsi_sense().unwrap().asc, 0x53, "{error:?}");

    drop(holder);
    send(&mut other, &eject, &mut []).unwrap();
    let presence = scsi::disc_presence(Path::new(&path)).unwrap();
    assert_eq!(presence, DiscPresence::Absent);
}

#[test]
#[ignore = "makes a virtual drive, which takes root"]
fn a_normal_user_is_told_that_the_drive_may_not_be_opened() {
    const CHILD: &str = "FREEMKV_TEST_AS_NOBODY";
    if let Ok(disk) = std::env::var(CHILD) {
        let drives = scsi::list_drives();
        assert!(drives.iter().any(|d| d.path == disk), "{drives:?}");
        let error = scsi::open(Path::new(&disk)).err();
        assert!(
            matches!(&error, Some(Error::DevicePermission { path }) if *path == disk),
            "{error:?}"
        );
        return;
    }
    let _virt = VirtualDrive::new();
    let name = "a_normal_user_is_told_that_the_drive_may_not_be_opened";
    let out = Command::new(std::env::current_exe().unwrap())
        .args(["--ignored", "--exact", name])
        .env(CHILD, listed().unwrap().display_name)
        .uid(65534)
        .gid(65534)
        .output()
        .unwrap();
    let text = String::from_utf8_lossy(&out.stdout);
    assert!(
        out.status.success() && text.contains("1 passed"),
        "{text}{}",
        String::from_utf8_lossy(&out.stderr)
    );
}
