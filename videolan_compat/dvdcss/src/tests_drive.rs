//! A disc in a drive that keeps scrambled blocks to itself until somebody logs in.

use super::tests::{TITLE_A, TITLE_B, TITLE_CLEAR, error, image, part, read};
use super::*;
use ::drive::test_util::{FakeHandle, FakeMode, FakeTransport};
use ::drive::{Drive, scsi};
use css::login::test_util::DvdDrive;
use css::login::{self, ScsiTransport as _};

// The drive of `css` as one of the crate `drive`.
struct Wire(DvdDrive);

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
        let r = self.0.execute(cdb, way, data, timeout_ms);
        let r = r.expect("this drive always answers");
        if r.status != 0 {
            return Err(::drive::Error::ScsiError {
                opcode: cdb[0],
                status: r.status,
                sense: Some(scsi::ScsiSense {
                    sense_key: r.sense[2],
                    asc: r.sense[12],
                    ascq: r.sense[13],
                }),
            });
        }
        Ok(scsi::ScsiResult {
            status: r.status,
            bytes_transferred: r.bytes_transferred,
            sense: r.sense,
        })
    }
}

// Opens `drive` by the empty path, with what `set` changes in its answers.
fn open_drive(
    drive: DvdDrive,
    set: impl FnOnce(FakeTransport) -> FakeTransport,
) -> (*mut Dvdcss, FakeHandle) {
    let (fake, seen) = FakeTransport::new();
    let fake = set(fake.with_inner(Box::new(Wire(drive))));
    let drive = Drive::from_transport(Box::new(fake));
    crate::drive::TEST_DRIVE.set(Some(drive));
    (unsafe { dvdcss_open(c"".as_ptr()) }, seen)
}

fn is_read(cdb: &[u8]) -> bool {
    cdb[0] == scsi::SCSI_READ_10
}

fn is_send_key(cdb: &[u8]) -> bool {
    cdb[0] == scsi::SCSI_SEND_KEY
}

#[test]
fn a_disc_in_a_drive_is_read_after_a_login() {
    let (wire, plain) = image();
    let (disc, seen) = open_drive(DvdDrive::new(wire.clone()), |fake| fake);
    assert!(!disc.is_null());
    assert_eq!(unsafe { dvdcss_is_scrambled(disc) }, 1);
    assert_eq!(unsafe { dvdcss_get_encryption_type(disc) }, 1);
    for (title, flag) in [
        (TITLE_A, SEEK_KEY),
        (TITLE_B, SEEK_MPEG),
        (TITLE_CLEAR, SEEK_KEY),
    ] {
        assert_eq!(unsafe { dvdcss_seek(disc, title, flag) }, title);
        let (got, buf) = read(disc, 7, READ_DECRYPT);
        assert_eq!(got, 7);
        assert!(buf == part(&plain, title, 7), "title at {title}");
    }
    unsafe { dvdcss_seek(disc, TITLE_A, 0) };
    assert!(read(disc, 7, 0).1 == part(&wire, TITLE_A, 7));
    // Over the end of the disc, which has 40 blocks.
    unsafe { dvdcss_seek(disc, 36, 0) };
    let mut buf = vec![0xEE; 8 * BLOCK];
    let mut one = IoVec {
        base: buf.as_mut_ptr().cast(),
        len: buf.len(),
    };
    let list = (&raw mut one).cast();
    assert_eq!(unsafe { dvdcss_readv(disc, list, 1, 0) }, 4);
    assert!(buf[..4 * BLOCK] == *part(&wire, 36, 4));
    assert_eq!(read(disc, 1, 0).0, 0);
    assert_eq!(error(disc), "no error");
    assert_eq!(unsafe { dvdcss_close(disc) }, 0);
    assert_eq!(seen.live_handles(), 0);
}

#[test]
fn a_disc_that_says_it_is_not_scrambled_needs_no_key() {
    let (wire, _) = image();
    let mut drive = DvdDrive::new(wire.clone());
    drive.protection = Some(0);
    let (disc, seen) = open_drive(drive, |fake| fake);
    assert_eq!(unsafe { dvdcss_is_scrambled(disc) }, 0);
    assert_eq!(unsafe { dvdcss_get_encryption_type(disc) }, 0);
    let to = unsafe { dvdcss_seek(disc, TITLE_CLEAR, SEEK_KEY) };
    assert_eq!(to, TITLE_CLEAR);
    assert_eq!(seen.count(is_read), 0, "no key was looked for");
    assert!(read(disc, 7, READ_DECRYPT).1 == part(&wire, TITLE_CLEAR, 7));
    // It may be wrong, so the login was done all the same.
    assert!(seen.count(is_send_key) > 0);
    unsafe { dvdcss_seek(disc, TITLE_A, 0) };
    assert!(read(disc, 7, 0).1 == part(&wire, TITLE_A, 7));
    unsafe { dvdcss_close(disc) };
}

#[test]
fn a_drive_without_a_region_is_named_as_an_error() {
    const TEXT: &str = "the drive has no region set and may refuse to read this disc";
    // Byte 4 starts with 01 for a region that is set; byte 6 is 0 for a drive that needs none.
    for (region, protection, want) in [
        ([0, 6, 0, 0, 0x25, 0xFF, 1, 0], 1, TEXT),
        ([0, 6, 0, 0, 0x25, 0xFF, 1, 0], 0, "no error"),
        ([0, 6, 0, 0, 0x65, 0xFE, 1, 0], 1, "no error"),
        ([0, 6, 0, 0, 0x00, 0x00, 0, 0], 1, "no error"),
    ] {
        let mut drive = DvdDrive::new(image().0);
        (drive.region, drive.protection) = (Some(region), Some(protection));
        let (disc, _) = open_drive(drive, |fake| fake);
        assert_eq!(error(disc), want);
        unsafe { dvdcss_close(disc) };
    }
}

// As with libdvdcss it opens, and what is not scrambled can be read.
#[test]
fn a_drive_that_refuses_the_login_still_opens() {
    let (wire, _) = image();
    for (told, kind) in [(None, 0), (Some(2), 2)] {
        let mut drive = DvdDrive::new(wire.clone());
        (drive.protection, drive.refuse) = (told, true);
        let (disc, _) = open_drive(drive, |fake| fake);
        assert!(!disc.is_null());
        assert_eq!(unsafe { dvdcss_is_scrambled(disc) }, 1);
        assert_eq!(unsafe { dvdcss_get_encryption_type(disc) }, kind);
        unsafe { dvdcss_seek(disc, TITLE_CLEAR, 0) };
        assert!(read(disc, 7, 0).1 == part(&wire, TITLE_CLEAR, 7));
        unsafe { dvdcss_seek(disc, TITLE_A, 0) };
        assert_eq!(read(disc, 7, 0).0, -1);
        assert_eq!(error(disc), "read error");
        unsafe { dvdcss_close(disc) };
    }
}

#[test]
fn a_bad_block_ends_a_read_before_it() {
    let (wire, _) = image();
    let bad = FakeMode::Sense {
        sense: scsi::ScsiSense {
            sense_key: scsi::SENSE_KEY_MEDIUM_ERROR,
            asc: 0x11,
            ascq: 0,
        },
        progress: None,
    };
    // A command names its first block in byte 5 and their number in byte 8, on a disc this small.
    let with_13 = |cdb: &[u8]| is_read(cdb) && (cdb[5]..cdb[5] + cdb[8]).contains(&13);
    let (disc, _) = open_drive(DvdDrive::new(wire.clone()), |fake| fake.rule(with_13, bad));
    let (got, buf) = read(disc, 30, 0);
    assert_eq!(got, 13);
    assert!(buf[..13 * BLOCK] == *part(&wire, 0, 13));
    assert_eq!(read(disc, 5, 0).0, -1);
    assert_eq!(unsafe { dvdcss_seek(disc, 14, 0) }, 14);
    assert!(read(disc, 5, 0).1 == part(&wire, 14, 5));
    unsafe { dvdcss_close(disc) };
}

#[test]
fn a_drive_that_gives_no_answer_is_not_asked_again() {
    let (wire, _) = image();
    let (disc, seen) = open_drive(DvdDrive::new(wire.clone()), |fake| {
        fake.rule(is_read, FakeMode::Fault)
    });
    assert_eq!(read(disc, 30, 0).0, -1);
    assert_eq!(seen.count(is_read), 1);
    unsafe { dvdcss_close(disc) };
    let (disc, _) = open_drive(DvdDrive::new(wire), |fake| {
        fake.rule(is_send_key, FakeMode::Fault)
    });
    assert!(disc.is_null());
}

#[test]
fn without_a_drive_the_empty_path_is_an_error() {
    assert!(unsafe { dvdcss_open(c"".as_ptr()) }.is_null());
}

// It is no drive, and libdvdcss opens what the system opens.
#[cfg(unix)]
#[test]
fn another_device_is_read_as_a_file() {
    let disc = unsafe { dvdcss_open(c"/dev/null".as_ptr()) };
    assert!(!disc.is_null());
    assert_eq!(unsafe { dvdcss_is_scrambled(disc) }, 1);
    assert_eq!(read(disc, 1, 0).0, 0);
    unsafe { dvdcss_close(disc) };
}
