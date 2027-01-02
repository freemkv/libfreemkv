use super::*;
use crate::Halt;
use crate::scsi::ScsiSense;
use crate::test_util::FakeTransport;
use aacs::login::{DataDirection as Way, ScsiTransport as Login};

#[test]
fn a_login_can_tell_a_refusal_from_a_dead_bus() {
    let sense = ScsiSense {
        sense_key: 5,
        asc: 0x6F,
        ascq: 3,
    };
    let refused = Error::ScsiError {
        opcode: 0x28,
        status: 2,
        sense: Some(sense),
    };
    let (status, sense) = why_failed(&[0x28], &refused);
    let sense = sense.expect("sense");
    assert_eq!((status, sense[2], sense[12], sense[13]), (2, 5, 0x6F, 3));
    let path = String::new;
    let not_allowed = Error::DevicePermission { path: path() };
    assert_eq!(why_failed(&[], &not_allowed), (2, None));
    let gone = Error::DeviceNotFound { path: path() };
    for dead in [gone, Error::transport(0x28), Error::Halted] {
        assert_eq!(why_failed(&[], &dead), (0xFF, None));
    }
}

// REPORT KEY: the request for a grant, or the one that gives the grant 0 back.
fn report_key(format: u8) -> [u8; 12] {
    [
        crate::scsi::SCSI_REPORT_KEY,
        0,
        0,
        0,
        0,
        0,
        0,
        2,
        0,
        8,
        format,
        0,
    ]
}

fn asks(drive: &mut dyn Login) -> bool {
    let sent = drive.execute(&report_key(0), Way::FromDevice, &mut [0; 8], 1_000);
    sent.is_ok()
}

fn gives_back(drive: &mut dyn Login) -> bool {
    let sent = drive.execute_cleanup(&report_key(0x3F), Way::FromDevice, &mut [0; 8], 1_000);
    sent.is_ok()
}

// The grant of a drive is given back after a stop too, and nothing else is sent.
#[test]
fn a_stop_ends_a_login_but_for_its_clean_up() {
    let halt = Halt::new();
    let (fake, seen) = FakeTransport::new();
    let mut drive = Drive::from_transport_with(Box::new(fake), &halt);
    assert!(asks(&mut drive));
    assert!(Login::pause(&mut drive, Duration::ZERO).is_ok());
    halt.cancel();
    assert!(!asks(&mut drive));
    assert!(Login::pause(&mut drive, Duration::ZERO).is_err());
    assert!(gives_back(&mut drive));
    let keys = seen.cdbs().into_iter().filter(|cdb| cdb[0] == 0xA4);
    assert_eq!(keys.map(|cdb| cdb[10]).collect::<Vec<_>>(), [0, 0x3F]);
}

#[test]
fn a_device_alone_takes_a_login() {
    let (fake, seen) = FakeTransport::new();
    let mut device: Device = Box::new(fake);
    assert!(asks(&mut device) && gives_back(&mut device));
    assert_eq!(seen.cdbs().len(), 2);
}
