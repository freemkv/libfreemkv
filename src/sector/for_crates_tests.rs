//! What each way a read fails costs a mount. A wrong row changes how long a damaged disc takes,
//! or ends the scan of a good one.

use crate::error::Error;
use crate::scsi::{SCSI_STATUS_TRANSPORT_FAILURE, ScsiSense};
use crate::udf::fixture::{
    FaultyDisc, MemDisc, PART_START, dir, failed_read_call, file, timed_out, unplugged, volume,
};
use crate::udf::read_filesystem_sized;

#[derive(Debug, PartialEq)]
enum Cost {
    /// Only the sector: some 60 of them end the walk.
    Sector,
    /// Only the sector, but 8 end the walk, as each may have been a long timeout.
    NoAnswer,
    /// The folder walk, but another anchor is tried.
    Walk,
    /// All reading.
    Everything,
}

const SECTORS: u32 = 5_000;
const ENTRIES: u32 = 100;

// 20 files, and a second anchor in the last sector.
fn disc() -> MemDisc {
    let files = (0..20)
        .map(|i| file(&format!("F{i:02}"), ENTRIES + i, 0, 0, false))
        .collect();
    let mut disc = volume(&dir("", 10, files, vec![]));
    let mut anchor = [0u8; 2048];
    anchor[0] = 2;
    anchor[12..16].copy_from_slice(&(SECTORS - 1).to_le_bytes());
    disc.put_bytes(SECTORS - 1, &anchor);
    disc
}

// `stated` is the size the source gives: 0 is a drive, anything else an image.
fn cost(fault: fn() -> Error, stated: u32) -> Cost {
    let mounts = |at: &[u32]| {
        let mut source = FaultyDisc::new(disc(), at, fault, stated);
        read_filesystem_sized(&mut source, SECTORS).is_ok()
    };
    let entries: Vec<u32> = (0..20).map(|i| PART_START + ENTRIES + i).collect();
    match (mounts(&[256]), mounts(&entries[..1]), mounts(&entries)) {
        (true, true, true) => Cost::Sector,
        (true, true, false) => Cost::NoAnswer,
        (true, false, false) => Cost::Walk,
        (false, false, false) => Cost::Everything,
        odd => panic!("no such cost: {odd:?}"),
    }
}

fn disc_read(status: Option<u8>, sense_key: Option<u8>) -> Error {
    let sense = sense_key.map(|sense_key| ScsiSense {
        sense_key,
        asc: 0,
        ascq: 0,
    });
    Error::DiscRead {
        sector: 0,
        status,
        sense,
    }
}

#[test]
fn a_stop_ends_everything() {
    assert_eq!(cost(|| Error::Halted, 0), Cost::Everything);
    assert_eq!(cost(|| Error::Halted, SECTORS), Cost::Everything);
}

#[test]
fn a_gone_source_ends_everything() {
    assert_eq!(cost(|| Error::SourceTerminated, SECTORS), Cost::Everything);
}

#[test]
fn a_dead_bus_ends_everything() {
    let status = || disc_read(Some(SCSI_STATUS_TRANSPORT_FAILURE), None);
    for fault in [timed_out as fn() -> Error, unplugged, status] {
        assert_eq!(cost(fault, 0), Cost::Everything);
        assert_eq!(cost(fault, SECTORS), Cost::Everything);
    }
}

#[test]
fn a_failed_call_ends_a_drive_but_only_the_walk_of_an_image() {
    assert_eq!(cost(failed_read_call, 0), Cost::Everything);
    assert_eq!(cost(failed_read_call, SECTORS), Cost::Walk);
}

#[test]
fn a_drive_that_is_not_ready_ends_the_walk() {
    assert_eq!(cost(|| disc_read(Some(2), Some(2)), 0), Cost::Walk);
}

#[test]
fn a_changed_medium_ends_the_walk() {
    assert_eq!(cost(|| disc_read(Some(2), Some(6)), 0), Cost::Walk);
}

#[test]
fn a_refused_command_ends_the_walk() {
    let refused = || Error::ScsiError {
        opcode: 0x28,
        status: 2,
        sense: None,
    };
    assert_eq!(cost(refused, 0), Cost::Walk);
}

#[test]
fn a_sector_without_an_answer_costs_as_much_as_a_timeout() {
    assert_eq!(cost(|| disc_read(None, None), 0), Cost::NoAnswer);
    assert_eq!(cost(|| Error::unread(0u64), SECTORS), Cost::NoAnswer);
}

#[test]
fn a_bad_sector_costs_itself() {
    assert_eq!(cost(|| disc_read(Some(2), None), 0), Cost::Sector);
    assert_eq!(cost(|| disc_read(Some(2), Some(3)), 0), Cost::Sector);
    assert_eq!(cost(|| disc_read(None, Some(3)), 0), Cost::Sector);
}

// The key search of a DVD tells a shut gate from damage by this.
#[test]
fn a_sector_the_drive_locks_costs_itself() {
    let locked = || Error::DiscRead {
        sector: 0,
        status: Some(2),
        sense: Some(ScsiSense {
            sense_key: 5,
            asc: 0x6F,
            ascq: 3,
        }),
    };
    assert_eq!(cost(locked, 0), Cost::Sector);
    assert_eq!(super::fault(&disc(), &locked().into()), udf::Fault::Locked);
}
