//! A sector that hangs the drive against a dead bus.

use super::*;
use crate::udf::fixture::{
    AfterFault, BUS_FAULTS, FaultyDisc, MemDisc, failed_read_call, timed_out,
};

const BAD: u32 = 5_000;

fn faulty(
    at: &[u32],
    fault: fn() -> Error,
    sectors: u32,
    after: AfterFault,
) -> FaultyDisc<MemDisc> {
    FaultyDisc::new(MemDisc::new(), at, fault, sectors).after(after)
}

fn read(reads: &mut ScanReads<'_>, lba: u32, count: u16) -> Result<usize> {
    let mut buf = vec![0u8; usize::from(count) * SECTOR_BYTES];
    reads.read_sectors(lba, count, &mut buf, true)
}

#[test]
fn a_hanging_sector_is_an_unreadable_one() {
    for fault in BUS_FAULTS {
        let mut src = faulty(&[BAD], fault, 0, AfterFault::SameSectors);
        let mut reads = ScanReads::new(&mut src);
        for _ in 0..2 {
            let r = read(&mut reads, BAD, 1);
            assert!(
                matches!(&r, Err(Error::DiscRead { sector, .. }) if *sector == u64::from(BAD)),
                "{r:?}"
            );
            assert!(!r.is_err_and(|e| e.is_scsi_transport_failure()));
            assert!(read(&mut reads, BAD + 1, 1).is_ok());
        }
        assert!(matches!(reads.verdict(Ok(7)), Ok(7)));
        let per_round = [BAD, BAD, KNOWN_GOOD_LBA, BAD + 1];
        assert_eq!(src.reads, [per_round, per_round].concat());
    }
}

// The first error is the scan's, whatever the steps above made of it, and a dead bus is not
// read again: every read would cost a timeout.
#[test]
fn a_dead_bus_ends_the_reading_with_its_first_error() {
    for fault in BUS_FAULTS {
        let mut src = faulty(&[BAD], fault, 0, AfterFault::Dead);
        let mut reads = ScanReads::new(&mut src);
        for lba in [BAD, BAD + 1, 0] {
            let r = read(&mut reads, lba, 1);
            assert!(matches!(r, Err(Error::SourceTerminated)), "{r:?}");
        }
        let r = reads.verdict(Ok(()));
        assert!(matches!(&r, Err(e) if e.code() == fault().code()), "{r:?}");
        assert_eq!(src.reads, [BAD, BAD, KNOWN_GOOD_LBA]);
    }
}

#[test]
fn a_stop_or_a_gone_source_ends_the_reading_unasked() {
    let stops: [fn() -> Error; 2] = [|| Error::Halted, || Error::SourceTerminated];
    for stop in stops {
        let mut src = faulty(&[BAD], stop, 0, AfterFault::SameSectors);
        let mut reads = ScanReads::new(&mut src);
        for lba in [BAD, 0] {
            let r = read(&mut reads, lba, 1);
            assert!(matches!(&r, Err(e) if e.code() == stop().code()), "{r:?}");
        }
        let r = reads.verdict(Ok(()));
        assert!(matches!(&r, Err(e) if e.code() == stop().code()), "{r:?}");
        assert_eq!(src.reads, [BAD]);
    }
}

// Damage and an image's bad range are what they were.
#[test]
fn other_failures_pass_through() {
    let mut src = faulty(&[BAD], failed_read_call, 9_999, AfterFault::SameSectors);
    let mut reads = ScanReads::new(&mut src);
    assert!(matches!(
        read(&mut reads, BAD, 4),
        Err(Error::IoError { .. })
    ));
    assert!(reads.verdict(Ok(())).is_ok());
    assert_eq!(src.reads, [BAD]);
}

// A read is repeated once, whatever its size. With many hanging sectors the repeats end, so
// they do not double the time.
#[test]
fn a_read_is_repeated_and_the_repeats_are_bounded() {
    for (fault, count) in BUS_FAULTS.into_iter().flat_map(|f| [(f, 1), (f, 8)]) {
        let mut src = faulty(&[BAD], fault, 0, AfterFault::Clears);
        assert!(read(&mut ScanReads::new(&mut src), BAD, count).is_ok());
        assert_eq!(src.reads, [BAD, BAD]);

        let mut src = faulty(&[BAD], fault, 0, AfterFault::SameSectors);
        let mut reads = ScanReads::new(&mut src);
        for _ in 0..10 {
            let r = read(&mut reads, BAD, count);
            assert!(matches!(r, Err(Error::DiscRead { .. })), "{r:?}");
        }
        let hung = src.reads.iter().filter(|&&lba| lba == BAD).count();
        assert_eq!(hung, 10 + usize::from(MAX_FAILED_REPEATS));
    }
}

// The live scan's buffered reader has repeated a single sector already, and passes a larger
// read straight on: over it each is still sent twice, not more.
#[test]
fn over_the_buffered_reader_each_read_is_sent_twice() {
    for count in [1, 8] {
        let mut src = faulty(&[BAD], timed_out, 0, AfterFault::SameSectors);
        let mut buffered = BufferedSectorReader::new(&mut src, 16);
        let r = read(&mut ScanReads::buffered(&mut buffered), BAD, count);
        assert!(matches!(r, Err(Error::DiscRead { .. })), "{r:?}");
        assert_eq!(src.reads, [BAD, BAD, KNOWN_GOOD_LBA], "{count} sectors");
    }
}
