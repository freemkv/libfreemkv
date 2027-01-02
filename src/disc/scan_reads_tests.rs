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

// A drive that times out once, and answers the next command with the report of its reset.
#[derive(Default)]
struct ResetByATimeout {
    reads: Vec<u32>,
}

impl SectorSource for ResetByATimeout {
    fn capacity_sectors(&self) -> u32 {
        0
    }
    fn read_sectors(&mut self, lba: u32, n: u16, _: &mut [u8], _: bool) -> Result<usize> {
        self.reads.push(lba);
        match self.reads.len() {
            1 => Err(timed_out()),
            // As a `Drive` with an unlock or a session in force passes it on.
            2 => Err(Error::DiscRead {
                sector: u64::from(lba),
                status: Some(0x02),
                sense: Some(crate::scsi::ScsiSense {
                    sense_key: crate::scsi::SENSE_KEY_UNIT_ATTENTION,
                    asc: 0x29,
                    ascq: 0,
                }),
            }),
            _ => Ok(usize::from(n) * SECTOR_BYTES),
        }
    }
}

// The report says nothing about the sectors: they are asked for again, and one timeout is not
// taken for damage.
#[test]
fn the_report_of_a_reset_is_not_the_answer_to_a_repeat() {
    for count in [1, 8] {
        let mut src = ResetByATimeout::default();
        let r = read(&mut ScanReads::new(&mut src), BAD, count);
        assert!(r.is_ok(), "{count} sectors: {r:?}");
        assert_eq!(src.reads, [BAD; 3]);

        let mut src = ResetByATimeout::default();
        let mut buffered = BufferedSectorReader::new(&mut src, 16);
        let r = read(&mut ScanReads::buffered(&mut buffered), BAD, count);
        assert!(r.is_ok(), "buffered, {count} sectors: {r:?}");
        assert_eq!(src.reads, [BAD; 3]);
    }
}

// The drive hangs on a sector, and the read that would judge it finds the reading over.
#[test]
fn a_stop_during_the_known_good_probe_ends_the_reading() {
    struct GoneAtTheProbe(fn() -> Error);
    impl SectorSource for GoneAtTheProbe {
        fn read_sectors(&mut self, lba: u32, _: u16, _: &mut [u8], _: bool) -> Result<usize> {
            Err(if lba == KNOWN_GOOD_LBA {
                (self.0)()
            } else {
                timed_out()
            })
        }
    }
    let stops: [fn() -> Error; 2] = [|| Error::Halted, || Error::SourceTerminated];
    for stop in stops {
        let mut src = GoneAtTheProbe(stop);
        let mut reads = ScanReads::new(&mut src);
        let r = read(&mut reads, BAD, 1);
        assert!(matches!(&r, Err(e) if e.code() == stop().code()), "{r:?}");
        let r = reads.verdict(Ok(()));
        assert!(matches!(&r, Err(e) if e.code() == stop().code()), "{r:?}");
    }
}

#[test]
fn a_read_past_the_buffer_is_repeated_too() {
    let mut src = faulty(&[BAD], timed_out, 0, AfterFault::Clears);
    let mut buffered = BufferedSectorReader::new(&mut src, 16);
    let mut buf = [0u8; SECTOR_BYTES];
    let r = ScanReads::buffered(&mut buffered).read_sectors_fua(BAD, 1, &mut buf, true, true);
    assert!(r.is_ok(), "{r:?}");
    assert_eq!(src.reads, [BAD, BAD]);
}

// The anchor itself can be the sector that hangs: another one says whether the bus works.
#[test]
fn a_hanging_anchor_is_not_a_dead_bus() {
    for fault in BUS_FAULTS {
        let mut src = faulty(&[KNOWN_GOOD_LBA], fault, 0, AfterFault::SameSectors);
        let mut reads = ScanReads::new(&mut src);
        let r = read(&mut reads, KNOWN_GOOD_LBA, 1);
        assert!(matches!(r, Err(Error::DiscRead { .. })), "{r:?}");
        assert!(reads.verdict(Ok(())).is_ok());

        let mut src = faulty(&[KNOWN_GOOD_LBA], fault, 0, AfterFault::Dead);
        let mut reads = ScanReads::new(&mut src);
        let r = read(&mut reads, KNOWN_GOOD_LBA, 1);
        assert!(matches!(r, Err(Error::SourceTerminated)), "{r:?}");
    }
}

// With many hanging sectors the buffered reader's repeats end too.
#[test]
fn hanging_single_sectors_are_not_all_repeated_by_the_buffered_reader() {
    let at: Vec<u32> = (BAD..BAD + 50).collect();
    let mut src = faulty(&at, timed_out, 0, AfterFault::SameSectors);
    let mut buffered = BufferedSectorReader::new(&mut src, 60);
    let mut reads = ScanReads::buffered(&mut buffered);
    for lba in BAD..BAD + 50 {
        let r = read(&mut reads, lba, 1);
        assert!(matches!(r, Err(Error::DiscRead { .. })), "{r:?}");
    }
    let hung = src
        .reads
        .iter()
        .filter(|&&l| (BAD..BAD + 50).contains(&l))
        .count();
    // One is the failed batch.
    assert!(hung <= 50 + 1 + usize::from(MAX_FAILED_REPEATS), "{hung}");
}

#[test]
fn each_step_over_the_buffered_reader_has_its_own_repeats() {
    let at: Vec<u32> = (BAD..BAD + 5).collect();
    let mut src = faulty(&at, timed_out, 0, AfterFault::SameSectors);
    let mut buffered = BufferedSectorReader::new(&mut src, 60);
    for step in [BAD..BAD + 4, BAD + 4..BAD + 5] {
        let mut reads = ScanReads::buffered(&mut buffered);
        for lba in step {
            let r = read(&mut reads, lba, 1);
            assert!(matches!(r, Err(Error::DiscRead { .. })), "{r:?}");
        }
    }
    let sent = |lba: u32| src.reads.iter().filter(|&&l| l == lba).count();
    assert_eq!((sent(BAD + 3), sent(BAD + 4)), (1, 2));
}

// `udf` ends a walk where reading is over; over these reads one hanging sector is not that.
#[test]
fn a_hanging_entry_of_a_live_drive_leaves_the_ranges_ok() {
    use crate::udf::fixture::{GenReader, fs_of, listed_file};
    let fs = fs_of(0, 1, vec![listed_file("F", 5)]);
    let mut r = FaultyDisc::new(GenReader::new(1), &[5], timed_out, 0);
    let got = fs.metadata_sector_ranges(&mut ScanReads::new(&mut r));
    assert!(got.is_ok(), "{got:?}");
    let got = fs.metadata_sector_ranges(&mut r);
    assert!(got.is_err(), "{got:?}");
}
