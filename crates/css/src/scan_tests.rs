use super::*;
use crate::test_util::{crackable_sector, dvd_pack_header};
use std::cell::{Cell, RefCell};
use udf::fixture::{FaultyDisc, MemDisc, failed, meant};

const KEY: [u8; 5] = [0x42, 0x13, 0x37, 0xBE, 0xEF];

// How a whole crack scan ends.
fn crack_key_outcome(
    reader: &mut dyn SectorRead,
    extents: &[(u32, u32)],
    batch_sectors: u16,
    stop: Option<&dyn Fn() -> bool>,
) -> CrackOutcome {
    crack_key_scan(reader, extents, batch_sectors, stop, MAX_TRIES).outcome
}

#[test]
fn a_css_state_does_not_print_its_key() {
    let s = CssState {
        title_key: [0xD5; 5],
        crack_span: Some((10, 20)),
    };
    let text = format!("{s:?}");
    assert!(!text.contains("213") && text.contains("redacted"), "{text}");
}

// Packs that all have `flag_byte` at 0x14; logs where each read starts.
struct MockSource {
    reads: RefCell<Vec<u32>>,
    flag_byte: u8,
    fail_all: bool,
    // Where reads are refused as CSS-locked.
    locked: Vec<std::ops::Range<u32>>,
    // One sector served as a pack that cracks.
    crackable: Option<(u32, Vec<u8>)>,
    // Most sectors one read fills.
    short_read: usize,
}

impl MockSource {
    fn new(flag_byte: u8) -> Self {
        Self {
            reads: RefCell::new(Vec::new()),
            flag_byte,
            fail_all: false,
            locked: Vec::new(),
            crackable: None,
            short_read: usize::MAX,
        }
    }

    // A source that refuses every read as CSS-locked.
    fn locked() -> Self {
        let mut src = Self::new(0x30);
        src.locked.push(0..u32::MAX);
        src
    }

    fn with_key_at(mut self, lba: u32) -> Self {
        self.crackable = Some((lba, crackable_sector(&KEY, &[1, 2, 3, 4, 5], 8)));
        self
    }
}

impl SectorRead for MockSource {
    fn capacity_sectors(&self) -> u32 {
        0
    }

    fn fault(&self, error: &io::Error) -> Fault {
        meant(error)
    }

    fn read_sectors(&mut self, lba: u32, buf: &mut [u8], _retry: bool) -> io::Result<usize> {
        self.reads.borrow_mut().push(lba);
        if self.locked.iter().any(|r| r.contains(&lba)) {
            return Err(failed(Fault::Locked));
        }
        if self.fail_all {
            return Err(failed(Fault::Sector));
        }
        let filled = self.short_read.min(buf.len() / 2048);
        for (at, sect) in (lba..).zip(buf.chunks_mut(2048).take(filled)) {
            match &self.crackable {
                Some((crackable, pack)) if *crackable == at => sect.copy_from_slice(pack),
                _ => {
                    sect.fill(0);
                    sect[0x14] = self.flag_byte;
                    dvd_pack_header(sect, 0xE0);
                }
            }
        }
        Ok(filled * 2048)
    }
}

// Sectors a short read left out may hold the key.
#[test]
fn a_short_read_resumes_from_where_it_stopped() {
    let mut src = MockSource::new(0x00);
    src.short_read = 1;
    let _ = crack_key_outcome(&mut src, &[(100, 4)], 4, None);
    assert_eq!(*src.reads.borrow(), [100, 101, 102, 103]);
}

#[test]
fn a_source_that_returns_zero_sectors_ends_without_a_verdict() {
    let mut src = MockSource::new(0x00);
    src.short_read = 0;
    let outcome = crack_key_outcome(&mut src, &[(0, 8)], 4, None);
    assert!(outcome.is_scrambled_uncracked(), "{outcome:?}");
    assert_eq!(src.reads.borrow().len(), 8);
}

#[test]
fn a_source_that_returns_zero_sectors_still_obeys_the_scan_budget() {
    let mut src = MockSource::new(0x00);
    src.short_read = 0;
    let _ = crack_key_outcome(&mut src, &[(0, 60_000)], 4, None);
    assert_eq!(src.reads.borrow().len(), MAX_TRIES as usize);
}

// Nothing was inspected: no verdict, and never `Unencrypted`.
#[test]
fn a_scan_whose_reads_all_fail_gives_the_first_error() {
    let mut src = MockSource::new(0x30);
    src.fail_all = true;
    let outcome = crack_key_outcome(&mut src, &[(0, 10)], 1, None);
    assert!(
        matches!(&outcome, CrackOutcome::Unreadable(e) if meant(e) == Fault::Sector),
        "{outcome:?}"
    );
    assert_eq!(src.reads.borrow().len(), 10, "an error does not end it");

    // A source whose first failure differs from the later ones.
    struct Failing(u32);
    impl SectorRead for Failing {
        fn capacity_sectors(&self) -> u32 {
            0
        }
        fn read_sectors(&mut self, _: u32, _: &mut [u8], _: bool) -> io::Result<usize> {
            self.0 += 1;
            Err(io::Error::other(format!("failure {}", self.0)))
        }
    }
    let outcome = crack_key_outcome(&mut Failing(0), &[(0, 10)], 1, None);
    assert!(matches!(&outcome, CrackOutcome::Unreadable(e) if e.to_string() == "failure 1"));
}

// A refusal proves encryption; a long run of them ends the scan early.
#[test]
fn a_locked_scan_gives_up_early_and_is_scrambled() {
    let mut src = MockSource::locked();
    let outcome = crack_key_outcome(&mut src, &[(0, 10_000)], 1, None);
    assert!(outcome.is_scrambled_uncracked(), "{outcome:?}");
    assert_eq!(src.reads.borrow().len(), CSS_LOCKED_BAIL as usize);

    // Too few sectors for that: each is asked for.
    let mut src = MockSource::locked();
    let outcome = crack_key_outcome(&mut src, &[(0, 30), (5_000, 30)], 16, None);
    assert!(outcome.is_scrambled_uncracked(), "{outcome:?}");
    assert_eq!(*src.reads.borrow(), [0, 16, 5_000, 5_016]);
}

// Two locked runs, each too short to give up on, with one readable sector between them.
#[test]
fn a_readable_batch_resets_the_locked_run() {
    let run = CSS_LOCKED_BAIL - 1;
    let mut src = MockSource::new(0x00).with_key_at(2 * run + 1);
    src.locked = vec![0..run, run + 1..2 * run + 1];
    let outcome = crack_key_outcome(&mut src, &[(0, 10_000)], 1, None);
    assert!(matches!(outcome, CrackOutcome::Cracked(_)), "{outcome:?}");
}

#[test]
fn all_extents_share_one_budget() {
    let mut src = MockSource::new(0x00);
    let extents = [(0, 40_000), (100_000, 40_000)];
    let outcome = crack_key_outcome(&mut src, &extents, 1, None);
    assert!(matches!(outcome, CrackOutcome::Unencrypted), "{outcome:?}");
    assert_eq!(src.reads.borrow().len(), MAX_TRIES as usize);
}

#[test]
fn a_scan_of_no_sectors_reads_nothing() {
    for extents in [&[][..], &[(42, 0)]] {
        let mut src = MockSource::new(0x30);
        let outcome = crack_key_outcome(&mut src, extents, 1, None);
        assert!(matches!(outcome, CrackOutcome::Unencrypted), "{outcome:?}");
        assert!(src.reads.borrow().is_empty());
    }
}

#[test]
fn a_scan_gives_the_key_and_the_span_it_searched() {
    let mut src = MockSource::new(0x00).with_key_at(1003);
    match crack_key_outcome(&mut src, &[(1000, 50)], 4, None) {
        CrackOutcome::Cracked(state) => {
            assert_eq!(state.title_key, KEY);
            assert_eq!(state.crack_span, Some((1000, 1050)));
        }
        other => panic!("{other:?}"),
    }
}

#[test]
fn only_sealed_packs_without_a_key_are_scrambled_uncracked() {
    let scan = |mut src: MockSource| crack_key_outcome(&mut src, &[(1000, 50)], 4, None);
    let cracked = scan(MockSource::new(0x00).with_key_at(1003));
    assert!(matches!(cracked, CrackOutcome::Cracked(_)), "{cracked:?}");
    assert!(!cracked.is_scrambled_uncracked());
    let clear = scan(MockSource::new(0x00));
    assert!(matches!(clear, CrackOutcome::Unencrypted), "{clear:?}");
    assert!(!clear.is_scrambled_uncracked());
    let sealed = scan(MockSource::new(0x30));
    assert!(
        matches!(sealed, CrackOutcome::ScrambledUncracked),
        "{sealed:?}"
    );
    assert!(sealed.is_scrambled_uncracked());
}

// Only clear sectors were read before the Stop: still no `Unencrypted`.
#[test]
fn a_halted_scan_is_not_unencrypted() {
    let mut src = MockSource::new(0x00);
    let asked = Cell::new(0);
    let stop = || asked.replace(asked.get() + 1) > 0;
    let out = crack_key_outcome(&mut src, &[(100, 64)], 16, Some(&stop));
    assert!(matches!(out, CrackOutcome::Halted), "{out:?}");
    assert_eq!(src.reads.borrow().len(), 1);
}

#[test]
fn a_scan_does_not_overflow_past_the_last_sector() {
    let mut src = MockSource::new(0x00);
    src.fail_all = true;
    let _ = crack_key_outcome(&mut src, &[(u32::MAX - 1, 8)], 1, None);
    assert_eq!(src.reads.borrow().last(), Some(&u32::MAX));
}

// A first batch with no scrambled PES, then a scrambled region that will not read: the
// unreadable sectors outnumber the inspected ones, so the scan must not call it clear.
#[test]
fn a_clear_head_then_unreadable_tail_is_not_unencrypted() {
    let tail: Vec<u32> = (2..200).collect();
    let mut src = FaultyDisc::new(MemDisc::new(), &tail, Fault::NoAnswer, 0);
    let out = crack_key_outcome(&mut src, &[(0, 200)], 2, None);
    assert!(matches!(out, CrackOutcome::Unreadable(_)), "got {out:?}");
}

// A read after which no other can succeed ends the scan there, with its error: it is neither
// ground through the sector budget nor taken for a clear or dirty disc.
#[test]
fn a_read_that_ends_all_reading_ends_the_scan() {
    for (at, reads) in [(0, 1), (32, 3)] {
        let mut src = FaultyDisc::new(MemDisc::new(), &[at], Fault::Ended, 0);
        let out = crack_key_outcome(&mut src, &[(0, 10_000)], 16, None);
        assert!(
            matches!(&out, CrackOutcome::Unreadable(e) if meant(e) == Fault::Ended),
            "{out:?}"
        );
        assert_eq!(src.reads.len(), reads, "{out:?}");
    }
}

#[test]
fn spans_before_keeps_the_last_sectors_in_file_order() {
    let before = |lba, max| spans_before(&[(0, 100), (500, 100)], lba, max);
    assert_eq!(before(510, 30), [(80, 20), (500, 10)]);
    assert_eq!(before(510, 5), [(505, 5)]);
    assert!(before(0, 30).is_empty());
    assert!(before(300, 30).is_empty());
}

#[test]
fn a_scan_that_finds_a_key_still_says_what_it_missed() {
    let mut src = MockSource::new(0x00).with_key_at(1);
    src.locked.push(0..1);
    let got = crack_rest(&mut src, &[(0, 4)], 1, None).unwrap();
    assert!(got.key.is_some());
    assert!(got.missed, "the locked sector was never inspected");
    let scan = crack_key_scan(&mut src, &[(0, 4)], 1, None, MAX_TRIES);
    assert!(scan.locked, "nor does the key hide that one was locked");
}

#[test]
fn a_stop_ends_the_search_for_the_rest() {
    let mut src = MockSource::new(0x00);
    let r = crack_rest(&mut src, &[(0, 4)], 1, Some(&|| true));
    assert!(matches!(r, Err(Error::Stopped)));
}

// An image cut off after `len` clear packs: reads past it are empty. Keeps the longest read.
struct CutImage {
    len: u32,
    longest: usize,
}

impl SectorRead for CutImage {
    fn capacity_sectors(&self) -> u32 {
        0
    }

    fn read_sectors(&mut self, lba: u32, buf: &mut [u8], _retry: bool) -> io::Result<usize> {
        self.longest = self.longest.max(buf.len() / 2048);
        let there = (self.len.saturating_sub(lba) as usize).min(buf.len() / 2048);
        for pack in buf.chunks_mut(2048).take(there) {
            pack.fill(0);
            dvd_pack_header(pack, 0xE0);
        }
        Ok(there * 2048)
    }
}

// Sectors a cut image lacks were not looked at, so the scan gives no clear verdict; what was
// read is clear all the same.
#[test]
fn a_scan_past_the_end_of_an_image_is_lost() {
    for (spans, lost) in [([(0, 200)], true), ([(0, 50)], false)] {
        let mut src = CutImage {
            len: 50,
            longest: 0,
        };
        let got = crack_key_scan(&mut src, &spans, 4, None, MAX_TRIES);
        assert!(matches!(got.outcome, CrackOutcome::Unencrypted));
        assert_eq!(got.lost, lost, "{spans:?}");
    }
}

#[test]
fn a_scan_reads_no_more_than_its_budget() {
    let mut src = CutImage {
        len: 50,
        longest: 0,
    };
    let got = crack_key_scan(&mut src, &[(0, 50)], 16, None, 4);
    assert_eq!((got.tried, src.longest), (4, 4));
}

// 100 packs under no key that can be found, of which the scan keeps the first.
#[test]
fn a_scan_keeps_a_sample_of_the_packs_it_met() {
    let mut src = MockSource::new(0x30);
    let got = crack_key_scan(&mut src, &[(0, 100)], 16, None, MAX_TRIES);
    assert_eq!(got.packs.len(), SCAN_PACKS * 2048);
}
