//! The search for the key of a title of which only the start is known.

use super::*;
use crate::SECTOR_LEN;
use crate::test_util::{checkable_sectors, sector, stray_packs, title_vob, with_pes_end};
use udf::Fault;
use udf::fixture::{FaultyDisc, MemDisc};

const A: [u8; 5] = [0x42, 0x13, 0x37, 0xBE, 0xEF];
const B: [u8; 5] = [0x07, 0x5A, 0xC3, 0x10, 0x88];

#[derive(Debug, PartialEq)]
enum TitleKey {
    Found([u8; 5]),
    Clear,
    Unknown,
}

fn title_key_at(reader: &mut dyn SectorRead, start: u32) -> TitleKey {
    let data = TitleData::From(start);
    match crack_key_scan(reader, data, 16, None, MAX_TRIES).outcome {
        CrackOutcome::Cracked(state) => TitleKey::Found(state.title_key),
        CrackOutcome::Unencrypted => TitleKey::Clear,
        _ => TitleKey::Unknown,
    }
}

fn disc(parts: &[(u32, Vec<u8>)]) -> MemDisc {
    let mut disc = MemDisc::new();
    for (lba, bytes) in parts {
        disc.put_bytes(*lba, bytes);
    }
    disc
}

#[test]
fn each_title_gives_its_own_key() {
    let mut disc = disc(&[(100, title_vob(&A, 1).0), (400, title_vob(&B, 2).0)]);
    assert!(title_key_at(&mut disc, 100) == TitleKey::Found(A));
    assert!(title_key_at(&mut disc, 400) == TitleKey::Found(B));
}

// The sealed pack of the first title is not opened with the key of the one behind it.
#[test]
fn the_search_ends_with_the_title() {
    let mut sealed = sector(&A, false).0;
    sealed.extend_from_slice(&[0; 2048]);
    let mut disc = disc(&[(100, sealed), (102, title_vob(&B, 2).0)]);
    assert_eq!(title_key_at(&mut disc, 100), TitleKey::Unknown);
}

#[test]
fn a_clear_title_has_no_key_and_what_is_no_title_is_unknown() {
    let clear = title_vob(&A, 1).1;
    let mut disc = disc(&[(100, clear), (300, stray_packs())]);
    assert_eq!(title_key_at(&mut disc, 100), TitleKey::Clear);
    assert_eq!(title_key_at(&mut disc, 300), TitleKey::Clear);
    assert_eq!(title_key_at(&mut disc, 50), TitleKey::Unknown);
}

// One marked pack is reason enough to read on.
#[test]
fn a_title_with_a_marked_pack_is_read_past_a_long_clear_stretch() {
    let clear = sector(&A, false).1.repeat(2100);
    let wire = [sector(&A, false).0, clear, sector(&A, true).0].concat();
    let found = title_key_at(&mut disc(&[(0, wire)]), 0);
    assert!(found == TitleKey::Found(A));
}

// A title that never gives its key, up to sector 60,000.
struct Sealed {
    pack: Vec<u8>,
    end: u32,
}

impl SectorRead for Sealed {
    fn capacity_sectors(&self) -> u32 {
        0
    }

    fn read_sectors(&mut self, lba: u32, buf: &mut [u8], _: bool) -> std::io::Result<usize> {
        if lba >= 60_000 {
            return Ok(0);
        }
        self.end = lba + (buf.len() / SECTOR_LEN) as u32;
        for sector in buf.chunks_mut(SECTOR_LEN) {
            sector.copy_from_slice(&self.pack);
        }
        Ok(buf.len())
    }
}

#[test]
fn the_search_for_a_key_that_is_not_there_has_an_end() {
    let pack = sector(&A, false).0;
    let mut src = Sealed { pack, end: 0 };
    assert_eq!(title_key_at(&mut src, 0), TitleKey::Unknown);
    assert!(src.end < 51_000, "read up to {}", src.end);
}

// A clear title is not read to its end.
#[test]
fn a_long_clear_title_is_given_up_early() {
    let clear = sector(&A, false).1.repeat(5000);
    let mut src = FaultyDisc::new(disc(&[(0, clear)]), &[], Fault::Sector, 0);
    assert_eq!(title_key_at(&mut src, 0), TitleKey::Clear);
    assert!(src.reads.len() < 200, "{} reads", src.reads.len());
}

// Seven clear packs, then seven scrambled ones, of which the first gives the key.
fn clear_then_scrambled() -> MemDisc {
    let (vob, clear) = title_vob(&A, 1);
    disc(&[(0, [clear, vob].concat())])
}

#[test]
fn a_bad_sector_is_passed_over() {
    for fault in [Fault::Sector, Fault::NoAnswer] {
        let mut src = FaultyDisc::new(clear_then_scrambled(), &[5], fault, 0);
        for start in [0, 5, 7] {
            assert!(title_key_at(&mut src, start) == TitleKey::Found(A));
        }
    }
    // A damaged block takes 16 sectors with it.
    let wire = [sector(&A, false).1.repeat(16), title_vob(&A, 1).0].concat();
    let lost: Vec<u32> = (0..16).collect();
    let mut src = FaultyDisc::new(disc(&[(0, wire)]), &lost, Fault::Sector, 0);
    src.inner.put_bytes(23, &title_vob(&A, 2).0.repeat(3));
    assert!(title_key_at(&mut src, 0) == TitleKey::Found(A));
}

// The rest may be scrambled. A drive may take a minute for each read that fails.
#[test]
fn a_title_that_only_fails_any_more_is_soon_given_up() {
    let clear = title_vob(&A, 1).1;
    let past: Vec<u32> = (7..200).collect();
    let mut src = FaultyDisc::new(disc(&[(0, clear)]), &past, Fault::Sector, 0);
    assert_eq!(title_key_at(&mut src, 0), TitleKey::Unknown);
    assert!(src.failures < 10, "{} failed reads", src.failures);
}

// Bad sectors can hide the end of a title. The key behind them must open the packs before them,
// whatever it opens behind them.
#[test]
fn a_key_behind_bad_sectors_may_be_of_the_next_title() {
    let sealed = checkable_sectors(&A, 2, 1).0;
    for (next, want) in [(&B, TitleKey::Unknown), (&A, TitleKey::Found(A))] {
        let behind = [checkable_sectors(next, 6, 3).0, title_vob(next, 2).0].concat();
        let disc = disc(&[(0, sealed.clone()), (5, behind)]);
        let mut src = FaultyDisc::new(disc, &[2, 3, 4], Fault::Sector, 0);
        assert!(title_key_at(&mut src, 0) == want);
    }
}

// A pack whose layout is wrong on the disc does not speak against the key that opens it.
#[test]
fn a_wrong_layout_before_bad_sectors_does_not_refuse_the_key() {
    let odd = with_pes_end(checkable_sectors(&A, 1, 3).0, 0x600);
    let disc = disc(&[(0, odd), (2, title_vob(&A, 2).0)]);
    let mut src = FaultyDisc::new(disc, &[1], Fault::Sector, 0);
    assert!(title_key_at(&mut src, 0) == TitleKey::Found(A));
}

#[test]
fn a_title_of_which_nothing_was_read_is_not_called_clear() {
    let mut src = FaultyDisc::new(disc(&[]), &[0], Fault::Sector, 0);
    assert_eq!(title_key_at(&mut src, 0), TitleKey::Unknown);
}

// A Stop or a refusal says nothing of the rest of the title.
#[test]
fn a_title_that_cannot_be_read_on_is_not_called_clear() {
    for fault in [Fault::Ended, Fault::Locked] {
        let mut src = FaultyDisc::new(clear_then_scrambled(), &[5], fault, 0);
        assert_eq!(title_key_at(&mut src, 0), TitleKey::Unknown, "{fault:?}");
    }
}
