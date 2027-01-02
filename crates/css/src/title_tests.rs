use super::*;
use crate::test_util::{sector, stray_packs, title_vob};
use udf::Fault;
use udf::fixture::{FaultyDisc, MemDisc};

const A: [u8; 5] = [0x42, 0x13, 0x37, 0xBE, 0xEF];
const B: [u8; 5] = [0x07, 0x5A, 0xC3, 0x10, 0x88];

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

// A clear title is not read to its end.
#[test]
fn a_long_clear_title_is_given_up_early() {
    let clear = sector(&A, false).1.repeat(5000);
    let mut src = FaultyDisc::new(disc(&[(0, clear)]), &[], Fault::Sector, 0);
    assert_eq!(title_key_at(&mut src, 0), TitleKey::Clear);
    assert!(src.reads.len() < 200, "{} reads", src.reads.len());
}

#[test]
fn a_bad_sector_ends_the_search_but_not_what_was_read() {
    let (vob, _) = title_vob(&A, 1);
    let wire = [title_vob(&A, 1).1, vob].concat();
    let mut src = FaultyDisc::new(disc(&[(0, wire)]), &[5], Fault::Sector, 0);
    assert_eq!(title_key_at(&mut src, 0), TitleKey::Clear);
    assert_eq!(title_key_at(&mut src, 5), TitleKey::Unknown);
    assert!(title_key_at(&mut src, 7) == TitleKey::Found(A));
}

#[test]
fn a_title_key_is_not_printed() {
    let text = format!("{:?}", TitleKey::Found([0xD5; 5]));
    assert!(!text.contains("213") && text.contains("redacted"));
}
