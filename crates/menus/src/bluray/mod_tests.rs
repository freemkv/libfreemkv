use super::index::tests::{bdj_obj, build as build_index, hdmv_obj};
use super::mobj::tests::{build as build_mobj, cmd};
use super::*;
use crate::testlog::{CapturedEvent, capture};
use udf::Fault;
use udf::fixture::{FaultyDisc, MemDisc, dir, file_with, mount};

// A disc with this index, and a First Play that plays playlist 11.
fn nav_disc(index: Vec<u8>) -> (MemDisc, UdfFs) {
    let mobj = build_mobj(&[&[cmd((1 << 5) | 2, 0x80, 0, 0, 11, 0)]]);
    let files = vec![
        file_with("index.bdmv", 14, 500, index, true),
        file_with("MovieObject.bdmv", 15, 600, mobj, true),
    ];
    mount(&dir("", 10, vec![], vec![dir("BDMV", 12, files, vec![])]))
}

fn good_index() -> Vec<u8> {
    build_index(hdmv_obj(0), bdj_obj(), &[bdj_obj()])
}

// The one warning a lost index leaves.
fn the_warning(events: &[CapturedEvent]) -> &CapturedEvent {
    let warns: Vec<_> = events
        .iter()
        .filter(|e| e.level == tracing::Level::WARN && e.target == "menus")
        .collect();
    assert_eq!(warns.len(), 1, "{events:?}");
    assert_eq!(warns[0].field("path"), Some("/BDMV/index.bdmv"));
    warns[0]
}

#[test]
fn first_play_resolves_from_the_files_of_a_disc() {
    let (mut disc, fs) = nav_disc(good_index());
    assert_eq!(first_play(&mut disc, &fs, |id| id == 11), Some(11));
}

#[test]
fn a_lost_navigation_file_is_logged() {
    // It does not parse.
    let (mut disc, fs) = nav_disc(b"INDX".to_vec());
    let (got, events) = capture(|| first_play(&mut disc, &fs, |id| id == 11));
    assert_eq!(got, None);
    the_warning(&events);

    // It cannot be read.
    let (mut disc, fs) = nav_disc(good_index());
    let lba = fs.file_start_lba(&mut disc, "/BDMV/index.bdmv").unwrap();
    let mut disc = FaultyDisc::new(disc, &[lba], Fault::Sector, 0);
    let (got, events) = capture(|| first_play(&mut disc, &fs, |id| id == 11));
    assert_eq!(got, None);
    assert!(the_warning(&events).field("error").is_some());
}
