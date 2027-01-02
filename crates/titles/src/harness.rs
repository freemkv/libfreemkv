//! No parser panics on untrusted bytes: each returns `Ok` or `Err`.

use crate::sweep::{sweep, sweep_n};

#[test]
fn mpls_parse_never_panics() {
    sweep("mpls", b"MPLS", |b| {
        let _ = crate::mpls::parse(b);
    });
}

#[test]
fn clpi_packet_count_never_panics() {
    sweep("clpi", b"HDMV", |b| {
        let _ = crate::clpi::packet_count(b);
    });
}

#[test]
fn ifo_table_parsers_never_panic() {
    // At a random offset in the buffer as well as at 0.
    sweep("ifo", b"DVDVIDEO", |b| {
        let off = b.get(8).map_or(0, |&o| o as usize * 16);
        let _ = crate::ifo::parse_tt_srpt(b, off);
        let _ = crate::ifo::parse_pgcit(b, off, off / 2, &[(5, 1), (3, 2), (1, 255)]);
        let _ = crate::ifo::parse_pgc(b, off, 3);
    });
}

// A generator whose cases all end at the length and magic checks would test only those.
#[test]
fn the_generators_actually_reach_the_parser_bodies() {
    let mut parsed = 0;
    sweep_n("reach", b"MPLS", 20_000, |b| {
        parsed += usize::from(crate::mpls::parse(b).is_ok());
    });
    assert!(
        parsed > 0,
        "no generated playlist got past the entry checks"
    );
}
