//! No parser panics on untrusted bytes: each returns `Ok` or `Err`.

#![cfg(test)]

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
    // TT_SRPT, PGCIT (with PTT_SRPT) and PGC parse untrusted IFO bytes; the sweep
    // aims each at a random in-buffer offset as well as offset 0.
    sweep("ifo", b"DVDVIDEO", |b| {
        let off = b.get(8).map_or(0, |&o| o as usize * 16);
        let _ = crate::ifo::parse_tt_srpt(b, off);
        let _ = crate::ifo::parse_pgcit(b, off, off / 2, &[(5, 1), (3, 2), (1, 255)]);
        let _ = crate::ifo::parse_pgc(b, off, 3);
    });
}

// MEASURES how deep the generators actually reach instead of assuming: a
// generator that never gets past a length/magic check exercises the first
// ten lines and nothing else — the fuzzing equivalent of a test that cannot fail.
#[test]
fn the_generators_actually_reach_the_parser_bodies() {
    // mpls::parse rejects at: len < 40, bad magic, then playlist_start + 10 >
    // len. Anything that returns Ok got all the way through the play-item loop.
    let mut ok = 0usize;
    let mut total = 0usize;
    sweep_n("reach", b"MPLS", 20000, |b| {
        total += 1;
        if crate::mpls::parse(b).is_ok() {
            ok += 1;
        }
    });
    assert!(
        ok > 0,
        "not one of {total} generated cases parsed successfully — the generators \
         are all being rejected at the entry guards, so this harness is testing \
         the guards and nothing behind them"
    );
    println!("mpls reach: {ok}/{total} cases parsed to completion");
}
