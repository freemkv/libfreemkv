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
fn clpi_parse_never_panics() {
    sweep("clpi", b"HDMV", |b| {
        let _ = crate::clpi::parse(b);
    });
}

#[test]
fn bdnav_index_parse_never_panics() {
    sweep("bdnav_index", b"INDX", |b| {
        let _ = crate::bdnav::index::parse(b);
    });
}

#[test]
fn bdnav_mobj_parse_never_panics() {
    sweep("bdnav_mobj", b"MOBJ", |b| {
        let _ = crate::bdnav::mobj::parse(b);
    });
}

#[test]
fn dvd_nav_resolve_never_panics() {
    // The DVD First-Play resolver parses VMGI (FP_PGC + TT_SRPT, all
    // attacker-controlled) and executes an untrusted command list on a bounded
    // VM. Magic is the VMGI signature, so the sweep reaches the executor.
    sweep("dvd_nav", b"DVDVIDEO-VMG", |b| {
        let _ = crate::dvdnav::nav::resolve_from_vmg(b);
    });
}

#[test]
fn bdnav_vm_resolve_never_panics() {
    // The HDMV nav VM executes an untrusted MovieObject.bdmv command list. Random bytes
    // almost never form a parseable MovieObject (num_cmds*12 overshoots the buffer), so
    // each case is ALSO wrapped as the command list of a valid object to reach the VM.
    use crate::bdnav::index::{Index, PlaybackObj};
    let index = Index {
        first_play: PlaybackObj::Hdmv { id_ref: 0 },
        top_menu: PlaybackObj::Hdmv { id_ref: 0 },
        titles: Vec::new(),
    };
    sweep("bdnav_vm", b"MOBJ", |b| {
        if let Some(mobjs) = crate::bdnav::mobj::parse(b) {
            let _ = crate::bdnav::vm::resolve(&index, &mobjs, &|_| false);
        }
        let cmds: Vec<[u8; 12]> = b.as_chunks::<12>().0.iter().take(64).copied().collect();
        let wrapped = crate::bdnav::mobj::tests::build(&[&cmds]);
        let mobjs = crate::bdnav::mobj::parse(&wrapped).expect("wrapped object parses");
        let _ = crate::bdnav::vm::resolve(&index, &mobjs, &|_| false);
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
