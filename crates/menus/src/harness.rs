//! No parser panics on untrusted bytes: each returns an answer or `None`.

use crate::sweep::sweep;

#[test]
fn bdnav_index_parse_never_panics() {
    sweep("bdnav_index", b"INDX", |b| {
        let _ = crate::bluray::index::parse(b);
    });
}

#[test]
fn bdnav_bdjo_parse_never_panics() {
    sweep("bdnav_bdjo", b"BDJO", |b| {
        let _ = crate::bluray::bdjo::parse(b);
    });
}

#[test]
fn bdnav_mobj_parse_never_panics() {
    sweep("bdnav_mobj", b"MOBJ", |b| {
        let _ = crate::bluray::mobj::parse(b);
    });
}

#[test]
fn dvd_nav_resolve_never_panics() {
    // The DVD First-Play resolver parses VMGI (FP_PGC + TT_SRPT, all
    // attacker-controlled) and executes an untrusted command list on a bounded
    // VM. Magic is the VMGI signature, so the sweep reaches the executor.
    sweep("dvd_nav", b"DVDVIDEO-VMG", |b| {
        let _ = crate::dvd::first_play(b);
    });
}

#[test]
fn bdnav_vm_resolve_never_panics() {
    // The HDMV nav VM executes an untrusted MovieObject.bdmv command list. Random bytes
    // almost never form a parseable MovieObject (num_cmds*12 overshoots the buffer), so
    // each case is ALSO wrapped as the command list of a valid object to reach the VM.
    use crate::bluray::index::{Index, PlaybackObj};
    let index = Index {
        first_play: PlaybackObj::Hdmv { id_ref: 0 },
        top_menu: PlaybackObj::Hdmv { id_ref: 0 },
        titles: Vec::new(),
    };
    sweep("bdnav_vm", b"MOBJ", |b| {
        if let Some(mobjs) = crate::bluray::mobj::parse(b) {
            let _ = crate::bluray::vm::resolve(&index, &mobjs, &|_| false);
        }
        let cmds: Vec<[u8; 12]> = b.as_chunks::<12>().0.iter().take(64).copied().collect();
        let wrapped = crate::bluray::mobj::tests::build(&[&cmds]);
        let mobjs = crate::bluray::mobj::parse(&wrapped).expect("wrapped object parses");
        let _ = crate::bluray::vm::resolve(&index, &mobjs, &|_| false);
    });
}
