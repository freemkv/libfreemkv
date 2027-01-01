use super::*;

#[test]
fn class_match_when_identical() {
    let r = ClpiVsMplsRow {
        clip: String::new(),
        pid: 0x1100,
        clpi_coding_type: Some(0x83),
        clpi_language: Some("eng".into()),
        mpls_coding_type: Some(0x83),
        mpls_language: Some("eng".into()),
    };
    assert_eq!(r.class(), ClpiVsMplsClass::Match);
}

#[test]
fn class_clpi_only_when_mpls_missing() {
    let r = ClpiVsMplsRow {
        clip: String::new(),
        pid: 0x1100,
        clpi_coding_type: Some(0x83),
        clpi_language: Some("eng".into()),
        mpls_coding_type: None,
        mpls_language: None,
    };
    assert_eq!(r.class(), ClpiVsMplsClass::ClpiOnly);
}

#[test]
fn class_mpls_only_when_clpi_missing() {
    let r = ClpiVsMplsRow {
        clip: String::new(),
        pid: 0x1100,
        clpi_coding_type: None,
        clpi_language: None,
        mpls_coding_type: Some(0x90),
        mpls_language: Some("fra".into()),
    };
    assert_eq!(r.class(), ClpiVsMplsClass::MplsOnly);
}

#[test]
fn class_divergent_on_lang_disagreement() {
    let r = ClpiVsMplsRow {
        clip: String::new(),
        pid: 0x1100,
        clpi_coding_type: Some(0x83),
        clpi_language: Some("eng".into()),
        mpls_coding_type: Some(0x83),
        mpls_language: Some("und".into()),
    };
    assert_eq!(r.class(), ClpiVsMplsClass::Divergent);
}

#[test]
fn class_both_coding_missing_divergent_on_lang() {
    // Caller-built row with neither coding_type but disagreeing
    // languages must classify Divergent, not Match.
    let r = ClpiVsMplsRow {
        clip: String::new(),
        pid: 0x1100,
        clpi_coding_type: None,
        clpi_language: Some("eng".into()),
        mpls_coding_type: None,
        mpls_language: Some("fra".into()),
    };
    assert_eq!(r.class(), ClpiVsMplsClass::Divergent);
}

#[test]
fn class_both_coding_missing_match_on_equal_lang() {
    let r = ClpiVsMplsRow {
        clip: String::new(),
        pid: 0x1100,
        clpi_coding_type: None,
        clpi_language: Some("eng".into()),
        mpls_coding_type: None,
        mpls_language: Some("eng".into()),
    };
    assert_eq!(r.class(), ClpiVsMplsClass::Match);
}

#[test]
fn class_counts_sum_rows() {
    let audit = ClpiVsMplsAudit {
        rows: vec![
            ClpiVsMplsRow {
                clip: String::new(),
                pid: 0x1100,
                clpi_coding_type: Some(0x83),
                clpi_language: Some("eng".into()),
                mpls_coding_type: Some(0x83),
                mpls_language: Some("eng".into()),
            }, // Match
            ClpiVsMplsRow {
                clip: String::new(),
                pid: 0x1101,
                clpi_coding_type: Some(0x83),
                clpi_language: Some("fra".into()),
                mpls_coding_type: None,
                mpls_language: None,
            }, // ClpiOnly
            ClpiVsMplsRow {
                clip: String::new(),
                pid: 0x1102,
                clpi_coding_type: None,
                clpi_language: None,
                mpls_coding_type: Some(0x90),
                mpls_language: Some("eng".into()),
            }, // MplsOnly
            ClpiVsMplsRow {
                clip: String::new(),
                pid: 0x1103,
                clpi_coding_type: Some(0x86),
                clpi_language: Some("spa".into()),
                mpls_coding_type: Some(0x86),
                mpls_language: Some("ita".into()),
            }, // Divergent
        ],
    };
    let (co, mo, m, d) = audit.class_counts();
    assert_eq!(co, 1);
    assert_eq!(mo, 1);
    assert_eq!(m, 1);
    assert_eq!(d, 1);
}

// ── Additional hardening tests ─────────────────────────────────────────

/// Spec: coding_type mismatch with matching language → Divergent (not Match).
/// The spec doc says both coding_type AND language must agree for Match.
/// Mutation: only check language for match → coding_type mismatch silently classified as Match.
#[test]
fn class_divergent_on_coding_type_mismatch_same_lang() {
    let r = ClpiVsMplsRow {
        clip: String::new(),
        pid: 0x1100,
        clpi_coding_type: Some(0x83), // TrueHD
        clpi_language: Some("eng".into()),
        mpls_coding_type: Some(0x86), // DTS-HD MA
        mpls_language: Some("eng".into()),
    };
    assert_eq!(r.class(), ClpiVsMplsClass::Divergent);
}

/// Spec: empty rows → class_counts returns (0,0,0,0). Never panics on empty audit.
/// Mutation: access rows[0] unconditionally → panic on empty audit.
#[test]
fn class_counts_empty_audit() {
    let audit = ClpiVsMplsAudit { rows: Vec::new() };
    let (co, mo, m, d) = audit.class_counts();
    assert_eq!((co, mo, m, d), (0, 0, 0, 0));
}

/// Spec: class_counts tuple order is (clpi_only, mpls_only, matches, divergent).
/// Verifies each counter increments the RIGHT slot.
/// Mutation: swap any two counters → wrong slot increments.
#[test]
fn class_counts_each_counter_in_correct_slot() {
    // One of each class — verify tuple slots separately.
    let audit = ClpiVsMplsAudit {
        rows: vec![
            // 2 ClpiOnly
            ClpiVsMplsRow {
                clip: String::new(),
                pid: 1,
                clpi_coding_type: Some(0x83),
                clpi_language: None,
                mpls_coding_type: None,
                mpls_language: None,
            },
            ClpiVsMplsRow {
                clip: String::new(),
                pid: 2,
                clpi_coding_type: Some(0x82),
                clpi_language: None,
                mpls_coding_type: None,
                mpls_language: None,
            },
            // 1 MplsOnly
            ClpiVsMplsRow {
                clip: String::new(),
                pid: 3,
                clpi_coding_type: None,
                clpi_language: None,
                mpls_coding_type: Some(0x90),
                mpls_language: None,
            },
            // 3 Match
            ClpiVsMplsRow {
                clip: String::new(),
                pid: 4,
                clpi_coding_type: Some(0x83),
                clpi_language: Some("eng".into()),
                mpls_coding_type: Some(0x83),
                mpls_language: Some("eng".into()),
            },
            ClpiVsMplsRow {
                clip: String::new(),
                pid: 5,
                clpi_coding_type: Some(0x82),
                clpi_language: Some("fra".into()),
                mpls_coding_type: Some(0x82),
                mpls_language: Some("fra".into()),
            },
            ClpiVsMplsRow {
                clip: String::new(),
                pid: 6,
                clpi_coding_type: Some(0x86),
                clpi_language: Some("deu".into()),
                mpls_coding_type: Some(0x86),
                mpls_language: Some("deu".into()),
            },
            // 1 Divergent
            ClpiVsMplsRow {
                clip: String::new(),
                pid: 7,
                clpi_coding_type: Some(0x83),
                clpi_language: Some("eng".into()),
                mpls_coding_type: Some(0x83),
                mpls_language: Some("spa".into()),
            },
        ],
    };
    let (co, mo, m, d) = audit.class_counts();
    assert_eq!(co, 2, "clpi_only slot");
    assert_eq!(mo, 1, "mpls_only slot");
    assert_eq!(m, 3, "matches slot");
    assert_eq!(d, 1, "divergent slot");
    assert_eq!(co + mo + m + d, audit.rows.len(), "all rows accounted for");
}

// Minimal MPLS: one play item on `clip` whose STN lists one primary audio
// stream `(pid, coding_type, lang)`.
fn build_mpls(clip: &[u8; 5], pid: u16, coding: u8, lang: &[u8; 3]) -> Vec<u8> {
    build_mpls_items(&[clip], pid, coding, lang)
}

// As `build_mpls`, over several play items (STN on the first, as parsed).
fn build_mpls_items(clips: &[&[u8; 5]], pid: u16, coding: u8, lang: &[u8; 3]) -> Vec<u8> {
    build_mpls_stn(clips, Some((pid, coding, lang)))
}

// As above; `None` builds a first item whose STN keeps no stream.
fn build_mpls_stn(clips: &[&[u8; 5]], stream: Option<(u16, u8, &[u8; 3])>) -> Vec<u8> {
    let mut item = Vec::new();
    item.extend_from_slice(clips[0]);
    item.extend_from_slice(b"M2TS");
    item.extend_from_slice(&[0u8; 3]);
    item.extend_from_slice(&0u32.to_be_bytes());
    item.extend_from_slice(&(7000u32 * 45000).to_be_bytes());
    item.extend_from_slice(&[0u8; 12]); // UO mask, misc, still
    let n_audio = u8::from(stream.is_some());
    let mut stn = vec![0u8, 0, 0, 0, 0, n_audio, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0];
    if let Some((pid, coding, lang)) = stream {
        stn.extend_from_slice(&[3, 0x01]);
        stn.extend_from_slice(&pid.to_be_bytes());
        stn.extend_from_slice(&[5, coding, 0x61]);
        stn.extend_from_slice(lang);
    }
    item.extend_from_slice(&stn);
    let mut pl = vec![0u8; 6];
    pl.extend_from_slice(&(clips.len() as u16).to_be_bytes());
    pl.extend_from_slice(&[0u8; 2]);
    pl.extend_from_slice(&(item.len() as u16).to_be_bytes());
    pl.extend_from_slice(&item);
    for clip in &clips[1..] {
        let mut more = clip.to_vec();
        more.extend_from_slice(b"M2TS");
        more.extend_from_slice(&[0u8; 3]);
        more.extend_from_slice(&0u32.to_be_bytes());
        more.extend_from_slice(&(60u32 * 45000).to_be_bytes());
        more.extend_from_slice(&[0u8; 12]);
        pl.extend_from_slice(&(more.len() as u16).to_be_bytes());
        pl.extend_from_slice(&more);
    }
    let pl_len = (pl.len() - 4) as u32;
    pl[0..4].copy_from_slice(&pl_len.to_be_bytes());
    let mut buf = b"MPLS0200".to_vec();
    buf.extend_from_slice(&40u32.to_be_bytes());
    buf.extend_from_slice(&[0u8; 28]);
    buf.extend_from_slice(&pl);
    buf
}

// A PID is scoped to its clip: the same PID in two clips is two streams, and
// each playlist entry is compared with its own clip's CLPI.
#[test]
fn same_pid_in_two_clips_is_compared_per_clip() {
    use crate::consts::coding_type as c;
    use crate::udf::fixture::*;
    let build_clpi = super::super::clpi_orphan_tests::build_clpi;
    let dir = |name: &str, icb: u32, files| DirSpec {
        name: name.to_string(),
        icb_lba: icb,
        dir_data_lba: icb + 1,
        files,
        subdirs: vec![],
    };
    let clipinf = dir(
        "CLIPINF",
        24,
        vec![
            file_with(
                "00000.clpi",
                26,
                8000,
                build_clpi(&[(0x1100, c::AC3, "eng")]),
                false,
            ),
            file_with(
                "00001.clpi",
                27,
                8100,
                build_clpi(&[(0x1100, c::TRUEHD, "eng")]),
                false,
            ),
        ],
    );
    let mpls = build_mpls(b"00001", 0x1100, c::TRUEHD, b"eng");
    let playlist = dir(
        "PLAYLIST",
        30,
        vec![file_with("00800.mpls", 32, 8200, mpls, false)],
    );
    let root = DirSpec {
        name: String::new(),
        icb_lba: 10,
        dir_data_lba: 11,
        files: Vec::new(),
        subdirs: vec![DirSpec {
            name: "BDMV".to_string(),
            icb_lba: 20,
            dir_data_lba: 21,
            files: Vec::new(),
            subdirs: vec![clipinf, playlist],
        }],
    };
    let mut disc = MemDisc::new();
    build_udf_skeleton(&mut disc, 10);
    lay_dir(&mut disc, &root);
    let udf = crate::udf::read_filesystem(&mut disc).expect("fs");

    let a = audit(&mut disc, &udf);
    assert_eq!(a.class_counts(), (0, 0, 1, 0), "{:?}", a.rows);
}

// Each PlayItem has its own STN_table; the parsed (first) one describes only the
// first item's clip, so a later clip is unauditable and gets no row at all.
#[test]
fn mpls_streams_are_keyed_by_the_first_play_item_clip_only() {
    use crate::consts::coding_type as c;
    use crate::udf::fixture::*;
    let build_clpi = super::super::clpi_orphan_tests::build_clpi;
    let dir = |name: &str, icb: u32, files| DirSpec {
        name: name.to_string(),
        icb_lba: icb,
        dir_data_lba: icb + 1,
        files,
        subdirs: vec![],
    };
    let clpi = || build_clpi(&[(0x1100, c::TRUEHD, "eng")]);
    let clipinf = dir(
        "CLIPINF",
        24,
        vec![
            file_with("00001.clpi", 26, 8000, clpi(), false),
            file_with("00002.clpi", 27, 8100, clpi(), false),
        ],
    );
    let mpls = build_mpls_items(&[b"00001", b"00002"], 0x1100, c::TRUEHD, b"eng");
    let playlist = dir(
        "PLAYLIST",
        30,
        vec![file_with("00800.mpls", 32, 8200, mpls, false)],
    );
    let root = DirSpec {
        name: String::new(),
        icb_lba: 10,
        dir_data_lba: 11,
        files: Vec::new(),
        subdirs: vec![DirSpec {
            name: "BDMV".to_string(),
            icb_lba: 20,
            dir_data_lba: 21,
            files: Vec::new(),
            subdirs: vec![clipinf, playlist],
        }],
    };
    let mut disc = MemDisc::new();
    build_udf_skeleton(&mut disc, 10);
    lay_dir(&mut disc, &root);
    let udf = crate::udf::read_filesystem(&mut disc).expect("fs");
    let a = audit(&mut disc, &udf);
    assert_eq!(a.class_counts(), (0, 0, 1, 0), "{:?}", a.rows);
    assert_eq!(a.rows[0].clip, "00001");
}

// Two clips and two playlists: `00800` names one stream of clip 00001, `00801` is `second`.
fn audit_orphan_tree(second: Vec<u8>) -> ClpiVsMplsAudit {
    use crate::consts::coding_type as c;
    use crate::udf::fixture::*;
    let build_clpi = super::super::clpi_orphan_tests::build_clpi;
    let dir = |name: &str, icb: u32, files| DirSpec {
        name: name.to_string(),
        icb_lba: icb,
        dir_data_lba: icb + 1,
        files,
        subdirs: vec![],
    };
    let one = build_clpi(&[(0x1100, c::TRUEHD, "eng"), (0x1200, c::PG, "eng")]);
    let two = build_clpi(&[(0x1100, c::AC3, "fra")]);
    let clipinf = dir(
        "CLIPINF",
        24,
        vec![
            file_with("00001.clpi", 26, 8000, one, false),
            file_with("00002.clpi", 27, 8100, two, false),
        ],
    );
    let a = build_mpls_stn(&[b"00001"], Some((0x1100, c::TRUEHD, b"eng")));
    let playlist = dir(
        "PLAYLIST",
        30,
        vec![
            file_with("00800.mpls", 32, 8200, a, false),
            file_with("00801.mpls", 33, 8300, second, false),
        ],
    );
    let root = DirSpec {
        name: String::new(),
        icb_lba: 10,
        dir_data_lba: 11,
        files: Vec::new(),
        subdirs: vec![DirSpec {
            name: "BDMV".to_string(),
            icb_lba: 20,
            dir_data_lba: 21,
            files: Vec::new(),
            subdirs: vec![clipinf, playlist],
        }],
    };
    let mut disc = MemDisc::new();
    build_udf_skeleton(&mut disc, 10);
    lay_dir(&mut disc, &root);
    let udf = crate::udf::read_filesystem(&mut disc).expect("fs");
    audit(&mut disc, &udf)
}

// A covered clip's orphan PID is a real CLPI-only row; a first clip whose STN
// kept no stream is not covered, so its CLPI streams get no row.
#[test]
fn covered_clip_orphan_is_clpi_only_and_streamless_stn_covers_nothing() {
    let a = audit_orphan_tree(build_mpls_stn(&[b"00002"], None));
    let orphan = a.rows.iter().find(|r| r.pid == 0x1200).expect("orphan row");
    assert_eq!(
        (orphan.clip.as_str(), orphan.class()),
        ("00001", ClpiVsMplsClass::ClpiOnly)
    );
    assert_eq!(a.class_counts(), (1, 0, 1, 0), "{:?}", a.rows);
}

// Audit one clip `00001` (CLPI `clpi`) against one playlist (`mpls`).
fn audit_one(clpi: Vec<u8>, mpls: Vec<u8>) -> ClpiVsMplsAudit {
    use crate::udf::fixture::*;
    let dir = |name: &str, icb: u32, files| DirSpec {
        name: name.to_string(),
        icb_lba: icb,
        dir_data_lba: icb + 1,
        files,
        subdirs: vec![],
    };
    let clipinf = dir(
        "CLIPINF",
        24,
        vec![file_with("00001.clpi", 26, 8000, clpi, false)],
    );
    let playlist = dir(
        "PLAYLIST",
        30,
        vec![file_with("00800.mpls", 32, 8200, mpls, false)],
    );
    let root = DirSpec {
        name: String::new(),
        icb_lba: 10,
        dir_data_lba: 11,
        files: Vec::new(),
        subdirs: vec![DirSpec {
            name: "BDMV".to_string(),
            icb_lba: 20,
            dir_data_lba: 21,
            files: Vec::new(),
            subdirs: vec![clipinf, playlist],
        }],
    };
    let mut disc = MemDisc::new();
    build_udf_skeleton(&mut disc, 10);
    lay_dir(&mut disc, &root);
    let udf = crate::udf::read_filesystem(&mut disc).expect("fs");
    audit(&mut disc, &udf)
}

// A PID the playlist names but the CLPI lacks is a real MplsOnly row.
#[test]
fn playlist_pid_missing_from_clpi_is_mpls_only() {
    use crate::consts::coding_type as c;
    let build_clpi = super::super::clpi_orphan_tests::build_clpi;
    let a = audit_one(
        build_clpi(&[(0x1200, c::PG, "eng")]),
        build_mpls(b"00001", 0x1100, c::TRUEHD, b"eng"),
    );
    assert_eq!(a.class_counts(), (1, 1, 0, 0), "{:?}", a.rows);
}

// PID 0 never makes a row, and a repeated PID in one clip keeps the first entry.
#[test]
fn pid_zero_is_skipped_and_first_duplicate_pid_wins() {
    use crate::consts::coding_type as c;
    let build_clpi = super::super::clpi_orphan_tests::build_clpi;
    let a = audit_one(
        build_clpi(&[
            (0, c::AC3, "eng"),
            (0x1100, c::TRUEHD, "eng"),
            (0x1100, c::AC3, "fra"),
        ]),
        build_mpls(b"00001", 0x1100, c::TRUEHD, b"eng"),
    );
    assert_eq!(a.rows.len(), 1, "{:?}", a.rows);
    assert_eq!(a.class_counts(), (0, 0, 1, 0), "{:?}", a.rows);
}

// A stream only the bumper clip carries is compared with the bumper's CLPI, not reported as
// missing from the feature's; the bumper's own copy of a shared PID gets no orphan row.
#[test]
fn a_unioned_stream_is_audited_against_the_clip_that_carries_it() {
    use super::super::clpi_orphan_tests::{build_clpi, build_mpls_items};
    use crate::consts::coding_type as c;
    use crate::udf::fixture::*;
    let dir = |name: &str, icb: u32, files| DirSpec {
        name: name.to_string(),
        icb_lba: icb,
        dir_data_lba: icb + 1,
        files,
        subdirs: vec![],
    };
    let bumper = build_clpi(&[(0x1100, c::AC3, "eng"), (0x1105, c::AC3, "fra")]);
    let feature = build_clpi(&[(0x1100, c::TRUEHD, "eng")]);
    let clipinf = dir(
        "CLIPINF",
        24,
        vec![
            file_with("00001.clpi", 26, 8000, bumper, false),
            file_with("00002.clpi", 27, 8100, feature, false),
        ],
    );
    let mpls = build_mpls_items(&[
        (
            b"00001",
            20,
            &[(0x1100, c::AC3, "eng"), (0x1105, c::AC3, "fra")],
        ),
        (b"00002", 7000, &[(0x1100, c::TRUEHD, "eng")]),
    ]);
    let playlist = dir(
        "PLAYLIST",
        30,
        vec![file_with("00800.mpls", 32, 8200, mpls, false)],
    );
    let root = DirSpec {
        name: String::new(),
        icb_lba: 10,
        dir_data_lba: 11,
        files: Vec::new(),
        subdirs: vec![DirSpec {
            name: "BDMV".to_string(),
            icb_lba: 20,
            dir_data_lba: 21,
            files: Vec::new(),
            subdirs: vec![clipinf, playlist],
        }],
    };
    let mut disc = MemDisc::new();
    build_udf_skeleton(&mut disc, 10);
    lay_dir(&mut disc, &root);
    let udf = crate::udf::read_filesystem(&mut disc).expect("fs");
    let a = audit(&mut disc, &udf);
    let rows: Vec<_> = a
        .rows
        .iter()
        .map(|r| (r.clip.as_str(), r.pid, r.class()))
        .collect();
    assert_eq!(
        rows,
        [
            ("00001", 0x1105, ClpiVsMplsClass::Match),
            ("00002", 0x1100, ClpiVsMplsClass::Match),
        ]
    );
}

// An unreadable clip file compares nothing: it is not evidence of an MPLS-only stream.
#[test]
fn a_damaged_clpi_gives_no_rows() {
    use crate::consts::coding_type as c;
    let mpls = build_mpls(b"00001", 0x1100, c::TRUEHD, b"eng");
    let a = audit_one(vec![0; 16], mpls);
    assert!(a.rows.is_empty(), "{:?}", a.rows);
}

#[test]
fn interactive_graphics_are_not_orphans() {
    use crate::consts::coding_type as c;
    let clpi = super::super::clpi_orphan_tests::build_clpi(&[
        (0x1100, c::TRUEHD, "eng"),
        (0x1400, c::IG, ""),
    ]);
    let mpls = build_mpls(b"00001", 0x1100, c::TRUEHD, b"eng");
    let a = audit_one(clpi, mpls);
    assert_eq!(a.class_counts(), (0, 0, 1, 0), "{:?}", a.rows);
}

#[test]
fn an_unreadable_playlist_hides_orphans() {
    let a = audit_orphan_tree(b"not an mpls".to_vec());
    assert_eq!(a.class_counts(), (0, 0, 1, 0), "{:?}", a.rows);
}

// A disc whose CLIPINF holds `clips` (at most 4, clip `n`'s data at `8000 + 100n`) and whose
// PLAYLIST holds `playlists` (playlist `n`'s data at `8500 + 100n`).
fn audit_disc(
    clips: &[(&str, Vec<u8>)],
    playlists: &[(&str, Vec<u8>)],
) -> (crate::udf::fixture::MemDisc, UdfFs) {
    use crate::udf::fixture::*;
    let dir = |name: &str, icb: u32, files| DirSpec {
        name: name.to_string(),
        icb_lba: icb,
        dir_data_lba: icb + 1,
        files,
        subdirs: vec![],
    };
    let files = |of: &[(&str, Vec<u8>)], icb: u32, data: u32| {
        (0u32..)
            .zip(of)
            .map(|(n, (name, body))| file_with(name, icb + n, data + 100 * n, body.clone(), false))
            .collect()
    };
    let clipinf = dir("CLIPINF", 24, files(clips, 26, 8000));
    let playlist = dir("PLAYLIST", 30, files(playlists, 32, 8500));
    let root = DirSpec {
        name: String::new(),
        icb_lba: 10,
        dir_data_lba: 11,
        files: Vec::new(),
        subdirs: vec![DirSpec {
            name: "BDMV".to_string(),
            icb_lba: 20,
            dir_data_lba: 21,
            files: Vec::new(),
            subdirs: vec![clipinf, playlist],
        }],
    };
    let mut disc = MemDisc::new();
    build_udf_skeleton(&mut disc, 10);
    lay_dir(&mut disc, &root);
    let udf = crate::udf::read_filesystem(&mut disc).expect("fs");
    (disc, udf)
}

#[test]
fn a_pid_a_later_play_item_repeats_is_no_orphan() {
    use super::super::clpi_orphan_tests::{build_clpi, build_mpls_items};
    use crate::consts::coding_type as c;
    let both = [(0x1100, c::TRUEHD, "eng"), (0x1101, c::AC3, "fra")];
    let (mut disc, udf) = audit_disc(
        &[
            ("00001.clpi", build_clpi(&both)),
            ("00002.clpi", build_clpi(&both)),
        ],
        &[
            (
                "00001.mpls",
                build_mpls_items(&[(b"00002", 20, &[(0x1100, c::TRUEHD, "eng")])]),
            ),
            (
                "00800.mpls",
                build_mpls_items(&[(b"00001", 7000, &both), (b"00002", 20, &both)]),
            ),
        ],
    );
    let a = audit(&mut disc, &udf);
    assert_eq!(a.class_counts(), (0, 0, 3, 0), "{:?}", a.rows);
}

#[test]
fn a_clip_no_row_needs_is_not_read() {
    use super::super::clpi_orphan_tests::{build_clpi, build_mpls_items};
    use crate::consts::coding_type as c;
    use crate::udf::fixture::{FaultyDisc, PART_START, bad_sector};
    let one = [(0x1100, c::TRUEHD, "eng")];
    let (disc, udf) = audit_disc(
        &[
            ("00001.clpi", build_clpi(&one)),
            ("00002.clpi", build_clpi(&one)),
        ],
        &[(
            "00800.mpls",
            build_mpls_items(&[(b"00001", 7000, &one), (b"00002", 20, &one)]),
        )],
    );
    let mut disc = FaultyDisc::new(disc, &[], bad_sector, 0);
    audit(&mut disc, &udf);
    assert!(!disc.reads.contains(&(PART_START + 8100)));
    assert!(disc.reads.contains(&(PART_START + 8000)));
}

#[test]
fn a_video_a_later_play_item_may_list_is_no_orphan() {
    use super::super::clpi_orphan_tests::{build_clpi, build_mpls_items};
    use crate::consts::coding_type as c;
    let one = [(0x1100, c::TRUEHD, "eng")];
    let (mut disc, udf) = audit_disc(
        &[
            ("00001.clpi", build_clpi(&one)),
            (
                "00002.clpi",
                build_clpi(&[(0x1100, c::TRUEHD, "eng"), (0x1012, c::H264, "")]),
            ),
        ],
        &[
            ("00001.mpls", build_mpls_items(&[(b"00002", 20, &one)])),
            (
                "00800.mpls",
                build_mpls_items(&[(b"00001", 7000, &one), (b"00002", 20, &one)]),
            ),
        ],
    );
    let a = audit(&mut disc, &udf);
    assert_eq!(a.class_counts(), (0, 0, 2, 0), "{:?}", a.rows);
}

#[test]
fn too_many_later_clips_hide_orphans() {
    use super::super::clpi_orphan_tests::build_clpi;
    use crate::consts::coding_type as c;
    let (mut disc, udf) = audit_disc(
        &[(
            "00001.clpi",
            build_clpi(&[(0x1100, c::TRUEHD, "eng"), (0x1200, c::PG, "eng")]),
        )],
        &[
            (
                "00800.mpls",
                build_mpls_stn(&[b"00001"], Some((0x1100, c::TRUEHD, b"eng"))),
            ),
            (
                "00801.mpls",
                build_mpls_stn(&[b"00002", b"00003", b"00004", b"00005"], None),
            ),
        ],
    );
    let a = audit_within(&mut disc, &udf, 2);
    assert_eq!(a.class_counts(), (0, 0, 1, 0), "{:?}", a.rows);
}

// `(clip, seconds, PG PIDs, picture-in-picture PG PIDs)` of one PlayItem.
type PgItem<'a> = (&'a [u8; 5], u32, &'a [u16], &'a [u16]);

// An MPLS whose PlayItems each list the TrueHD stream 0x1100 and their own PG streams.
fn build_mpls_pg(items: &[PgItem<'_>]) -> Vec<u8> {
    use crate::consts::coding_type as c;
    let mut pl = vec![0u8; 6];
    pl.extend_from_slice(&(items.len() as u16).to_be_bytes());
    pl.extend_from_slice(&[0u8; 2]);
    for (clip, secs, pg, pip) in items {
        let mut item = clip.to_vec();
        item.extend_from_slice(b"M2TS");
        item.extend_from_slice(&[0u8; 3]);
        item.extend_from_slice(&0u32.to_be_bytes());
        item.extend_from_slice(&(secs * 45_000).to_be_bytes());
        item.extend_from_slice(&[0u8; 12]); // UO mask, misc, still
        let mut stn = [0u8; 16];
        stn[5] = 1;
        stn[6] = pg.len() as u8;
        stn[10] = pip.len() as u8;
        item.extend_from_slice(&stn);
        item.extend_from_slice(&[3, 0x01, 0x11, 0x00, 5, c::TRUEHD, 0x61]);
        item.extend_from_slice(b"eng");
        for pid in pg.iter().chain(pip.iter()) {
            item.extend_from_slice(&[3, 0x01]);
            item.extend_from_slice(&pid.to_be_bytes());
            item.extend_from_slice(&[5, c::PG, b'e', b'n', b'g', 0]);
        }
        pl.extend_from_slice(&(item.len() as u16).to_be_bytes());
        pl.extend_from_slice(&item);
    }
    let pl_len = (pl.len() - 4) as u32;
    pl[0..4].copy_from_slice(&pl_len.to_be_bytes());
    let mut buf = b"MPLS0200".to_vec();
    buf.extend_from_slice(&40u32.to_be_bytes());
    buf.extend_from_slice(&[0u8; 28]);
    buf.extend_from_slice(&pl);
    buf
}

// The audit of two clips that both carry the audio stream and the subtitle 0x1205.
fn audit_pg(items: &[PgItem<'_>]) -> ClpiVsMplsAudit {
    use super::super::clpi_orphan_tests::build_clpi;
    use crate::consts::coding_type as c;
    let clpi = || build_clpi(&[(0x1100, c::TRUEHD, "eng"), (0x1205, c::PG, "eng")]);
    let (mut disc, udf) = audit_disc(
        &[("00001.clpi", clpi()), ("00002.clpi", clpi())],
        &[("00800.mpls", build_mpls_pg(items))],
    );
    audit(&mut disc, &udf)
}

#[test]
fn a_subtitle_only_a_later_item_lists_leaves_an_orphan() {
    let a = audit_pg(&[(b"00001", 7000, &[], &[]), (b"00002", 20, &[0x1205], &[])]);
    let row = a.rows.iter().find(|r| r.clip == "00001" && r.pid == 0x1205);
    assert_eq!(
        row.map(|r| r.class()),
        Some(ClpiVsMplsClass::ClpiOnly),
        "{:?}",
        a.rows
    );
}

#[test]
fn a_replaced_pip_subtitle_is_no_orphan() {
    let a = audit_pg(&[
        (b"00001", 7000, &[], &[0x1205]),
        (b"00002", 20, &[0x1205], &[]),
    ]);
    assert!(
        !a.rows.iter().any(|r| r.clip == "00001" && r.pid == 0x1205),
        "{:?}",
        a.rows
    );
}

// Mounts `disc` again with the list of the folder at `icb` stated longer than it is: cut short.
fn cut_list(disc: &mut crate::udf::fixture::MemDisc, icb: u32) -> UdfFs {
    let at = crate::udf::fixture::PART_START + icb;
    let mut block = [0u8; 2048];
    disc.read_sectors(at, 1, &mut block, false).expect("icb");
    block[56..64].copy_from_slice(&(1u64 << 20).to_le_bytes());
    disc.put_bytes(at, &block);
    crate::udf::read_filesystem(disc).expect("fs")
}

#[test]
fn a_cut_playlist_folder_hides_orphans() {
    use super::super::clpi_orphan_tests::build_clpi;
    use crate::consts::coding_type as c;
    let clpi = build_clpi(&[(0x1100, c::TRUEHD, "eng"), (0x1200, c::PG, "eng")]);
    let (mut disc, udf) = audit_disc(
        &[("00001.clpi", clpi)],
        &[(
            "00800.mpls",
            build_mpls(b"00001", 0x1100, c::TRUEHD, b"eng"),
        )],
    );
    let whole = audit(&mut disc, &udf);
    assert_eq!(whole.class_counts(), (1, 0, 1, 0), "{:?}", whole.rows);
    let udf = cut_list(&mut disc, 30);
    let cut = audit(&mut disc, &udf);
    assert_eq!(cut.class_counts(), (0, 0, 1, 0), "{:?}", cut.rows);
}

#[test]
fn a_cut_clip_folder_gives_no_row_for_an_unlisted_clip() {
    use super::super::clpi_orphan_tests::{build_clpi, build_mpls_items};
    use crate::consts::coding_type as c;
    let listed = [(0x1100, c::TRUEHD, "eng"), (0x1101, c::AC3, "fra")];
    let (mut disc, udf) = audit_disc(
        &[("00001.clpi", build_clpi(&[(0x1100, c::TRUEHD, "eng")]))],
        &[
            ("00800.mpls", build_mpls_items(&[(b"00001", 7000, &listed)])),
            (
                "00801.mpls",
                build_mpls_items(&[(b"00002", 20, &[(0x1100, c::TRUEHD, "eng")])]),
            ),
        ],
    );
    let whole = audit(&mut disc, &udf);
    assert_eq!(whole.class_counts(), (0, 2, 1, 0), "{:?}", whole.rows);
    let udf = cut_list(&mut disc, 24);
    let cut = audit(&mut disc, &udf);
    assert_eq!(cut.class_counts(), (0, 1, 1, 0), "{:?}", cut.rows);
    let only = cut
        .rows
        .iter()
        .find(|r| r.class() == ClpiVsMplsClass::MplsOnly);
    assert_eq!(
        only.map(|r| (r.clip.as_str(), r.pid)),
        Some(("00001", 0x1101))
    );
}

#[test]
fn a_clip_folder_a_damaged_parent_hides_gives_no_rows() {
    use super::super::clpi_orphan_tests::build_clpi;
    use crate::consts::coding_type as c;
    use crate::udf::fixture::PART_START;
    let (mut disc, _) = audit_disc(
        &[("00001.clpi", build_clpi(&[(0x1100, c::TRUEHD, "eng")]))],
        &[(
            "00800.mpls",
            build_mpls(b"00001", 0x1100, c::TRUEHD, b"eng"),
        )],
    );
    // `/BDMV`'s list no longer names CLIPINF, and is cut short.
    let mut block = [0u8; 2048];
    disc.read_sectors(PART_START + 21, 1, &mut block, false)
        .expect("list");
    let at = block
        .windows(7)
        .position(|w| w == b"CLIPINF")
        .expect("name");
    block[at..at + 7].copy_from_slice(b"CLIPOLD");
    disc.put_bytes(PART_START + 21, &block);
    let udf = cut_list(&mut disc, 20);
    let a = audit(&mut disc, &udf);
    assert!(a.rows.is_empty(), "{:?}", a.rows);
}
