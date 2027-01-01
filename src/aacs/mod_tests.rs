//! Surface guards. The public API is the module tree itself (no facade).
//! Touching one representative item per module keeps these as a
//! compile-time contract that the module paths stay stable.

use super::content::ALIGNED_UNIT_LEN;
use super::inf::{disc_hash, disc_hash_hex};
use super::mkb::{AacsVersion, mkb_content_len, walk_mkb};
use super::variant::is_variant_mkb;

#[test]
fn aligned_unit_len_is_three_2048_byte_sectors() {
    // ALIGNED_UNIT_LEN is the AACS aligned-unit size (3 × 2048 = 6144);
    // pin it here so the public constant tracks the spec.
    assert_eq!(ALIGNED_UNIT_LEN, 6144);
    assert_eq!(ALIGNED_UNIT_LEN, 3 * 2048);
}

// Any error but UdfNotFound / DiscRead is a hard failure: a good DUPLICATE copy must not
// mask it.
#[test]
fn read_first_propagates_a_hard_error_without_trying_the_duplicate() {
    use crate::error::Error;
    let candidates = ["/AACS/Unit_Key_RO.inf", "/AACS/DUPLICATE/Unit_Key_RO.inf"];
    let mut tried = Vec::new();
    let out = super::read_first(&candidates, |p| {
        tried.push(p.to_string());
        if p == "/AACS/DUPLICATE/Unit_Key_RO.inf" {
            Ok(vec![0xAA])
        } else {
            Err(Error::DecryptFailed)
        }
    });
    assert!(matches!(out, Err(Error::DecryptFailed)));
    assert_eq!(tried, vec!["/AACS/Unit_Key_RO.inf".to_string()]);
}

// AACS `/AACS/DUPLICATE/` redundancy: a `DiscRead` on the primary managed
// file must fall through to the backup copy, not abort the whole read.
#[test]
fn read_first_falls_through_a_primary_disc_read_to_the_duplicate() {
    use crate::error::Error;
    let candidates = ["/AACS/Unit_Key_RO.inf", "/AACS/DUPLICATE/Unit_Key_RO.inf"];
    let out = super::read_first(&candidates, |p| {
        if p == "/AACS/DUPLICATE/Unit_Key_RO.inf" {
            Ok(vec![0xAA, 0xC5])
        } else {
            Err(Error::DiscRead {
                sector: 42,
                status: Some(0x02),
                sense: None,
            })
        }
    });
    assert_eq!(
        out.unwrap(),
        vec![0xAA, 0xC5],
        "a primary DiscRead must fall through to the DUPLICATE copy"
    );
}

#[test]
fn renamed_decrypted_unit_key_is_read_before_the_duplicate() {
    use crate::error::Error;
    let paths = [
        super::PATH_UNIT_KEY_RO,
        super::PATH_UNIT_KEY_RO_DECRYPTED,
        super::PATH_UNIT_KEY_RO_DUPLICATE,
    ];
    let mut tried = Vec::new();
    let bytes = super::read_first(&paths, |path| {
        tried.push(path.to_string());
        if path == super::PATH_UNIT_KEY_RO_DECRYPTED {
            Ok(vec![0xBA, 0x6B])
        } else {
            Err(Error::UdfNotFound { path: path.into() })
        }
    })
    .unwrap();
    assert_eq!(bytes, [0xBA, 0x6B]);
    assert_eq!(
        tried,
        paths[..2].iter().map(|p| p.to_string()).collect::<Vec<_>>()
    );
}

// When every candidate fails to read, the remembered `DiscRead` propagates
// (more informative than a bare `AacsNoKeys`); a purely absent set yields
// `AacsNoKeys`.
#[test]
fn read_first_propagates_disc_read_only_after_all_candidates_fail() {
    use crate::error::Error;
    let candidates = ["/AACS/Unit_Key_RO.inf", "/AACS/DUPLICATE/Unit_Key_RO.inf"];
    let err = super::read_first(&candidates, |p| {
        if p.contains("DUPLICATE") {
            Err(Error::UdfNotFound { path: p.into() })
        } else {
            Err(Error::DiscRead {
                sector: 7,
                status: None,
                sense: None,
            })
        }
    })
    .unwrap_err();
    assert!(
        matches!(err, Error::DiscRead { sector: 7, .. }),
        "the primary DiscRead must propagate once the DUPLICATE is absent, got {err:?}"
    );

    let all_absent =
        super::read_first(&candidates, |p| Err(Error::UdfNotFound { path: p.into() })).unwrap_err();
    assert!(
        matches!(all_absent, Error::AacsNoKeys),
        "an entirely absent candidate set yields AacsNoKeys, got {all_absent:?}"
    );
}

#[test]
fn version_strides_are_reexported_and_distinct() {
    // V10 (48) vs V20/V21 (64) stride is the load-bearing distinction;
    // confirm the enum re-export is usable and variants are distinct.
    assert_ne!(AacsVersion::V10, AacsVersion::V20);
    assert_ne!(AacsVersion::V20, AacsVersion::V21);
}

#[test]
fn public_helpers_are_callable_by_module_path() {
    // Touch a representative function from each module so a dropped/renamed
    // item fails to compile. Smoke calls, not behavioural assertions.
    let _ =
        !crate::aacs::content::is_clean(&[0u8; ALIGNED_UNIT_LEN], crate::disc::ContentFormat::BdTs);
    let _ = mkb_content_len(&[]);
    let _ = is_variant_mkb(&walk_mkb(&[]));
    let _ = disc_hash_hex(&disc_hash(b"x"));
    let _ = super::derive::resolve_candidate(
        &super::derive::KeyCandidate::Uk(super::types::UnitKey::new(0, [0u8; 16])),
        &[],
        &[],
        None,
        super::mkb::AacsVersion::V10,
    );
}

// ── HD DVD AACS directory / filename discovery ────────────────────────
// Dir/filename are authoring-specific (previously hardcoded to `/ANY!/VTKF000.AACS`);
// verify against Freedom (`AAC!` + `VTKF090`/`VTKF100`) and a BD/UHD disc (no HD DVD dir).

#[test]
fn role_paths_discovers_hddvd_dir_and_globs_all_vtkf_variants() {
    use crate::udf::fixture::*;
    // Freedom-shaped: an `AAC!` dir (NOT `ANY!`) holding MKBROM + two VTKF
    // variants (090/100, NOT 000) + a VTUF usage file (must be excluded),
    // plus the `AAC!_BAK` mirror (must NOT be picked as the AACS dir).
    let mut disc = MemDisc::new();
    let aacs_files = vec![
        file("MKBROM.AACS", 100, 5000, 4096, true),
        file("CONTENT_CERT.AACS", 101, 5100, 2048, true),
        file("VTKF100.AACS", 102, 5200, 2048, true),
        file("VTKF090.AACS", 103, 5300, 2048, true),
        file("VTUF090.AACS", 104, 5400, 2048, true),
    ];
    let bak_files = vec![file("MKBROM.AACS", 110, 6000, 4096, true)];
    let root = DirSpec {
        name: String::new(),
        icb_lba: 10,
        dir_data_lba: 11,
        files: Vec::new(),
        subdirs: vec![
            DirSpec {
                name: "AAC!".to_string(),
                icb_lba: 20,
                dir_data_lba: 21,
                files: aacs_files,
                subdirs: vec![],
            },
            DirSpec {
                name: "AAC!_BAK".to_string(),
                icb_lba: 30,
                dir_data_lba: 31,
                files: bak_files,
                subdirs: vec![],
            },
        ],
    };
    build_udf_skeleton(&mut disc, 10);
    lay_dir(&mut disc, &root);
    let udf = crate::udf::read_filesystem(&mut disc).expect("fs");

    // Discovered structurally (holds MKBROM.AACS) — the real
    // AACS dir, never the `_BAK` mirror.
    let dir = super::find_hddvd_aacs_dir(&udf).expect("aacs dir");
    assert_eq!(dir.name, "AAC!");

    // UnitKey: BD/UHD paths first, then EVERY VTKF*.AACS in sorted order
    // (090 before 100) — NOT hardcoded VTKF000; VTUF (usage) excluded.
    assert_eq!(
        super::role_paths(&udf, super::AacsRole::UnitKey),
        vec![
            super::PATH_UNIT_KEY_RO.to_string(),
            super::PATH_UNIT_KEY_RO_DECRYPTED.to_string(),
            super::PATH_UNIT_KEY_RO_DUPLICATE.to_string(),
            "/AAC!/VTKF090.AACS".to_string(),
            "/AAC!/VTKF100.AACS".to_string(),
        ]
    );
    let mkb = super::role_paths(&udf, super::AacsRole::Mkb);
    assert!(mkb.ends_with(&[
        "/AAC!/MKBROM.AACS".to_string(),
        "/AAC!_BAK/MKBROM.AACS".to_string()
    ]));
    let cert = super::role_paths(&udf, super::AacsRole::ContentCert);
    assert!(cert.ends_with(&[
        "/AAC!/CONTENT_CERT.AACS".to_string(),
        "/AAC!_BAK/CONTENT_CERT.AACS".to_string()
    ]));
}

// "300" HD DVDs keep MKBROM/VTKF/CONTENT_CERT in a plain `/AACS` (mirror `AACS_BAK`):
// found by MKBROM.AACS, not the name, and the mirror is skipped even when listed first.
#[test]
fn a_plain_aacs_directory_holding_mkbrom_is_the_hddvd_aacs_directory() {
    use crate::udf::fixture::*;
    let mut disc = MemDisc::new();
    let dir = |name: &str, lba: u32, files| DirSpec {
        name: name.to_string(),
        icb_lba: lba,
        dir_data_lba: lba + 1,
        files,
        subdirs: vec![],
    };
    let root = DirSpec {
        name: String::new(),
        icb_lba: 10,
        dir_data_lba: 11,
        files: Vec::new(),
        subdirs: vec![
            dir(
                "AACS_BAK",
                30,
                vec![file("MKBROM.AACS", 110, 6000, 4096, true)],
            ),
            dir(
                "AACS",
                20,
                vec![
                    file("MKBROM.AACS", 100, 5000, 4096, true),
                    file("CONTENT_CERT.AACS", 101, 5100, 2048, true),
                    file("VTKF000.AACS", 102, 5200, 2048, true),
                ],
            ),
        ],
    };
    build_udf_skeleton(&mut disc, 10);
    lay_dir(&mut disc, &root);
    let udf = crate::udf::read_filesystem(&mut disc).expect("fs");
    assert_eq!(super::find_hddvd_aacs_dir(&udf).expect("dir").name, "AACS");
    let mkb = super::role_paths(&udf, super::AacsRole::Mkb);
    assert!(mkb.ends_with(&[
        "/AACS/MKBROM.AACS".to_string(),
        "/AACS_BAK/MKBROM.AACS".to_string()
    ]));
    let uk = super::role_paths(&udf, super::AacsRole::UnitKey);
    assert_eq!(uk.last().unwrap(), "/AACS/VTKF000.AACS");
}

// A mirror alone is still used: a damaged primary must not leave the disc unkeyable.
#[test]
fn a_lone_bak_mirror_is_used_when_no_primary_exists() {
    use crate::udf::fixture::*;
    let mut disc = MemDisc::new();
    let root = DirSpec {
        name: String::new(),
        icb_lba: 10,
        dir_data_lba: 11,
        files: Vec::new(),
        subdirs: vec![DirSpec {
            name: "ANY!_BAK".to_string(),
            icb_lba: 20,
            dir_data_lba: 21,
            files: vec![file("MKBROM.AACS", 100, 5000, 4096, true)],
            subdirs: vec![],
        }],
    };
    build_udf_skeleton(&mut disc, 10);
    lay_dir(&mut disc, &root);
    let udf = crate::udf::read_filesystem(&mut disc).expect("fs");
    assert_eq!(
        super::find_hddvd_aacs_dir(&udf).expect("dir").name,
        "ANY!_BAK"
    );
}

// MKBROM.AACS presence is required — else the HD DVD path resolves key files under a
// dir holding none.
#[test]
fn a_bang_suffixed_directory_without_mkbrom_is_not_the_aacs_directory() {
    use crate::udf::fixture::*;
    let mut disc = MemDisc::new();
    let root = DirSpec {
        name: String::new(),
        icb_lba: 10,
        dir_data_lba: 11,
        files: Vec::new(),
        subdirs: vec![DirSpec {
            // Ends in '!' — but carries no MKBROM.AACS, so it is not the
            // HD DVD AACS directory.
            name: "AAC!".to_string(),
            icb_lba: 20,
            dir_data_lba: 21,
            files: vec![
                file("VTKF090.AACS", 102, 5200, 2048, true),
                file("CONTENT_CERT.AACS", 103, 5300, 2048, true),
            ],
            subdirs: vec![],
        }],
    };
    build_udf_skeleton(&mut disc, 10);
    lay_dir(&mut disc, &root);
    let udf = crate::udf::read_filesystem(&mut disc).expect("fs");

    assert!(
        super::find_hddvd_aacs_dir(&udf).is_none(),
        "a '!' directory without MKBROM.AACS is not the AACS directory"
    );
    assert_eq!(
        super::role_paths(&udf, super::AacsRole::UnitKey),
        vec![
            super::PATH_UNIT_KEY_RO.to_string(),
            super::PATH_UNIT_KEY_RO_DECRYPTED.to_string(),
            super::PATH_UNIT_KEY_RO_DUPLICATE.to_string(),
        ],
        "no HD DVD candidates may be appended from a directory that was \
             never identified as the AACS directory"
    );
}

#[test]
fn role_paths_bd_uhd_disc_yields_no_hddvd_candidates() {
    use crate::udf::fixture::*;
    // A `/AACS/` tree (BD/UHD) has no '!' directory → discovery finds none
    // and the candidate list is exactly the static BD/UHD paths.
    let mut disc = MemDisc::new();
    let root = DirSpec {
        name: String::new(),
        icb_lba: 10,
        dir_data_lba: 11,
        files: Vec::new(),
        subdirs: vec![DirSpec {
            name: "AACS".to_string(),
            icb_lba: 20,
            dir_data_lba: 21,
            files: vec![
                file("Unit_Key_RO.inf", 100, 5000, 2048, true),
                file("MKB_RO.inf", 101, 5100, 2048, true),
            ],
            subdirs: vec![],
        }],
    };
    build_udf_skeleton(&mut disc, 10);
    lay_dir(&mut disc, &root);
    let udf = crate::udf::read_filesystem(&mut disc).expect("fs");

    assert!(super::find_hddvd_aacs_dir(&udf).is_none());
    assert_eq!(
        super::role_paths(&udf, super::AacsRole::UnitKey),
        vec![
            super::PATH_UNIT_KEY_RO.to_string(),
            super::PATH_UNIT_KEY_RO_DECRYPTED.to_string(),
            super::PATH_UNIT_KEY_RO_DUPLICATE.to_string(),
        ]
    );
    // MKB fallback is the DUPLICATE copy of MKB_RO (libaacs `_mkb_open`), never
    // MKB_RW.inf — a different MKB that derives a different Media Key.
    assert_eq!(
        super::role_paths(&udf, super::AacsRole::Mkb),
        vec![
            "/AACS/MKB_RO.inf".to_string(),
            "/AACS/DUPLICATE/MKB_RO.inf".to_string(),
        ]
    );
}

// A Stop, a source that is gone and a dead bus end the walk at the first copy. A sector that
// only hangs the drive never gets here as a bus fault: the scan's reads tell the two apart.
#[test]
fn read_first_ends_at_once_on_a_stop_or_a_dead_source() {
    use crate::error::Error;
    let stops: [fn() -> Error; 3] = [
        || Error::Halted,
        || Error::SourceTerminated,
        crate::udf::fixture::timed_out,
    ];
    for stop in stops {
        let mut tried = 0;
        let err = super::read_first(&["primary", "duplicate"], |_| {
            tried += 1;
            Err(stop())
        })
        .unwrap_err();
        assert_eq!(err.code(), stop().code());
        assert_eq!(tried, 1);
    }
}

// An HD DVD with the Title Key Files `vtkf` and the playlists `vplst`, in directory order.
fn hddvd_unit_key_paths(vtkf: &[&str], vplst: &[&str]) -> Vec<String> {
    let sized: Vec<_> = vtkf.iter().map(|&n| (n, 2048)).collect();
    hddvd_unit_key_paths_sized(&sized, vplst)
}

// As `hddvd_unit_key_paths`, each Title Key File of the size given.
fn hddvd_unit_key_paths_sized(vtkf: &[(&str, u64)], vplst: &[&str]) -> Vec<String> {
    use crate::udf::fixture::*;
    let files = |names: &[(&str, u64)], icb: u32, data: u32| -> Vec<_> {
        (0u32..)
            .zip(names)
            .map(|(i, &(n, size))| file(n, icb + i, data + i * 10, size, true))
            .collect()
    };
    let vplst: Vec<_> = vplst.iter().map(|&n| (n, 2048)).collect();
    let dir = |name: &str, lba: u32, files| DirSpec {
        name: name.to_string(),
        icb_lba: lba,
        dir_data_lba: lba + 1,
        files,
        subdirs: vec![],
    };
    let mut aacs = vec![file("MKBROM.AACS", 100, 5000, 4096, true)];
    aacs.extend(files(vtkf, 101, 5100));
    let mut disc = MemDisc::new();
    let root = DirSpec {
        name: String::new(),
        icb_lba: 10,
        dir_data_lba: 11,
        files: Vec::new(),
        subdirs: vec![
            dir("AACS", 20, aacs),
            dir("ADV_OBJ", 30, files(&vplst, 120, 6000)),
        ],
    };
    build_udf_skeleton(&mut disc, 10);
    lay_dir(&mut disc, &root);
    let udf = crate::udf::read_filesystem(&mut disc).expect("fs");
    super::role_paths(&udf, super::AacsRole::UnitKey).split_off(3)
}

// `[HD]` §3.4: "There is a name convention: VPLST%%%.XPL shall be accompanied by
// VTKF%%%.AACS". The titles come from the highest-numbered playlist, so its keys come first.
#[test]
fn the_title_key_file_of_the_playlist_in_use_is_tried_first() {
    let two = ["VTKF100.AACS", "VTKF090.AACS"];
    let (p090, p100) = ("/AACS/VTKF090.AACS", "/AACS/VTKF100.AACS");
    let cases: [(&[&str], [&str; 2]); 6] = [
        (&["VPLST100.XPL"], [p100, p090]),
        (&["vplst100.xpl", "VPLST090.XPL"], [p100, p090]),
        (&["VPLST090.XPL", "VPLST100.XPL"], [p100, p090]),
        // No playlist, or none with a file of its number: sorted by name, as ever.
        (&[], [p090, p100]),
        (&["VPLST000.XPL"], [p090, p100]),
        (&["VPLST.XPL"], [p090, p100]),
    ];
    for (vplst, want) in cases {
        assert_eq!(hddvd_unit_key_paths(&two, vplst), want, "{vplst:?}");
    }
    // One file is used whatever the playlist is called.
    assert_eq!(
        hddvd_unit_key_paths(&["VTKF000.AACS"], &["VPLST100.XPL"]),
        ["/AACS/VTKF000.AACS"]
    );
}

// The backup directory holds a copy of the content certificate too, tried after both primaries.
#[test]
fn the_content_certificate_falls_back_to_its_duplicate() {
    use crate::udf::fixture::*;
    let mut disc = MemDisc::new();
    let root = DirSpec {
        name: String::new(),
        icb_lba: 10,
        dir_data_lba: 11,
        files: Vec::new(),
        subdirs: vec![],
    };
    build_udf_skeleton(&mut disc, 10);
    lay_dir(&mut disc, &root);
    let udf = crate::udf::read_filesystem(&mut disc).expect("fs");
    assert_eq!(
        super::role_paths(&udf, super::AacsRole::ContentCert),
        [
            "/AACS/Content000.cer",
            "/AACS/Content001.cer",
            "/AACS/DUPLICATE/Content000.cer",
            "/AACS/DUPLICATE/Content001.cer",
        ]
    );
}

// An image holds a lost sector as zeros: such a primary is passed over for the duplicate.
#[test]
fn read_first_passes_a_blank_primary_over_for_the_duplicate() {
    use crate::error::Error;
    let candidates = ["/AACS/Unit_Key_RO.inf", "/AACS/DUPLICATE/Unit_Key_RO.inf"];
    let read = |duplicate: fn() -> crate::error::Result<Vec<u8>>| {
        super::read_first(&candidates, |p| {
            if p.contains("DUPLICATE") {
                duplicate()
            } else {
                Ok(vec![0; 4096])
            }
        })
        .unwrap()
    };
    assert_eq!(read(|| Ok(vec![0xAA])), [0xAA]);
    assert_eq!(read(|| Ok(vec![0; 4096])), [0; 4096]);
    assert_eq!(
        read(|| Err(Error::DiscRead {
            sector: 1,
            status: None,
            sense: None,
        })),
        [0; 4096]
    );
    assert_eq!(read(|| Err(Error::DecryptFailed)), [0; 4096]);
}

// An image's bad range over the primary leaves the duplicate to read.
#[test]
fn read_first_passes_a_bad_range_over_for_the_duplicate() {
    use crate::udf::fixture::failed_read_call;
    let candidates = ["/AACS/Unit_Key_RO.inf", "/AACS/DUPLICATE/Unit_Key_RO.inf"];
    let got = super::read_first(&candidates, |p| {
        if p.contains("DUPLICATE") {
            Ok(vec![0xAA])
        } else {
            Err(failed_read_call())
        }
    });
    assert!(matches!(&got, Ok(b) if b == &[0xAA]), "{got:?}");
    let got = super::read_first(&candidates, |_| Err(failed_read_call()));
    assert!(
        matches!(got, Err(crate::error::Error::IoError { .. })),
        "{got:?}"
    );
}

// A dead bus reported on a read ends the walk like any other.
#[test]
fn read_first_ends_at_once_on_a_dead_bus_read() {
    let mut tried = 0;
    let got = super::read_first(&["primary", "duplicate"], |_| {
        tried += 1;
        Err(crate::error::Error::DiscRead {
            sector: 1,
            status: Some(crate::scsi::SCSI_STATUS_TRANSPORT_FAILURE),
            sense: None,
        })
    });
    assert!(got.is_err());
    assert_eq!(tried, 1);
}

// A Title Key File is a fixed 2480 bytes: one far past that is none, and is not read.
#[test]
fn an_oversized_title_key_file_is_no_candidate() {
    let files = [("VTKF000.AACS", 64 << 20), ("VTKF001.AACS", 2480)];
    assert_eq!(
        hddvd_unit_key_paths_sized(&files, &[]),
        ["/AACS/VTKF001.AACS"]
    );
}

#[test]
fn a_title_key_file_is_sized_as_its_path_opens_it() {
    let shadowed = [
        ("VTKF000.AACS", 64 << 20),
        ("vtkf000.aacs", 2480),
        ("VTKF001.AACS", 2480),
    ];
    assert_eq!(
        hddvd_unit_key_paths_sized(&shadowed, &[]),
        ["/AACS/VTKF001.AACS"]
    );
    let twice = [("VTKF001.AACS", 2480), ("vtkf001.aacs", 2480)];
    assert_eq!(
        hddvd_unit_key_paths_sized(&twice, &[]),
        ["/AACS/VTKF001.AACS"]
    );
}

// An image holds a lost sector as zeros: one inside a key file gives way to a whole copy.
#[test]
fn read_first_prefers_a_whole_copy_to_one_with_a_lost_sector() {
    use crate::error::{Error, Result};
    use crate::udf::fixture::failed_read_call;
    let candidates = ["/AACS/Unit_Key_RO.inf", "/AACS/DUPLICATE/Unit_Key_RO.inf"];
    let holed = [[1u8; 2048], [0; 2048], [1; 2048]].concat();
    let read = |dup: Result<Vec<u8>>| {
        let mut dup = Some(dup);
        super::read_first(&candidates, |p| {
            if p.contains("DUPLICATE") {
                dup.take().expect("read once")
            } else {
                Ok(holed.clone())
            }
        })
        .expect("a copy")
    };
    assert_eq!(read(Ok(vec![0xAA])), [0xAA]);
    // `.bak` is the renamed `.inf`: a copy of the same file.
    let renamed = ["/AACS/Unit_Key_RO.inf", "/AACS/Unit_Key_RO.bak"];
    let got = super::read_first(&renamed, |p| match p.ends_with(".bak") {
        true => Ok(vec![0xAA]),
        false => Ok(holed.clone()),
    });
    assert_eq!(got.expect("a copy"), [0xAA]);
    let missing = Error::UdfNotFound {
        path: String::new(),
    };
    assert!(read(Err(missing)) == holed);
    let bad = Error::DiscRead {
        sector: 7,
        status: None,
        sense: None,
    };
    assert!(read(Err(bad)) == holed);
    assert!(read(Err(failed_read_call())) == holed);
    let also_holed = [[2u8; 2048], [0; 2048], [2; 2048]].concat();
    assert!(read(Ok(also_holed)) == holed);
}

// A lost sector in one certificate does not bring in the other one.
#[test]
fn a_lost_sector_does_not_bring_in_another_file() {
    let candidates = ["/AACS/Content000.cer", "/AACS/Content001.cer"];
    let holed = [[1u8; 2048], [0; 2048], [1; 2048]].concat();
    let got = super::read_first(&candidates, |p| {
        assert!(p.ends_with("000.cer"), "{p}");
        Ok(holed.clone())
    });
    assert!(got.expect("the first") == holed);
}

#[test]
fn zero_padding_at_the_end_is_no_lost_sector() {
    let file = [[1u8; 2048], [0; 2048], [0; 2048]].concat();
    let mut reads = 0;
    let got = super::read_first(&["primary", "duplicate"], |_| {
        reads += 1;
        Ok(file.clone())
    });
    assert!(got.expect("the first") == file);
    assert_eq!(reads, 1);
}

// The key block starts at the offset in bytes 0..4 and counts its units first (KS-12, KS-14). A
// copy that lost the sector they lie in ends in zeros, as padding does.
#[test]
fn a_key_file_that_lost_its_last_sector_gives_way_to_its_copy() {
    use crate::error::{Error, Result};
    let candidates = ["/AACS/Unit_Key_RO.inf", "/AACS/DUPLICATE/Unit_Key_RO.inf"];
    let mut head = vec![1u8; 2048];
    head[..4].copy_from_slice(&0x800u32.to_be_bytes());
    let mut keys = vec![0u8; 2048];
    keys[..2].copy_from_slice(&1u16.to_be_bytes());
    keys[48..64].fill(5);
    let zeros = vec![0u8; 2048];
    let lost = [head.clone(), zeros.clone()].concat();
    let whole = [head.clone(), keys.clone()].concat();
    let read = |first: &[u8], dup: Result<Vec<u8>>| {
        let mut dup = Some(dup);
        super::read_first(&candidates, |p| {
            if p.contains("DUPLICATE") {
                dup.take().expect("read once")
            } else {
                Ok(first.to_vec())
            }
        })
        .expect("a copy")
    };
    assert!(read(&lost, Ok(whole.clone())) == whole);
    // 60 units: the last key lies in the third sector.
    let mut block = vec![5u8; 4096];
    block[..2].copy_from_slice(&60u16.to_be_bytes());
    let many = [head.clone(), block].concat();
    let mut cut = many.clone();
    cut[4096..].fill(0);
    assert!(read(&cut, Ok(many.clone())) == many);
    // Padding behind a whole key block is no loss: the duplicate is not asked.
    let padded = [head, keys, zeros.clone(), zeros].concat();
    assert!(read(&padded, Ok(whole.clone())) == padded);
    let missing = Error::UdfNotFound {
        path: String::new(),
    };
    assert!(read(&lost, Err(missing)) == lost);
}

#[test]
fn a_damaged_hddvd_key_file_is_read_from_its_mirror() {
    use crate::error::Error;
    use crate::udf::fixture::*;
    let dir = |name: &str, icb: u32, files| DirSpec {
        name: name.to_string(),
        icb_lba: icb,
        dir_data_lba: icb + 1,
        files,
        subdirs: vec![],
    };
    let keys = |base: u32, vtkf: &str| {
        vec![
            file("MKBROM.AACS", base, base * 50, 4096, true),
            file("CONTENT_CERT.AACS", base + 1, base * 50 + 10, 2048, true),
            file(vtkf, base + 2, base * 50 + 20, 2048, true),
        ]
    };
    let mut primary = keys(100, "VTKF000.AACS");
    primary.push(file("VTKF001.AACS", 103, 5030, 2048, true));
    let root = DirSpec {
        name: String::new(),
        icb_lba: 10,
        dir_data_lba: 11,
        files: Vec::new(),
        subdirs: vec![
            dir("ANY!", 20, primary),
            dir("any!_bak", 30, keys(110, "vtkf000.aacs")),
        ],
    };
    let mut disc = MemDisc::new();
    build_udf_skeleton(&mut disc, 10);
    lay_dir(&mut disc, &root);
    let udf = crate::udf::read_filesystem(&mut disc).expect("fs");

    let paths = super::role_paths(&udf, super::AacsRole::UnitKey);
    assert_eq!(
        paths[3..],
        [
            "/ANY!/VTKF000.AACS",
            "/any!_bak/VTKF000.AACS",
            "/ANY!/VTKF001.AACS"
        ]
    );
    for (role, name) in [
        (super::AacsRole::Mkb, "MKBROM.AACS"),
        (super::AacsRole::ContentCert, "CONTENT_CERT.AACS"),
    ] {
        let paths = super::role_paths(&udf, role);
        assert!(paths.ends_with(&[format!("/ANY!/{name}"), format!("/any!_bak/{name}")]));
    }
    let got = super::read_first(&paths, |p| {
        if p.starts_with("/AACS/") {
            Err(Error::UdfNotFound {
                path: String::new(),
            })
        } else if p.starts_with("/ANY!/") {
            Err(Error::DiscRead {
                sector: 7,
                status: None,
                sense: None,
            })
        } else {
            Ok(vec![7])
        }
    });
    assert_eq!(got.expect("the mirror"), [7]);
}

#[test]
fn another_playlists_key_file_is_not_used_silently() {
    use crate::error::{Error, Result};
    let read = |candidates: [&str; 2], first: Result<Vec<u8>>| {
        let mut first = Some(first);
        let (got, events) = crate::testlog::capture(|| {
            super::read_first(&candidates, |p| {
                if p == candidates[0] {
                    first.take().expect("read once")
                } else {
                    Ok(vec![1])
                }
            })
        });
        assert_eq!(got.expect("the second"), [1]);
        events
    };
    let bad = || {
        Err(Error::DiscRead {
            sector: 7,
            status: None,
            sense: None,
        })
    };
    let files = ["/AACS/VTKF000.AACS", "/AACS/VTKF001.AACS"];
    for first in [bad(), Ok(vec![0; 2480])] {
        let events = read(files, first);
        assert!(
            events.iter().any(|e| e.level == tracing::Level::WARN
                && e.field("lost") == Some(files[0])
                && e.field("used") == Some(files[1])),
            "{events:?}"
        );
    }
    // A copy of the same file stands in for nothing else.
    let copies = ["/AACS/Unit_Key_RO.inf", "/AACS/DUPLICATE/Unit_Key_RO.inf"];
    let events = read(copies, bad());
    assert!(
        events.iter().all(|e| e.field("lost").is_none()),
        "{events:?}"
    );
}
