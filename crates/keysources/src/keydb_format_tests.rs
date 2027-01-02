use super::*;
use crate::test_fixtures::{
    cert_fields, dk_fields, entry_fields, hc_row, hx, key, one_row_in_many_forms,
};

fn bare(title: &str) -> DiscEntry {
    DiscEntry {
        disc_hash: Arc::from("0xaa"),
        title: title.into(),
        ..Default::default()
    }
}

// ── Disc rows ──────────────────────────────────────────────────────────

#[test]
fn a_disc_row_gives_every_field_and_nothing_else() {
    let (k1, k2, k3, k4, k5) = (key(0x11), key(0x22), key(0x33), key(0x44), key(0x55));
    let v = |title| DiscEntry {
        vuk: Some([0x33; 16]),
        ..bare(title)
    };
    let cases = [
        // Every field, and the whole UHD comment.
        (
            format!(
                "SAMPLE_FILM (Sample Film) | D | 2024-01-01 | M | {k1} | I | {k2} | V | {k3} \
                 | U | 1-{k4} 2-{k5} ; MKBv76/BEE/FindVUK 1.74 - VolumeSize: 81309007872 (UHD)"
            ),
            DiscEntry {
                media_key: Some([0x11; 16]),
                vid: Some([0x22; 16]),
                vuk: Some([0x33; 16]),
                unit_keys: vec![(1, [0x44; 16]), (2, [0x55; 16])],
                mkb_version: Some(76),
                volume_size: Some(81_309_007_872),
                is_uhd: true,
                ..bare("SAMPLE_FILM (Sample Film)")
            },
        ),
        // No comment, no metadata; a row with only Unit Keys is enough.
        (
            format!("T | U | 2-{k4}"),
            DiscEntry {
                unit_keys: vec![(2, [0x44; 16])],
                ..bare("T")
            },
        ),
        // A comment glued to the last value, whichever it is.
        (
            format!("T | V | {k3} ; MKBv68/FindVUK 1.24 - VolumeSize: 37672976384 (BD)"),
            DiscEntry {
                mkb_version: Some(68),
                volume_size: Some(37_672_976_384),
                ..v("T")
            },
        ),
        (
            format!("T | M | {k1} ; note"),
            DiscEntry {
                media_key: Some([0x11; 16]),
                ..bare("T")
            },
        ),
        (
            format!("T | I | {k2} ; note"),
            DiscEntry {
                vid: Some([0x22; 16]),
                ..bare("T")
            },
        ),
        // A marker with no number after it.
        (format!("T | V | {k3} ; MKBv/BEE VolumeSize:"), v("T")),
        (format!("T | V | {k3} ; MKBv"), v("T")),
        // The title is kept as it is.
        (format!("FILM) (X | V | {k3}"), v("FILM) (X")),
        (format!("Steins;Gate | V | {k3} ; note"), v("Steins;Gate")),
        (format!("V | V | {k3}"), v("V")),
        (format!(" | V | {k3}"), v("")),
        (
            "T ; MKBv76 (UHD)".into(),
            DiscEntry {
                mkb_version: Some(76),
                is_uhd: true,
                ..bare("T")
            },
        ),
        // A value is not read as a tag, and a tag needs a value.
        (format!("T | V | I | {k2}"), bare("T")),
        (format!("T | I | M | {k1}"), bare("T")),
    ];
    for (row, want) in &cases {
        let row = format!("0xAA = {row}");
        let got = KeyDb::parse_disc_entry(&row).expect(&row);
        assert_eq!(entry_fields(&got), entry_fields(want), "{row}");
        assert!(is_parseable_entry_line(&row), "{row}");
    }
    for tag in ["M", "I", "V", "U"] {
        for rest in [String::new(), format!(" | V | {k3}")] {
            let row = format!("0xaa = T | {tag}{rest}");
            let got = KeyDb::parse_disc_entry(&row).expect(&row);
            assert_eq!(entry_fields(&got), entry_fields(&bare("T")), "{row}");
        }
    }
}

// One bad value is dropped, the rest of the row loads, and the damage is counted and logged.
#[test]
fn a_malformed_key_value_in_a_disc_row_is_counted() {
    let good = key(0x11);
    let (short, long) = (hx(0x11, 15), hx(0x11, 17));
    for (row, units) in [
        ("V | 0x123".to_string(), vec![]),
        ("M | zz".to_string(), vec![]),
        ("I | 0x00".to_string(), vec![]),
        (format!("M | 0x{short}"), vec![]),
        (format!("M | 0x{long}"), vec![]),
        (format!("U | 1-{good} 2-0x12"), vec![(1, [0x11; 16])]),
        (format!("U | 1-0xZZ 2-{good}"), vec![(2, [0x11; 16])]),
    ] {
        let (db, stats) = KeyDb::parse_counted(&format!("0xaa = T | {row}\n"));
        let want = DiscEntry {
            unit_keys: units,
            ..bare("T")
        };
        let got = db.find_disc("0xaa").expect("the row still loads");
        assert_eq!(entry_fields(got), entry_fields(&want), "{row}");
        let damaged = ParseStats {
            disc_damaged: 1,
            ..Default::default()
        };
        assert_eq!(stats, damaged, "{row}");
        assert!(stats.log(), "{row}");
    }
    let (_, stats) = KeyDb::parse_counted(&format!("0xaa = T | V | {good} ; note\n"));
    assert_eq!(stats, ParseStats::default());
    assert!(!stats.log());
}

// A keydb that libaacs reads gives the same keys here.
#[test]
fn a_disc_row_reads_the_same_in_every_form() {
    let want = DiscEntry {
        media_key: Some([0x11; 16]),
        vid: Some([0x22; 16]),
        vuk: Some([0x33; 16]),
        unit_keys: vec![(1, [0x44; 16]), (2, [0x55; 16])],
        mkb_version: Some(76),
        is_uhd: true,
        ..bare("Film")
    };
    for row in one_row_in_many_forms() {
        let (db, stats) = KeyDb::parse_counted(&format!("{row}\n0xbb = Next\n"));
        let got = db.find_disc("0xaa").expect(&row);
        assert_eq!(entry_fields(got), entry_fields(&want), "{row}");
        assert_eq!(stats, ParseStats::default(), "{row}");
        assert_eq!(db.disc_entries.len(), 2, "{row}");
    }
}

#[test]
fn the_title_keys_of_an_hd_dvd_are_read_and_not_exported() {
    let want = DiscEntry {
        title_keys: vec![(1, [0x11; 16]), (3, [0x33; 16])],
        vuk: Some([0x22; 16]),
        ..bare("Film")
    };
    let (k1, k2, k3) = (key(0x11), key(0x22), key(0x33));
    for row in [
        format!("0xaa = Film | V | {k2} | T | 1-{k1} 3-{k3}"),
        format!("0xaa=Film|t|1-{k1}|3-{k3}|v|{k2}"),
    ] {
        let db = KeyDb::parse(&row);
        assert_eq!(entry_fields(&db.disc_entries["0xaa"]), entry_fields(&want));
        assert_eq!(db.to_keydb_cfg(), format!("0xaa = Film | V | {k2}\n"));
    }
}

// The rows of four pieces each: what the strict reading of ` | TAG | value` gives stays, title
// and order too, and the tolerant one only adds to it.
#[test]
fn the_tolerant_forms_take_nothing_from_a_row_that_was_read_before() {
    let (k1, k2) = (key(0x11), key(0x22));
    let (u1, u2) = (format!(" 1-{k1}"), format!(" 2-{k2}"));
    let pieces = [
        " | ", "|", " ", " | M | ", " | V | ", "|i|", " | U | ", " | T | ", "M", "FILM", "zz",
        ";c", &k1, &k2, &u1, &u2,
    ];
    for n in 0..pieces.len().pow(4) {
        let picked = (0..4).map(|i| pieces[n / pieces.len().pow(i) % pieces.len()]);
        let row = format!("0xaa = T{}", picked.collect::<String>());
        let row = row.trim();
        let rest = &row["0xaa = ".len()..];
        let mut old = DiscEntry::default();
        let old_damaged = scan_spaced(rest, |field| old.add(field));
        let (title, _) = rest
            .split_once(" | ")
            .or_else(|| rest.split_once(';'))
            .unwrap_or((rest, ""));

        let (new, damaged) = KeyDb::disc_entry_counted(row).expect(row);
        for (old, new) in [
            (old.media_key, new.media_key),
            (old.vid, new.vid),
            (old.vuk, new.vuk),
        ] {
            assert!(old.is_none() || old == new, "{row}");
        }
        assert!(new.unit_keys.starts_with(&old.unit_keys), "{row}");
        let was_read = old.has_key() || old_damaged > 0;
        if was_read {
            assert!(damaged <= old_damaged, "{row}");
        }
        if was_read || (!new.has_key() && damaged == 0) {
            assert_eq!(new.title, title.trim(), "{row}");
        }
        assert_eq!(disc_row_damaged(row), damaged > 0, "{row}");
    }
}

// A backslash joins a row with the next line, but not with the next row, and not in a comment.
#[test]
fn a_backslash_at_the_end_of_a_line_costs_no_row() {
    let k = key(1);
    let pk = format!("| PK | {k}");
    for (text, titles, pks) in [
        (format!("0xaa = A\\\n0xbb = B\n{pk}"), vec!["A\\", "B"], 1),
        (
            format!("0xaa = A\\\n{pk}\n0xbb = B\\"),
            vec!["A\\", "B\\"],
            1,
        ),
        (
            format!("; note \\\n0xaa = A\n# note \\\n{pk}"),
            vec!["A"],
            1,
        ),
        (
            format!("| PK | \\\n{k}\n0xaa = A \\\nand B"),
            vec!["A  and B"],
            1,
        ),
        (format!("0xaa = \\\n\\\nA\n{pk}\n"), vec!["A"], 1),
    ] {
        let (db, stats) = KeyDb::parse_counted(&text);
        let mut got: Vec<&str> = db.disc_entries.values().map(|e| &*e.title).collect();
        got.sort_unstable();
        assert_eq!(got, titles, "{text}");
        assert_eq!(db.processing_keys.len(), pks, "{text}");
        assert_eq!(stats, ParseStats::default(), "{text}");
    }
}

// Every way in which a row that a user can SEE in the file could silently fail to load.
#[test]
fn a_disc_row_is_found_however_the_file_and_the_query_write_it() {
    let (lower, upper) = (
        "abcdef0123456789abcdef0123456789abcdef01",
        "ABCDEF0123456789ABCDEF0123456789ABCDEF01",
    );
    let v = key(0x33);
    for text in [
        format!("0x{lower} = T | V | {v}"),
        format!("0X{upper} = T | V | {v}\n"),
        format!("\u{feff}0x{lower} = T | V | {v}\n"),
        format!("0x{upper} = T | V | {v}\r\n; note\r\n"),
        format!("   \t0x{lower} = T | V | {v}\n"),
    ] {
        let (db, stats) = KeyDb::parse_counted(&text);
        assert_eq!(stats, ParseStats::default(), "{text:?}");
        assert_eq!(db.disc_entries.len(), 1, "{text:?}");
        for query in [
            format!("0x{lower}"),
            format!("0X{upper}"),
            format!("0x{upper}"),
            lower.into(),
            upper.into(),
            format!("  0x{lower}\t"),
        ] {
            let found = db.find_disc(&query).expect(&query);
            assert_eq!(&*found.disc_hash, format!("0x{lower}"));
            assert_eq!(found.vuk, Some([0x33; 16]));
        }
        assert!(db.find_disc("0xdeadbe").is_none());
    }
}

/// The last row wins, and that one row's keys cannot be reached any more is counted.
#[test]
fn a_duplicate_disc_hash_is_counted_and_the_last_row_wins() {
    let text = format!("0xAA = T | U | 1-{}\n0xaa = T | U | 1-{}\n", key(1), key(2));
    let (db, stats) = KeyDb::parse_counted(&text);
    assert_eq!(db.disc_entries.len(), 1);
    assert_eq!(db.find_disc("0xaa").unwrap().unit_keys, [(1, [2; 16])]);
    let duplicate = ParseStats {
        disc_duplicate: 1,
        ..Default::default()
    };
    assert_eq!(stats, duplicate);
    assert!(stats.log());
}

/// A keydb is a database: EVERY disc row must load, with no count-based cap silently dropping
/// entries. Comfortably past the old cap of 500,000.
#[test]
fn parse_keeps_every_disc_row_no_entry_cap() {
    let k = key(1);
    let n = 600_000;
    let text: String = (0..n)
        .map(|i| format!("0x{i:x} = T | U | 1-{k}\n"))
        .collect();
    let (db, stats) = KeyDb::parse_counted(&text);
    assert_eq!(db.disc_entries.len(), n);
    assert_eq!(stats, ParseStats::default());
}

// A second copy of each hash was ~13 MB across the real keydb's 181k entries.
#[test]
fn disc_hash_is_stored_once_not_twice() {
    let db = KeyDb::parse("0xABCDEF = T\n");
    let (key, entry) = db.disc_entries.iter().next().expect("one entry");
    assert!(Arc::ptr_eq(key, &entry.disc_hash));
}

// ── Global rows ────────────────────────────────────────────────────────

#[test]
fn device_and_processing_keys_load_by_the_shape_of_their_row() {
    let rows = [
        "| DK | DEVICE_KEY 0x01010101010101010101010101010101 ; orphan, no position fields",
        "| DK | DEVICE_KEY 0x02020202020202020202020202020202 | DEVICE_NODE 0x0800 \
         | KEY_UV 0x00000400 | KEY_U_MASK_SHIFT 0x17 ; MKBv01-MKBv48",
        "| PK | 0x03030303030303030303030303030303 ; MKBv64",
        "| DK | DEVICE_KEY 0X0A0B0A0B0A0B0A0B0A0B0A0B0A0B0A0B | DEVICE_NODE 0X0001 \
         | KEY_UV 0X00000002 | KEY_U_MASK_SHIFT 0X03",
    ];
    let mixed: [u8; 16] = std::array::from_fn(|i| 0x0a + (i % 2) as u8);
    let (db, stats) = KeyDb::parse_counted(&rows.join("\n"));
    assert_eq!(
        dk_fields(&db.device_keys),
        [([2; 16], 0x0800, 0x400, 0x17), (mixed, 1, 2, 3),]
    );
    assert_eq!(db.processing_keys, [[1u8; 16], [3; 16]]);
    assert_eq!(stats, ParseStats::default());
    assert!(rows.iter().all(|row| is_parseable_entry_line(row)));
}

#[test]
fn global_rows_read_the_same_in_every_form() {
    let half = hx(7, 8);
    let fields = format!("DEVICE_KEY {} | DEVICE_NODE 0x0800", key(7));
    let rest = "KEY_UV 0x00000400 | KEY_U_MASK_SHIFT 0x17";
    let dk = format!("| DK | {fields} | {rest}");
    for row in [
        dk.to_lowercase(),
        dk.replace(" | ", "|").replace("| DK", "|DK"),
        dk.replace(&half, &format!("{half} ")),
        format!("| DK | {} ; a | {rest} ; b", fields.replace(" |", " ; c |")),
        dk.replace(" | ", " \\\n | "),
    ] {
        let (db, stats) = KeyDb::parse_counted(&row);
        let got = dk_fields(&db.device_keys);
        assert_eq!(got, [([7; 16], 0x0800, 0x400, 0x17)], "{row}");
        assert_eq!(stats, ParseStats::default(), "{row}");
    }
    for row in [
        format!("|pk|{}", key(7)),
        format!("| PK | 0x{half} 0x{half} ; note"),
        format!("| dk | device_key {} ; note", key(7)),
    ] {
        assert_eq!(KeyDb::parse(&row).processing_keys, [[7; 16]], "{row}");
    }
    let hosts = hc_row("HC", 7, "") + &hc_row("HC2", 8, "");
    let want = cert_fields(&KeyDb::parse(&hosts).host_certs);
    assert_eq!(want.len(), 1);
    for text in [hosts.to_lowercase(), hosts.replace("| ", "|")] {
        assert_eq!(cert_fields(&KeyDb::parse(&text).host_certs), want, "{text}");
    }
}

#[test]
fn a_host_cert_keeps_its_bytes_and_its_revocation() {
    // The head of a real certificate, with the host id a caller may choose by, and filler.
    let mut cert: Vec<u8> = vec![0x02, 0x01, 0x00, 0x5c, 0xff, 0xff, 0x80, 0x00, 0x02, 0x10];
    cert.resize(92, 0xcc);
    let row = format!(
        "| HC | HOST_PRIV_KEY 0x{} | HOST_CERT {} ; Revoked in MKBv72\n",
        hx(0x88, 20),
        Hex(&cert)
    );
    let db = KeyDb::parse(&row);
    let want = ([0x88; 20], cert, None, None, Some(72));
    assert_eq!(cert_fields(&db.host_certs), [want]);
}

#[test]
fn an_hc2_row_joins_its_own_hc_row_and_no_other() {
    // (v1 key byte or 0, v2 key byte or 0, revocation), sorted: an export may reorder them.
    let certs = |db: &KeyDb| {
        let all = cert_fields(&db.host_certs).into_iter();
        let mut all: Vec<_> = all
            .map(|(v1, cert, v2, cert2, revoked)| {
                assert_eq!(cert.len(), if v1[0] == 0 { 0 } else { 92 });
                assert_eq!(cert2.map(|c| c.len()), v2.map(|_| 132));
                (v1[0], v2.map_or(0, |k| k[0]), revoked)
            })
            .collect();
        all.sort_unstable();
        all
    };
    let (note70, note82) = (" ; Revoked in MKBv70", " ; Revoked in MKBv82");
    let rejected = "| HC | HOST_PRIV_KEY 0x00 | HOST_CERT 0x00\n".to_string();
    for (rows, want) in [
        (
            vec![hc_row("HC", 1, ""), hc_row("HC", 2, "")],
            vec![(1, 0, None), (2, 0, None)],
        ),
        (
            vec![hc_row("HC", 1, ""), hc_row("HC2", 9, "")],
            vec![(1, 9, None)],
        ),
        // The note may stand on either row; the HC row's own goes first.
        (
            vec![hc_row("HC", 1, ""), hc_row("HC2", 9, note82)],
            vec![(1, 9, Some(82))],
        ),
        (
            vec![hc_row("HC", 1, note70), hc_row("HC2", 9, note82)],
            vec![(1, 9, Some(70))],
        ),
        // With no HC row of its own it is a cert by itself.
        (vec![hc_row("HC2", 9, note82)], vec![(0, 9, Some(82))]),
        (
            vec![
                hc_row("HC", 1, ""),
                hc_row("HC", 2, ""),
                hc_row("HC2", 8, ""),
                hc_row("HC2", 9, ""),
            ],
            vec![(0, 9, None), (1, 0, None), (2, 8, None)],
        ),
        (
            vec![hc_row("HC", 1, ""), rejected, hc_row("HC2", 9, "")],
            vec![(0, 9, None), (1, 0, None)],
        ),
    ] {
        let db = KeyDb::parse(&rows.concat());
        assert_eq!(certs(&db), want, "{want:?}");
        let (again, stats) = KeyDb::parse_counted(&db.to_keydb_cfg());
        assert_eq!(certs(&again), want, "exported {want:?}");
        assert_eq!(stats, ParseStats::default(), "the export has no broken row");
    }
}

// ── Rows that do not load ── each is COUNTED: one that only vanished left a byte-shifted
// download that resolved nothing and logged nothing.
#[test]
fn a_rejected_row_is_counted_by_its_kind_and_loads_nothing() {
    let k = key(1);
    let (dk, node, uv) = (
        format!("| DK | DEVICE_KEY {k}"),
        "| DEVICE_NODE 0x0800",
        "| KEY_UV 0x00000400",
    );
    let shift = "| KEY_U_MASK_SHIFT 0x17";
    let host = |tag: &str, private, cert| {
        let (private, cert) = (hx(0, private), hx(0, cert));
        format!("| {tag} | HOST_PRIV_KEY 0x{private} | HOST_CERT 0x{cert}")
    };
    let stats = ParseStats::default();
    let dk_rejected = ParseStats {
        dk_rejected: 1,
        ..stats
    };
    let pk_rejected = ParseStats {
        pk_rejected: 1,
        ..stats
    };
    let hc_rejected = ParseStats {
        hc_rejected: 1,
        ..stats
    };
    let hc2_rejected = ParseStats {
        hc2_rejected: 1,
        ..stats
    };
    let disc_rejected = ParseStats {
        disc_rejected: 1,
        ..stats
    };
    for (row, want) in [
        ("| DK | DEVICE_KEY 0xZZ".into(), dk_rejected),
        (
            format!("| DK | DEVICE_KEY 0xZZ {node} {uv} {shift}"),
            dk_rejected,
        ),
        // A position field makes it no orphan, and some of them no positioned key.
        (format!("{dk} {node}"), dk_rejected),
        (format!("{dk} {uv}"), dk_rejected),
        (format!("{dk} {shift}"), dk_rejected),
        (format!("{dk} {node} {uv}"), dk_rejected),
        ("| PK | 0xnothex".into(), pk_rejected),
        ("| PK |".into(), pk_rejected),
        ("| PK".into(), pk_rejected),
        // 32 bytes, with a character of more than one.
        (format!("| PK | 0xé{}", hx(1, 15)), pk_rejected),
        (host("HC", 20, 91), hc_rejected),
        (host("HC", 19, 92), hc_rejected),
        (host("HC2", 32, 131), hc2_rejected),
        (host("HC2", 31, 132), hc2_rejected),
        ("0xdeadbeef and no equals sign here".into(), disc_rejected),
        ("0XAABBCC".into(), disc_rejected),
        ("0xaa=TITLE".into(), disc_rejected),
        (format!("0xaa=TITLE|V|{k}0"), disc_rejected),
        // Exported, the first came back as another disc's row (found by fuzzing).
        ("0X =\t   =  =".into(), disc_rejected),
        ("0x = T".into(), disc_rejected),
        ("0xAB CD = T".into(), disc_rejected),
    ] {
        let (db, stats) = KeyDb::parse_counted(&format!("{row}\n| PK | {k}\n"));
        assert_eq!(stats, want, "{row}");
        assert_eq!(stats.rejected(), 1, "{row}");
        assert!(stats.log(), "{row}");
        assert!(!is_parseable_entry_line(&row), "{row}");
        assert_eq!(db.processing_keys, [[1u8; 16]], "the next row loads: {row}");
        assert!(db.device_keys.is_empty() && db.host_certs.is_empty());
        assert!(db.disc_entries.is_empty(), "{row}");
    }
}

#[test]
fn comments_blank_lines_and_other_text_are_no_rows_and_no_error() {
    let (db, stats) = KeyDb::parse_counted("\n; a comment\n# another\n   \njust text, no pipes\n");
    assert!(db.device_keys.is_empty() && db.processing_keys.is_empty());
    assert!(db.disc_entries.is_empty() && db.host_certs.is_empty());
    assert_eq!(stats, ParseStats::default());
}

// ── Export ─────────────────────────────────────────────────────────────

// This text has every kind of row in the form and order of an export.
#[test]
fn an_export_is_the_text_it_was_parsed_from() {
    let text = [
        hc_row("HC2", 9, " ; Revoked in MKBv82"),
        hc_row("HC", 1, " ; Revoked in MKBv72"),
        hc_row("HC2", 2, ""),
        hc_row("HC", 3, ""),
        format!(
            "| DK | DEVICE_KEY {} | DEVICE_NODE 0x0a00 | KEY_UV 0x00000e23 | KEY_U_MASK_SHIFT 0x0b\n",
            key(0x66)
        ),
        format!("| PK | {}\n", key(0x77)),
        format!(
            "0xa0 = Film (A) | M | {} | I | {} | V | {} | U | 1-{} 2-{} ; MKBv76 VolumeSize: 81309007872 (UHD)\n",
            key(1),
            key(2),
            key(3),
            key(4),
            key(5)
        ),
        format!("0xa1 = Steins;Gate | V | {} ; MKBv20\n", key(6)),
        format!("0xa2 = C | U | 1-{} ; VolumeSize: 12345\n", key(7)),
        format!("0xa3 = D | M | {} ; (UHD)\n", key(8)),
        format!("0xa4 = E | I | {}\n", key(9)),
        "0xa5 = F ; MKBv76 VolumeSize: 81309007872 (UHD)\n".into(),
        "0xa6 = G\n".into(),
    ]
    .concat();
    let (db, stats) = KeyDb::parse_counted(&text);
    assert_eq!(stats, ParseStats::default());
    assert_eq!(db.disc_entries.len(), 7);
    assert_eq!(db.to_keydb_cfg(), text);

    let untitled = KeyDb::parse(&format!("0xaa =  | V | {}\n", key(1))).to_keydb_cfg();
    assert_eq!(untitled, format!("0xaa = Unknown | V | {}\n", key(1)));
}

// ── Files ──────────────────────────────────────────────────────────────

// `load_counted` must read the HANDLE it was given, never re-resolve the path (identity
// stamp + bytes must match).
#[cfg(unix)]
#[test]
fn load_counted_reads_the_handle_not_the_path() {
    let dir = crate::test_fixtures::scratch("load-seam");
    let (path, other) = (dir.join("keydb.cfg"), dir.join("replacement.cfg"));
    std::fs::write(&path, "0xaa = Opened\n").unwrap();
    std::fs::write(&other, "0xaa = Replacement\n").unwrap();
    let handle = File::open(&path).unwrap();
    std::fs::rename(&other, &path).unwrap();

    let (db, _) = KeyDb::load_counted(handle, &path).expect("the open handle is still valid");
    assert_eq!(db.find_disc("0xaa").unwrap().title, "Opened");
}

// ── Debug redaction: key material must never reach a log or a panic ────

// Catches a derived `Debug` on our types, and on those of `aacs` that they hold. Every key byte
// is 0x5A, and none may show in hex, in decimal or in a byte array.
#[test]
fn debug_output_holds_no_key_bytes() {
    let host_cert = KeydbHostCert {
        cert: HostCert {
            private_key: [0x5A; 20],
            certificate: vec![0x5A; 92],
            private_key_v2: Some([0x5A; 32]),
            certificate_v2: Some(vec![0x5A; 132]),
        },
        revoked_at_mkb: Some(76),
    };
    let entry = DiscEntry {
        media_key: Some([0x5A; 16]),
        vid: Some([0x5A; 16]),
        vuk: Some([0x5A; 16]),
        unit_keys: vec![(1, [0x5A; 16])],
        title_keys: vec![(1, [0x5A; 16])],
        ..bare("T")
    };
    let mut db = KeyDb::empty();
    db.processing_keys.push([0x5A; 16]);
    db.device_keys.push(DeviceKey {
        key: [0x5A; 16],
        node: 1,
        uv: 2,
        u_mask_shift: 3,
    });
    db.host_certs.push(host_cert);
    db.disc_entries.insert(entry.disc_hash.clone(), entry);

    // The elements too: each is reachable by itself. What is no secret is still printed, and
    // a key that is held is shown as such.
    for (text, shows) in [
        (format!("{db:?}"), "disc_entries_len: 1"),
        (format!("{db:?}"), "processing_keys_len: 1"),
        (format!("{:?}", db.disc_entries), "0xaa"),
        (format!("{:?}", db.disc_entries), "unit_keys_len: 1"),
        (format!("{:?}", db.disc_entries), "title_keys_len: 1"),
        (format!("{:?}", db.host_certs), "76"),
        (format!("{:?}", db.host_certs[0].cert), "<redacted>"),
        (format!("{:?}", db.device_keys), "DeviceKey"),
    ] {
        assert!(text.contains(shows), "{text}");
        for leak in ["90", "5a", "5A"] {
            assert!(!text.contains(leak), "{text}");
        }
        let mut arrays = text.split('[').skip(1);
        assert!(
            !arrays.any(|a| a.starts_with(|c: char| c.is_ascii_digit())),
            "{text}"
        );
    }
    let private_keys = format!("{:?}", db.host_certs[0]);
    assert_eq!(private_keys.matches("<redacted>").count(), 2);
}

// ── A real keydb ───────────────────────────────────────────────────────

/// Run with `KEYDB_PATH=/path/to/keydb.cfg cargo test --release -- --ignored`.
#[test]
#[ignore = "needs a real keydb.cfg: KEYDB_PATH=<path> cargo test -- --ignored"]
fn a_real_keydb_loads_whole_and_its_export_is_stable() {
    let path = std::env::var("KEYDB_PATH").expect("KEYDB_PATH must name a real keydb.cfg");
    let path = Path::new(&path);
    let (db, stats) = KeyDb::load_counted(File::open(path).unwrap(), path).unwrap();
    assert_eq!(stats, ParseStats::default(), "no row lost, none twice");
    assert!(db.disc_entries.len() > 170_000);
    assert_eq!(db.device_keys.len(), 4);
    assert_eq!(db.processing_keys.len(), 3);
    assert!(!db.host_certs.is_empty());

    let export = db.to_keydb_cfg();
    let again = KeyDb::parse(&export);
    assert!(again.to_keydb_cfg() == export, "a second export differs");
    assert_eq!(again.disc_entries.len(), db.disc_entries.len());
    assert_eq!(dk_fields(&again.device_keys), dk_fields(&db.device_keys));
    assert_eq!(again.processing_keys, db.processing_keys);
    assert_eq!(again.host_certs.len(), db.host_certs.len());

    // The columns are what they are taken for: a disc's VUK follows from its MK and VID.
    let (entry, mk, vid, vuk) = db
        .disc_entries
        .values()
        .filter(|e| !e.unit_keys.is_empty())
        .find_map(|e| Some((e, e.media_key?, e.vid?, e.vuk?)))
        .expect("a disc with MK, VID, VUK and Unit Keys");
    assert_eq!(aacs::derive::derive_vuk(&mk, &vid), vuk);
    let found = db.find_disc(&entry.disc_hash).expect("its own hash");
    assert_eq!(found.vuk, Some(vuk));
}
