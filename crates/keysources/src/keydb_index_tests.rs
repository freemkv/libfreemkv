use super::*;
use crate::test_fixtures::{
    cert_fields, dk_fields, entry_fields, hx, key, one_row_in_many_forms, scratch,
};
use std::path::PathBuf;

fn scratch_file(tag: &str, bytes: &[u8]) -> PathBuf {
    let path = scratch(tag).join("keydb.cfg");
    std::fs::write(&path, bytes).unwrap();
    path
}

fn h40(b: u8) -> String {
    format!("0x{}", hx(b, 20))
}

// The odd forms a caller may pass for one stored hash, all of which `find_disc` accepts.
fn query_forms(stored: &str) -> Vec<String> {
    let digits = &stored[2..];
    vec![
        stored.to_string(),
        stored.to_uppercase(),
        format!("0X{}", digits.to_uppercase()),
        format!("0x{}", digits.to_uppercase()),
        digits.to_string(),
        digits.to_uppercase(),
        format!("  {stored}\t"),
        format!("0x0x{digits}"),
        format!("{stored}0"),
        format!("0x{}", &digits[1..]),
    ]
}

// Build the index over `text` and require it to agree with `KeyDb::parse_counted` on
// stats, entry count, global keys, and the answer to every query.
fn assert_parity(tag: &str, text: &str, extra_queries: &[&str]) {
    let path = scratch_file(tag, text.as_bytes());
    let file = File::open(&path).unwrap();
    let index = KeydbIndex::build(&file, &path).expect("index builds");
    let (db, stats) = KeyDb::parse_counted(text);

    assert_eq!(index.stats, stats, "{tag}: parse stats");
    assert_eq!(index.entries(), db.disc_entries.len(), "{tag}: entry count");
    assert_eq!(
        index.keys.processing_keys, db.processing_keys,
        "{tag}: processing keys"
    );
    assert_eq!(
        dk_fields(&index.keys.device_keys),
        dk_fields(&db.device_keys),
        "{tag}: DKs"
    );
    assert_eq!(
        cert_fields(&index.keys.host_certs),
        cert_fields(&db.host_certs),
        "{tag}: host certs"
    );

    let mut queries: Vec<String> = extra_queries.iter().map(|q| q.to_string()).collect();
    for stored in db.disc_entries.keys() {
        queries.extend(query_forms(stored));
    }
    queries.push(format!("0x{}", hx(0x5a, 20)));
    queries.push(String::new());
    queries.push("0x".into());
    for q in &queries {
        let want = db.find_disc(q).map(entry_fields);
        let got = match index.find(&file, q).expect("lookup reads") {
            Lookup::Found(e) => Some(entry_fields(&e)),
            Lookup::Missing => None,
            Lookup::Stale => panic!("{tag}: unchanged file reported stale for {q:?}"),
        };
        assert_eq!(got, want, "{tag}: query {q:?}");
    }
}

#[test]
fn duplicates_resolve_to_the_last_row() {
    let text = format!(
        "{a} = First | U | 1-0x{k1}\n\
         0xaabb = Short1 | V | 0x{k1}\n\
         {a} = Second | U | 1-0x{k2}\n\
         0XAABB = Short2 | V | 0x{k2}\n\
         {up} = Third | U | 1-0x{k3}\n\
         0xAaBb = Short3 | V | 0x{k3}\n\
         {b} = Only | M | 0x{k1}\n",
        a = h40(0x11),
        up = h40(0x11).to_uppercase(),
        b = h40(0x22),
        k1 = hx(0x01, 16),
        k2 = hx(0x02, 16),
        k3 = hx(0x03, 16),
    );
    assert_parity("dupes", &text, &[]);
    let (_, stats) = KeyDb::parse_counted(&text);
    assert_eq!(stats.disc_duplicate, 4, "the fixture must hold duplicates");
}

#[test]
fn bom_crlf_comments_and_a_missing_final_newline_match_the_parser() {
    let text = format!(
        "\u{feff}{a} = Bom Row | U | 1-0x{k} ; MKBv76/BEE - VolumeSize: 81309007872 (UHD)\r\n\
         ; a comment line\r\n\
         # another comment\r\n\
         \r\n\
         \t  {b} = Indented | I | 0x{k} | V | 0x{k}   \r\n\
         {c} = Title Only ; MKBv68\r\n\
         \u{feff}{d} = Bom Not On Line One\n\
         {e} = (Paren) Title | D | 2020-01-01 | M | 0x{k} | I | 0x{k} | V | 0x{k} | U | 1-0x{k} 2-0x{k} ; MKBv77\n\
         \r\n\
         {f} = Last Row No Newline | U | 1-0x{k}",
        a = h40(0x31),
        b = h40(0x32),
        c = h40(0x33),
        d = h40(0x34),
        e = h40(0x35),
        f = h40(0x36),
        k = hx(0x07, 16),
    );
    assert_parity("bom-crlf", &text, &[]);
}

#[test]
fn a_bom_before_a_non_disc_first_line_matches_the_parser() {
    let text = format!(
        "\u{feff}| PK | 0x{k}\n{a} = T | U | 1-0x{k}\n",
        a = h40(0x41),
        k = hx(0x08, 16)
    );
    assert_parity("bom-pk", &text, &[]);
}

#[test]
fn non_40_digit_hashes_and_malformed_rows_match_the_parser() {
    let k = hx(0x09, 16);
    let text = format!(
        "0xaabb = Short | U | 1-0x{k}\n\
         0x1 = One Digit | V | 0x{k}\n\
         0x{d41} = Forty One | V | 0x{k}\n\
         0x{d39} = Thirty Nine | V | 0x{k}\n\
         0x = Empty Hash\n\
         0xzz = Not Hex\n\
         0xaabb=NoSpaces\n\
         0x aabb = Space In Hash\n\
         0x{bad40} = Forty Non Hex\n\
         0xccdd\n\
         0X{upper} = Upper Prefix | U | 1-0x{k}\n\
         | PK | 0xnothex\n\
         | PK | 0x{k}\n\
         | DK | DEVICE_KEY 0xZZ | DEVICE_NODE 0x0800 | KEY_UV 0x00000400 | KEY_U_MASK_SHIFT 0x17\n\
         | DK | DEVICE_KEY 0x{k} | DEVICE_NODE 0x0800 | KEY_UV 0x00000400 | KEY_U_MASK_SHIFT 0x17\n\
         | DK | DEVICE_KEY 0x{k}\n\
         | HC2 | HOST_PRIV_KEY 0x{p32} | HOST_CERT 0x{c132} ; Revoked in MKBv70\n\
         | HC | HOST_PRIV_KEY 0x{p20} | HOST_CERT 0x{c92} ; Revoked in MKBv72\n\
         | HC2 | HOST_PRIV_KEY 0x{p32} | HOST_CERT 0x{c132}\n\
         | HC | HOST_PRIV_KEY 0x{p20} | HOST_CERT 0xshort\n\
         | HC2 | HOST_PRIV_KEY 0x00 | HOST_CERT 0x{c132}\n\
         random junk line\n",
        d41 = "a".repeat(41),
        d39 = "b".repeat(39),
        bad40 = "g".repeat(40),
        upper = "C".repeat(40),
        p32 = hx(0x0a, 32),
        c132 = hx(0x0b, 132),
        p20 = hx(0x0c, 20),
        c92 = hx(0x0d, 92),
    );
    let extra = ["0x1", "1", "0xAABB", "aabb", "0x0xaabb", "0x", "0xzz"];
    assert_parity("odd-and-malformed", &text, &extra);
    let (db, stats) = KeyDb::parse_counted(&text);
    assert!(
        stats.disc_rejected >= 5,
        "the fixture must hold rejected rows"
    );
    assert!(stats.pk_rejected == 1 && stats.dk_rejected == 1);
    assert!(stats.hc_rejected == 1 && stats.hc2_rejected == 1);
    assert_eq!(db.host_certs.len(), 2);
}

#[test]
fn rows_in_other_forms_and_over_lines_match_the_parser() {
    let k = key(9);
    for (n, row) in one_row_in_many_forms().iter().enumerate() {
        let text = format!("{row}\n{} = Next | V | {k}\n{row}", h40(0x61));
        assert_parity(&format!("form-{n}"), &text, &[]);
    }
    for (n, text) in [
        format!(
            "{} = A\\\n0xbb = B\\\n| PK | \\\r\n {k}\n0xcc = C\\",
            h40(0x62)
        ),
        format!("\u{feff}0xaa = \\\n\\\nA | V | \\\n{k}\n; note \\\n0xbb = B"),
        format!("0xaa = A | V | {k} \\\n\n\n0xbb = B \\\n; note \\\n"),
    ]
    .iter()
    .enumerate()
    {
        assert_parity(&format!("lines-{n}"), text, &[]);
    }
}

// As many lines as a download can have: the time must grow with them, not with their square,
// which takes minutes here.
#[test]
fn a_file_of_nothing_but_backslashes_is_read_in_one_pass() {
    let text = "\\\n".repeat(300_000) + "0xaa = T\n";
    let start = std::time::Instant::now();
    assert_parity("backslashes", &text, &["0xaa"]);
    let row = format!("0xaa = T {text}0xbb = U\n");
    assert_parity("backslashes-in-a-row", &row, &["0xaa", "0xbb"]);
    assert!(start.elapsed() < std::time::Duration::from_secs(60));
}

#[test]
fn an_empty_or_comment_only_keydb_matches_the_parser() {
    assert_parity("empty", "", &["0xaabb"]);
    assert_parity("comments", "; nothing\n# here\n\n", &["0xaabb"]);
}

#[test]
fn a_round_tripped_keydb_matches_the_parser() {
    let rows: String = (0u8..64)
        .map(|i| {
            format!(
                "{} = Disc {i} | M | 0x{} | U | 1-0x{} ; MKBv{i}\n",
                h40(i),
                hx(i, 16),
                hx(i.wrapping_add(1), 16)
            )
        })
        .collect();
    let text = KeyDb::parse(&rows).to_keydb_cfg();
    assert_parity("round-trip", &text, &[]);
}

#[test]
fn exact_hex_takes_its_digits_in_either_case_and_nothing_else() {
    assert_eq!(exact_hex(&hx(0xab, 20)), Some([0xab; 20]));
    assert_eq!(exact_hex(&hx(0xab, 20).to_uppercase()), Some([0xab; 20]));
    for bad in [
        hx(0xab, 19),
        format!("{}a", hx(0xab, 20)),
        "g".repeat(40),
        format!("0x{}", hx(0xab, 19)),
        format!(" {} ", hx(0xab, 19)),
    ] {
        assert_eq!(exact_hex::<20>(&bad), None, "{bad:?}");
    }
}

#[test]
fn line_text_strips_endings_and_only_a_first_line_bom() {
    assert_eq!(line_text("a\r\n", false), "a");
    assert_eq!(line_text("a\n", false), "a");
    assert_eq!(line_text("a", false), "a");
    assert_eq!(line_text("\u{feff}a\n", true), "a");
    assert_eq!(line_text("\u{feff}a\n", false), "\u{feff}a");
}

// A handle onto DIFFERENT bytes than were indexed: the row at the indexed offset no
// longer holds the hash, so the lookup reports Stale instead of a wrong entry.
#[test]
fn a_row_that_moved_is_reported_stale() {
    let row = |h: &str, k: u8| format!("{h} = T | U | 1-0x{}\n", hx(k, 16));
    let a = format!("{}{}", row("0xaabb", 1), row("0xccdd", 2));
    let b = format!("{}{}", row("0xccdd", 2), row("0xaabb", 1));
    let pa = scratch_file("stale-a", a.as_bytes());
    let pb = scratch_file("stale-b", b.as_bytes());
    let index = KeydbIndex::build(&File::open(&pa).unwrap(), &pa).unwrap();
    let moved = File::open(&pb).unwrap();
    assert!(matches!(
        index.find(&moved, "0xaabb").unwrap(),
        Lookup::Stale
    ));
    assert!(matches!(
        index.find(&moved, "0xccdd").unwrap(),
        Lookup::Stale
    ));
    assert!(matches!(
        index.find(&moved, "0xeeff").unwrap(),
        Lookup::Missing
    ));

    // A row whose hash is no longer one is stale too.
    let mut bad = a.clone().into_bytes();
    bad[0] = 0xff;
    let pc = scratch_file("stale-utf8", &bad);
    assert!(matches!(
        index.find(&File::open(&pc).unwrap(), "0xaabb").unwrap(),
        Lookup::Stale
    ));
}

// Same bytes, same error (kind AND text) as `KeyDb::load_counted`.
fn assert_same_error(path: &Path) {
    let Err(want) = KeyDb::load_counted(File::open(path).unwrap(), path) else {
        panic!("the loader rejects this file");
    };
    let Err(got) = KeydbIndex::build(&File::open(path).unwrap(), path) else {
        panic!("the index rejects this file");
    };
    assert_eq!(got.kind(), want.kind());
    assert_eq!(got.kind(), std::io::ErrorKind::InvalidData);
    assert_eq!(got.to_string(), want.to_string());
}

// A title or comment in another encoding costs no key. A file without one row is no keydb.
#[test]
fn a_non_utf8_keydb_loads_its_rows_as_the_loader_does() {
    for (tag, text) in [
        (
            "utf8-title",
            &b"0xaabb = Am\xe9lie\n\xff\xfe\n0xccdd = T \\\n\xe9 \xc3"[..],
        ),
        ("utf8-first", b"\xff\n0xaabb = T"),
    ] {
        let path = scratch_file(tag, text);
        let file = File::open(&path).unwrap();
        let index = KeydbIndex::build(&file, &path).expect("index builds");
        let (db, stats) = KeyDb::load_counted(File::open(&path).unwrap(), &path).unwrap();
        assert_eq!(index.entries(), db.disc_entries.len());
        assert_eq!(index.stats, stats);
        assert!(!db.disc_entries.is_empty());
        for (hash, want) in &db.disc_entries {
            let Lookup::Found(got) = index.find(&file, hash).unwrap() else {
                panic!("{tag}: {hash} is in the file");
            };
            assert_eq!(entry_fields(&got), entry_fields(want));
        }
    }
    let title = KeyDb::load(&scratch_file("utf8-load", b"0xaabb = Am\xe9lie\n")).unwrap();
    assert_eq!(title.disc_entries["0xaabb"].title, "Am\u{fffd}lie");
    assert_same_error(&scratch_file("utf8-none", b"; Am\xe9lie\n\xff"));
    assert_same_error(&scratch_file("utf8-only", b"\xff"));
}

// Over the cap wins over bad UTF-8, as in the loader; exactly at the cap is accepted.
#[test]
fn the_size_cap_matches_the_loader_at_both_edges() {
    assert_eq!(MAX_KEYDB_BYTES, 128 * 1024 * 1024);
    let file_of = |tag, start: &[u8], len| {
        let path = scratch_file(tag, start);
        let file = File::options().write(true).open(&path).unwrap();
        file.set_len(len).unwrap();
        path
    };
    let over = file_of("cap-over", b"\xff0xaabb = T\n", MAX_KEYDB_BYTES + 1);
    assert_same_error(&over);
    std::fs::remove_file(&over).unwrap();

    let at = file_of("cap-at", b"0xaabb = T\n", MAX_KEYDB_BYTES);
    let index = KeydbIndex::build(&File::open(&at).unwrap(), &at).expect("at the cap loads");
    assert_eq!(index.entries(), 1);
    let db = KeyDb::load(&at).expect("at the cap loads");
    assert_eq!(db.disc_entries.len(), 1);
    std::fs::remove_file(&at).unwrap();
}

#[test]
fn damaged_key_values_count_the_same_as_the_parser() {
    let k = hx(0x09, 16);
    let text = format!(
        "{a} = T | V | 0x12\n{b} = T | U | 1-0x{k} 2-0x12 ; MKBv1\n{c} = T | V | 0x{k}\n",
        a = h40(0x51),
        b = h40(0x52),
        c = h40(0x53),
    );
    assert_parity("damaged-values", &text, &[]);
}
