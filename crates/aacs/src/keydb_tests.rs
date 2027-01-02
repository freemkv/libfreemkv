use super::*;

const DISC: [u8; 20] = [0xAB; 20];

fn read(text: &str) -> KeyDb {
    let mut db = KeyDb::default();
    db.read(text.as_bytes(), &DISC).expect("read");
    db
}

fn disc(rest: &str) -> DiscKeys {
    let db = read(&format!("0x{} = {rest}\n", "AB".repeat(20)));
    db.disc.expect("entry")
}

fn key(byte: u8) -> String {
    format!("0x{}", format!("{byte:02X}").repeat(16))
}

#[test]
fn every_kind_of_key_of_the_disc() {
    let [m, i, v, a, b] = [1, 2, 3, 4, 5].map(key);
    let d = disc(&format!(
        "A title; with = signs | D | 2007-01-31 | M | {m} | I | {i} | B | 1-0x22 | V | {v} | P | \
         1-{a} | U | 1-{a} | 2-{b} | T | 7-{b} ; MKBv12 | V | {a}"
    ));
    assert_eq!(d.media_key, Some([1; 16]));
    assert_eq!(d.volume_id, Some([2; 16]));
    assert_eq!(d.volume_key, Some([3; 16]), "what follows `;` is a comment");
    assert_eq!(d.unit_keys, [(1, [4; 16]), (2, [5; 16])]);
    assert_eq!(d.title_keys, [(7, [5; 16])]);
}

// As libaacs takes them: tags in any case, blanks anywhere, a key in parts.
#[test]
fn the_form_of_a_line_is_free() {
    let half = "0x0909090909090909";
    let text = format!("t|v|{half}\t{half}|u|1 - {} 2-{half} {half}", key(8));
    let d = disc(&text);
    assert_eq!(d.volume_key, Some([9; 16]));
    assert_eq!(d.unit_keys, [(1, [8; 16]), (2, [9; 16])]);
    // A line goes on after a backslash, with any line end.
    for end in ["\n", "\r\n"] {
        let d = disc(&format!("t \\{end} | V | \\{end}{}{end}", key(7)));
        assert_eq!(d.volume_key, Some([7; 16]));
    }
}

#[test]
fn a_value_that_is_no_key_is_left_out() {
    let (long, good) = (key(1) + "00", key(2));
    let text = format!("t | M | 0x12 | V | 0xZZ | I | {long} | U | 1-0x12 | 3-{good}");
    let d = disc(&text);
    assert_eq!((d.media_key, d.volume_id, d.volume_key), (None, None, None));
    assert_eq!(d.unit_keys, [(3, [2; 16])]);
}

#[test]
fn only_the_last_entry_of_the_disc_is_taken() {
    let (us, other) = ("ab".repeat(20), "AC".repeat(20));
    let [one, two, three] = [1, 2, 3].map(key);
    let db = read(&format!(
        "0x{us} = one | V | {one} | M | {one}\n0x{other} = two | V | {two}\n\
         0x{us} = three | V | {three}"
    ));
    let d = db.disc.expect("entry");
    assert_eq!((d.volume_key, d.media_key), (Some([3; 16]), None));
    let db = read(&format!("0x{other} = two | V | {two}\n"));
    assert!(db.disc.is_none());
}

#[test]
fn keys_for_every_disc() {
    let (a, b) = (key(0x11), key(0x22));
    let db = read(&format!(
        "\u{feff}; a comment\n\n| PK | {a} ; MKBv1\n|pk|{b}\n| PK | 0x12\n\
         | DK | DEVICE_KEY {a} | DEVICE_NODE 0x0800 | KEY_UV 0x00000400 | KEY_U_MASK_SHIFT 0x17 ; x\n\
         |dk|device_key {b}|device_node 0x0801|key_uv 0x500|key_u_mask_shift 0x0a\n\
         | DK | DEVICE_KEY {a} | DEVICE_NODE 0x0800\n\
         | DK | DEVICE_KEY {a} | DEVICE_NODE 0x0800 | KEY_UV 0x0 | KEY_U_MASK_SHIFT 0x17\n\
         | HC | HOST_PRIV_KEY 0x00 | HOST_CERT 0x00\n"
    ));
    assert_eq!(db.processing_keys, [[0x11; 16], [0x22; 16]]);
    let keys = db.device_keys.iter();
    let keys: Vec<_> = keys
        .map(|d| (d.key, d.node, d.uv, d.u_mask_shift))
        .collect();
    let want = [
        ([0x11; 16], 0x800, 0x400, 0x17),
        ([0x22; 16], 0x801, 0x500, 0x0A),
    ];
    assert_eq!(keys, want);
    assert!(db.disc.is_none());
}

#[test]
fn a_list_of_processing_keys() {
    let mut db = KeyDb::default();
    let (a, b) = ("ab".repeat(16), "CD".repeat(16));
    let text = format!("{a}\n  {b} MKBv3\r\nnot a key\n12\n");
    db.read_processing_keys(text.as_bytes()).expect("read");
    assert_eq!(db.processing_keys, [[0xAB; 16], [0xCD; 16]]);
}

// 5 MiB without a line end, and as much of it joined line by line.
#[test]
fn a_line_without_an_end_is_read_in_parts() {
    for endless in ["x", "\\\n"] {
        let mut db = KeyDb::default();
        let text = endless.repeat((5 << 20) / endless.len());
        db.read(text.as_bytes(), &DISC).expect("read");
        assert!(db.disc.is_none());
    }
    // So what follows a full part is a line of its own.
    let db = read(&("x".repeat(MAX_LINE as usize) + &format!("| PK | {}\n", key(1))));
    assert_eq!(db.processing_keys, [[1; 16]]);
}

#[test]
fn host_certificates() {
    let (private_key, cert) = ("1a".repeat(20), "2B".repeat(92));
    let db = read(&format!(
        "| HC | HOST_PRIV_KEY 0x{private_key} | HOST_CERT 0x{cert} ; Revoked in MKBv1\n\
         |hc|host_cert {cert}|host_priv_key {private_key}|HOST_NONCE 0x00 | HOST_KEY_POINT 0x00|\n\
         | HC | HOST_PRIV_KEY 0x{private_key}\n\
         | HC | HOST_PRIV_KEY 0x{private_key} | HOST_CERT 0x{cert}00\n"
    ));
    let mut file = KeyDb::default();
    for text in [
        format!("{private_key}\r\n  {cert} more\n"),
        private_key.clone(),
    ] {
        file.read_host_cert(text.as_bytes()).expect("read");
    }
    assert_eq!((db.host_certs.len(), file.host_certs.len()), (2, 1));
    for found in db.host_certs.iter().chain(&file.host_certs) {
        assert_eq!(found.private_key, [0x1A; 20]);
        assert_eq!(found.certificate, [0x2B; 92]);
    }
}

#[test]
fn no_key_is_printed() {
    let (disc, key) = ("AB".repeat(20), key(0x77));
    let (host, cert) = ("77".repeat(20), "77".repeat(92));
    let db = read(&format!(
        "| HC | HOST_PRIV_KEY {host} | HOST_CERT {cert}\n0x{disc} = t | V | {key}"
    ));
    assert_eq!(db.host_certs.len(), 1);
    let text = format!("{db:?}");
    assert!(!text.contains("77") && !text.contains("119"), "{text}");
}
