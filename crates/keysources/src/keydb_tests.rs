use super::*;
use crate::test_fixtures::{
    DK_ROW, Disc, MEDIA_KEY, PK_ROW, dk_mkb, hc_row, key, log_of, pk_mkb, scratch,
};
use aacs::derive::{decrypt_unit_key, derive_vuk};
use aacs::types::Vid;
use std::sync::atomic::AtomicBool;
use std::time::Instant;

const HASH: &str = "0xaabb";

fn disc() -> Disc {
    Disc {
        hash: HASH,
        ..Default::default()
    }
}

/// The disc row of [`HASH`] with the Unit Key of `b`s.
fn row(b: u8) -> String {
    format!("{HASH} = T | U | 1-{}\n", key(b))
}

/// What [`row`] gives.
fn unit(b: u8) -> [UnitKey; 1] {
    [UnitKey::new(0, [b; 16])]
}

fn keys(src: &KeydbSource) -> Vec<UnitKey> {
    src.get_unit_keys(&disc()).expect("the keydb is readable")
}

/// A `keydb.cfg` of its own, written just now.
fn fresh(tag: &str, text: impl AsRef<[u8]>) -> PathBuf {
    let path = scratch(tag).join("keydb.cfg");
    std::fs::write(&path, text).unwrap();
    path
}

/// [`fresh`], and old enough for its cached index to be trusted.
fn settled(tag: &str, text: impl AsRef<[u8]>) -> PathBuf {
    let path = fresh(tag, text);
    age(&path);
    path
}

/// Gives `path` one fixed time in the past, so that two files can have the same stamp.
fn age(path: &Path) {
    let file = std::fs::File::options().write(true).open(path).unwrap();
    let then = SystemTime::UNIX_EPOCH + Duration::from_secs(1_767_000_000);
    file.set_modified(then).unwrap();
}

// ── From a row to Unit Keys ────────────────────────────────────────────

const ENC: [[u8; 16]; 2] = [[0x31; 16], [0xCD; 16]];

/// What `vuk` opens [`ENC`] to.
fn boiled(vuk: [u8; 16]) -> Vec<UnitKey> {
    vec![
        UnitKey::new(0, decrypt_unit_key(&vuk, &ENC[0])),
        UnitKey::new(1, decrypt_unit_key(&vuk, &ENC[1])),
    ]
}

fn entry() -> DiscEntry {
    KeyDb::parse_disc_entry(&format!("{HASH} = T")).unwrap()
}

fn resolve(entry: DiscEntry, disc: &Disc) -> UnitKeyResolution {
    let mut db = KeyDb::empty();
    db.disc_entries.insert(entry.disc_hash.clone(), entry);
    KeydbSource::resolve(&KeydbRead::Stream(db.into()), disc)
}

// An HD DVD title-key file with a title key in each of `slots` (1-based).
fn vtkf(slots: &[u32]) -> Vec<u8> {
    let mut d = vec![0u8; 2480];
    d[..12].copy_from_slice(b"DVD_HD_V_TKF");
    for &slot in slots {
        let at = 0x80 + (slot as usize - 1) * 36;
        d[at] = 0x80;
        d[at + 4..at + 20].fill(slot as u8);
    }
    d
}

#[test]
fn a_row_gives_the_union_of_its_unit_keys_vuk_and_media_key() {
    let (a, b) = ([0xA0; 16], [0xB1; 16]);
    let (vuk, mk) = ([0x5A; 16], [0x77; 16]);
    let (disc_vid, keydb_vid) = ([0x42; 16], [0x99; 16]);
    let units = |unit_keys| DiscEntry {
        unit_keys,
        ..entry()
    };
    let with_enc = || Disc {
        enc_title_keys: ENC.to_vec(),
        ..disc()
    };
    let hd_dvd = || Disc {
        unit_key_ro: vtkf(&[2, 3]),
        ..disc()
    };
    let stored = UnitKey::new(0, a);
    for (case, entry, disc, want) in [
        (
            "stored keys are numbered from 1, and a VUK needs title keys",
            DiscEntry {
                vuk: Some(vuk),
                ..units(vec![(1, a), (2, b)])
            },
            disc(),
            vec![stored, UnitKey::new(1, b)],
        ),
        (
            "there is no unit 0, and it must not be taken for unit 1",
            units(vec![(0, b), (1, a)]),
            disc(),
            vec![stored],
        ),
        (
            "a list that is not complete does not hide the VUK",
            DiscEntry {
                vuk: Some(vuk),
                ..units(vec![(1, a)])
            },
            with_enc(),
            [vec![stored], boiled(vuk)].concat(),
        ),
        (
            "a VUK alone",
            DiscEntry {
                vuk: Some(vuk),
                ..entry()
            },
            with_enc(),
            boiled(vuk),
        ),
        (
            "a key that comes twice counts once",
            DiscEntry {
                vuk: Some(vuk),
                ..units(vec![(1, boiled(vuk)[0].key)])
            },
            with_enc(),
            boiled(vuk),
        ),
        (
            "the disc's own VID goes before the keydb's",
            DiscEntry {
                media_key: Some(mk),
                vid: Some(keydb_vid),
                ..entry()
            },
            Disc {
                vid: Some(Vid(disc_vid)),
                ..with_enc()
            },
            boiled(derive_vuk(&mk, &disc_vid)),
        ),
        (
            "without one, as from an image, the keydb's is used",
            DiscEntry {
                media_key: Some(mk),
                vid: Some(keydb_vid),
                ..entry()
            },
            with_enc(),
            boiled(derive_vuk(&mk, &keydb_vid)),
        ),
        (
            "a wrong VUK does not hide the Media Key and VID beside it",
            DiscEntry {
                vuk: Some(vuk),
                media_key: Some(mk),
                vid: Some(keydb_vid),
                ..entry()
            },
            with_enc(),
            [boiled(vuk), boiled(derive_vuk(&mk, &keydb_vid))].concat(),
        ),
        (
            "an HD DVD row numbers by slot, a UnitKey by position",
            units(vec![(2, a), (3, b)]),
            hd_dvd(),
            vec![stored, UnitKey::new(1, b)],
        ),
        (
            "a row with a slot the disc does not fill is not numbered by slot",
            units(vec![(1, a), (2, b)]),
            hd_dvd(),
            vec![stored, UnitKey::new(1, b)],
        ),
        (
            "the title keys of an HD DVD are numbered by slot too",
            DiscEntry {
                title_keys: vec![(2, a), (3, b)],
                ..entry()
            },
            hd_dvd(),
            vec![stored, UnitKey::new(1, b)],
        ),
        (
            "another disc has no use for them",
            DiscEntry {
                title_keys: vec![(1, b)],
                ..units(vec![(1, a)])
            },
            disc(),
            vec![stored],
        ),
    ] {
        let got = resolve(entry, &disc);
        assert_eq!(got.keys, want, "{case}");
        assert_eq!(got.miss, None, "{case}");
    }
}

// Issue #46: a disc that was found but gives no key is not "no entry". Without a VID anywhere
// nothing is derived from a Media Key, and never with a guessed one.
#[test]
fn a_matched_disc_says_why_it_has_no_key_or_not_all() {
    let with_mk = |unit_keys| DiscEntry {
        media_key: Some([0x33; 16]),
        unit_keys,
        ..entry()
    };
    let stored = vec![(1, [0xA0; 16])];
    let only_stored = DiscEntry {
        unit_keys: stored.clone(),
        ..entry()
    };
    let vid = Some(Vid([0x66; 16]));
    for (entry, enc, vid, keys, why) in [
        (with_mk(vec![]), 1, None, 0, Some(Miss::NoVid)),
        // KU J23: beside stored keys too, as the VID would give the rest.
        (with_mk(stored), 2, None, 1, Some(Miss::NoVid)),
        (entry(), 1, vid, 0, Some(Miss::NoDerivableKey)),
        (only_stored.clone(), 1, vid, 1, None),
        // Nothing to derive: no reason of its own.
        (entry(), 0, None, 0, None),
        (only_stored, 0, None, 1, None),
    ] {
        let shape = MatchedEntry {
            has_vuk: false,
            has_unit_keys: keys == 1,
            unit_keys_len: keys,
            has_media_key: entry.media_key.is_some(),
            has_keydb_vid: false,
            enc_title_keys_len: enc,
            vid_available: vid.is_some(),
        };
        let disc = Disc {
            enc_title_keys: vec![[0x44; 16]; enc],
            vid,
            ..disc()
        };
        let got = resolve(entry, &disc);
        assert!(got.matched, "{shape:?}");
        assert_eq!(got.keys.len(), keys, "{shape:?}");
        assert_eq!(got.miss, why, "{shape:?}");
        assert_eq!(got.store_entries, Some(1));
        assert_eq!(got.matched_entry, Some(shape));
    }
}

#[test]
fn the_keydbs_processing_and_device_keys_open_the_discs_mkb() {
    const WRONG_PK: &str = "| PK | 0x00000000000000000000000000000000";
    let opened = boiled(derive_vuk(&MEDIA_KEY, &[0x42; 16]));
    for (pool_row, mkb, hash, want) in [
        (PK_ROW, pk_mkb(), HASH, &opened[..]),
        (DK_ROW, dk_mkb(), HASH, &opened[..]),
        (WRONG_PK, pk_mkb(), HASH, &[]),
        // A disc that the keydb does not have.
        (PK_ROW, pk_mkb(), "0xccdd", &opened[..]),
        (DK_ROW, dk_mkb(), "0xccdd", &opened[..]),
        (WRONG_PK, pk_mkb(), "0xccdd", &[]),
        (DK_ROW, pk_mkb(), "0xccdd", &[]),
    ] {
        let mut disc = Disc {
            hash,
            vid: Some(Vid([0x42; 16])),
            mkb,
            enc_title_keys: ENC.to_vec(),
            ..disc()
        };
        let src = KeydbSource::new(fresh("pool", format!("{pool_row}\n{HASH} = T\n")));
        let listed = hash == HASH;
        let got = src.resolve_unit_keys(&disc).unwrap();
        assert_eq!(got.keys, want, "{pool_row} for {hash}");
        assert_eq!(got.matched, listed, "{pool_row} for {hash}");
        assert_eq!(got.matched_entry.is_some(), listed);
        assert_eq!(got.store_entries, Some(1));
        let none_fits = (listed && want.is_empty()).then_some(Miss::NoDerivableKey);
        assert_eq!(got.miss, none_fits, "{pool_row} for {hash}");

        // Without the Volume ID it says that it is missing, when it is all that is missing.
        disc.vid = None;
        let got = src.resolve_unit_keys(&disc).unwrap();
        assert!(got.keys.is_empty(), "{pool_row} for {hash}");
        let no_vid = (!want.is_empty()).then_some(Miss::NoVid);
        assert_eq!(got.miss, no_vid.or(none_fits), "{pool_row} for {hash}");
    }
}

#[test]
fn a_lookup_in_a_file_tells_a_match_from_a_miss() {
    // Three discs: a hash on two rows counts once.
    let long = "ab".repeat(20);
    let text = format!(
        "{}0XAABB = T2 | U | 1-{}\n0x{long} = T3\n0x{long} = T4\n0xcd = T5\n",
        row(1),
        key(2)
    );
    let src = KeydbSource::new(fresh("lookup", text));
    for hash in [HASH, "AABB"] {
        let found = src.resolve_unit_keys(&Disc { hash, ..disc() }).unwrap();
        assert!(found.matched, "{hash}");
        assert_eq!(found.keys, unit(2), "{hash}");
        assert_eq!(found.store_entries, Some(3));
    }
    let hash = "0xffff";
    let missed = src.resolve_unit_keys(&Disc { hash, ..disc() }).unwrap();
    assert!(!missed.matched && missed.keys.is_empty() && missed.miss.is_none());
    assert!(missed.matched_entry.is_none());
    assert_eq!(missed.store_entries, Some(3), "named in the verdict");
}

#[test]
fn what_a_keydb_source_says_of_itself() {
    let src = KeydbSource::new("/nonexistent/keydb.cfg");
    assert_eq!(src.label(), "keydb");
    // KSK1: keyed by disc hash, so `resolve` asks it once per rip, not once per piece
    // (KU §2.3 step 8, N-KU10).
    assert!(!src.answer_depends_on_samples());
    // KU J23: a keydb's VID need is per disc (its `NoVid` miss path), not blanket.
    assert!(!src.uses_vid());
}

// ── Host certificates ──────────────────────────────────────────────────

/// Best first with no disc input: those without a note in file order, then revoked ones by
/// latest revocation.
#[test]
fn host_certs_come_best_first() {
    let text = [
        hc_row("HC", 0x68, " ; Revoked in MKBv68"),
        hc_row("HC", 0xA1, ""),
        hc_row("HC", 0x72, " ; Revoked in MKBv72"),
        hc_row("HC", 0xB2, ""),
    ];
    let src = KeydbSource::new(fresh("ranked", text.concat()));
    let certs = src.host_certs(None).unwrap();
    let order: Vec<u8> = certs.iter().map(|c| c.certificate[0]).collect();
    assert_eq!(order, [0xA1, 0xB2, 0x72, 0x68]);
}

/// Among certificates that are equal by revocation, those with the bus encryption flag come first.
#[test]
fn a_host_cert_that_can_undo_bus_encryption_goes_before_its_equals() {
    let text = [0xA0, 0xB1, 0xC0, 0xD1].map(|b| hc_row("HC", b, ""));
    let revoked = [0x60, 0x71].map(|b| hc_row("HC", b, " ; Revoked in MKBv72"));
    let text = revoked.concat() + &text.concat();
    let certs = KeydbSource::new(fresh("bus-flag", text)).host_certs(None);
    let order: Vec<u8> = certs.unwrap().iter().map(|c| c.certificate[0]).collect();
    assert_eq!(order, [0xB1, 0xD1, 0xA0, 0xC0, 0x71, 0x60]);
}

// ── A keydb that is missing or cannot be used ──────────────────────────

// A keydb that cannot be used says NOTHING about a disc's key: an error, with its reason logged.
// Only a missing one is a benign miss. For host certificates neither is an error.
#[test]
fn a_keydb_that_cannot_be_used_is_an_error_and_a_missing_one_is_a_miss() {
    let not_utf8 = fresh("unusable", [0xff, 0xfe, b'\n']);
    let folder = scratch("unusable");
    let missing = folder.join("absent.cfg");
    let path = folder.display().to_string();
    for (path, want, reason) in [
        (
            not_utf8,
            Err(Error::KeydbInvalid),
            "error=keydb.cfg is not valid UTF-8",
        ),
        (folder, Err(Error::KeydbLoad { path }), "os error"),
        (missing, Ok(false), ""),
    ] {
        let src = KeydbSource::new(&path);
        let log = log_of(|| {
            let got = src.resolve_unit_keys(&disc()).map(|r| r.matched);
            assert_eq!(got, want, "{path:?}");
        });
        assert!(log.contains(reason), "{path:?}: {log}");
        assert_eq!(log.is_empty(), want.is_ok(), "{path:?}: {log}");
        let got = src.get_unit_keys(&disc()).map(|keys| !keys.is_empty());
        assert_eq!(got, want, "{path:?}");

        for halt in [None, Some(&Halt::default())] {
            let certs = src.host_certs(halt);
            assert!(certs.expect("not a Stop").is_empty(), "{path:?}");
        }
    }
    let denied = std::io::ErrorKind::PermissionDenied.into();
    let verdict = KeydbSource::new("keydb.cfg").load_failure(&denied);
    assert!(matches!(verdict, Some(Error::KeydbLoad { .. })));
}

// ── The cached index ───────────────────────────────────────────────────

// Without an mtime, or with one in the future (clock skew), a stamp settles by its own age: it
// must not stay unsettled for ever.
#[test]
fn a_stamp_settles_by_its_mtime_or_else_by_its_own_age() {
    let granularity = Duration::from_secs(2);
    let now = SystemTime::now();
    let hour = Duration::from_secs(3600);
    for (modified, stamped_at, settled) in [
        (Some(now - hour), now, true),
        (Some(now), now, false),
        (None, now - hour, true),
        (None, now, false),
        (Some(now + hour), now - hour, true),
        (Some(now + hour), now, false),
    ] {
        let entry = CacheEntry {
            stamp: FileStamp {
                dev: 1,
                ino: 2,
                len: 3,
                modified,
            },
            stamped_at,
            index: Arc::default(),
        };
        let got = entry.is_settled(granularity);
        assert_eq!(got, settled, "{modified:?} at {stamped_at:?}");
    }
}

// The 62 MiB keydb is parsed ONCE: a single rip asks at least three times. A damaged one says
// so at every lookup all the same, and an intact one never does.
#[test]
fn an_unchanged_keydb_is_parsed_once_and_warns_at_every_lookup() {
    let damaged = format!("{}| PK | 0xnothex\n| DK | DEVICE_KEY 0xZZ\n", row(1));
    for (text, warnings) in [(row(1), 0), (damaged, 4)] {
        let src = KeydbSource::new(settled("cache-hit", text));
        for _ in 0..3 {
            assert_eq!(keys(&src), unit(1));
        }
        assert!(src.host_certs(None).is_ok());
        assert_eq!(src.parse_count(), 1);
        assert_eq!(src.warning_count(), warnings);
    }
}

// The price of the settle rule: a keydb written just now is read at every lookup.
#[test]
fn a_freshly_written_keydb_is_not_trusted_from_cache() {
    let src = KeydbSource::new(fresh("cache-fresh", row(1)));
    assert_eq!(keys(&src), unit(1));
    assert_eq!(keys(&src), unit(1));
    assert_eq!(src.parse_count(), 2);
}

#[test]
fn a_changed_keydb_file_is_parsed_again() {
    let path = settled("cache-stamp", row(1));
    let src = KeydbSource::new(&path);
    assert_eq!(keys(&src), unit(1));
    std::fs::write(&path, format!("{}; longer\n", row(2))).unwrap();
    age(&path);
    assert_eq!(keys(&src), unit(2));
    assert_eq!(keys(&src), unit(2));
    assert_eq!(src.parse_count(), 2, "once per file");
}

// What tells two files of the same length and mtime apart, ONE AT A TIME. Here the inode: an
// atomic rename always changes it.
#[cfg(unix)]
#[test]
fn a_same_length_same_mtime_rename_is_still_re_read() {
    let path = settled("cache-inode", row(1));
    let src = KeydbSource::new(&path).with_mtime_granularity(Duration::ZERO);
    assert_eq!(keys(&src), unit(1));
    std::fs::rename(settled("cache-inode", row(2)), &path).unwrap();
    assert_eq!(keys(&src), unit(2));
    assert_eq!(src.parse_count(), 2);
}

// Writes over the file at `path` and sets its mtime back: every field of its stamp stays.
#[cfg(unix)]
fn rewrite_in_place(path: &Path, text: &str) {
    let stamp = || FileStamp::of(&std::fs::metadata(path).unwrap());
    let before = stamp();
    let mut file = std::fs::File::options().write(true).open(path).unwrap();
    file.write_all(text.as_bytes()).unwrap();
    drop(file);
    age(path);
    assert!(stamp() == before, "the stamp must not tell them apart");
}

// Here the settle window: a stamp too young to trust.
#[cfg(unix)]
#[test]
fn an_in_place_rewrite_under_an_unsettled_stamp_is_still_re_read() {
    let path = settled("cache-settle", row(1));
    let src = KeydbSource::new(&path).with_mtime_granularity(Duration::from_secs(1 << 30));
    assert_eq!(keys(&src), unit(1));
    rewrite_in_place(&path, &row(2));
    assert_eq!(keys(&src), unit(2));
}

// A rewrite nothing can tell is served from cache, so the offsets point at other rows: the
// lookup must notice, rebuild ONCE and answer from the new file, not misread a neighbour.
#[cfg(unix)]
#[test]
fn a_row_moved_under_an_unchanged_stamp_is_re_indexed() {
    let other = format!("0xccdd = T | U | 1-{}\n", key(2));
    let path = settled("index-moved", row(1) + &other);
    let src = KeydbSource::new(&path).with_mtime_granularity(Duration::ZERO);
    assert_eq!(keys(&src), unit(1));
    rewrite_in_place(&path, &(other + &row(1)));
    assert_eq!(keys(&src), unit(1));
    let hash = "0xccdd";
    let moved = src.get_unit_keys(&Disc { hash, ..disc() }).unwrap();
    assert_eq!(moved, unit(2));
    assert_eq!(src.parse_count(), 2, "rebuilt once, and cached");
}

// A shared source outlives every handle on it, and a clone is the same source. `new` makes one
// of its own.
#[test]
fn clones_and_shared_sources_of_a_path_parse_it_once() {
    let path = settled("shared-once", row(1));
    assert_eq!(keys(&KeydbSource::shared(&path)), unit(1));
    let shared = KeydbSource::shared(&path);
    assert_eq!(keys(&shared), unit(1));
    assert_eq!(keys(&shared.clone()), unit(1));
    assert_eq!(shared.parse_count(), 1);

    let own = KeydbSource::new(&path);
    assert_eq!(keys(&own), unit(1));
    assert_eq!((own.parse_count(), shared.parse_count()), (1, 1));
}

// `save` replaces the file that the source reads, so it drops the cached index ITSELF: the
// stamp may not show the change. So it does for the shared source, whoever saves.
#[test]
fn a_save_is_seen_by_the_source_itself_and_by_the_shared_one() {
    let cached = |src: &KeydbSource| lock(&src.inner.cache).is_some();
    let other = KeydbSource::shared(settled("shared-other", row(9)));
    assert_eq!(keys(&other), unit(9));
    let path = settled("shared-save", row(1));
    let shared = KeydbSource::shared(&path);
    let own = KeydbSource::new(&path);
    for (new, (reader, writer)) in (2..).zip([
        (&shared, &shared),
        (&own, &own),
        (&shared, &KeydbSource::new(&path)),
    ]) {
        keys(reader);
        assert!(cached(reader));
        writer.write(row(new).as_bytes()).unwrap();
        assert!(!cached(reader));
        age(&path);
        assert_eq!(keys(reader), unit(new));
    }
    assert!(cached(&other), "another path's cache is left alone");
}

// ── save / update ──────────────────────────────────────────────────────

fn zip_of(members: &[(&str, &[u8])]) -> Vec<u8> {
    let mut zip = zip::ZipWriter::new(std::io::Cursor::new(Vec::new()));
    for (name, body) in members {
        zip.start_file(*name, zip::write::SimpleFileOptions::default())
            .unwrap();
        zip.write_all(body).unwrap();
    }
    zip.finish().unwrap().into_inner()
}

#[test]
fn save_writes_the_keydb_it_is_given_in_any_packing_to_its_own_path() {
    let text = row(1);
    let body = text.as_bytes();
    let gz_of = |body: &[u8]| {
        let mut gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
        gz.write_all(body).unwrap();
        gz.finish().unwrap()
    };
    // A title that is not in UTF-8, and rows over several lines: as a file that loads has them.
    let latin1 = [&b"; \xe9\n0xcc = Am\xe9lie\r\n"[..], body].concat();
    let lines = text.replace(" | ", " | \\\n") + &format!("| PK | \\\n{}\n", key(1));
    // A name in no UTF-8 and without the flag for it, which zip reads as cp437.
    let mut cp437 = zip_of(&[("KEYDBX.cfg", body)]);
    let named: Vec<usize> = (0..cp437.len())
        .filter(|&at| cp437[at..].starts_with(b"KEYDBX.cfg"))
        .collect();
    assert_eq!(named.len(), 2, "local and central headers");
    for at in named {
        cp437[at + 5] = 0xE9;
    }
    let bom = format!("\u{feff}{text}");
    let global = format!("| PK | {}\n{}", key(1), hc_row("HC", 1, ""));
    for (case, given, entries, saved) in [
        ("plain", body.to_vec(), 1, body),
        (
            "the first row behind a BOM",
            bom.clone().into(),
            1,
            bom.as_bytes(),
        ),
        ("no disc rows", global.clone().into(), 2, global.as_bytes()),
        ("gzip", gz_of(body), 1, body),
        ("Latin-1", latin1.clone(), 2, &latin1[..]),
        ("Latin-1, gzip", gz_of(&latin1), 2, &latin1[..]),
        (
            "Latin-1, zip",
            zip_of(&[("KEYDB.cfg", &latin1)]),
            2,
            &latin1[..],
        ),
        (
            "rows over several lines",
            lines.clone().into(),
            2,
            lines.as_bytes(),
        ),
        (
            "zip",
            zip_of(&[("readme.txt", b"not a keydb"), ("KEYDB.cfg", body)]),
            1,
            body,
        ),
        ("upper case", zip_of(&[("KEYDB.CFG", body)]), 1, body),
        ("cp437", cp437, 1, body),
    ] {
        let path = scratch("save").join("nested/mykeys.cfg");
        let source = KeydbSource::new(&path);
        let result = source.write(&given).expect(case);
        assert_eq!(result.path, path, "{case}");
        assert_eq!(result.entries, entries, "{case}");
        assert_eq!(result.bytes, saved.len(), "{case}");
        assert!(std::fs::read(&path).unwrap() == saved, "{case}");
        let found = source.resolve_unit_keys(&disc()).expect(case);
        assert_eq!(found.matched, case != "no disc rows", "{case}");
    }
}

#[test]
fn save_refuses_what_holds_no_keydb_and_writes_nothing() {
    // The right prefixes, and nothing a parser takes: not entries.
    let junk = "| PK | 0xnothex\n\
                | DK | DEVICE_KEY 0xZZ | DEVICE_NODE 0x0800 | KEY_UV 0x00000400 \
                | KEY_U_MASK_SHIFT 0x17\n\
                | HC | HOST_PRIV_KEY 0x00 | HOST_CERT 0x0011\n";
    let truncated_gz = [0x1f, 0x8b, 8, 0, 0, 0, 0, 0, 0, 3];
    for (case, given, unreadable) in [
        ("text", b"just random text\n".to_vec(), false),
        ("junk", junk.into(), false),
        ("zip", zip_of(&[("readme.txt", row(1).as_bytes())]), false),
        (
            "no text",
            b"\xff\xfe0\0x\0a\0a\0 \0=\0 \0T\0\n\0".to_vec(),
            true,
        ),
        // Known by their first bytes, and not taken for text.
        ("truncated gzip", truncated_gz.into(), true),
        ("truncated zip", b"PK\x03\x04 no real zip".to_vec(), true),
    ] {
        let path = scratch("save-refused").join("keydb.cfg");
        let refused = KeydbSource::new(&path).write(&given).expect_err(case);
        let invalid = matches!(refused, Error::KeydbInvalid);
        let parse = matches!(refused, Error::KeydbParse);
        assert!(
            if unreadable { parse } else { invalid },
            "{case}: {refused:?}"
        );
        assert!(!path.exists(), "{case}");
    }
}

#[test]
fn update_saves_what_the_callers_fetch_gives() {
    let path = scratch("update").join("keydb.cfg");
    let src = KeydbSource::new(&path);
    /// The caller's own error.
    #[derive(Debug, PartialEq)]
    enum Mine {
        NoAnswer,
        Keydb(Error),
    }
    impl From<Error> for Mine {
        fn from(e: Error) -> Self {
            Mine::Keydb(e)
        }
    }
    let failed = src.update(|_| Err(Mine::NoAnswer), "http://x/");
    assert_eq!(failed.unwrap_err(), Mine::NoAnswer);
    let empty = src.update(|_| Ok::<_, Mine>(Vec::new()), "http://x/");
    assert_eq!(empty.unwrap_err(), Mine::Keydb(Error::KeydbInvalid));
    assert!(!path.exists(), "a failed fetch writes nothing");

    let fetch = |url: &str| {
        assert_eq!(url, "http://keydb.test/keydb.zip");
        Ok::<_, Error>(row(1).into_bytes())
    };
    let result = src.update(fetch, "http://keydb.test/keydb.zip").unwrap();
    assert_eq!((result.path, result.entries), (path, 1));
    assert_eq!(keys(&src), unit(1));
}

/// The guard against a decompression bomb.
#[test]
fn read_capped_enforces_the_size_cap() {
    let read = |bytes| read_capped(std::io::repeat(b'A').take(bytes));
    assert!(matches!(
        read(MAX_KEYDB_BYTES + 1),
        Err(Error::KeydbInvalid)
    ));
    assert!(read(MAX_KEYDB_BYTES).is_ok());
}

// ── The atomic write ───────────────────────────────────────────────────

fn names_in(dir: &Path) -> Vec<String> {
    let names = std::fs::read_dir(dir).unwrap();
    let mut names: Vec<_> = names
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .collect();
    names.sort();
    names
}

/// A file's name, number and age do not tell who owns it, so nothing beside the keydb is ever
/// removed, also what looks like a temporary of an earlier version or of another writer.
#[test]
fn a_write_replaces_the_keydb_and_leaves_every_other_file_alone() {
    let dir = scratch("siblings");
    let own = format!("keydb.tmp.{}.1", std::process::id());
    let siblings = [
        own.as_str(),
        "keydb.tmp",
        "keydb.tmp.1",
        "keydb.tmp.1.",
        "keydb.tmp.1.2",
        "keydb.tmp.1.2.3.4",
        "keydb.tmp.1.x",
        "keydb.tmp.2025.10.26",
        "keydb.tmp.4242.1700000000000000000.7",
        "keydb.tmp.backup-2026",
        "keydb.tmp.cfg",
        "keydb.tmpx.1.2",
        "other.tmp.1.1",
    ];
    for (i, name) in siblings.iter().enumerate() {
        std::fs::write(dir.join(name), name).unwrap();
        if i % 2 == 0 {
            age(&dir.join(name));
        }
    }
    #[cfg(unix)]
    std::os::unix::fs::symlink(dir.join("keydb.tmp"), dir.join("keydb.tmp.9.9")).unwrap();
    let before = names_in(&dir);

    let path = dir.join("keydb.cfg");
    for text in ["old and longer\n", "new\n"] {
        write_atomic(&path, text.as_bytes()).unwrap();
        assert_eq!(std::fs::read_to_string(&path).unwrap(), text);
    }
    for name in siblings {
        assert_eq!(std::fs::read_to_string(dir.join(name)).unwrap(), name);
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert!(dir.join("keydb.tmp.9.9").is_symlink());
        let mode = std::fs::metadata(&path).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o600);
    }
    std::fs::remove_file(&path).unwrap();
    assert_eq!(names_in(&dir), before, "no temporary is left");
}

/// A writer that is stopped for a while still owns its temporary, however old that is.
#[test]
fn a_write_leaves_the_temporary_of_a_writer_at_work_alone() {
    let path = scratch("two-writers").join("keydb.cfg");
    let temporary = temp_path(&path, std::process::id(), 123456789, 0);
    let first = open_temp(&temporary).unwrap();
    age(&temporary);
    write_atomic(&path, b"second writer\n").unwrap();
    assert_eq!(std::fs::read_to_string(&path).unwrap(), "second writer\n");
    write_atomic_finish(&path, b"first writer\n", &temporary, first).unwrap();
    assert_eq!(std::fs::read_to_string(&path).unwrap(), "first writer\n");
    assert!(!temporary.exists());
}

/// A name that is taken, also by a symlink, is skipped: never opened, followed or removed. When
/// all are, the write fails and the keydb stays.
#[test]
fn a_taken_temporary_name_is_skipped_up_to_the_attempt_cap() {
    let dir = scratch("collisions");
    let path = dir.join("keydb.cfg");
    std::fs::write(&path, "original\n").unwrap();
    let names: Vec<_> = (0..TEMP_ATTEMPTS as u64)
        .map(|n| temp_path(&path, 1, 42, n))
        .collect();
    for name in &names {
        std::fs::write(name, "taken").unwrap();
    }
    #[cfg(unix)]
    for (name, target) in [(&names[0], "nowhere"), (&names[1], "victim")] {
        std::fs::remove_file(name).unwrap();
        std::os::unix::fs::symlink(dir.join(target), name).unwrap();
    }
    std::fs::write(dir.join("victim"), "taken").unwrap();
    let before = names_in(&dir);

    let write = || {
        let mut names = names.iter().cloned();
        write_atomic_named(&path, b"new\n", &mut || {
            names.next().expect("no more tries")
        })
    };
    assert!(matches!(write(), Err(Error::KeydbWrite { .. })));
    assert_eq!(std::fs::read_to_string(&path).unwrap(), "original\n");
    assert_eq!(names_in(&dir), before);

    // The last one is free.
    let (last, taken) = names.split_last().unwrap();
    std::fs::remove_file(last).unwrap();
    write().unwrap();
    assert_eq!(std::fs::read_to_string(&path).unwrap(), "new\n");
    let skip = if cfg!(unix) { 1 } else { 0 };
    for name in &taken[skip..] {
        assert_eq!(std::fs::read_to_string(name).unwrap(), "taken");
    }
    #[cfg(unix)]
    assert!(names[0].is_symlink() && names[1].is_symlink() && !dir.join("nowhere").exists());
}

// Each step that can fail gives `KeydbWrite`, keeps the keydb and leaves no temporary. The
// obstacles are files and folders in the way, which stop root too.
#[test]
fn a_write_that_fails_changes_nothing() {
    let dir = scratch("write-fails");
    let (file, folder) = (dir.join("keydb.cfg"), dir.join("folder.cfg"));
    std::fs::write(&file, "keep\n").unwrap();
    std::fs::create_dir(&folder).unwrap();

    let no_folder = write_atomic(&file.join("sub/keydb.cfg"), b"x");
    let no_rename = write_atomic(&folder, b"x");
    let mut tries = 0;
    let no_temporary = write_atomic_named(&file, b"x", &mut || {
        tries += 1;
        file.join("keydb.tmp")
    });
    assert_eq!(tries, 1, "another name would not help");
    for failed in [no_folder, no_rename, no_temporary] {
        assert!(matches!(failed, Err(Error::KeydbWrite { .. })));
    }
    assert_eq!(std::fs::read_to_string(&file).unwrap(), "keep\n");
    assert_eq!(names_in(&dir), ["folder.cfg", "keydb.cfg"]);
}

#[test]
fn a_folder_that_does_not_answer_ends_the_save_at_its_limit() {
    let (release, answer) = mpsc::channel::<()>();
    let start = Instant::now();
    let silent = within(Duration::from_millis(50), move || {
        let _ = answer.recv_timeout(Duration::from_secs(20));
        Ok(())
    });
    assert_eq!(silent.unwrap_err().kind(), std::io::ErrorKind::TimedOut);
    assert!(start.elapsed() < Duration::from_secs(10));
    drop(release);

    let failed = within(SYNC_LIMIT, || Err(std::io::ErrorKind::StorageFull.into()));
    assert_eq!(failed.unwrap_err().kind(), std::io::ErrorKind::StorageFull);
    assert!(within(SYNC_LIMIT, || Ok(())).is_ok());
}

#[test]
fn the_paths_of_a_write() {
    // Each part that makes the name unique is in it.
    let temporary = temp_path(Path::new("keydb.cfg"), 42, 1234567890123456789, 7);
    assert_eq!(temporary, Path::new("keydb.tmp.42.1234567890123456789.7"));
    // The folder to sync is `.` for a bare name.
    assert_eq!(temp_dir_of(Path::new("keydb.cfg")), Path::new("."));
    assert_eq!(temp_dir_of(Path::new("dir/keydb.cfg")), Path::new("dir"));
}

// ── Pipes, and the wait for a file ─────────────────────────────────────

#[cfg(unix)]
fn make_fifo(path: &Path) {
    let made = std::process::Command::new("mkfifo").arg(path).status();
    assert!(made.expect("mkfifo must run").success());
}

// Writes `body` into the FIFO once, from another thread: the open waits for a reader.
#[cfg(unix)]
fn feed(path: &Path, body: impl Into<Vec<u8>>) {
    let (to, bytes) = (path.to_path_buf(), body.into());
    std::thread::spawn(move || std::fs::write(to, bytes));
}

// A keydb served once through a FIFO, as `<(gunzip -c keydb.cfg.gz)` is.
#[cfg(unix)]
fn fifo_keydb(body: impl Into<Vec<u8>>) -> PathBuf {
    let path = scratch("fifo").join("keydb.cfg");
    make_fifo(&path);
    feed(&path, body);
    path
}

// Runs `f` on its own thread: opening a drained FIFO again would block for ever.
#[cfg(unix)]
fn bounded<T: Send + 'static>(
    src: &KeydbSource,
    f: impl FnOnce(&KeydbSource) -> T + Send + 'static,
) -> T {
    let (tx, rx) = mpsc::channel();
    let src = src.clone();
    std::thread::spawn(move || tx.send(f(&src)));
    rx.recv_timeout(Duration::from_secs(20))
        .expect("a keydb lookup must not block or panic")
}

// A token that is cancelled in a moment.
fn stopping() -> Halt {
    let halt = Halt::default();
    let stop = halt.clone();
    std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(50));
        stop.store(true, Ordering::Release);
    });
    halt
}

fn stopped_lookup(src: &KeydbSource) -> Result<Vec<UnitKey>, Error> {
    src.get_unit_keys(&Disc {
        halt: Some(stopping()),
        ..disc()
    })
}

#[cfg(unix)]
#[test]
fn a_fifo_keydb_is_read_once_and_answers_every_lookup() {
    let src = KeydbSource::new(fifo_keydb(hc_row("HC", 1, "") + &row(1)));
    assert_eq!(bounded(&src, keys), unit(1));
    assert_eq!(bounded(&src, keys), unit(1));
    let hash = "0xccdd";
    let miss = bounded(&src, move |src| src.get_unit_keys(&Disc { hash, ..disc() }));
    assert!(miss.expect("a miss is not a failure").is_empty());
    assert_eq!(bounded(&src, |src| src.host_certs(None)).unwrap().len(), 1);
    assert_eq!(src.parse_count(), 1);
}

// The stream is gone after one read, so a later lookup must not take it for an empty keydb.
#[cfg(unix)]
#[test]
fn a_bad_fifo_keydb_says_so_at_every_lookup() {
    let unusable = KeydbSource::new(fifo_keydb([0xff, b'\n']));
    let damaged = KeydbSource::new(fifo_keydb(row(1) + "0xZZ = T\n"));
    for lookups in 1..=2 {
        let failed = bounded(&unusable, |src| src.get_unit_keys(&disc()));
        assert!(matches!(failed, Err(Error::KeydbInvalid)));
        assert_eq!(bounded(&damaged, keys), unit(1));
        assert_eq!(damaged.warning_count(), lookups);
    }
}

// Stop ends the wait for a pipe with no writer yet. The read itself goes on: it answers the
// lookup that was already waiting and the next one.
#[cfg(unix)]
#[test]
fn a_stop_ends_the_wait_for_a_stream_and_the_read_goes_on() {
    let path = scratch("fifo-stop").join("keydb.cfg");
    make_fifo(&path);
    let src = KeydbSource::new(&path);
    let waiting = {
        let src = src.clone();
        std::thread::spawn(move || keys(&src))
    };
    let stopped = bounded(&src, stopped_lookup);
    assert!(matches!(stopped, Err(Error::Halted)));
    let stopped = bounded(&src, |src| src.host_certs(Some(&stopping())));
    assert!(matches!(stopped, Err(Error::Halted)));

    feed(&path, hc_row("HC", 1, "") + &row(1));
    assert_eq!(bounded(&src, |_| waiting.join()).unwrap(), unit(1));
    assert_eq!(bounded(&src, keys), unit(1));
    let certs = bounded(&src, |src| src.host_certs(Some(&Halt::default())));
    assert_eq!(certs.expect("not stopped").len(), 1);
    assert_eq!(src.parse_count(), 1);
}

// Two readers would split the stream's bytes, so overlapping first lookups share one read.
#[cfg(unix)]
#[test]
fn two_first_lookups_share_one_read_of_a_stream() {
    let path = scratch("fifo-shared-read").join("keydb.cfg");
    make_fifo(&path);
    let src = KeydbSource::new(&path);
    let start = Arc::new(std::sync::Barrier::new(3));
    let lookups = [(); 2].map(|()| {
        let (src, start) = (src.clone(), start.clone());
        std::thread::spawn(move || {
            start.wait();
            keys(&src)
        })
    });
    start.wait();
    // No read can finish before the writer opens the FIFO. The delay lets both lookups reach
    // the stream first, so a second reader would show; a source with one reader always passes.
    std::thread::sleep(Duration::from_millis(100));
    feed(&path, row(1));
    for lookup in lookups {
        assert_eq!(bounded(&src, |_| lookup.join()).unwrap(), unit(1));
    }
    assert_eq!(src.parse_count(), 1);
}

#[cfg(unix)]
#[test]
fn a_recreated_fifo_is_read_afresh() {
    let path = fifo_keydb(row(1));
    let src = KeydbSource::new(&path);
    assert_eq!(bounded(&src, keys), unit(1));
    // Moved, not deleted, so the new FIFO cannot be given its inode.
    std::fs::rename(&path, path.with_extension("old")).unwrap();
    make_fifo(&path);
    feed(&path, row(2));
    assert_eq!(bounded(&src, keys), unit(2));
    assert_eq!(src.parse_count(), 2);
}

// `save` replaces the FIFO with a file, so nothing can use the kept parse again.
#[cfg(unix)]
#[test]
fn a_save_over_a_fifo_drops_what_was_read_from_it() {
    let path = fifo_keydb(row(1));
    let shared = KeydbSource::shared(&path);
    assert_eq!(bounded(&shared, keys), unit(1));
    KeydbSource::new(&path).write(row(2).as_bytes()).unwrap();
    assert!(lock(&shared.inner.stream).is_none());
    assert_eq!(bounded(&shared, keys), unit(2));
}

// A keydb on a network share that does not answer: a Stop ends the lookup and the host
// certificate read at once, not when the share comes back.
#[test]
fn a_stop_ends_the_wait_for_a_file_on_a_dead_share() {
    let src = KeydbSource::new(settled("dead-share", row(1)));
    let back = Arc::new(AtomicBool::new(false));
    let share = back.clone();
    *lock(&src.inner.before_file) = Some(Arc::new(move || {
        let t = Instant::now();
        while !share.load(Ordering::SeqCst) && t.elapsed().as_secs() < 6 {
            std::thread::sleep(Duration::from_millis(5));
        }
    }));
    let t = Instant::now();
    assert!(matches!(stopped_lookup(&src), Err(Error::Halted)));
    let certs = src.host_certs(Some(&stopping()));
    assert!(matches!(certs, Err(Error::Halted)));
    assert!(t.elapsed().as_secs() < 3, "{:?}", t.elapsed());

    // The share is back: the next lookup, under a live Stop token, answers.
    back.store(true, Ordering::SeqCst);
    let live = Disc {
        halt: Some(Halt::default()),
        ..disc()
    };
    assert_eq!(src.get_unit_keys(&live).unwrap(), unit(1));
}
