use super::*;
use crate::key_files::KeyFile;
use crate::keydb::KeydbSource;
use crate::source::KeySource;
use crate::test_fixtures::{DK_ROW, Disc, MEDIA_KEY, PK_ROW, dk_mkb, key, pk_mkb, scratch};
use std::cell::Cell;
use std::path::PathBuf;

const ID: [u8; 16] = [0x42; 16];
// Two units with the same key, as some discs have.
const SEALED: [[u8; 16]; 2] = [[0x31; 16]; 2];

/// A [`Disc`] that counts how often it is asked for what costs time.
struct Counted {
    disc: Disc,
    ids: Cell<usize>,
    mkbs: Cell<usize>,
}

impl ResolveCtx for Counted {
    fn disc_hash(&self) -> &str {
        self.disc.hash
    }
    fn vid(&self) -> Option<Vid> {
        self.ids.set(self.ids.get() + 1);
        self.disc.vid
    }
    fn mkb(&self) -> &[u8] {
        self.mkbs.set(self.mkbs.get() + 1);
        &self.disc.mkb
    }
    fn enc_title_keys(&self) -> &[[u8; 16]] {
        &self.disc.enc_title_keys
    }
    fn samples(&self, _n: usize) -> Vec<Vec<u8>> {
        Vec::new()
    }
}

fn disc(mkb: Vec<u8>, id: Option<[u8; 16]>) -> Counted {
    Counted {
        disc: Disc {
            hash: "0xaabb",
            mkb,
            vid: id.map(Vid),
            enc_title_keys: SEALED.to_vec(),
            ..Default::default()
        },
        ids: Cell::new(0),
        mkbs: Cell::new(0),
    }
}

fn keydb(text: impl AsRef<[u8]>) -> PathBuf {
    let path = scratch("candidates").join("KEYDB.cfg");
    std::fs::write(&path, text).unwrap();
    path
}

fn files(text: impl AsRef<[u8]>) -> KeyFiles {
    KeyFiles::new([KeyFile::Keydb(keydb(text))])
}

/// The volume key of `mk` and `id`, and whether something in it is the entry's.
fn vuk(mk: [u8; 16], id: [u8; 16], from_entry: bool) -> (Origin, [u8; 16], bool) {
    (Origin::MediaKey, derive_vuk(&mk, &id), from_entry)
}

// What the disc leads to goes first, then what the entry has; what is missing is named.
#[test]
fn the_disc_goes_before_its_entry() {
    let whole = format!(
        "0xaabb = T | M | {} | I | {} | V | {} | U | 2-{} 1-{} | T | 3-{}",
        key(1),
        key(2),
        key(3),
        key(4),
        key(4),
        key(6)
    );
    let only_m = format!("0xaabb = T | M | {}", key(1));
    let (pk, dk) = (format!("{PK_ROW}\n{whole}"), format!("{DK_ROW}\n{whole}"));
    let v = (Origin::EntryVolumeKey, [3; 16], true);
    let id = Some(ID);
    for (rows, mkb, own_id, want, missing) in [
        (&pk, pk_mkb(), id, vec![vuk(MEDIA_KEY, ID, false), v], None),
        (&dk, dk_mkb(), id, vec![vuk(MEDIA_KEY, ID, false), v], None),
        (
            &pk,
            pk_mkb(),
            None,
            vec![vuk(MEDIA_KEY, [2; 16], true), v],
            None,
        ),
        // No key fits the MKB: the entry's media key.
        (&pk, dk_mkb(), id, vec![vuk([1; 16], ID, true), v], None),
        (
            &pk,
            vec![],
            None,
            vec![vuk([1; 16], [2; 16], true), v],
            None,
        ),
        (&only_m, vec![], None, vec![], Some(Missing::VolumeId)),
        // No entry.
        (
            &PK_ROW.into(),
            pk_mkb(),
            id,
            vec![vuk(MEDIA_KEY, ID, false)],
            None,
        ),
        (
            &PK_ROW.into(),
            pk_mkb(),
            None,
            vec![],
            Some(Missing::VolumeId),
        ),
        (
            &PK_ROW.into(),
            dk_mkb(),
            id,
            vec![],
            Some(Missing::MediaKey),
        ),
        // Both are missing: the media key is named.
        (
            &PK_ROW.into(),
            dk_mkb(),
            None,
            vec![],
            Some(Missing::MediaKey),
        ),
    ] {
        let (files, disc) = (files(rows), disc(mkb, own_id));
        let mut candidates = files.candidates(&disc, Kept::default());
        let (mut got, mut given) = (Vec::new(), None);
        for candidate in candidates.by_ref() {
            let candidate = candidate.expect("the file can be read");
            let Some(found) = candidate.volume_key else {
                given = Some(candidate);
                continue;
            };
            let opened = decrypt_unit_key(&found.key, &SEALED[0]);
            assert_eq!(candidate.unit_keys, [(1, opened), (2, opened)], "{rows}");
            got.push((candidate.from, found.key, found.from_entry));
        }
        assert!(got == want, "{rows}");
        assert_eq!(candidates.missing(), missing, "{rows}");
        assert!(disc.ids.get() <= 1, "one login: {rows}");

        // The entry's own come last, with its numbers, and none is merged with another.
        assert_eq!(given.is_some(), rows.contains("| U |"), "{rows}");
        if let Some(given) = given {
            assert_eq!(given.from, Origin::EntryKeys);
            assert_eq!(given.unit_keys, [(2, [4; 16]), (1, [4; 16])]);
            assert_eq!(given.title_keys, [(3, [6; 16])]);
        }
    }
}

// A disc that was opened before opens without its key file, its MKB and a login.
#[test]
fn kept_keys_go_first_and_need_nothing_else() {
    let disc = disc(pk_mkb(), Some(ID));
    let unreadable = files(b"\xff");
    let kept = Kept {
        media_key: None,
        volume_key: Some([9; 16]),
    };
    let mut candidates = unreadable.candidates(&disc, kept);
    let first = candidates
        .next()
        .and_then(Result::ok)
        .expect("the kept key");
    assert_eq!(first.from, Origin::KeptVolumeKey);
    assert!(
        first
            .volume_key
            .is_some_and(|v| v.key == [9; 16] && !v.from_entry)
    );
    assert_eq!((disc.ids.get(), disc.mkbs.get()), (0, 0));
    // Only the next one needs the file. Its error is the last there is.
    assert!(matches!(candidates.next(), Some(Err(Error::KeydbInvalid))));
    assert!(candidates.next().is_none());

    let kept = Kept {
        media_key: Some([8; 16]),
        volume_key: None,
    };
    let none = KeyFiles::new([]);
    let mut candidates = none.candidates(&disc, kept);
    let first = candidates.next().and_then(Result::ok).expect("a key");
    let (from, key, from_entry) = vuk([8; 16], ID, false);
    assert_eq!(first.from, from);
    assert!(
        first
            .volume_key
            .is_some_and(|v| v.key == key && v.from_entry == from_entry)
    );
    assert_eq!((disc.ids.get(), disc.mkbs.get()), (1, 0));
    assert!(candidates.next().is_none());
}

// Each can be had without the other, and after the keys without working it out again.
#[test]
fn the_media_key_and_the_volume_id_are_there_one_by_one() {
    let both = format!("{PK_ROW}\n0xaabb = T | I | {}", key(2));
    let both = files(both);
    let without_id = disc(pk_mkb(), None);
    let mut candidates = both.candidates(&without_id, Kept::default());
    assert_eq!(candidates.by_ref().count(), 1);
    let opened = without_id.mkbs.get();
    let media_key = candidates.media_key().unwrap();
    assert!(media_key.is_ok_and(|found| found.key == MEDIA_KEY && !found.from_entry));
    let id = candidates.volume_id().unwrap();
    assert!(id.is_ok_and(|found| found.key == [2; 16] && found.from_entry));
    assert_eq!((without_id.ids.get(), without_id.mkbs.get()), (1, opened));

    let (none, with_id) = (KeyFiles::new([]), disc(pk_mkb(), Some(ID)));
    let mut candidates = none.candidates(&with_id, Kept::default());
    assert!(candidates.media_key().unwrap() == Err(Missing::KeyFile));
    let id = candidates.volume_id().unwrap();
    assert!(id.is_ok_and(|found| found.key == ID && !found.from_entry));
    assert_eq!(candidates.by_ref().count(), 0);
    assert_eq!(candidates.missing(), Some(Missing::KeyFile));
}

// What a keydb source does for a rip: the walk through the MKB is for an entry without a volume
// key and a media key, as its unit keys can be a part of them, and for a disc without an entry.
#[test]
fn a_keydb_source_opens_the_mkb_only_when_the_entry_has_no_key_above_the_units() {
    for (entry, walks) in [
        (format!("0xaabb = T | V | {}", key(3)), false),
        (format!("0xaabb = T | M | {}", key(1)), false),
        (format!("0xaabb = T | U | 1-{}", key(4)), true),
        ("0xcc = another".into(), true),
    ] {
        let source = KeydbSource::new(keydb(format!("{PK_ROW}\n{entry}")));
        let mut disc = disc(pk_mkb(), Some(ID));
        let got = source.resolve_unit_keys(&disc).unwrap();
        assert!(!got.keys.is_empty(), "{entry}");
        assert_eq!(disc.mkbs.get() > 0, walks, "{entry}");

        // Without encrypted keys there is nothing that a volume key could open.
        disc.mkbs.set(0);
        disc.disc.enc_title_keys.clear();
        let got = source.resolve_unit_keys(&disc).unwrap();
        assert_eq!(got.keys.len(), usize::from(entry.contains("| U |")));
        assert_eq!((disc.mkbs.get(), got.miss), (0, None), "{entry}");
    }
}
