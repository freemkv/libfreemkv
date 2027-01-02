use super::*;
use crate::candidates::{Found, Missing};
use crate::test_fixtures::{
    DK_ROW, Disc, MEDIA_KEY, PK_ROW, dk_mkb, hc_row, hx, key, log_of, pk_mkb, scratch,
};
use aacs::types::Vid;
use std::sync::atomic::AtomicBool;

const ID: [u8; 16] = [0x42; 16];

/// A file of its own with `text`.
fn file(name: &str, text: impl AsRef<[u8]>) -> PathBuf {
    let path = scratch("key-files").join(name);
    std::fs::write(&path, text).unwrap();
    path
}

fn keydb(text: impl AsRef<[u8]>) -> KeyFile {
    KeyFile::Keydb(file("KEYDB.cfg", text))
}

fn disc(mkb: Vec<u8>, vid: Option<[u8; 16]>) -> Disc {
    Disc {
        hash: "0xaabb",
        mkb,
        vid: vid.map(Vid),
        ..Default::default()
    }
}

/// The media key that `files` have for `disc`.
fn media_key(files: impl IntoIterator<Item = KeyFile>, disc: &Disc) -> Option<Found> {
    let files = KeyFiles::new(files);
    let found = files.candidates(disc, Kept::default()).media_key();
    found.expect("the files can be read").ok()
}

const OPENED: Option<Found> = Some(Found {
    key: MEDIA_KEY,
    from_entry: false,
});

// Keys add up over the files; of the entries the last counts as a whole.
#[test]
fn several_files_are_one() {
    let first = format!("{PK_ROW}\n0xaabb = A | V | {} | U | 1-{}\n", key(1), key(1));
    let second = format!("{DK_ROW}\n0xaabb = B | V | {}\n", key(2));
    let files = || [keydb(&first), keydb(&second), keydb("0xcc = C")];
    for mkb in [pk_mkb(), dk_mkb()] {
        assert!(media_key(files(), &disc(mkb, None)) == OPENED);
    }
    let (files, disc) = (KeyFiles::new(files()), disc(vec![], None));
    let got: Vec<_> = files.candidates(&disc, Kept::default()).collect();
    let [Ok(only)] = &got[..] else {
        panic!("nothing of the entry before it: {}", got.len());
    };
    assert_eq!(only.volume_key.map(|found| found.key), Some([2; 16]));
}

#[test]
fn a_list_of_processing_keys_has_one_at_the_start_of_each_line() {
    let digits = PK_ROW.split("0x").nth(1).unwrap();
    for text in [
        format!("{digits}\n"),
        format!(
            "not a key\n12\r\n\u{e9}\n  0x{} MKBv3\r\n",
            digits.to_uppercase()
        ),
    ] {
        let list = KeyFile::ProcessingKeys(file("list.txt", &text));
        assert!(media_key([list], &disc(pk_mkb(), None)) == OPENED, "{text}");
    }
}

#[test]
fn the_certificates_of_all_files_come_best_first() {
    let (private, cert) = (hx(7, 20), hx(7, 92));
    let single = |text: String| KeyFile::HostCertificate(file("cert.txt", text));
    let files = KeyFiles::new([
        single(format!("{private}\r\n  0x{cert} more\n")),
        single(private.clone()),
        single(format!("{private}\n{}\n", hx(7, 91))),
        keydb(hc_row("HC", 9, " ; Revoked in MKBv72") + &hc_row("HC", 4, "")),
        keydb(hc_row("HC", 5, "")),
    ]);
    let certs = files.host_certs(None).unwrap();
    let order: Vec<u8> = certs.iter().map(|cert| cert.certificate[0]).collect();
    assert_eq!(order, [5, 7, 4, 9]);
    assert_eq!(certs[1].private_key, [7; 20]);
}

// No file, files of which none can be read, and a file without a key for the disc are three
// different things. One bad file does not cost the others.
#[test]
fn no_file_is_not_a_file_that_cannot_be_read() {
    let disc = disc(pk_mkb(), Some(ID));
    let outcome = |files: Vec<KeyFile>| {
        let files = KeyFiles::new(files);
        let found = files.candidates(&disc, Kept::default()).media_key();
        found.map(|found| found.map(|found| found.key))
    };
    let absent = scratch("key-files").join("absent");
    let missing = vec![
        KeyFile::Keydb(absent.clone()),
        KeyFile::ProcessingKeys(absent.clone()),
        KeyFile::HostCertificate(absent),
    ];
    assert_eq!(outcome(vec![]), Ok(Err(Missing::KeyFile)));
    assert_eq!(outcome(missing), Ok(Err(Missing::KeyFile)));
    let no_key = Ok(Err(Missing::MediaKey));
    assert_eq!(outcome(vec![keydb("0xcc = C")]), no_key);
    let certificate = KeyFile::HostCertificate(file("cert.txt", ""));
    assert_eq!(outcome(vec![certificate]), no_key);

    let large = file("large.txt", vec![b'\n'; MAX_SMALL_FILE as usize + 1]);
    let path = large.display().to_string();
    let bad = || vec![KeyFile::ProcessingKeys(large.clone()), keydb(b"\xff")];
    let log = log_of(|| {
        // The keydbs are read first.
        assert_eq!(outcome(bad()), Err(Error::KeydbInvalid));
        let list = KeyFile::ProcessingKeys(large.clone());
        assert_eq!(outcome(vec![list]), Err(Error::KeydbLoad { path }));
    });
    assert!(log.contains("it is too large"), "{log}");
    log_of(|| {
        let files = bad().into_iter().chain([keydb(PK_ROW)]).collect();
        assert_eq!(outcome(files), Ok(Ok(MEDIA_KEY)));
    });
}

#[test]
fn a_stop_ends_the_reading() {
    let halt = Halt::new(AtomicBool::new(true));
    let files = KeyFiles::new([keydb(PK_ROW)]);
    let stopped = Disc {
        halt: Some(halt.clone()),
        ..disc(pk_mkb(), None)
    };
    let mut candidates = files.candidates(&stopped, Kept::default());
    assert!(matches!(candidates.next(), Some(Err(Error::Halted))));
    assert!(candidates.next().is_none(), "nothing is tried after it");
    assert!(matches!(files.host_certs(Some(&halt)), Err(Error::Halted)));
}

// A program can have a way of its own to open files, such as out of an archive.
#[test]
fn the_caller_can_open_every_file_itself() {
    /// Gives few bytes at a time, as a stream may.
    struct Slow(io::Cursor<String>);
    impl Read for Slow {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            let few = buf.len().min(7);
            self.0.read(&mut buf[..few])
        }
    }
    let digits = PK_ROW.split("0x").nth(1).unwrap().to_string();
    // Of two rows for a disc the last counts, and a row can go over two lines.
    let (first, last) = (key(1), key(2));
    let rows = format!("0xaabb = A | V | {first}\n0xAABB = B \\\n | V | {last}\n0xcc = C\n");
    let keydb = format!("{}{rows}", hc_row("HC", 5, ""));
    let certificate = format!("{}\n{}\n", hx(7, 20), hx(7, 92));
    let opened = Arc::new(std::sync::Mutex::new(Vec::new()));
    let log = opened.clone();
    let names = ["a/KEYDB.cfg", "a/list", "a/cert", "a/absent", "a/bad"].map(PathBuf::from);
    let [one, list, cert, absent, bad] = names;
    let files = KeyFiles::with_open(
        [
            KeyFile::Keydb(one),
            KeyFile::ProcessingKeys(list),
            KeyFile::HostCertificate(cert),
            KeyFile::Keydb(absent),
            KeyFile::Keydb(bad),
        ],
        move |path| {
            let name = path.file_name().unwrap().to_str().unwrap();
            log.lock().unwrap().push(name.to_string());
            let text = match name {
                "KEYDB.cfg" => &keydb,
                "list" => &digits,
                "cert" => &certificate,
                "absent" => return Ok(None),
                _ => return Err(io::ErrorKind::PermissionDenied.into()),
            };
            Ok(Some(Box::new(Slow(io::Cursor::new(text.clone())))))
        },
    );
    let opened = || std::mem::take(&mut *opened.lock().unwrap());

    let mut disc = disc(pk_mkb(), None);
    for _ in 0..2 {
        let mut candidates = files.candidates(&disc, Kept::default());
        assert!(opened().is_empty(), "nothing is read before it is needed");
        assert!(candidates.media_key().unwrap().ok() == OPENED);
        let volume_key = candidates.find_map(|found| found.unwrap().volume_key);
        assert_eq!(volume_key.map(|found| found.key), Some([2; 16]));
        assert_eq!(opened(), ["KEYDB.cfg", "absent", "bad", "list", "cert"]);
    }
    let certs = files.host_certs(None).unwrap();
    let order: Vec<u8> = certs.iter().map(|cert| cert.certificate[0]).collect();
    assert_eq!(order, [5, 7]);
    assert_eq!(opened(), ["KEYDB.cfg", "absent", "bad", "cert"]);

    let halt = Halt::new(AtomicBool::new(true));
    disc.halt = Some(halt.clone());
    let stopped = files.candidates(&disc, Kept::default()).media_key();
    assert!(matches!(stopped, Err(Error::Halted)));
    assert!(matches!(files.host_certs(Some(&halt)), Err(Error::Halted)));
    assert!(opened().is_empty(), "no file is opened after a Stop");
}
