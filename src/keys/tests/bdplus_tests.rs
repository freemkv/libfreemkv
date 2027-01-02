//! The BD+ files of a disc, handed to a key source that asks for them.

use super::*;
use crate::keys::bdplus;
use crate::keysource::DiscFile;
use std::io::Read as _;

/// What a source was handed: names and bytes, or the code of an error.
type Files = std::result::Result<Vec<(String, Vec<u8>)>, u16>;
type Handed = Arc<Mutex<Vec<Files>>>;

fn read_all(files: Result<Vec<DiscFile>>) -> Files {
    let mut all = Vec::new();
    for mut file in files.map_err(|e| e.code())? {
        let mut data = Vec::new();
        file.data.read_to_end(&mut data).map_err(|_| 0u16)?;
        assert_eq!(file.bytes, data.len() as u64, "{}", file.name);
        all.push((file.name, data));
    }
    Ok(all)
}

/// A key service with no key for the disc, which asks for the BD+ files if `asks`.
struct Service {
    asks: bool,
    handed: Handed,
    stop: Option<Halt>,
}

impl Service {
    fn request(&self, ctx: &dyn ResolveCtx) -> Result<Vec<UnitKey>> {
        if let Some(halt) = &self.stop {
            halt.cancel();
        }
        if self.asks {
            let files = read_all(ctx.bdplus_files());
            self.handed.lock().unwrap().push(files);
        }
        Ok(Vec::new())
    }
}

impl KeySource for Service {
    fn get_unit_keys(&self, ctx: &dyn ResolveCtx) -> Result<Vec<UnitKey>> {
        self.request(ctx)
    }
    fn get_fmts_indexes(&self, ctx: &dyn ResolveCtx) -> Result<Vec<UnitKey>> {
        self.request(ctx)
    }
}

// Looks the keys of `fx` up over `reader`, and returns what the service was handed.
fn lookup(
    fx: &Fx,
    reader: &mut dyn SectorSource,
    asks: bool,
    stop: bool,
) -> (Result<KeyResolution>, Vec<Files>) {
    let handed = Handed::default();
    let halt = Halt::new();
    let (seen, h) = (handed.clone(), stop.then(|| halt.clone()));
    let sources: KeySourceFactory = Arc::new(move || {
        vec![Box::new(Service {
            asks,
            handed: seen.clone(),
            stop: h.clone(),
        }) as Box<dyn KeySource>]
    });
    let got = KeyRing::acquire_for_disc(
        &fx.disc,
        reader,
        KeyScope::WholeDisc,
        &sources,
        AcquireOptions::default(),
        &crate::ctx::Ctx::new(halt),
    );
    let handed = std::mem::take(&mut *handed.lock().unwrap());
    (got, handed)
}

// A disc with two BD+ files (files 1 and 2) and their backup, which differs.
fn bdplus_disc() -> Fx {
    let files = [
        stream(1, 10, Some(K1)),
        BdFile::new("BDSVM/00001.svm", 9, None),
        BdFile::new("BDSVM/00000.svm", 3, None),
        BdFile::new("BDSVM/readme.txt", 3, None),
        BdFile::new("BDSVM/BACKUP/00000.svm", 3, None),
        BdFile::new("BDSVM/BACKUP/00002.svm", 3, None),
    ];
    fixture(&files, 1, &[&[0]])
}

fn bytes_of(fx: &Fx, i: usize) -> Vec<u8> {
    let (start, sectors) = fx.file(i);
    fx.img.image[start as usize * 2048..][..sectors as usize * 2048].to_vec()
}

// From a disc that is read at once, and from an image file.
#[test]
fn a_source_gets_every_svm_file_unchanged_and_nothing_of_the_backup() {
    let fx = bdplus_disc();
    let file = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(file.path(), &fx.img.image).unwrap();
    let mut image = crate::FileSectorSource::open(file.path()).unwrap();
    assert!(image.reopen().is_some() && fx.source().reopen().is_none());
    let want = vec![
        ("00000.svm".to_string(), bytes_of(&fx, 2)),
        ("00001.svm".to_string(), bytes_of(&fx, 1)),
    ];
    for disc in [&mut image as &mut dyn SectorSource, &mut fx.source()] {
        let (got, handed) = lookup(&fx, disc, true, false);
        assert!(got.is_err(), "the service has no key");
        assert!(!handed.is_empty());
        assert!(handed.iter().all(|files| *files == Ok(want.clone())));
    }
}

// The files outlive the lookup, on another thread, and only then are they read.
#[test]
fn the_files_of_an_image_are_read_when_their_bytes_are() {
    let fx = bdplus_disc();
    let file = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(file.path(), &fx.img.image).unwrap();
    let files = {
        let mut image = crate::FileSectorSource::open(file.path()).unwrap();
        bdplus::files(&mut image, fx.disc.capacity_sectors)
    };
    let mut changed = fx.img.image.clone();
    let (start, sectors) = fx.file(1);
    changed[start as usize * 2048..][..sectors as usize * 2048].fill(0x77);
    std::fs::write(file.path(), &changed).unwrap();
    let read = std::thread::spawn(move || read_all(files)).join().unwrap();
    assert_eq!(read.unwrap()[1].1, vec![0x77; sectors as usize * 2048]);
}

#[test]
fn the_files_are_read_only_when_a_source_asks() {
    let fx = bdplus_disc();
    for asks in [false, true] {
        let mut disc = CountingSource::new(fx.source());
        let log = disc.log();
        let _ = lookup(&fx, &mut disc, asks, false);
        let (start, sectors) = fx.file(1);
        assert_eq!(log.touched(start, start + sectors), asks);
    }
}

#[test]
fn a_request_for_segment_keys_can_ask_for_them_too() {
    let mut files = vec![
        BdFile::new("BDMV/STREAM/00002.fmts", 180, Some(F1)),
        BdFile::new("AACS/IndividualSegment.tbl", 1, None),
        BdFile::new("BDSVM/00000.svm", 3, None),
    ];
    files.insert(0, stream(1, 10, None));
    let mut fx = fixture(&files, 1, &[&[1]]);
    fx.disc.format = DiscFormat::Fmts;
    let table = segment_table(&[(1, 0, 32)]);
    let at = fx.file(2).0 as usize * 2048;
    fx.img.image[at..at + table.len()].copy_from_slice(&table);
    let layout = {
        let fs = crate::udf::read_filesystem(&mut fx.source()).unwrap();
        crate::keys::fmts::layout(&fs, &mut fx.source())
            .unwrap()
            .unwrap()
    };
    let mut handed = Vec::new();
    let capacity = fx.disc.capacity_sectors;
    let _ = crate::keys::fmts::anchor(&mut fx.source(), &layout, None, &mut |reader, _| {
        handed.push(read_all(bdplus::files(reader, capacity)));
        Ok(None)
    });
    assert!(!handed.is_empty());
    let want = vec![("00000.svm".to_string(), bytes_of(&fx, 3))];
    assert!(handed.iter().all(|files| *files == Ok(want.clone())));
}

#[test]
fn a_damaged_file_is_an_error_and_never_a_part_of_it() {
    let fx = bdplus_disc();
    let disc = fx.source();
    let (start, sectors) = fx.file(1);
    disc.kill(start + sectors - 1, start + sectors);
    let mut disc = disc;
    let (_, handed) = lookup(&fx, &mut disc, true, false);
    assert!(!handed.is_empty());
    assert!(handed.iter().all(|files| files.is_err()), "{handed:?}");
}

#[test]
fn a_disc_without_bdplus_hands_over_nothing() {
    let fx = two_units();
    let (_, handed) = lookup(&fx, &mut fx.source(), true, false);
    assert!(!handed.is_empty());
    assert!(handed.iter().all(|files| *files == Ok(Vec::new())));
}

#[test]
fn a_stop_ends_the_reading() {
    let fx = bdplus_disc();
    let (got, handed) = lookup(&fx, &mut fx.source(), true, true);
    assert!(matches!(got, Err(Error::Halted)));
    assert_eq!(handed, [Err(Error::Halted.code())]);
}

/// A disc that is a folder on the computer, with names and sizes as they come.
#[test]
fn a_folder_hands_over_its_files_too() {
    let dir = tempfile::tempdir().unwrap();
    let write = |path: &str, bytes: &[u8]| {
        let path = dir.path().join(path);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, bytes).unwrap();
    };
    write("BDMV/index.bdmv", b"INDX0200");
    write("BDSVM/00000.svm", &[0x5A; 5_000]);
    write("BDSVM/00001.SVM", b"short");
    write("BDSVM/00002.svm", b"");
    write("BDSVM/BACKUP/00000.svm", b"backup");
    let mut disc = crate::DirImage::open(dir.path()).unwrap();
    let capacity = disc.capacity_sectors();
    let want: Vec<(String, Vec<u8>)> = vec![
        ("00000.svm".into(), vec![0x5A; 5_000]),
        ("00001.SVM".into(), b"short".to_vec()),
        ("00002.svm".into(), Vec::new()),
    ];
    assert_eq!(read_all(bdplus::files(&mut disc, capacity)), Ok(want));
    // A file that is gone when it is read is an error too.
    let files = bdplus::files(&mut disc, capacity);
    std::fs::remove_file(dir.path().join("BDSVM/00000.svm")).unwrap();
    assert!(read_all(files).is_err());
}
