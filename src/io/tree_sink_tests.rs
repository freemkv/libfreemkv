use super::*;
use crate::io::flush::{FlushOps, FlushTiming};
use std::fs::File;
use std::sync::{Arc, Mutex};

#[test]
fn a_dir_url_opens_a_tree_sink_and_other_schemes_do_not() {
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("tree");
    let sink = open_tree_sink(&format!("dir://{}", out.display()), false).unwrap();
    assert_eq!(sink.dest(), out.as_path());
    assert!(out.is_dir());
    assert!(open_tree_sink("iso:///tmp/x.iso", false).is_err());
}

#[test]
fn a_published_file_has_its_declared_length_and_no_partial() {
    let dir = tempfile::tempdir().unwrap();
    let sink = TreeSink::create(dir.path(), false).unwrap();
    let mut f = sink.begin(Path::new("a.bin"), 3).unwrap();
    f.write(b"abcdef").unwrap();
    f.finish().unwrap();
    assert_eq!(std::fs::read(dir.path().join("a.bin")).unwrap(), b"abc");
    assert!(!dir.path().join("a.bin.partial").exists());
}

#[cfg(unix)]
#[test]
fn an_unlistable_target_is_refused_not_treated_as_empty() {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("tree");
    std::fs::create_dir(&out).unwrap();
    std::fs::write(out.join("old.bin"), b"x").unwrap();
    std::fs::set_permissions(&out, std::fs::Permissions::from_mode(0o300)).unwrap();
    let listable = std::fs::read_dir(&out).is_ok();
    let r = TreeSink::create(&out, false);
    std::fs::set_permissions(&out, std::fs::Permissions::from_mode(0o700)).unwrap();
    if !listable {
        assert!(matches!(r, Err(Error::DirWriteFailed { .. })));
    }
}

// A `FlushOps` whose final flush is the test's closure.
struct FinishOps(Box<FinishFn>);

type FinishFn = dyn Fn(&File) -> io::Result<()> + Send + Sync;

impl FlushOps for FinishOps {
    fn chunk(&self, _: &File) -> io::Result<()> {
        Ok(())
    }
    fn range(&self, _: &File, _: u64, _: u64) -> Option<io::Result<()>> {
        None
    }
    fn finish(&self, file: &File) -> io::Result<()> {
        (self.0)(file)
    }
    fn sample(&self) -> Option<u64> {
        None
    }
}

// `a.bin` of `sink`, flushing through `finish`.
fn tree_file_with(
    sink: &TreeSink,
    size: u64,
    finish: impl Fn(&File) -> io::Result<()> + Send + Sync + 'static,
) -> TreeFile {
    let mut f = sink.begin(Path::new("a.bin"), size).unwrap();
    let file = std::fs::OpenOptions::new()
        .write(true)
        .open(&f.partial)
        .unwrap();
    let ops = Arc::new(FinishOps(Box::new(finish)));
    f.writer = crate::io::WritebackFile::with_flush_ops(file, ops, FlushTiming::default()).unwrap();
    f
}

// Two spellings the volume treats as one name are one file: a hard link stands in for them.
#[test]
fn a_name_the_volume_folds_onto_a_published_file_is_a_collision() {
    let dir = tempfile::tempdir().unwrap();
    let sink = TreeSink::create(dir.path(), false).unwrap();
    let mut a = sink.begin(Path::new("a.bin"), 3).unwrap();
    a.write(b"one").unwrap();
    a.finish().unwrap();
    std::fs::hard_link(dir.path().join("a.bin"), dir.path().join("b.bin")).unwrap();
    let mut b = sink.begin(Path::new("b.bin"), 3).unwrap();
    b.write(b"two").unwrap();
    let r = b.finish();
    assert!(matches!(r, Err(Error::DirNameCollision { .. })), "{r:?}");
    assert_eq!(std::fs::read(dir.path().join("a.bin")).unwrap(), b"one");
}

#[test]
fn a_stalled_flush_keeps_its_own_error() {
    let dir = tempfile::tempdir().unwrap();
    let sink = TreeSink::create(dir.path(), false).unwrap();
    let mut f = tree_file_with(&sink, 3, |_| Err(Error::SyncTimeout.into()));
    f.write(b"abc").unwrap();
    let r = f.finish();
    assert!(matches!(r, Err(Error::SyncTimeout)), "{r:?}");
}

#[test]
fn the_declared_length_is_set_before_the_one_flush() {
    let dir = tempfile::tempdir().unwrap();
    let sink = TreeSink::create(dir.path(), false).unwrap();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let log = seen.clone();
    let mut f = tree_file_with(&sink, 3, move |file| {
        log.lock().unwrap().push(file.metadata()?.len());
        Ok(())
    });
    f.write(b"abcdef").unwrap();
    f.finish().unwrap();
    assert_eq!(*seen.lock().unwrap(), vec![3]);
}

// Claim, write and publish one file named `name`; returns the folder's entries.
fn publish_one(name: &str) -> Vec<String> {
    let dir = tempfile::tempdir().unwrap();
    let mut sink = TreeSink::create(dir.path(), false).unwrap();
    let rel = sink.claim(Path::new(""), name, "/x", false).unwrap();
    let mut f = sink.begin(&rel, 1).unwrap();
    f.write(b"x").unwrap();
    f.finish().unwrap();
    std::fs::read_dir(dir.path())
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .collect()
}

#[test]
fn a_name_too_long_for_the_volume_is_shortened() {
    let names = publish_one(&format!("{}.m2ts", "a".repeat(250)));
    assert_eq!(names.len(), 1, "{names:?}");
    assert!(names[0].ends_with(".m2ts"), "{names:?}");
    // 100 CJK characters are 300 bytes, past Linux's 255-byte limit.
    #[cfg(target_os = "linux")]
    {
        let names = publish_one(&format!("{}.m2ts", "\u{4E2D}".repeat(100)));
        assert_eq!(names.len(), 1, "{names:?}");
        assert!(names[0].ends_with(".m2ts"), "{names:?}");
    }
}

// A volume that gives every file one id: the published set already holds this file's own.
#[cfg(unix)]
#[test]
fn a_target_sharing_the_partials_identity_is_not_a_collision() {
    let dir = tempfile::tempdir().unwrap();
    let sink = TreeSink::create(dir.path(), false).unwrap();
    let mut f = sink.begin(Path::new("a.bin"), 3).unwrap();
    f.write(b"abc").unwrap();
    std::fs::hard_link(&f.partial, dir.path().join("a.bin")).unwrap();
    let own = crate::io::artifact_lock::file_identity(&f.partial).unwrap();
    sink.published.lock().unwrap().insert(own);
    let r = f.finish();
    assert!(r.is_ok(), "{r:?}");
}
