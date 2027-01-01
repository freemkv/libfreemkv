use super::*;
use crate::io::flush::{FlushOps, FlushTiming};
use std::fs::File;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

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

// A `FlushOps` whose chunk flush takes this long.
struct SlowChunkOps(Duration);

impl FlushOps for SlowChunkOps {
    fn chunk(&self, _: &File) -> io::Result<()> {
        std::thread::sleep(self.0);
        Ok(())
    }
    fn range(&self, _: &File, _: u64, _: u64) -> Option<io::Result<()>> {
        None
    }
    fn finish(&self, _: &File) -> io::Result<()> {
        Ok(())
    }
    fn sample(&self) -> Option<u64> {
        None
    }
}

// `a.bin` of `sink`, its chunk flush taking `chunk`.
fn slow_tree_file(sink: &TreeSink, chunk: Duration, timing: FlushTiming) -> TreeFile {
    let mut f = sink.begin(Path::new("a.bin"), 3).unwrap();
    let file = std::fs::OpenOptions::new()
        .write(true)
        .open(&f.partial)
        .unwrap();
    let ops = Arc::new(SlowChunkOps(chunk));
    f.writer = crate::io::WritebackFile::with_flush_ops(file, ops, timing).unwrap();
    f
}

#[test]
fn a_stop_ends_the_flush_of_a_finished_file() {
    let dir = tempfile::tempdir().unwrap();
    let sink = TreeSink::create(dir.path(), false).unwrap();
    let timing = FlushTiming {
        stall: Duration::from_secs(4),
        chunk_min: 1,
        ..FlushTiming::default()
    };
    let mut f = slow_tree_file(&sink, Duration::from_secs(6), timing);
    let halt = Halt::new();
    f.writer.set_halt(halt.clone());
    f.write(b"abc").unwrap();
    let stop = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(50));
        halt.cancel();
    });
    let t = Instant::now();
    let r = f.finish();
    let took = t.elapsed();
    stop.join().unwrap();
    assert!(matches!(r, Err(Error::Halted)), "{r:?}");
    assert!(took < Duration::from_secs(2), "{took:?}");
    assert!(dir.path().join("a.bin.partial").exists());
}

#[test]
fn a_sinks_token_reaches_its_files() {
    let dir = tempfile::tempdir().unwrap();
    let mut sink = TreeSink::create(dir.path(), false).unwrap();
    let halt = Halt::new();
    halt.cancel();
    sink.set_halt(&halt);
    let mut f = sink.begin(Path::new("a.bin"), 3).unwrap();
    f.write(b"abc").unwrap();
    let r = f.finish();
    assert!(matches!(r, Err(Error::Halted)), "{r:?}");
}

// A stalled folder is not asked to remove the file: that could hang too.
#[test]
fn a_stalled_write_keeps_the_partial() {
    let dir = tempfile::tempdir().unwrap();
    let sink = TreeSink::create(dir.path(), false).unwrap();
    let timing = FlushTiming {
        stall: Duration::from_millis(200),
        chunk_min: 1024,
        chunk_max: 1024,
        ..FlushTiming::default()
    };
    let mut f = slow_tree_file(&sink, Duration::from_secs(3), timing);
    let r = (0..8).find_map(|_| f.write(&[0u8; 1024]).err());
    assert!(matches!(r, Some(Error::SyncTimeout)), "{r:?}");
    assert!(f.partial.exists(), "the unfinished file is kept");
}

// An NFS or SMB folder counts bytes where the host counts UTF-16 units.
#[test]
fn a_volume_that_counts_bytes_gets_a_name_cut_by_bytes() {
    let name = format!("{}.m2ts", "\u{4E2D}".repeat(100));
    let got = fit_component(name, char::len_utf16, |n| n.len() + ".partial".len() > 255);
    assert!(got.len() <= 247, "{} bytes", got.len());
    assert!(got.ends_with(".m2ts"), "{got}");
}

#[test]
fn a_name_the_volume_takes_is_left_alone() {
    let name = format!("{}.m2ts", "\u{4E2D}".repeat(100));
    let got = fit_component(name.clone(), char::len_utf16, |_| false);
    assert_eq!(got, name);
}

// After a Stop the folder is asked for nothing more: a size change there can hang too.
#[test]
fn a_stopped_finish_leaves_the_length_alone() {
    let dir = tempfile::tempdir().unwrap();
    let mut sink = TreeSink::create(dir.path(), false).unwrap();
    let halt = Halt::new();
    sink.set_halt(&halt);
    let mut f = sink.begin(Path::new("a.bin"), 10).unwrap();
    f.write(b"abc").unwrap();
    halt.cancel();
    let r = f.finish();
    assert!(matches!(r, Err(Error::Halted)), "{r:?}");
    let partial = dir.path().join("a.bin.partial");
    assert_eq!(std::fs::metadata(partial).unwrap().len(), 3);
}

// A name cut to fit still follows the rules every name does.
#[test]
fn a_cut_name_is_still_a_safe_name() {
    let pad = |n: usize| " ".repeat(n);
    let names = [
        (format!(". {}a", pad(249)), "_"),
        (format!(".{}abcdefg", pad(246)), "_"),
        (format!("CON{}a", pad(250)), "_CON"),
        (format!("CON{}a.txt", pad(250)), "_CON.txt"),
        (format!(".{}.m2ts", pad(250)), ".m2ts"),
    ];
    for (name, want) in names {
        assert_eq!(sanitize_component(&name), name, "precondition");
        for unit in [char::len_utf16 as fn(char) -> usize, char::len_utf8] {
            let got = fit_component(name.clone(), unit, |n| n.len() + ".partial".len() > 255);
            assert_eq!(got, want);
        }
    }
}

// A name that is all dots and spaces up to the cut must not land beside the folder.
#[test]
fn a_cut_name_stays_inside_the_folder() {
    let dir = tempfile::tempdir().unwrap();
    let beside = dir.path().join("out.partial");
    std::fs::write(&beside, b"keep").unwrap();
    let out = dir.path().join("out");
    let mut sink = TreeSink::create(&out, false).unwrap();
    let name = format!(". {}a", " ".repeat(249));
    let rel = sink.claim(Path::new(""), &name, "/x", false).unwrap();
    let done = sink.begin(&rel, 1).and_then(|mut f| {
        f.write(b"x")?;
        f.finish()
    });
    assert_eq!(std::fs::read(&beside).unwrap(), b"keep");
    assert!(done.is_ok(), "{done:?}");
    assert_eq!(std::fs::read(out.join("_")).unwrap(), b"x");
}

// A volume that reads `<name>.partial` as a published file: a hard link stands in for it.
#[test]
fn a_partial_name_the_volume_reads_as_a_published_file_is_not_written() {
    let dir = tempfile::tempdir().unwrap();
    let sink = TreeSink::create(dir.path(), false).unwrap();
    let mut a = sink.begin(Path::new("a.bin"), 3).unwrap();
    a.write(b"one").unwrap();
    a.finish().unwrap();
    std::fs::hard_link(dir.path().join("a.bin"), dir.path().join("b.bin.partial")).unwrap();
    let mut b = sink.begin(Path::new("b.bin"), 3).unwrap();
    b.write(b"two").unwrap();
    b.finish().unwrap();
    assert_eq!(std::fs::read(dir.path().join("a.bin")).unwrap(), b"one");
    assert_eq!(std::fs::read(dir.path().join("b.bin")).unwrap(), b"two");
}

// Nothing is written while the disc is planned: the folder is taken all the same.
#[test]
fn a_second_copy_cannot_take_a_folder_being_planned() {
    let dir = tempfile::tempdir().unwrap();
    let first = TreeSink::create(dir.path(), false).unwrap();
    assert!(matches!(
        TreeSink::create(dir.path(), false),
        Err(Error::DirNotEmpty)
    ));
    drop(first);
    assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);
    assert!(TreeSink::create(dir.path(), false).is_ok());
}

#[test]
fn a_claim_left_by_a_killed_copy_does_not_block_the_next() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join(".fmkv_claim.lock"), b"").unwrap();
    let sink = TreeSink::create(dir.path(), false);
    assert!(sink.is_ok());
    drop(sink);
    assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);
}

// A file at `path` of `len` bytes.
fn file_of(path: &Path, len: u64) {
    File::create(path).unwrap().set_len(len).unwrap();
}

// A forced sink on `dir` whose volume reports 4096 bytes free.
fn nearly_full(dir: &Path) -> TreeSink {
    TreeSink::create(dir, true)
        .unwrap()
        .with_free_space(|_| Some(4096))
}

#[test]
fn a_forced_run_counts_the_space_it_gives_back() {
    let dir = tempfile::tempdir().unwrap();
    file_of(&dir.path().join("a.bin.partial"), 1024 * 1024);
    let r = nearly_full(dir.path()).reserve(&[(Path::new("a.bin"), 1024 * 1024)]);
    assert!(r.is_ok(), "a leftover partial: {r:?}");

    let dir = tempfile::tempdir().unwrap();
    file_of(&dir.path().join("a.bin"), 4096);
    file_of(&dir.path().join("b.bin"), 4096);
    let files = [(Path::new("a.bin"), 4096), (Path::new("b.bin"), 4096)];
    let r = nearly_full(dir.path()).reserve(&files);
    assert!(r.is_ok(), "files replaced in turn: {r:?}");
}

#[cfg(unix)]
#[test]
fn a_volume_that_states_no_size_is_not_full() {
    assert_eq!(free_bytes(0, 0, 512), None);
    assert_eq!(free_bytes(10, 0, 512), Some(0));
    assert_eq!(free_bytes(10, 3, 512), Some(1536));
}

#[test]
fn a_failed_final_flush_removes_the_partial() {
    let dir = tempfile::tempdir().unwrap();
    let sink = TreeSink::create(dir.path(), false).unwrap();
    let mut f = tree_file_with(&sink, 3, |_| Err(io::Error::from_raw_os_error(28)));
    f.write(b"abc").unwrap();
    let r = f.finish();
    assert!(matches!(r, Err(Error::DirWriteFailed { .. })), "{r:?}");
    assert!(!dir.path().join("a.bin.partial").exists());
}

#[test]
fn a_collision_removes_the_partial() {
    let dir = tempfile::tempdir().unwrap();
    let sink = TreeSink::create(dir.path(), false).unwrap();
    let mut a = sink.begin(Path::new("a.bin"), 3).unwrap();
    a.write(b"one").unwrap();
    a.finish().unwrap();
    std::fs::hard_link(dir.path().join("a.bin"), dir.path().join("b.bin")).unwrap();
    let mut b = sink.begin(Path::new("b.bin"), 3).unwrap();
    b.write(b"two").unwrap();
    assert!(b.finish().is_err());
    assert!(!dir.path().join("b.bin.partial").exists());
    assert_eq!(std::fs::read(dir.path().join("a.bin")).unwrap(), b"one");
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
#[test]
fn a_leftover_partial_is_replaced_by_a_new_file() {
    let dir = tempfile::tempdir().unwrap();
    let partial = dir.path().join("a.bin.partial");
    std::fs::write(&partial, b"left").unwrap();
    // Held open so that its inode number cannot be given to the new file.
    let _held = File::open(&partial).unwrap();
    let old = file_identity(&partial).unwrap();
    let sink = TreeSink::create(dir.path(), true).unwrap();
    let _f = sink.begin(Path::new("a.bin"), 3).unwrap();
    assert_ne!(file_identity(&partial).unwrap(), old);
}

#[test]
fn a_spare_partial_left_by_a_stop_is_used_again() {
    let dir = tempfile::tempdir().unwrap();
    let sink = TreeSink::create(dir.path(), false).unwrap();
    let mut a = sink.begin(Path::new("a.bin"), 3).unwrap();
    a.write(b"one").unwrap();
    a.finish().unwrap();
    let taken = dir.path().join("b.bin.partial");
    std::fs::hard_link(dir.path().join("a.bin"), &taken).unwrap();
    let first = sink.begin(Path::new("b.bin"), 3).unwrap();
    let spare = first.partial.clone();
    drop(first);
    let again = sink.begin(Path::new("b.bin"), 3).unwrap();
    assert_eq!(again.partial, spare);
    assert_ne!(spare, taken);
}

#[test]
fn a_volume_with_one_id_for_every_file_reuses_the_partial() {
    let dir = tempfile::tempdir().unwrap();
    let sink = TreeSink::create(dir.path(), true)
        .unwrap()
        .with_identity(|p| std::fs::metadata(p).map(|_| (1, 1)));
    sink.published.lock().unwrap().insert((1, 1));
    std::fs::write(dir.path().join("b.bin.partial"), b"stale").unwrap();
    let mut b = sink.begin(Path::new("b.bin"), 3).unwrap();
    b.write(b"two").unwrap();
    b.finish().unwrap();
    let names: Vec<_> = std::fs::read_dir(dir.path())
        .unwrap()
        .map(|e| e.unwrap().file_name())
        .collect();
    assert_eq!(names, [std::ffi::OsString::from("b.bin")]);
}

#[test]
fn a_replaced_file_needs_room_beside_the_old_one() {
    let dir = tempfile::tempdir().unwrap();
    file_of(&dir.path().join("a.bin"), 1024 * 1024);
    let r = nearly_full(dir.path()).reserve(&[(Path::new("a.bin"), 1024 * 1024)]);
    assert!(
        matches!(
            r,
            Err(Error::DirInsufficientSpace {
                required: 1048576,
                available: 4096
            })
        ),
        "{r:?}"
    );
}

#[test]
fn a_folder_holds_only_the_partial_once_a_file_is_begun() {
    let dir = tempfile::tempdir().unwrap();
    let sink = TreeSink::create(dir.path(), false).unwrap();
    let _f = sink.begin(Path::new("a.bin"), 3).unwrap();
    let names: Vec<_> = std::fs::read_dir(dir.path())
        .unwrap()
        .map(|e| e.unwrap().file_name())
        .collect();
    assert_eq!(names, [std::ffi::OsString::from("a.bin.partial")]);
}

#[test]
fn a_disc_entry_named_like_the_claim_file_is_renamed() {
    let dir = tempfile::tempdir().unwrap();
    let mut sink = TreeSink::create(dir.path(), false).unwrap();
    let rel = sink
        .claim(Path::new(""), ".FMKV_claim.lock", "/x", true)
        .unwrap();
    assert_eq!(rel, Path::new("_.FMKV_claim.lock"));
    std::fs::create_dir(dir.path().join(&rel)).unwrap();

    // Only the root holds the claim file.
    let sub = sink
        .claim(Path::new("sub"), ".fmkv_claim.lock", "/sub/x", false)
        .unwrap();
    assert_eq!(sub, Path::new("sub").join(".fmkv_claim.lock"));
}

#[test]
fn a_taken_spare_name_is_reported_as_it_is_spelled() {
    let dir = tempfile::tempdir().unwrap();
    let mut sink = TreeSink::create(dir.path(), false)
        .unwrap()
        .with_case_insensitive(true)
        .with_identity(|p| std::fs::metadata(p).map(|_| (1, 1)));
    sink.published.lock().unwrap().insert((1, 1));
    std::fs::create_dir(dir.path().join("Extras")).unwrap();
    std::fs::write(dir.path().join("Extras/b.bin.partial"), b"taken").unwrap();
    let spare = spare_partial(&dir.path().join("Extras/b.bin"));
    let rel = spare.strip_prefix(dir.path()).unwrap();
    let rel = rel.to_string_lossy().into_owned();
    sink.seen.insert(rel.to_lowercase(), "/x".into());
    let err = sink.begin(Path::new("Extras/b.bin"), 3).err();
    assert!(
        matches!(&err, Some(Error::DirNameCollision { host }) if *host == rel),
        "{err:?}"
    );
}

// macOS's FAT driver gives every empty file one id.
#[test]
fn an_old_empty_file_is_not_taken_for_a_published_one() {
    let dir = tempfile::tempdir().unwrap();
    let sink = TreeSink::create(dir.path(), true)
        .unwrap()
        .with_identity(|p| match std::fs::metadata(p)?.len() {
            0 => Ok((1, 999_999_999)),
            _ => file_identity(p),
        });
    std::fs::write(dir.path().join("b.bin"), b"").unwrap();
    sink.begin(Path::new("a.bin"), 0).unwrap().finish().unwrap();
    let mut b = sink.begin(Path::new("b.bin"), 3).unwrap();
    b.write(b"two").unwrap();
    let r = b.finish();
    assert!(r.is_ok(), "{r:?}");
    assert_eq!(std::fs::read(dir.path().join("b.bin")).unwrap(), b"two");
    let mut names: Vec<_> = std::fs::read_dir(dir.path())
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    names.sort();
    assert_eq!(names, ["a.bin", "b.bin"]);
}

#[cfg(unix)]
#[test]
fn an_empty_published_file_under_another_name_is_still_a_collision() {
    let dir = tempfile::tempdir().unwrap();
    let sink = TreeSink::create(dir.path(), false).unwrap();
    sink.begin(Path::new("a.bin"), 0).unwrap().finish().unwrap();
    std::fs::hard_link(dir.path().join("a.bin"), dir.path().join("b.bin")).unwrap();
    let r = sink.begin(Path::new("b.bin"), 0).unwrap().finish();
    assert!(matches!(r, Err(Error::DirNameCollision { .. })), "{r:?}");
}
