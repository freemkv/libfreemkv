use super::*;
use std::io::Read;

fn read_back(path: &Path) -> Vec<u8> {
    let mut f = File::open(path).unwrap();
    let mut v = Vec::new();
    f.read_to_end(&mut v).unwrap();
    v
}

#[test]
fn write_then_drop_persists_bytes() {
    let dir = tempfile::tempdir().unwrap();
    let p = dir.path().join("a.bin");
    {
        let mut w = WritebackFile::create(&p).unwrap();
        w.write_all(b"hello world").unwrap();
        // Drop drains the pipeline tail.
    }
    assert_eq!(read_back(&p), b"hello world");
}

#[test]
fn sync_all_drains_and_flushes() {
    let dir = tempfile::tempdir().unwrap();
    let p = dir.path().join("b.bin");
    let mut w = WritebackFile::create(&p).unwrap();
    for _ in 0..32 {
        w.write_all(&[0x5au8; 1024]).unwrap();
    }
    // After sync_all, the bytes MUST be visible to a separate
    // reader. The pipeline has been finalised and durable-sync has
    // run.
    w.sync_all().unwrap();
    let bytes = read_back(&p);
    assert_eq!(bytes.len(), 32 * 1024);
    assert!(bytes.iter().all(|&b| b == 0x5a));
    drop(w);
}

#[test]
fn seek_then_patch_roundtrip() {
    // Write A; seek back; patch with B; read back; the patch lands
    // at the right offset.
    let dir = tempfile::tempdir().unwrap();
    let p = dir.path().join("c.bin");
    let mut w = WritebackFile::create(&p).unwrap();
    let big = vec![b'A'; 4096];
    w.write_all(&big).unwrap();
    // Seek back to offset 1000 and overwrite 8 bytes.
    w.seek(SeekFrom::Start(1000)).unwrap();
    w.write_all(b"PATCHED!").unwrap();
    w.sync_all().unwrap();
    drop(w);
    let bytes = read_back(&p);
    assert_eq!(bytes.len(), 4096);
    assert_eq!(&bytes[1000..1008], b"PATCHED!");
    // Bytes outside the patch are still 'A'.
    assert_eq!(bytes[999], b'A');
    assert_eq!(bytes[1008], b'A');
}

#[test]
fn flush_is_observed_in_order() {
    // `Write::flush` should not panic or reorder; verify the bytes
    // land in order through interleaved flushes.
    let dir = tempfile::tempdir().unwrap();
    let p = dir.path().join("f.bin");
    let mut w = WritebackFile::create(&p).unwrap();
    w.write_all(b"one").unwrap();
    w.flush().unwrap();
    w.write_all(b"two").unwrap();
    w.flush().unwrap();
    w.write_all(b"three").unwrap();
    w.sync_all().unwrap();
    drop(w);
    assert_eq!(read_back(&p), b"onetwothree");
}

// A writeback error the pipeline latched (Linux: a failed WAIT_AFTER already
// consumed it, so fsync returns 0) must fail sync_all and every later write.
#[test]
fn latched_writeback_error_fails_sync_all_and_later_writes() {
    const EIO: i32 = 5;
    let dir = tempfile::tempdir().unwrap();
    let p = dir.path().join("wb-err.bin");
    let mut w = WritebackFile::create(&p).unwrap();
    w.write_all(b"chunk").unwrap();
    w.pipeline.inject_error(EIO);
    let e = w
        .sync_all()
        .expect_err("sync_all must surface the latched error");
    assert_eq!(e.raw_os_error(), Some(EIO));
    assert!(
        w.write_all(b"more").is_err(),
        "write_all after a latched error"
    );
    assert!(w.write(b"more").is_err(), "write after a latched error");
    assert!(w.sync_all().is_err(), "the error is sticky");
}

// Sinks that only flush (m2ts: BufWriter<WritebackFile>, finished by flush)
// must still see a latched writeback error.
#[test]
fn latched_writeback_error_fails_flush_through_bufwriter() {
    const EIO: i32 = 5;
    let dir = tempfile::tempdir().unwrap();
    let p = dir.path().join("wb-flush.bin");
    let mut w = std::io::BufWriter::new(WritebackFile::create(&p).unwrap());
    w.write_all(b"frames").unwrap();
    // Buffer drained: the final flush issues no write, only `flush`.
    w.flush().unwrap();
    w.get_mut().pipeline.inject_error(EIO);
    let e = w.flush().expect_err("flush must surface the latched error");
    assert_eq!(e.raw_os_error(), Some(EIO));
}

// ── Added hardening tests ───────────────────────────────────────

// `write` must return the inner File's reported count and advance `pos` by exactly that
// count (not `buf.len()`).
#[test]
fn write_returns_byte_count_and_advances_pos() {
    let dir = tempfile::tempdir().unwrap();
    let p = dir.path().join("wc.bin");
    let mut w = WritebackFile::create(&p).unwrap();
    let n = w.write(b"twelve bytes").unwrap();
    assert_eq!(n, 12, "write must report bytes written");
    // pos is private; observe it via the public Seek impl's
    // stream_position (which resolves to seek(Current(0))).
    let pos = w.stream_position().unwrap();
    assert_eq!(pos, 12, "pos not advanced by write count");
    w.sync_all().unwrap();
    drop(w);
    assert_eq!(read_back(&p), b"twelve bytes");
}

// Redundant seek to the CURRENT position (sweep's `seek(Current(pos))` before every write)
// must not be treated as a boundary.
#[test]
fn seek_to_current_position_is_noop_for_data() {
    let dir = tempfile::tempdir().unwrap();
    let p = dir.path().join("noop-seek.bin");
    let mut w = WritebackFile::create(&p).unwrap();
    w.write_all(b"AAAA").unwrap();
    // Seek to the current end (offset 4) — a no-move seek.
    let off = w.seek(SeekFrom::Start(4)).unwrap();
    assert_eq!(off, 4);
    // A no-move seek must not reset the pipeline's chunk tracking.
    assert_eq!(w.seek_count, 0, "redundant seek counted as a boundary");
    w.write_all(b"BBBB").unwrap();
    w.sync_all().unwrap();
    drop(w);
    assert_eq!(
        read_back(&p),
        b"AAAABBBB",
        "redundant seek corrupted contiguous write"
    );
}

// `open` (no-truncate) must preserve existing file contents, distinct from `create`'s
// truncating path.
#[test]
fn open_preserves_existing_contents() {
    let dir = tempfile::tempdir().unwrap();
    let p = dir.path().join("reopen.bin");
    std::fs::write(&p, b"ORIGINAL-CONTENT").unwrap();
    let mut w = WritebackFile::open(&p).unwrap();
    // open() does NOT truncate; pos starts at 0. Overwrite the
    // first 8 bytes only.
    w.write_all(b"PATCHED!").unwrap();
    w.sync_all().unwrap();
    drop(w);
    // First 8 bytes overwritten; the rest of ORIGINAL-CONTENT
    // ("-CONTENT") survives because there was no truncation.
    assert_eq!(read_back(&p), b"PATCHED!-CONTENT");
}

// `new` queries stream_position() rather than hardcoding pos=0, so a non-zero starting
// offset stays in sync.
#[test]
fn new_tracks_initial_position() {
    let dir = tempfile::tempdir().unwrap();
    let p = dir.path().join("pos-init.bin");
    std::fs::write(&p, b"0123456789").unwrap();
    let mut file = OpenOptions::new().write(true).open(&p).unwrap();
    file.seek(SeekFrom::Start(4)).unwrap();
    let mut w = WritebackFile::new(file).unwrap();
    assert_eq!(w.pos, 4);
    w.write_all(b"XY").unwrap();
    assert_eq!(w.pos, 6, "pos must advance by written length");
    drop(w);
    assert_eq!(read_back(&p), b"0123XY6789");
}

// Seek past EOF then write must create a sparse hole reading back as
// zeros — standard POSIX semantics forwarded to the inner File.
#[test]
fn seek_past_eof_creates_zero_hole() {
    let dir = tempfile::tempdir().unwrap();
    let p = dir.path().join("hole.bin");
    let mut w = WritebackFile::create(&p).unwrap();
    w.write_all(b"head").unwrap(); // bytes 0..4
    w.seek(SeekFrom::Start(20)).unwrap(); // jump past EOF
    w.write_all(b"tail").unwrap(); // bytes 20..24
    w.sync_all().unwrap();
    drop(w);
    let bytes = read_back(&p);
    assert_eq!(
        bytes.len(),
        24,
        "file should extend to the last written byte"
    );
    assert_eq!(&bytes[0..4], b"head");
    // The 4..20 gap must read back as zeros (sparse hole).
    assert!(bytes[4..20].iter().all(|&b| b == 0), "hole not zero-filled");
    assert_eq!(&bytes[20..24], b"tail");
}

// `SeekFrom::End` must resolve against the actual file length; after
// writing 10 bytes, `seek(End(-2))` lands at offset 8.
#[test]
fn seek_from_end_resolves_against_length() {
    let dir = tempfile::tempdir().unwrap();
    let p = dir.path().join("end-seek.bin");
    let mut w = WritebackFile::create(&p).unwrap();
    w.write_all(b"0123456789").unwrap();
    let landed = w.seek(SeekFrom::End(-2)).unwrap();
    assert_eq!(landed, 8, "End(-2) of a 10-byte file is offset 8");
    w.write_all(b"XY").unwrap();
    w.sync_all().unwrap();
    drop(w);
    assert_eq!(read_back(&p), b"01234567XY");
}

// `create_with_size_hint`'s hint reserves extents only; it must NOT pre-grow the logical
// file length.
#[test]
fn create_with_size_hint_does_not_inflate_logical_length() {
    let dir = tempfile::tempdir().unwrap();
    let p = dir.path().join("hint-len.bin");
    let mut w = WritebackFile::create_with_size_hint(&p, 1024 * 1024).unwrap();
    w.write_all(b"hello").unwrap();
    w.sync_all().unwrap();
    drop(w);
    let bytes = read_back(&p);
    assert_eq!(bytes.len(), 5, "size hint must not inflate logical length");
    assert_eq!(&bytes, b"hello");
}

// The size-hint reservation past EOF must be released once writing ends.
#[cfg(target_os = "linux")]
#[test]
fn size_hint_reservation_is_released_after_sync() {
    use std::os::unix::fs::MetadataExt;
    let dir = tempfile::tempdir().unwrap();
    let p = dir.path().join("hint-trim.bin");
    let mut w = WritebackFile::create_with_size_hint(&p, 64 * 1024 * 1024).unwrap();
    w.write_all(b"hello").unwrap();
    w.sync_all().unwrap();
    let blocks = std::fs::metadata(&p).unwrap().blocks();
    assert!(blocks < 1024, "reservation kept: {blocks} 512-byte blocks");
}

// The mux path (resolve.rs `writeback_file`): BufWriter over the hinted file, closed by
// flush + drop only, never `sync_all`. The reservation must still be released.
#[cfg(target_os = "linux")]
#[test]
fn size_hint_reservation_is_released_on_mux_close() {
    use std::os::unix::fs::MetadataExt;
    let dir = tempfile::tempdir().unwrap();
    let p = dir.path().join("hint-mux.bin");
    let f = WritebackFile::create_with_size_hint(&p, 64 * 1024 * 1024).unwrap();
    let mut w = std::io::BufWriter::with_capacity(64 * 1024, f);
    w.write_all(&[7u8; 100 * 1024]).unwrap();
    w.flush().unwrap();
    drop(w);
    assert_eq!(std::fs::metadata(&p).unwrap().len(), 100 * 1024);
    let blocks = std::fs::metadata(&p).unwrap().blocks();
    assert!(blocks < 4096, "reservation kept: {blocks} 512-byte blocks");
}

// The reservation is released only after a successful sync: a failed (or halted) sync
// must not truncate, as that setattr is a halt-blind full flush on NFS.
#[test]
fn failed_sync_keeps_size_hint_reservation() {
    struct FailFinish;
    impl FlushOps for FailFinish {
        fn chunk(&self, _: &File) -> io::Result<()> {
            Ok(())
        }
        fn range(&self, _: &File, _: u64, _: u64) -> Option<io::Result<()>> {
            None
        }
        fn finish(&self, _: &File) -> io::Result<()> {
            Err(io::Error::from_raw_os_error(5))
        }
        fn sample(&self) -> Option<u64> {
            None
        }
    }
    let file = tempfile::tempfile().unwrap();
    let mut w =
        WritebackFile::with_flush_ops(file, Arc::new(FailFinish), FlushTiming::default()).unwrap();
    w.hinted = true;
    w.write_all(b"partial").unwrap();
    assert!(w.sync_all().is_err(), "the final flush failed");
    assert!(w.hinted, "reservation released before a successful sync");
}

// Rebinding the flush counters carries the length so far, makes the new counters the
// file's own, and moves a running flusher's durable credit onto them.
#[test]
fn set_flush_progress_rebinds_every_holder() {
    struct OkOps;
    impl FlushOps for OkOps {
        fn chunk(&self, _: &File) -> io::Result<()> {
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
    let mut file = tempfile::tempfile().unwrap();
    file.write_all(b"12345").unwrap();
    let timing = FlushTiming {
        chunk_min: 100,
        chunk_max: 100,
        ..FlushTiming::default()
    };
    let mut w = WritebackFile::with_flush_ops(file, Arc::new(OkOps), timing).unwrap();
    w.write_all(&[0u8; 100]).unwrap();
    let fresh = FlushProgress::default();
    w.set_flush_progress(fresh.clone());
    assert_eq!(
        fresh.bytes_total(),
        105,
        "the length so far is carried over"
    );
    w.write_all(&[0u8; 300]).unwrap();
    assert_eq!(w.flush_progress().bytes_total(), 405);
    assert_eq!(fresh.bytes_total(), 405, "writes count on the new counters");
    let start = std::time::Instant::now();
    while fresh.bytes_durable() == 0 && start.elapsed() < std::time::Duration::from_secs(30) {
        std::thread::sleep(std::time::Duration::from_millis(5));
    }
    assert!(
        fresh.bytes_durable() > 0,
        "the flusher credits the new counters"
    );
}

// `sync_all` is idempotent: calling it twice, then Drop (also
// finalizes), must not corrupt data or panic.
#[test]
fn double_sync_all_is_idempotent() {
    let dir = tempfile::tempdir().unwrap();
    let p = dir.path().join("double-sync.bin");
    let mut w = WritebackFile::create(&p).unwrap();
    w.write_all(b"idempotent").unwrap();
    w.sync_all().unwrap();
    w.sync_all().unwrap(); // second call must be safe
    drop(w); // Drop also finalizes
    assert_eq!(read_back(&p), b"idempotent");
}

// Pins the WRITEBACK_CHUNK_* constants and the MiB->byte multiply that
// `writeback_chunk_bytes` relies on.
#[test]
fn writeback_chunk_constants_and_conversion() {
    // Default is exactly 32 MiB.
    assert_eq!(WRITEBACK_CHUNK_BYTES_DEFAULT, 32 * 1024 * 1024);
    // Max MiB bound is 64 GiB expressed in MiB, and the byte value
    // it maps to must not overflow u64.
    assert_eq!(WRITEBACK_CHUNK_MIB_MAX, 64 * 1024);
    let max_bytes = (WRITEBACK_CHUNK_MIB_MAX as u128) * 1024 * 1024;
    assert!(
        max_bytes <= u64::MAX as u128,
        "max chunk MiB * 1MiB must fit in u64"
    );
}

// All `writeback_chunk_bytes` env-var branches in ONE test (avoids a data race between
// parallel tests mutating the same env var).
#[test]
fn writeback_chunk_env_override_branches() {
    // SAFETY: this is the only test touching this env var, and it
    // sets+reads+clears synchronously within its own body.
    let set = |v: &str| unsafe { std::env::set_var("FREEMKV_WRITEBACK_CHUNK_MIB", v) };
    let clear = || unsafe { std::env::remove_var("FREEMKV_WRITEBACK_CHUNK_MIB") };

    set("8");
    assert_eq!(
        writeback_chunk_bytes(),
        8 * 1024 * 1024,
        "in-range mis-converted"
    );

    set("0");
    assert_eq!(
        writeback_chunk_bytes(),
        WRITEBACK_CHUNK_BYTES_DEFAULT,
        "zero must fall back (n > 0 filter)"
    );

    set("not-a-number");
    assert_eq!(
        writeback_chunk_bytes(),
        WRITEBACK_CHUNK_BYTES_DEFAULT,
        "unparseable must fall back"
    );

    // One past the max: WRITEBACK_CHUNK_MIB_MAX + 1.
    set(&(WRITEBACK_CHUNK_MIB_MAX + 1).to_string());
    assert_eq!(
        writeback_chunk_bytes(),
        WRITEBACK_CHUNK_BYTES_DEFAULT,
        "over-max must fall back (n <= MAX filter)"
    );

    // Exactly at the max boundary is accepted (inclusive bound).
    set(&WRITEBACK_CHUNK_MIB_MAX.to_string());
    assert_eq!(
        writeback_chunk_bytes(),
        WRITEBACK_CHUNK_MIB_MAX * 1024 * 1024,
        "max boundary must be accepted (inclusive)"
    );

    clear();
    // With the var cleared, the default is returned.
    assert_eq!(writeback_chunk_bytes(), WRITEBACK_CHUNK_BYTES_DEFAULT);
}

/// A local drive gets minutes, not 60 s, to answer one flush: no system reports progress
/// inside it, and a slow USB drive emptying its cache is still writing. The two waits of
/// one `sync_all` stay inside the pipeline's join window, whose error says less.
#[test]
fn a_local_drive_gets_minutes_to_answer_a_flush() {
    let dir = tempfile::tempdir().unwrap();
    let w = WritebackFile::create(&dir.path().join("out.iso")).unwrap();
    let join = std::time::Duration::from_secs(crate::io::pipeline::JOIN_TIMEOUT_SECS);
    assert!(
        w.timing.stall >= std::time::Duration::from_secs(240),
        "{:?}",
        w.timing.stall
    );
    assert!(w.timing.stall * 2 < join, "{:?}", w.timing.stall);
}

// A drive whose final flush reports the lost data.
#[cfg(target_os = "linux")]
struct EioFinish;

#[cfg(target_os = "linux")]
impl FlushOps for EioFinish {
    fn chunk(&self, _: &File) -> io::Result<()> {
        Ok(())
    }
    fn range(&self, _: &File, _: u64, _: u64) -> Option<io::Result<()>> {
        None
    }
    fn finish(&self, _: &File) -> io::Result<()> {
        Err(io::Error::from_raw_os_error(5))
    }
    fn sample(&self) -> Option<u64> {
        None
    }
}

// A wait the kernel refused, or whose worker was lost, says nothing about the data.
#[cfg(target_os = "linux")]
#[test]
fn flush_after_a_refused_or_lost_wait_still_gives_a_verdict() {
    type Wait = fn(std::os::unix::io::RawFd, u64, u64) -> i32;
    fn refused(_: std::os::unix::io::RawFd, _: u64, _: u64) -> i32 {
        libc::ENOSYS
    }
    fn lost(_: std::os::unix::io::RawFd, _: u64, _: u64) -> i32 {
        panic!("intentional test panic")
    }
    for wait in [refused as Wait, lost] {
        let file = tempfile::tempfile().unwrap();
        let mut w =
            WritebackFile::with_ops(file, Arc::new(EioFinish), FlushTiming::default(), false)
                .unwrap();
        w.pipeline
            .inject_wait(wait, std::time::Duration::from_secs(5));
        w.write_all(b"bytes").unwrap();
        let e = w
            .flush()
            .expect_err("the flush has no verdict to report Ok on");
        assert_eq!(e.raw_os_error(), Some(5));
    }
}

// With no flusher and the only wait timed out, `flush` must still give a verdict.
#[cfg(target_os = "linux")]
#[test]
fn flush_after_a_timed_out_wait_still_gives_a_verdict() {
    fn stuck(_: std::os::unix::io::RawFd, _: u64, _: u64) -> i32 {
        std::thread::sleep(std::time::Duration::from_secs(2));
        0
    }
    let file = tempfile::tempfile().unwrap();
    let mut w =
        WritebackFile::with_ops(file, Arc::new(EioFinish), FlushTiming::default(), false).unwrap();
    w.pipeline
        .inject_wait(stuck, std::time::Duration::from_millis(30));
    w.write_all(b"bytes").unwrap();
    let e = w
        .flush()
        .expect_err("the flush has no verdict to report Ok on");
    assert_eq!(e.raw_os_error(), Some(5));
}

// A Stop ends the writeback wait inside `sync_all`.
#[cfg(target_os = "linux")]
#[test]
fn a_stopped_sync_does_not_wait_for_writeback() {
    fn stuck(_: std::os::unix::io::RawFd, _: u64, _: u64) -> i32 {
        std::thread::sleep(std::time::Duration::from_secs(3));
        0
    }
    let dir = tempfile::tempdir().unwrap();
    let mut w = WritebackFile::create(&dir.path().join("stop.bin")).unwrap();
    w.pipeline
        .inject_wait(stuck, std::time::Duration::from_secs(30));
    w.write_all(b"bytes").unwrap();
    let halt = Halt::new();
    halt.cancel();
    w.set_halt(halt);
    let t = std::time::Instant::now();
    let e = w.sync_all().expect_err("a stopped sync is not Ok");
    let took = t.elapsed();
    assert_eq!(
        crate::error::error_code(&e),
        Some(crate::error::E_HALTED),
        "{e}"
    );
    assert!(took < std::time::Duration::from_secs(1), "{took:?}");
}

// A Stop ends a write's wait for writeback; the bytes were already accepted.
#[cfg(target_os = "linux")]
#[test]
fn a_stopped_write_does_not_wait_for_writeback() {
    fn stuck(_: std::os::unix::io::RawFd, _: u64, _: u64) -> i32 {
        std::thread::sleep(std::time::Duration::from_secs(5));
        0
    }
    const CHUNK: usize = 64 * 1024;
    let dir = tempfile::tempdir().unwrap();
    let mut w = WritebackFile::create(&dir.path().join("stop.bin")).unwrap();
    w.pipeline = WritebackPipeline::new(&w.file, 0, CHUNK as u64);
    w.pipeline
        .inject_wait(stuck, std::time::Duration::from_secs(30));
    let halt = Halt::new();
    w.set_halt(halt.clone());
    w.write_all(&[1u8; CHUNK]).unwrap();
    halt.cancel();
    let t = std::time::Instant::now();
    w.write_all(&[1u8; CHUNK]).expect("the bytes are accepted");
    assert!(
        t.elapsed() < std::time::Duration::from_secs(2),
        "{:?}",
        t.elapsed()
    );
}

// A release that failed after changing the length left a wrong file: the sync fails.
#[test]
fn a_release_that_changed_the_length_fails_the_sync() {
    let dir = tempfile::tempdir().unwrap();
    let mut w = WritebackFile::create(&dir.path().join("len.bin")).unwrap();
    w.hinted = true;
    w.release = |f| {
        f.set_len(f.metadata()?.len() + 1)?;
        Err(io::Error::from_raw_os_error(5))
    };
    w.write_all(b"frames").unwrap();
    assert!(w.sync_all().is_err(), "the file has a wrong length");
}

// A release that failed and left the length as it was costs only the reservation.
#[test]
fn a_release_that_only_failed_is_a_warning() {
    let dir = tempfile::tempdir().unwrap();
    let mut w = WritebackFile::create(&dir.path().join("kept.bin")).unwrap();
    w.hinted = true;
    w.release = |_| Err(io::Error::from_raw_os_error(5));
    w.write_all(b"frames").unwrap();
    w.sync_all().expect("the file is whole");
}

// Storage that stops answering: its flushes and its close wait until released.
struct StuckOps(Arc<std::sync::atomic::AtomicBool>);

impl StuckOps {
    fn wait(&self) {
        while !self.0.load(std::sync::atomic::Ordering::SeqCst) {
            std::thread::sleep(std::time::Duration::from_millis(2));
        }
    }
}

impl FlushOps for StuckOps {
    fn chunk(&self, _: &File) -> io::Result<()> {
        self.wait();
        Ok(())
    }
    fn range(&self, _: &File, _: u64, _: u64) -> Option<io::Result<()>> {
        None
    }
    fn finish(&self, _: &File) -> io::Result<()> {
        self.wait();
        Ok(())
    }
    fn close(&self, file: File) {
        self.wait();
        drop(file);
    }
    fn sample(&self) -> Option<u64> {
        None
    }
}

// A one second stall window over 1 KiB chunks.
fn short_stall() -> FlushTiming {
    FlushTiming {
        stall: std::time::Duration::from_secs(1),
        chunk_min: 1024,
        chunk_max: 1024,
        ..FlushTiming::default()
    }
}

// Write until the wait for room gives up.
fn stall_by_writing(w: &mut WritebackFile) {
    let r = (0..8).find_map(|_| w.write_all(&[1u8; 1024]).err());
    assert_eq!(
        r.as_ref().and_then(crate::error::error_code),
        Some(crate::error::E_SYNC_TIMEOUT)
    );
}

// Drop `w`, on storage that answers again only after 10 s: the drop must not wait for it.
fn assert_the_drop_does_not_wait(w: WritebackFile, released: Arc<std::sync::atomic::AtomicBool>) {
    std::thread::spawn(move || {
        std::thread::sleep(std::time::Duration::from_secs(10));
        released.store(true, std::sync::atomic::Ordering::SeqCst);
    });
    let t = std::time::Instant::now();
    drop(w);
    assert!(
        t.elapsed() < std::time::Duration::from_secs(5),
        "{:?}",
        t.elapsed()
    );
}

// `end` meets a stall while a writeback error is latched: the error is what it returns,
// and the drop still must not wait for the close.
fn assert_a_hidden_stall_is_remembered(end: fn(&mut WritebackFile) -> io::Result<()>) {
    const EIO: i32 = 5;
    let released = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let file = tempfile::tempfile().unwrap();
    let ops = Arc::new(StuckOps(released.clone()));
    let mut w = WritebackFile::with_flush_ops(file, ops, short_stall()).unwrap();
    w.write_all(&[1u8; 1024]).unwrap();
    w.pipeline.inject_error(EIO);
    let e = end(&mut w).expect_err("the writeback error");
    assert_eq!(e.raw_os_error(), Some(EIO));
    assert_the_drop_does_not_wait(w, released);
}

#[test]
fn a_stall_behind_a_writeback_error_in_sync_all_is_remembered() {
    assert_a_hidden_stall_is_remembered(WritebackFile::sync_all);
}

#[test]
fn a_stall_behind_a_writeback_error_in_flush_is_remembered() {
    assert_a_hidden_stall_is_remembered(|w| w.flush());
}

// The flush total of an opened file is its length, not the stream position.
#[test]
fn an_opened_file_counts_its_length() {
    let dir = tempfile::tempdir().unwrap();
    let p = dir.path().join("len.bin");
    std::fs::write(&p, vec![0u8; 4096]).unwrap();
    let w = WritebackFile::open(&p).unwrap();
    assert_eq!(w.flush_progress().bytes_total(), 4096);
}

// A device with no sync operation has nothing to flush.
#[test]
fn the_null_device_syncs() {
    let mut w = WritebackFile::create(crate::io::block_sink::null_device()).unwrap();
    w.write_all(b"discarded").unwrap();
    w.sync_all().unwrap();
}

#[cfg(target_os = "macos")]
#[test]
fn size_hint_reservation_is_released_after_sync_on_macos() {
    use std::os::unix::fs::MetadataExt;
    let dir = tempfile::tempdir().unwrap();
    let p = dir.path().join("hint-trim.bin");
    let mut w = WritebackFile::create_with_size_hint(&p, 64 * 1024 * 1024).unwrap();
    w.write_all(b"hello").unwrap();
    w.sync_all().unwrap();
    let blocks = std::fs::metadata(&p).unwrap().blocks();
    assert!(blocks < 1024, "reservation kept: {blocks} 512-byte blocks");
}

#[cfg(target_os = "macos")]
#[test]
fn size_hint_reservation_is_released_on_mux_close_on_macos() {
    use std::os::unix::fs::MetadataExt;
    let dir = tempfile::tempdir().unwrap();
    let p = dir.path().join("hint-mux.bin");
    let f = WritebackFile::create_with_size_hint(&p, 64 * 1024 * 1024).unwrap();
    let mut w = std::io::BufWriter::with_capacity(64 * 1024, f);
    w.write_all(&[7u8; 100 * 1024]).unwrap();
    w.flush().unwrap();
    drop(w);
    assert_eq!(std::fs::metadata(&p).unwrap().len(), 100 * 1024);
    let blocks = std::fs::metadata(&p).unwrap().blocks();
    assert!(blocks < 4096, "reservation kept: {blocks} 512-byte blocks");
}

// A failed final flush means a stalled drive: the drop must not trim the reservation there.
#[cfg(any(target_os = "linux", target_os = "macos"))]
#[test]
fn a_drop_after_a_failed_sync_keeps_the_reservation() {
    use std::os::unix::fs::MetadataExt;
    struct FailFinish;
    impl FlushOps for FailFinish {
        fn chunk(&self, _: &File) -> io::Result<()> {
            Ok(())
        }
        fn range(&self, _: &File, _: u64, _: u64) -> Option<io::Result<()>> {
            None
        }
        fn finish(&self, _: &File) -> io::Result<()> {
            Err(io::Error::from_raw_os_error(5))
        }
        fn sample(&self) -> Option<u64> {
            None
        }
    }
    let dir = tempfile::tempdir().unwrap();
    let p = dir.path().join("hint-fail.bin");
    let mut w = WritebackFile::create_with_size_hint(&p, 64 * 1024 * 1024).unwrap();
    assert!(w.hinted, "precondition: a reservation was made");
    w.ops = Arc::new(FailFinish);
    w.write_all(b"partial").unwrap();
    assert!(w.sync_all().is_err(), "the final flush failed");
    drop(w);
    let blocks = std::fs::metadata(&p).unwrap().blocks();
    assert!(
        blocks >= 64 * 1024 * 1024 / 512,
        "reservation released: {blocks} 512-byte blocks"
    );
}

// Two files of one output, on storage that stops answering.
fn two_files_of_one_output(
    released: &Arc<std::sync::atomic::AtomicBool>,
) -> (WritebackFile, WritebackFile) {
    let shared = FlushProgress::default();
    let open = || {
        let ops = Arc::new(StuckOps(released.clone()));
        let file = tempfile::tempfile().unwrap();
        let mut w = WritebackFile::with_flush_ops(file, ops, short_stall()).unwrap();
        w.set_flush_progress(shared.for_file());
        w
    };
    (open(), open())
}

// The storage is one: a file that never waited must not close inline after another stalled.
#[test]
fn a_stall_on_one_file_of_an_output_is_known_to_the_others() {
    let released = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let (mut stalled, mut small) = two_files_of_one_output(&released);
    small.write_all(b"small").unwrap();
    stall_by_writing(&mut stalled);
    assert_the_drop_does_not_wait(small, released.clone());
}

// A file whose flusher is behind must not wait out a second stall window.
#[test]
fn a_file_behind_a_stall_does_not_wait_it_out_again() {
    let released = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let (mut stalled, mut small) = two_files_of_one_output(&released);
    for _ in 0..3 {
        small.write_all(&[1u8; 1024]).unwrap();
    }
    stall_by_writing(&mut stalled);
    let t = std::time::Instant::now();
    let r = small.write_all(&[1u8; 1024]);
    let took = t.elapsed();
    released.store(true, std::sync::atomic::Ordering::SeqCst);
    let e = r.expect_err("the storage already gave up");
    assert_eq!(
        crate::error::error_code(&e),
        Some(crate::error::E_SYNC_TIMEOUT)
    );
    assert!(took < std::time::Duration::from_millis(500), "{took:?}");
}

// A `WAIT_AFTER` that outlives the bound the test gives it.
#[cfg(target_os = "linux")]
fn slow_wait(_: std::os::unix::io::RawFd, _: u64, _: u64) -> i32 {
    std::thread::sleep(std::time::Duration::from_secs(2));
    0
}

// The tail's wait times out inside the drop: the close must not then run inline.
#[cfg(target_os = "linux")]
#[test]
fn a_wait_that_times_out_in_the_drop_is_a_stall() {
    let released = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let file = tempfile::tempfile().unwrap();
    let ops = Arc::new(StuckOps(released.clone()));
    let mut w = WritebackFile::with_ops(file, ops, FlushTiming::default(), false).unwrap();
    w.pipeline
        .inject_wait(slow_wait, std::time::Duration::from_millis(30));
    w.write_all(b"bytes").unwrap();
    assert_the_drop_does_not_wait(w, released);
}

// The same when a write's wait timed out earlier and the drop waits for nothing.
#[cfg(target_os = "linux")]
#[test]
fn a_wait_that_timed_out_in_a_write_is_a_stall_at_the_drop() {
    const CHUNK: usize = 64 * 1024;
    let released = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let file = tempfile::tempfile().unwrap();
    let ops = Arc::new(StuckOps(released.clone()));
    let mut w = WritebackFile::with_ops(file, ops, FlushTiming::default(), false).unwrap();
    w.pipeline = WritebackPipeline::new(&w.file, 0, CHUNK as u64);
    w.pipeline
        .inject_wait(slow_wait, std::time::Duration::from_millis(30));
    w.write_all(&[1u8; CHUNK]).unwrap();
    w.write_all(&[1u8; CHUNK]).unwrap();
    assert_the_drop_does_not_wait(w, released);
}

// A stall met by a write is remembered too: the drop must not close inline.
#[test]
fn a_stall_in_a_write_is_remembered() {
    let released = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let file = tempfile::tempfile().unwrap();
    let ops = Arc::new(StuckOps(released.clone()));
    let mut w = WritebackFile::with_flush_ops(file, ops, short_stall()).unwrap();
    stall_by_writing(&mut w);
    assert_the_drop_does_not_wait(w, released);
}

// A timed-out wait of one file is no verdict: another file's flusher still waits.
#[cfg(target_os = "linux")]
#[test]
fn a_slow_wait_of_one_file_does_not_fail_another() {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::Duration;
    let shared = FlushProgress::default();
    let open = |answers: &Arc<AtomicBool>, timing, flusher| {
        let ops = Arc::new(StuckOps(answers.clone()));
        let file = tempfile::tempfile().unwrap();
        let mut w = WritebackFile::with_ops(file, ops, timing, flusher).unwrap();
        w.set_flush_progress(shared.for_file());
        w
    };
    let mut slow = open(
        &Arc::new(AtomicBool::new(true)),
        FlushTiming::default(),
        false,
    );
    slow.pipeline
        .inject_wait(slow_wait, Duration::from_millis(30));
    let answers = Arc::new(AtomicBool::new(false));
    let timing = FlushTiming {
        stall: Duration::from_secs(30),
        ..short_stall()
    };
    let mut other = open(&answers, timing, true);
    for _ in 0..3 {
        other.write_all(&[1u8; 1024]).unwrap();
    }
    slow.write_all(b"bytes").unwrap();
    drop(slow);
    let later = answers.clone();
    std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(100));
        later.store(true, Ordering::SeqCst);
    });
    other
        .write_all(&[1u8; 1024])
        .expect("the disk is only slow");
}

// A Stop leaves the flush stuck; the reserved space must still be given back.
#[test]
fn a_stopped_file_gives_its_reservation_back_without_waiting() {
    use std::sync::atomic::{AtomicBool, Ordering};
    static GIVEN_BACK: AtomicBool = AtomicBool::new(false);
    let answers = Arc::new(AtomicBool::new(false));
    let file = tempfile::tempfile().unwrap();
    let ops = Arc::new(StuckOps(answers.clone()));
    let mut w = WritebackFile::with_flush_ops(file, ops, short_stall()).unwrap();
    w.hinted = true;
    w.release_late();
    w.release = |_| {
        GIVEN_BACK.store(true, Ordering::SeqCst);
        Ok(())
    };
    let halt = Halt::new();
    w.set_halt(halt.clone());
    // One chunk, which the stuck flusher holds.
    w.write_all(&[1u8; 1024]).unwrap();
    halt.cancel();
    let t = std::time::Instant::now();
    drop(w);
    let took = t.elapsed();
    while !GIVEN_BACK.load(Ordering::SeqCst) && t.elapsed() < std::time::Duration::from_secs(5) {
        std::thread::sleep(std::time::Duration::from_millis(2));
    }
    let given_back = GIVEN_BACK.load(Ordering::SeqCst);
    answers.store(true, Ordering::SeqCst);
    assert!(took < std::time::Duration::from_secs(5), "{took:?}");
    assert!(given_back, "the reservation is kept");
}

// A write after the give-up could hang, also from a file with room to spare.
#[test]
fn a_file_of_a_given_up_output_refuses_writes() {
    let released = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let (mut stalled, mut other) = two_files_of_one_output(&released);
    stall_by_writing(&mut stalled);
    let r = other.write_all(b"x");
    let len = other.file.metadata().unwrap().len();
    released.store(true, std::sync::atomic::Ordering::SeqCst);
    let e = r.expect_err("the storage already gave up");
    assert_eq!(
        crate::error::error_code(&e),
        Some(crate::error::E_SYNC_TIMEOUT)
    );
    assert_eq!(len, 0);
}

// A drive that failed a flush may be stalled: the drop must not truncate on it.
#[cfg(target_os = "linux")]
#[test]
fn a_failed_flush_keeps_the_reservation() {
    use std::sync::atomic::{AtomicBool, Ordering};
    static RELEASED: AtomicBool = AtomicBool::new(false);
    fn refused(_: std::os::unix::io::RawFd, _: u64, _: u64) -> i32 {
        libc::ENOSYS
    }
    let file = tempfile::tempfile().unwrap();
    let mut w =
        WritebackFile::with_ops(file, Arc::new(EioFinish), FlushTiming::default(), false).unwrap();
    w.pipeline
        .inject_wait(refused, std::time::Duration::from_secs(5));
    w.hinted = true;
    w.release = |_| {
        RELEASED.store(true, Ordering::SeqCst);
        Ok(())
    };
    w.write_all(b"bytes").unwrap();
    assert!(w.flush().is_err(), "the final flush failed");
    drop(w);
    assert!(!RELEASED.load(Ordering::SeqCst), "reservation released");
}

// A Stop with the flusher busy and no `release_late`: the reservation stays, and is said.
#[test]
fn a_kept_reservation_is_reported() {
    use std::sync::atomic::{AtomicBool, Ordering};
    static RELEASED: AtomicBool = AtomicBool::new(false);
    let answers = Arc::new(AtomicBool::new(false));
    let file = tempfile::tempfile().unwrap();
    let ops = Arc::new(StuckOps(answers.clone()));
    let mut w = WritebackFile::with_flush_ops(file, ops, short_stall()).unwrap();
    w.hinted = true;
    w.release = |_| {
        RELEASED.store(true, Ordering::SeqCst);
        Ok(())
    };
    let halt = Halt::new();
    w.set_halt(halt.clone());
    // One chunk, which the stuck flusher holds.
    w.write_all(&[1u8; 1024]).unwrap();
    halt.cancel();
    let ((), events) = crate::testlog::capture(|| drop(w));
    answers.store(true, Ordering::SeqCst);
    let warns = events
        .iter()
        .filter(|e| e.level == tracing::Level::WARN && e.message().contains("reservation kept"))
        .count();
    assert_eq!(warns, 1, "{events:?}");
    assert!(!RELEASED.load(Ordering::SeqCst));
}

// A release skipped on degraded storage is still owed: the drop says it was kept.
#[test]
fn a_release_that_was_skipped_is_reported_at_the_drop() {
    use std::sync::atomic::{AtomicBool, Ordering};
    static RELEASED: AtomicBool = AtomicBool::new(false);
    let dir = tempfile::tempdir().unwrap();
    let mut w = WritebackFile::create(&dir.path().join("skipped.bin")).unwrap();
    w.hinted = true;
    w.release = |_| {
        RELEASED.store(true, Ordering::SeqCst);
        Ok(())
    };
    w.flush.note_gave_up();
    w.release_reservation().unwrap();
    assert!(w.hinted, "a skipped release is not a done one");
    let (_, events) = crate::testlog::capture(|| drop(w));
    let kept = events
        .iter()
        .filter(|e| e.level == tracing::Level::WARN && e.message().contains("reservation kept"));
    assert_eq!(kept.count(), 1, "{events:?}");
    assert!(!RELEASED.load(Ordering::SeqCst));
}
