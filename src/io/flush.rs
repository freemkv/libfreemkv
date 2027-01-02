//! Durable flush with measured progress (stop design §2.10, §4.5; T12).
//!
//! No OS reports progress inside one `fsync`, so a flush is made of bounded pieces and
//! every completed piece is progress. A flush fails with `SyncTimeout` (E9056) only after
//! `FLUSH_STALL` (a network folder) or `LOCAL_FLUSH_STALL` (a drive) with no progress (HR1,
//! Q-B: "fail 60s after writing. detect, if writing keep going do nothing."); a Stop ends
//! the wait at once.

use std::fs::File;
use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use super::bounded::{BoundedError, bounded_syscall_stall};
use crate::error::Error;
use crate::halt::{Halt, Liveness, StallTimer};

/// T12's window on a network folder, which can hang for good: this long with no flush
/// progress is `SyncTimeout` (E9056).
pub(crate) const FLUSH_STALL: Duration = Duration::from_secs(60);

/// The same window on a local drive. One flush call can only be waited out: a USB or
/// shingled drive emptying its cache writes for minutes and reports nothing, while a dead
/// or unplugged one fails the call with an OS error. `sync_all`'s two waits (drain, final
/// flush) fit inside the pipeline's join window (`JOIN_TIMEOUT_SECS`).
pub(crate) const LOCAL_FLUSH_STALL: Duration = Duration::from_secs(270);

/// A shared view of a file's durable-flush progress: the [`Liveness`] every accepted
/// write and completed flush bumps, the bytes made durable, and the file length.
/// Clones share the counters; hand one to [`WritebackFile::set_flush_progress`] and
/// read it from another thread.
///
/// [`WritebackFile::set_flush_progress`]: crate::io::WritebackFile::set_flush_progress
#[derive(Clone, Debug, Default)]
pub(crate) struct FlushProgress {
    progress: Liveness,
    durable: Arc<AtomicU64>,
    total: Arc<AtomicU64>,
    // Damaged units the output left out.
    lost: Arc<AtomicU64>,
    closing: Arc<AtomicBool>,
    // A wait on this output's storage was given up: closing any of its files may hang.
    gave_up: Arc<AtomicBool>,
    // Counters of one file of a many-file output.
    one_of_many: bool,
    // A Stop refused a write, so the output misses bytes.
    write_stopped: Arc<AtomicBool>,
    // A writeback wait of one file timed out. No verdict (the drive may only be slow): the
    // output's files close aside, and no flush fails for it.
    slow: Arc<AtomicBool>,
}

impl FlushProgress {
    /// Counters that bump `progress` (share it with the pipeline consumer, §2.10 item 3).
    pub fn new(progress: Liveness) -> Self {
        Self {
            progress,
            ..Self::default()
        }
    }

    // Counters for one more file of the same output: its own bytes; shared progress, close
    // and verdict on the storage.
    pub(crate) fn for_file(&self) -> Self {
        Self {
            progress: self.progress.clone(),
            lost: self.lost.clone(),
            closing: self.closing.clone(),
            gave_up: self.gave_up.clone(),
            one_of_many: true,
            write_stopped: self.write_stopped.clone(),
            slow: self.slow.clone(),
            ..Self::default()
        }
    }

    /// The forward-progress counter.
    pub fn progress(&self) -> &Liveness {
        &self.progress
    }

    /// Bytes made durable (or, on Linux local storage, written out) so far; never more
    /// than [`bytes_total`](Self::bytes_total).
    pub(crate) fn bytes_durable(&self) -> u64 {
        let total = self.bytes_total();
        self.durable.load(Ordering::Relaxed).min(total)
    }

    /// The file's length as written so far.
    pub fn bytes_total(&self) -> u64 {
        self.total.load(Ordering::Relaxed)
    }

    // `n` damaged units were left out of the output.
    pub(crate) fn add_lost(&self, n: u64) {
        self.lost.fetch_add(n, Ordering::Relaxed);
    }

    pub(crate) fn lost(&self) -> u64 {
        self.lost.load(Ordering::Relaxed)
    }

    // `n` more bytes are durable: one unit of progress.
    pub(crate) fn add_durable(&self, n: u64) {
        self.durable.fetch_add(n, Ordering::Relaxed);
        self.progress.bump();
    }

    // At least `v` bytes are durable.
    pub(crate) fn durable_at_least(&self, v: u64) {
        if self.durable.fetch_max(v, Ordering::Relaxed) < v {
            self.progress.bump();
        }
    }

    // A committed close began: a Stop no longer ends this file's write waits.
    pub(crate) fn begin_close(&self) {
        self.closing.store(true, Ordering::Relaxed);
    }

    pub(crate) fn is_closing(&self) -> bool {
        self.closing.load(Ordering::Relaxed)
    }

    // A wait on the storage was given up (a stall, a lost worker).
    pub(crate) fn note_gave_up(&self) {
        self.gave_up.store(true, Ordering::Relaxed);
    }

    pub(crate) fn gave_up(&self) -> bool {
        self.gave_up.load(Ordering::Relaxed)
    }

    // A file of a many-file output takes no write once the storage was given up. A single
    // image keeps its caller's own policy.
    pub(crate) fn refuses_writes(&self) -> bool {
        self.one_of_many && self.gave_up()
    }

    // A Stop refused a write.
    pub(crate) fn note_write_stopped(&self) {
        self.write_stopped.store(true, Ordering::Release);
    }

    pub(crate) fn write_stopped(&self) -> bool {
        self.write_stopped.load(Ordering::Acquire)
    }

    // A writeback wait timed out.
    pub(crate) fn note_slow(&self) {
        self.slow.store(true, Ordering::Relaxed);
    }

    // Whether closing a file of this output may hang.
    pub(crate) fn close_may_hang(&self) -> bool {
        self.gave_up() || self.slow.load(Ordering::Relaxed)
    }

    // The file now reaches `len` bytes.
    pub(crate) fn note_total(&self, len: u64) {
        self.total.fetch_max(len, Ordering::Relaxed);
    }
}

/// The flush primitives, per OS; a seam so tests run a flush in milliseconds.
pub(crate) trait FlushOps: Send + Sync + 'static {
    /// Make the data written so far durable: the flusher's in-write chunk flush. The durable
    /// flush never calls it; with no range sync that is `finish` alone.
    fn chunk(&self, file: &File) -> io::Result<()>;
    /// Sync `[off, off + len)` (Linux local); `None` where there is no range sync.
    fn range(&self, file: &File, off: u64, len: u64) -> Option<io::Result<()>>;
    /// The final flush.
    fn finish(&self, file: &File) -> io::Result<()>;
    /// Close the file (a seam: a close can hang on a network folder).
    fn close(&self, file: File) {
        drop(file)
    }
    /// A counter that moves while one flush is blocked (Linux NFS `mountstats`).
    fn sample(&self) -> Option<u64>;
    /// How long one flush may go without progress on this file's storage.
    fn stall(&self) -> Duration {
        FLUSH_STALL
    }
}

/// Every duration and size of the flusher (§2.10), production values by default.
#[derive(Debug, Clone, Copy)]
pub(crate) struct FlushTiming {
    /// T12: no progress for this long is `SyncTimeout`.
    pub(crate) stall: Duration,
    /// A chunk flush slower than this halves the chunk; one under a quarter of it doubles it.
    pub(crate) slow_chunk: Duration,
    /// The first chunk and the floor: small, so a slow device completes one inside `stall`.
    pub(crate) chunk_min: u64,
    pub(crate) chunk_max: u64,
    /// How often a blocked wait samples [`FlushOps::sample`].
    pub(crate) sample_every: Duration,
}

impl FlushTiming {
    /// Production values, with the stall window of the storage behind `ops`.
    pub(crate) fn for_ops(ops: &dyn FlushOps) -> Self {
        Self {
            stall: ops.stall(),
            ..Self::default()
        }
    }
}

impl Default for FlushTiming {
    fn default() -> Self {
        Self {
            stall: FLUSH_STALL,
            slow_chunk: Duration::from_secs(15),
            chunk_min: super::writeback::CHUNK_BYTES_MIN,
            chunk_max: 64 * 1024 * 1024,
            sample_every: Duration::from_secs(1),
        }
    }
}

/// [`durable_sync_file`]'s piece sizing (§4.5), production values by default.
#[derive(Debug, Clone, Copy)]
pub(crate) struct DurableTiming {
    pub(crate) stall: Duration,
    /// A piece slower than this halves the window; one under a quarter of it doubles it.
    pub(crate) piece_target: Duration,
    /// The first window and the floor.
    pub(crate) window_min: u64,
    pub(crate) window_max: u64,
    pub(crate) sample_every: Duration,
}

impl Default for DurableTiming {
    fn default() -> Self {
        Self {
            stall: FLUSH_STALL,
            piece_target: Duration::from_secs(2),
            window_min: 1024 * 1024,
            window_max: 64 * 1024 * 1024,
            sample_every: Duration::from_secs(1),
        }
    }
}

/// Make `file` durable, reporting `on_progress(bytes_done, bytes_total)` on every piece
/// that completes (stop design §4.5).
///
/// Pieces are sized to finish in about 2 s: Linux local storage syncs consecutive windows
/// (starting at the 1 MiB floor, doubling after a fast piece up to 64 MiB, halving after one
/// over 2 s) and then the file; Linux NFS runs one flush while the mount's `mountstats` write
/// counters report bytes; macOS (`F_FULLFSYNC`) and Windows (`FlushFileBuffers`) report the
/// one call's completion. `SyncTimeout` (E9056): no progress for 60 s on a network folder or
/// 4.5 minutes on a local drive. A cancelled `halt` returns at once, leaking the worker.
pub fn durable_sync_file(
    file: &File,
    halt: Option<&Halt>,
    on_progress: impl FnMut(u64, u64),
) -> io::Result<()> {
    durable_sync_file_over(file, halt, on_progress, os_ops(file))
}

// `durable_sync_file` over `ops`, with the stall window of their storage.
fn durable_sync_file_over(
    file: &File,
    halt: Option<&Halt>,
    on_progress: impl FnMut(u64, u64),
    ops: Arc<dyn FlushOps>,
) -> io::Result<()> {
    let timing = DurableTiming {
        stall: ops.stall(),
        ..DurableTiming::default()
    };
    durable_sync_file_with(file, halt, on_progress, ops, timing)
}

// `durable_sync_file` over `ops`, with its timing as a parameter.
pub(crate) fn durable_sync_file_with(
    file: &File,
    halt: Option<&Halt>,
    mut on_progress: impl FnMut(u64, u64),
    ops: Arc<dyn FlushOps>,
    timing: DurableTiming,
) -> io::Result<()> {
    // No clone is made after a Stop: dropping it here would close it on this thread.
    if halt.is_some_and(Halt::is_cancelled) {
        return Err(wait_failure(BoundedError::Halted, "final flush"));
    }
    // A device may not state a length (Windows' null device): only the final flush runs then.
    let len = file.metadata().map_or(0, |m| m.len());
    // An owned clone per worker call: a leaked worker keeps a valid fd, never a reused number.
    let file = Arc::new(file.try_clone()?);
    let progress = Liveness::new();
    let mut timer = StallTimer::new(timing.stall, &progress);
    let mut sampler = Sampler::new(timing.sample_every, timing.stall.min(FLUSH_STALL));
    let mut done = 0u64;
    let mut window = timing.window_min.max(1);
    // Linux local: consecutive windows, each completion is progress (§4.5).
    while done < len {
        let piece = window.min(len - done);
        let (f, o, off) = (file.clone(), ops.clone(), done);
        let started = Instant::now();
        let ranged = bounded_syscall_stall(halt, &progress, &mut timer, &mut || {}, move || {
            o.range(&f, off, piece)
        })
        .map_err(|e| wait_failure(e, "range sync"))?;
        match ranged {
            None => break,
            Some(r) => r?,
        }
        done += piece;
        progress.bump();
        on_progress(done, len);
        let took = started.elapsed();
        window = next_size(
            window,
            took,
            timing.piece_target,
            timing.window_min,
            timing.window_max,
        );
    }
    // The final flush; while it is blocked, a sampled counter (NFS) is progress too.
    let (f, o) = (file.clone(), ops.clone());
    let finished = bounded_syscall_stall(
        halt,
        &progress,
        &mut timer,
        &mut || {
            if let Some(delta) = sampler.tick(&*ops) {
                progress.bump();
                done = (done + delta).min(len.saturating_sub(1)).max(done);
                on_progress(done, len);
            }
        },
        move || o.finish(&f),
    );
    finished.map_err(|e| wait_failure(e, "final flush"))??;
    if done < len || len == 0 {
        on_progress(len, len);
    }
    Ok(())
}

/// The adaptive piece size (§2.10 item 1, §4.5): start at the floor so the first piece of
/// a slow device completes inside the stall window; halve (to `min`) after a piece slower
/// than `slow`, double (to `max`) after one under a quarter of it.
pub(crate) fn next_size(size: u64, took: Duration, slow: Duration, min: u64, max: u64) -> u64 {
    if took > slow {
        (size / 2).max(min)
    } else if took < slow / 4 {
        size.saturating_mul(2).min(max.max(min))
    } else {
        size
    }
}

// Samples `FlushOps::sample` every `every` from a blocked wait: the counter's increase since
// the last sample, if any. Logs one INFO once a wait has lasted `note_after` (§2.10 item 4).
pub(crate) struct Sampler {
    every: Duration,
    note_after: Duration,
    started: Instant,
    noted: bool,
    last_at: Instant,
    last: Option<u64>,
}

impl Sampler {
    pub(crate) fn new(every: Duration, note_after: Duration) -> Self {
        let now = Instant::now();
        Self {
            every,
            note_after,
            started: now,
            noted: false,
            last_at: now,
            last: None,
        }
    }

    pub(crate) fn tick(&mut self, ops: &dyn FlushOps) -> Option<u64> {
        let now = Instant::now();
        if !self.noted && now.duration_since(self.started) >= self.note_after {
            self.noted = true;
            tracing::info!(
                target: "freemkv::io",
                waited_s = self.note_after.as_secs(),
                "durable flush still in progress; waiting for the drive"
            );
        }
        if now.duration_since(self.last_at) < self.every {
            return None;
        }
        self.last_at = now;
        let v = ops.sample()?;
        let prev = self.last.replace(v)?;
        (v > prev).then(|| v - prev)
    }
}

// Maps a failed wait onto the `io::Error` a flush returns; every arm means the flush did
// not observably complete (never `Ok`).
pub(crate) fn wait_failure(e: BoundedError, what: &str) -> io::Error {
    match e {
        BoundedError::Timeout => {
            tracing::error!(
                target: "freemkv::io",
                what,
                "durable flush made no progress for the stall window; data NOT durably flushed"
            );
            Error::SyncTimeout.into()
        }
        BoundedError::Halted => {
            tracing::warn!(target: "freemkv::io", what, "durable flush stopped (halt requested)");
            Error::Halted.into()
        }
        BoundedError::WorkerLost => {
            tracing::error!(target: "freemkv::io", what, "durable flush worker lost before completion");
            Error::SyncWorkerLost.into()
        }
    }
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
fn rc(r: libc::c_int) -> io::Result<()> {
    if r == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

// A signal interrupts a flush; retry it, as `File::sync_all` does.
#[cfg(any(target_os = "linux", target_os = "macos"))]
fn retry(mut call: impl FnMut() -> libc::c_int) -> io::Result<()> {
    loop {
        match rc(call()) {
            Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
            r => return r,
        }
    }
}

// The first errno a sync of this file returned. The kernel reports a failure once, so a later
// sync that returns 0 proves nothing: it gets this errno, also if nobody waited for the first.
#[cfg(any(target_os = "linux", test))]
#[derive(Default)]
struct Lost(std::sync::atomic::AtomicI32);

#[cfg(any(target_os = "linux", test))]
impl Lost {
    fn check(&self, synced: io::Result<()>) -> io::Result<()> {
        match synced {
            Ok(()) => match self.0.load(Ordering::Acquire) {
                0 => Ok(()),
                errno => Err(io::Error::from_raw_os_error(errno)),
            },
            Err(e) => {
                if let Some(errno) = e.raw_os_error() {
                    let _ = self
                        .0
                        .compare_exchange(0, errno, Ordering::Release, Ordering::Relaxed);
                }
                Err(e)
            }
        }
    }
}

// The verdict of a full flush, or of `plain` where the filesystem has no full flush.
#[cfg(any(target_os = "macos", all(test, target_os = "linux")))]
fn full_or_plain(full: io::Result<()>, plain: impl FnOnce() -> io::Result<()>) -> io::Result<()> {
    match full {
        Err(e)
            if matches!(
                e.raw_os_error(),
                Some(libc::ENOTSUP | libc::ENODEV | libc::ENOTTY)
            ) =>
        {
            plain()
        }
        r => r,
    }
}

// The stall window of the storage a file is on.
fn stall_for(network: bool) -> Duration {
    if network {
        FLUSH_STALL
    } else {
        LOCAL_FLUSH_STALL
    }
}

// Whether the mount holding `file` is local; `None` if it cannot be asked.
#[cfg(any(target_os = "macos", target_os = "freebsd"))]
fn on_local_mount(file: &File) -> Option<bool> {
    use std::os::unix::io::AsRawFd;
    // SAFETY: an all-zero `statfs` is a valid value for the call to fill in.
    let mut fs: libc::statfs = unsafe { std::mem::zeroed() };
    // SAFETY: a valid fd and a live out-buffer.
    let known = unsafe { libc::fstatfs(file.as_raw_fd(), &mut fs) } == 0;
    known.then_some(fs.f_flags & libc::MNT_LOCAL as MountFlags != 0)
}
#[cfg(target_os = "macos")]
type MountFlags = u32;
#[cfg(target_os = "freebsd")]
type MountFlags = u64;

// The production primitives for `file`.
pub(crate) fn os_ops(file: &File) -> Arc<dyn FlushOps> {
    Arc::new(platform::OsFlushOps::for_file(file))
}

#[cfg(target_os = "macos")]
pub(crate) use platform::is_local;

#[cfg(target_os = "linux")]
mod platform {
    use super::*;
    use std::os::unix::io::AsRawFd;

    pub(super) struct OsFlushOps {
        // Local storage that takes `sync_file_range`: flush in windows.
        ranged: bool,
        regular: bool,
        // On NFS: the file's path, to find its mount in /proc/self/mountstats.
        nfs_path: Option<String>,
        network: bool,
        // Outlives a given-up call, whose result would otherwise be lost.
        pub(super) lost: Lost,
    }

    impl OsFlushOps {
        pub(super) fn for_file(file: &File) -> Self {
            use crate::platform::fs_type::{FsType, detect_fd, is_network_fd};
            let fd = file.as_raw_fd();
            let nfs = detect_fd(fd) == FsType::Nfs;
            let regular = file.metadata().is_ok_and(|m| m.is_file());
            let nfs_path = nfs
                .then(|| std::fs::read_link(format!("/proc/self/fd/{fd}")).ok())
                .flatten()
                .map(|p| p.to_string_lossy().into_owned());
            Self {
                ranged: regular && !nfs,
                regular,
                nfs_path,
                network: is_network_fd(fd),
                lost: Lost::default(),
            }
        }
    }

    impl FlushOps for OsFlushOps {
        // SS-12 XSH fdatasync(): "shall force all currently queued I/O operations associated
        // with the file … to the synchronized I/O completion state".
        fn chunk(&self, file: &File) -> io::Result<()> {
            // SAFETY: a valid fd for the call's duration.
            retry(|| unsafe { libc::fdatasync(file.as_raw_fd()) })
        }

        // SS-13 sync_file_range(2): WAIT_BEFORE|WRITE|WAIT_AFTER "is a write-for-data-integrity
        // operation", but "does not flush disk write caches" or metadata: `finish` follows.
        fn range(&self, file: &File, off: u64, len: u64) -> Option<io::Result<()>> {
            if !self.ranged {
                return None;
            }
            let flags = libc::SYNC_FILE_RANGE_WAIT_BEFORE
                | libc::SYNC_FILE_RANGE_WRITE
                | libc::SYNC_FILE_RANGE_WAIT_AFTER;
            let (off, len) = (off as libc::off64_t, len as libc::off64_t);
            // SAFETY: a valid fd for the call's duration.
            match rc(unsafe { libc::sync_file_range(file.as_raw_fd(), off, len, flags) }) {
                // Refused, not failed (no range sync here): the whole-file flush covers it.
                Err(e)
                    if matches!(
                        e.raw_os_error(),
                        Some(libc::EINVAL | libc::ESPIPE | libc::ENOSYS | libc::EOPNOTSUPP)
                    ) =>
                {
                    None
                }
                r => Some(self.lost.check(r)),
            }
        }

        // SS-12 XSH fsync(): "shall not return until the system has completed that action".
        fn finish(&self, file: &File) -> io::Result<()> {
            // SAFETY: a valid fd for the call's duration.
            let synced = match retry(|| unsafe { libc::fsync(file.as_raw_fd()) }) {
                // fsync(2) EINVAL: "fd is bound to a special file … which does not support
                // synchronization" (the null device): there is nothing to flush.
                Err(e) if !self.regular && e.raw_os_error() == Some(libc::EINVAL) => Ok(()),
                r => r,
            };
            self.lost.check(synced)
        }

        fn sample(&self) -> Option<u64> {
            let path = self.nfs_path.as_deref()?;
            let text = super::mountstats_text(std::path::Path::new("/proc/self/mountstats"))?;
            parse_mountstats(&text, path)
        }

        fn stall(&self) -> Duration {
            stall_for(self.network)
        }
    }
}

#[cfg(target_os = "macos")]
mod platform {
    use super::*;
    use std::os::unix::io::AsRawFd;

    pub(super) struct OsFlushOps {
        network: bool,
    }

    // Whether `file` is known to be on a local mount.
    pub(crate) fn is_local(file: &File) -> bool {
        on_local_mount(file) == Some(true)
    }

    impl OsFlushOps {
        pub(super) fn for_file(file: &File) -> Self {
            Self {
                network: on_local_mount(file) == Some(false),
            }
        }
    }

    impl FlushOps for OsFlushOps {
        // A plain fsync per chunk: cheap next to F_FULLFSYNC, and only the pages dirtied
        // since the last one (§2.10 macOS row).
        fn chunk(&self, file: &File) -> io::Result<()> {
            // SAFETY: a valid fd for the call's duration.
            retry(|| unsafe { libc::fsync(file.as_raw_fd()) })
        }

        fn range(&self, _file: &File, _off: u64, _len: u64) -> Option<io::Result<()>> {
            None
        }

        // SS-14 fcntl(2) F_FULLFSYNC: "Does the same thing as fsync(2) then asks the drive to
        // flush all buffered data"; only some filesystems implement it, so ENOTSUP, ENODEV or
        // ENOTTY → fsync.
        fn finish(&self, file: &File) -> io::Result<()> {
            let fd = file.as_raw_fd();
            // SAFETY: a valid fd for the call's duration.
            let full = retry(|| unsafe { libc::fcntl(fd, libc::F_FULLFSYNC) });
            // SAFETY: as above.
            full_or_plain(full, || retry(|| unsafe { libc::fsync(fd) }))
        }

        fn sample(&self) -> Option<u64> {
            None
        }

        fn stall(&self) -> Duration {
            stall_for(self.network)
        }
    }
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
mod platform {
    use super::*;

    // What a device without a flush answers (the null device): ERROR_INVALID_FUNCTION and
    // ERROR_NOT_SUPPORTED. Windows codes, so none on other systems.
    const NO_FLUSH: &[i32] = if cfg!(windows) { &[1, 50] } else { &[] };

    pub(super) struct OsFlushOps {
        network: bool,
        regular: bool,
    }

    impl OsFlushOps {
        pub(super) fn for_file(file: &File) -> Self {
            Self {
                network: on_network(file),
                regular: file.metadata().is_ok_and(|m| m.is_file()),
            }
        }
    }

    // Whether `file` is open on a network share: `FileRemoteProtocolInfo` answers for a
    // remote handle only, and fails for a local one.
    #[cfg(windows)]
    fn on_network(file: &File) -> bool {
        use std::os::windows::io::AsRawHandle;

        const FILE_REMOTE_PROTOCOL_INFO: i32 = 13;
        unsafe extern "system" {
            fn GetFileInformationByHandleEx(
                file: *mut std::ffi::c_void,
                class: i32,
                info: *mut std::ffi::c_void,
                size: u32,
            ) -> i32;
        }
        // FILE_REMOTE_PROTOCOL_INFO is 116 bytes; `u64`s keep it aligned.
        let mut info = [0u64; 16];
        // SAFETY: a valid handle and a live buffer of the size passed.
        let ok = unsafe {
            GetFileInformationByHandleEx(
                file.as_raw_handle().cast(),
                FILE_REMOTE_PROTOCOL_INFO,
                info.as_mut_ptr().cast(),
                std::mem::size_of_val(&info) as u32,
            )
        };
        ok != 0
    }

    #[cfg(target_os = "freebsd")]
    fn on_network(file: &File) -> bool {
        on_local_mount(file) == Some(false)
    }

    #[cfg(not(any(windows, target_os = "freebsd")))]
    fn on_network(_file: &File) -> bool {
        false
    }

    impl FlushOps for OsFlushOps {
        // SS-15 FlushFileBuffers: "writes all the buffered information for a specified file
        // to the device" — std's `sync_all` on Windows (no data-only flush exists there).
        fn chunk(&self, file: &File) -> io::Result<()> {
            file.sync_all()
        }

        fn range(&self, _file: &File, _off: u64, _len: u64) -> Option<io::Result<()>> {
            None
        }

        fn finish(&self, file: &File) -> io::Result<()> {
            match file.sync_all() {
                Err(e)
                    if !self.regular
                        && e.raw_os_error()
                            .is_some_and(|code| NO_FLUSH.contains(&code)) =>
                {
                    Ok(())
                }
                r => r,
            }
        }

        fn sample(&self) -> Option<u64> {
            None
        }

        fn stall(&self) -> Duration {
            stall_for(self.network)
        }
    }
}

// The text `parse_mountstats` reads. Any mount may hold non-UTF-8 bytes; the file's own path is
// converted the same way, so the two still match.
#[cfg(any(target_os = "linux", test))]
fn mountstats_text(path: &std::path::Path) -> Option<String> {
    let raw = std::fs::read(path).ok()?;
    Some(String::from_utf8_lossy(&raw).into_owned())
}

// The NFS client's write counter for the NFS mount holding `path` (longest mount point
// prefix) in `/proc/self/mountstats`: the `bytes:` line's 6th value (server-write bytes)
// plus the `WRITE:` and `COMMIT:` op counts. Any increase is progress (§2.10).
#[cfg(any(target_os = "linux", test))]
pub(crate) fn parse_mountstats(text: &str, path: &str) -> Option<u64> {
    let mut best: Option<(usize, u64)> = None;
    let mut current: Option<(usize, u64)> = None;
    // Of two mounts on one point the later listed is on top.
    let close = |cur: Option<(usize, u64)>, best: &mut Option<(usize, u64)>| {
        if let Some(c) = cur
            && best.is_none_or(|b| c.0 >= b.0)
        {
            *best = Some(c);
        }
    };
    for line in text.lines() {
        let t = line.trim();
        if let Some(rest) = t.strip_prefix("device ") {
            close(current.take(), &mut best);
            current = nfs_block(rest, path).map(|depth| (depth, 0));
            continue;
        }
        let Some((_, total)) = current.as_mut() else {
            continue;
        };
        let mut fields = t.split_whitespace();
        let first = fields.next().unwrap_or("");
        let value = match first {
            "bytes:" => fields.nth(5),
            "WRITE:" | "COMMIT:" => fields.next(),
            _ => None,
        };
        *total += value.and_then(|v| v.parse::<u64>().ok()).unwrap_or(0);
    }
    close(current, &mut best);
    best.map(|b| b.1)
}

// For a `device` line's remainder: the mount point's length if it is an NFS mount holding
// `path`. Mount points escape space, tab, newline and backslash in octal.
#[cfg(any(target_os = "linux", test))]
fn nfs_block(rest: &str, path: &str) -> Option<usize> {
    let (_, after) = rest.split_once(" mounted on ")?;
    let (mnt, fstype) = after.split_once(" with fstype ")?;
    if !fstype.starts_with("nfs") {
        return None;
    }
    let mnt = mnt
        .replace("\\040", " ")
        .replace("\\011", "\t")
        .replace("\\012", "\n")
        .replace("\\134", "\\");
    let under = path == mnt
        || mnt == "/"
        || path
            .strip_prefix(mnt.as_str())
            .is_some_and(|r| r.starts_with('/'));
    under.then_some(mnt.len())
}

#[cfg(test)]
mod tests;
