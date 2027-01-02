//! `WritebackFile` — a `File` wrapper that drives a continuous
//! [`super::writeback::WritebackPipeline`] so large sequential writes (sweep, patch, mux) don't
//! accumulate unbounded dirty pages before a stalling burst-flush. It implements `Write` and
//! `Seek` so any call site that wrote to a plain `File` can swap in `WritebackFile` unchanged.
//! Platform-specific preallocation lives in per-OS sibling modules, dispatched via the
//! cfg-gated `mod` decls below; the durable flush is in `crate::io::flush`.

mod flusher;
#[cfg(target_os = "linux")]
mod linux;
#[cfg(target_os = "macos")]
mod macos;
#[cfg(not(any(target_os = "linux", target_os = "macos", target_os = "windows")))]
mod other;
#[cfg(target_os = "windows")]
mod windows;

#[cfg(target_os = "linux")]
use linux as platform;
#[cfg(target_os = "macos")]
use macos as platform;
#[cfg(not(any(target_os = "linux", target_os = "macos", target_os = "windows")))]
use other as platform;
#[cfg(target_os = "windows")]
use windows as platform;

use std::fs::{File, OpenOptions};
use std::io::{self, Seek, SeekFrom, Write};
use std::path::Path;
use std::sync::Arc;

use super::flush::{DurableTiming, FlushOps, FlushProgress, FlushTiming};
use super::writeback::WritebackPipeline;
use crate::halt::Halt;
use flusher::Flusher;

// Linux sync_file_range granularity. 32 MiB measured best on a 1 GbE NFS
// mount (8/64/128 MiB all worse); override via FREEMKV_WRITEBACK_CHUNK_MIB.
const WRITEBACK_CHUNK_BYTES_DEFAULT: u64 = 32 * 1024 * 1024;

// Max accepted FREEMKV_WRITEBACK_CHUNK_MIB: generous, and small enough that
// `n * 1024 * 1024` cannot overflow u64. Out-of-range falls back to default.
const WRITEBACK_CHUNK_MIB_MAX: u64 = 64 * 1024;

fn writeback_chunk_bytes() -> u64 {
    std::env::var("FREEMKV_WRITEBACK_CHUNK_MIB")
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
        .filter(|&n| n > 0 && n <= WRITEBACK_CHUNK_MIB_MAX)
        .map(|n| n * 1024 * 1024)
        .unwrap_or(WRITEBACK_CHUNK_BYTES_DEFAULT)
}

/// A `File` for large sequential writes: it starts writeback as it goes, so dirty pages stay
/// bounded and [`sync_all`](Self::sync_all) is short. Implements `Write` and `Seek`.
pub struct WritebackFile {
    file: Handle,
    pipeline: WritebackPipeline,
    pos: u64,
    /// Count of position-moving seeks (for the finalize summary). The MKV muxer
    /// seeks back occasionally (cluster size patching, Cues, Segment header
    /// backpatch); the per-seek DEBUG line is trace-level now, and this rolls
    /// the total into one finalize summary.
    seek_count: u64,
    /// Sum of |delta| over all position-moving seeks, in bytes.
    seek_bytes: u64,
    /// Shared flush counters (§2.10): accepted writes and completed flushes.
    flush: FlushProgress,
    /// Bytes accepted so far (any position): what the flusher must make durable.
    written: u64,
    /// The in-write flusher (§2.10): started at the first write where the OS page cache has no
    /// bounded writeback of its own (Linux on NFS or after a wait timed out or was refused,
    /// macOS, Windows).
    flusher: Option<Flusher>,
    /// Whether a flusher applies at all (a regular file); tests force it.
    flushable: bool,
    force_flusher: bool,
    ops: Arc<dyn FlushOps>,
    timing: FlushTiming,
    halt: Option<Halt>,
    /// The owner is ending the file: see [`finish_writes`](Self::finish_writes).
    finishing: bool,
    /// A size hint reserved extents past EOF, and not on a network folder; released at
    /// `sync_all` or drop.
    hinted: bool,
    // A final flush failed: the drive may be stalled, so the reservation stays.
    sync_failed: bool,
    // Releases the reservation (a seam: a release can fail halfway).
    release: fn(&File) -> io::Result<()>,
    // A drop that finds the storage busy releases the reservation on the closing thread.
    late_release: bool,
}

// The wrapped file. `None` only once `Drop` has taken it to close it.
struct Handle(Option<File>);

impl std::ops::Deref for Handle {
    type Target = File;
    fn deref(&self) -> &File {
        match &self.0 {
            Some(f) => f,
            None => unreachable!("taken only by Drop"),
        }
    }
}

impl std::ops::DerefMut for Handle {
    fn deref_mut(&mut self) -> &mut File {
        match &mut self.0 {
            Some(f) => f,
            None => unreachable!("taken only by Drop"),
        }
    }
}

impl WritebackFile {
    /// Wrap an open `File`. The current OS file position is queried
    /// once so the pipeline starts tracking from wherever the file
    /// already is (typically 0 for fresh files; non-zero for resumed
    /// or appended files).
    pub fn new(file: File) -> io::Result<Self> {
        let ops = super::flush::os_ops(&file);
        let timing = FlushTiming::for_ops(&*ops);
        Self::with_ops(file, ops, timing, false)
    }

    fn with_ops(
        mut file: File,
        ops: Arc<dyn FlushOps>,
        timing: FlushTiming,
        force_flusher: bool,
    ) -> io::Result<Self> {
        let pos = file.stream_position()?;
        let mut pipeline = WritebackPipeline::new(&file, pos, writeback_chunk_bytes());
        let flush = FlushProgress::default();
        pipeline.set_flush_progress(flush.clone());
        let meta = file.metadata();
        flush.note_total(pos.max(meta.as_ref().map_or(0, |m| m.len())));
        let flushable = meta.is_ok_and(|m| m.is_file());
        Ok(Self {
            file: Handle(Some(file)),
            pipeline,
            pos,
            seek_count: 0,
            seek_bytes: 0,
            flush,
            written: 0,
            flusher: None,
            flushable,
            force_flusher,
            ops,
            timing,
            halt: None,
            finishing: false,
            hinted: false,
            sync_failed: false,
            release: platform::release,
            late_release: false,
        })
    }

    /// The token a write blocked on flush backpressure, or [`sync_all`](Self::sync_all),
    /// observes: a cancel returns [`E_HALTED`](crate::error::E_HALTED) at once. A container's
    /// committed close is not interrupted, neither its `flush` nor its last writes: it ends
    /// when done or when the storage stalls.
    pub fn set_halt(&mut self, halt: Halt) {
        self.halt = Some(halt);
    }

    /// The owner is ending the file: a Stop ends a write's wait for room, not the write.
    pub(crate) fn finish_writes(&mut self) {
        self.finishing = true;
    }

    /// A Stop is pending and the output's close is not committed.
    pub(crate) fn stopped(&self) -> bool {
        self.halt.as_ref().is_some_and(Halt::is_cancelled) && !self.flush.is_closing()
    }

    /// Share `flush`'s counters (§2.10 item 3): give it the pipeline consumer's
    /// [`Liveness`](crate::halt::Liveness) so a flushing `close()` counts as progress.
    /// Call before the first write.
    pub(crate) fn set_flush_progress(&mut self, flush: FlushProgress) {
        flush.note_total(self.flush.bytes_total());
        if self.flush.gave_up() {
            flush.note_gave_up();
        }
        self.pipeline.set_flush_progress(flush.clone());
        if let Some(f) = &self.flusher {
            f.set_flush_progress(flush.clone());
        }
        self.flush = flush;
    }

    /// This file's flush counters: accepted writes and completed flushes.
    pub(crate) fn flush_progress(&self) -> &FlushProgress {
        &self.flush
    }

    /// Let a drop that must not wait leave the reservation's release to its closing thread. Only
    /// for a file no later run opens in place: the truncate may come after the drop returned.
    pub(crate) fn release_late(&mut self) {
        self.late_release = true;
    }

    // Flusher mode over `ops` whatever the OS, with the timing as a parameter.
    #[cfg(test)]
    pub(crate) fn with_flush_ops(
        file: File,
        ops: Arc<dyn FlushOps>,
        timing: FlushTiming,
    ) -> io::Result<Self> {
        Self::with_ops(file, ops, timing, true)
    }

    // The flusher's current chunk size.
    #[cfg(test)]
    pub(crate) fn chunk_bytes(&self) -> u64 {
        self.flusher
            .as_ref()
            .map_or(self.timing.chunk_min, Flusher::chunk)
    }

    // Start the flusher once this file needs one (Linux: only NFS or a degraded pipeline).
    fn ensure_flusher(&mut self) {
        let wanted = self.force_flusher || (self.flushable && self.pipeline.needs_flusher());
        if self.flusher.is_some() || !wanted {
            return;
        }
        let (ops, flush) = (self.ops.clone(), self.flush.clone());
        match Flusher::spawn(&self.file, ops, self.timing, flush, self.written) {
            Ok(f) => self.flusher = Some(f),
            Err(e) => tracing::warn!(
                target: "freemkv::io",
                error = %e,
                "WritebackFile flusher did not start; flushing at sync_all only"
            ),
        }
    }

    // Before a write: a latched error, then the flusher's backpressure (halt-aware).
    fn before_write(&mut self) -> io::Result<()> {
        self.check_writeback()?;
        if self.flush.refuses_writes() {
            return Err(crate::error::Error::SyncTimeout.into());
        }
        self.ensure_flusher();
        let abort = self.halt.as_ref().filter(|_| !self.flush.is_closing());
        let r = match &self.flusher {
            Some(f) => f.wait_room(self.written, abort, self.halt.as_ref()),
            None => Ok(()),
        };
        self.note_gave_up(&r);
        match r {
            Err(e) if crate::error::is_halt(&e) => {
                if self.finishing {
                    return Ok(());
                }
                self.flush.note_write_stopped();
                Err(e)
            }
            r => r,
        }
    }

    // Remember, for every file of the output, a wait that the storage did not answer.
    fn note_gave_up(&self, r: &io::Result<()>) {
        use crate::error::{E_SYNC_TIMEOUT, E_SYNC_WORKER_LOST, error_code};
        let code = r.as_ref().err().and_then(error_code);
        if matches!(code, Some(E_SYNC_TIMEOUT | E_SYNC_WORKER_LOST)) {
            self.flush.note_gave_up();
        }
    }

    // After `n` bytes were accepted: progress ("writing"), and a chunk for the flusher.
    fn after_write(&mut self, n: usize) {
        self.pos += n as u64;
        self.written += n as u64;
        let abort = self.halt.as_ref().filter(|_| !self.flush.is_closing());
        self.pipeline.note_progress_with(self.pos, abort);
        self.flush.note_total(self.pos);
        self.flush.progress().bump();
        if let Some(f) = &self.flusher {
            f.note_written(self.written);
        }
    }

    // Another handle to the wrapped file.
    pub(crate) fn try_clone_file(&self) -> io::Result<File> {
        self.file.try_clone()
    }

    /// The wrapped file's identity, from its handle (see `file_identity_of`).
    pub(crate) fn identity(&self) -> io::Result<(u64, u64)> {
        crate::io::artifact_lock::file_identity_of(&self.file)
    }

    /// Create a new file at `path` (truncating any existing contents)
    /// and wrap it. Convenience for the common
    /// `File::create(path)` + `WritebackFile::new(file)` pair so callers
    /// don't have to assemble a `File` first.
    ///
    /// Callers that know the target output size should prefer
    /// [`Self::create_with_size_hint`] so the kernel can pre-reserve
    /// extents.
    pub fn create(path: &Path) -> io::Result<Self> {
        let file = File::create(path)?;
        Self::new(file)
    }

    /// Like [`Self::create`] but pre-reserves `size_bytes` of disk space via the platform's
    /// extent-preallocation primitive (Linux `fallocate(KEEP_SIZE)`, macOS `F_PREALLOCATE`;
    /// no-op on platforms without one). The reported file size is unchanged — only the on-disk
    /// extent allocation is preallocated.
    pub(crate) fn create_with_size_hint(path: &Path, size_bytes: u64) -> io::Result<Self> {
        let file = File::create(path)?;
        let reserved = platform::preallocate(&file, size_bytes);
        let mut w = Self::new(file)?;
        w.hinted = reserved;
        Ok(w)
    }

    // Whether the release cannot block: nothing in flight, nothing failed.
    fn trims_now(&self) -> bool {
        self.flusher.as_ref().is_none_or(Flusher::idle)
            && !self.sync_failed
            && !self.flush.gave_up()
            && self.pipeline.trims_cheaply()
            && self.check_writeback().is_ok()
    }

    // Release the reservation past EOF; `hinted` is set only off network folders. Skipped once
    // degraded, failed or mid-flush (a halt-blind wait), it is left for the drop to do or
    // report. A failure only warns, unless it left the file with another length.
    fn release_reservation(&mut self) -> io::Result<()> {
        if !self.hinted || !self.trims_now() {
            return Ok(());
        }
        self.hinted = false;
        let before = self.file.metadata().map(|m| m.len());
        let Err(e) = (self.release)(&self.file) else {
            return Ok(());
        };
        let after = self.file.metadata().map(|m| m.len());
        if let (Ok(a), Ok(b)) = (&before, &after)
            && a != b
        {
            return Err(e);
        }
        tracing::warn!(target: "mux", error = %e, "WritebackFile size-hint reservation kept");
        Ok(())
    }

    /// Set the file's length; call before [`sync_all`](Self::sync_all), which makes it durable.
    pub(crate) fn set_len(&mut self, len: u64) -> io::Result<()> {
        self.file.set_len(len)?;
        self.flush.note_total(len);
        Ok(())
    }

    /// Open an existing file at `path` for writing (no truncation) and
    /// wrap it. Mirrors `File::open` semantics for the writable case
    /// — used by patch / resume paths that mutate an existing ISO in
    /// place.
    pub fn open(path: &Path) -> io::Result<Self> {
        let file = OpenOptions::new().write(true).open(path)?;
        Self::new(file)
    }

    /// Drain in-flight writeback, flush the rest, then the final flush
    /// ([`durable_sync_file`](crate::io::durable_sync_file)), in place of `File::sync_all`.
    /// It waits while the flush makes progress and fails with
    /// [`E_SYNC_TIMEOUT`](crate::error::E_SYNC_TIMEOUT) only after a stall window without any
    /// (§2.10: 60 s on a network folder, 4.5 minutes on a local drive); a cancelled [`set_halt`](Self::set_halt) token is [`E_HALTED`](crate::error::E_HALTED)
    /// at once. Also [`E_SYNC_WORKER_LOST`](crate::error::E_SYNC_WORKER_LOST), or the OS error
    /// of a failed chunk writeback (sticky: later writes fail with it too).
    pub fn sync_all(&mut self) -> io::Result<()> {
        if self.seek_count > 0 {
            tracing::debug!(
                target: "mux",
                "WritebackFile finalize: {} seeks, {} bytes seeked total",
                self.seek_count,
                self.seek_bytes
            );
        }
        let halt = self.halt.clone();
        self.pipeline.finalize_with(halt.as_ref());
        let synced = self
            .drain(halt.as_ref())
            .and_then(|()| self.sync_durable(halt.as_ref()));
        self.sync_failed |= synced.is_err();
        // Noted here: a writeback error may replace this result below.
        self.note_gave_up(&synced);
        if synced.is_ok() {
            self.pipeline.settle_late(halt.as_ref());
        }
        // A latched writeback error outranks fsync's verdict: the failed
        // WAIT_AFTER consumed it, so fsync can return 0 over lost data.
        match self.pipeline.error() {
            Some(e) => Err(e),
            None => synced.and_then(|()| self.release_reservation()),
        }
    }

    // The whole-file durable flush, stall-bounded.
    fn sync_durable(&self, halt: Option<&Halt>) -> io::Result<()> {
        let timing = DurableTiming {
            stall: self.timing.stall,
            sample_every: self.timing.sample_every,
            ..DurableTiming::default()
        };
        let flush = &self.flush;
        super::flush::durable_sync_file_with(
            &self.file,
            halt,
            |done, _| flush.durable_at_least(done),
            self.ops.clone(),
            timing,
        )
    }

    // `flush`, with the token whose cancel ends its waits.
    fn flush_with(&mut self, abort: Option<&Halt>) -> io::Result<()> {
        self.file.flush()?;
        self.pipeline.finalize_with(abort);
        let unwatched = self.flusher.is_none() && self.flushable && self.written > 0;
        // No flusher and no wait left (one just timed out): only a full flush gives a verdict.
        let drained = match unwatched && self.pipeline.needs_flusher() {
            // No thread for the flush: no verdict, as before; not a failed write.
            true => self
                .sync_durable(abort)
                .or_else(|e| match crate::error::error_code(&e) {
                    Some(crate::error::E_SYNC_WORKER_LOST) => Ok(()),
                    _ => Err(e),
                }),
            false => self.drain(abort),
        };
        // A failed flush leaves the reservation: a truncate on that drive could hang.
        self.sync_failed |= drained.as_ref().is_err_and(|e| !crate::error::is_halt(e));
        if drained.is_ok() {
            self.pipeline.settle_late(abort);
        }
        self.note_gave_up(&drained);
        self.check_writeback().and(drained)
    }

    /// `flush` that a cancelled [`set_halt`](Self::set_halt) token ends: for a file that is
    /// not a container's committed close.
    pub(crate) fn flush_stoppable(&mut self) -> io::Result<()> {
        let halt = self.halt.clone();
        self.flush_with(halt.as_ref())?;
        // With no flusher a Stop only ends the waits: the caller must not go on.
        match halt {
            Some(h) => h.check().map_err(io::Error::from),
            None => Ok(()),
        }
    }

    // Everything written handed to the flusher and made durable, if one runs. After a Stop
    // only this file's chunk completions are progress (a close on NFS stays bounded).
    fn drain(&self, abort: Option<&Halt>) -> io::Result<()> {
        match &self.flusher {
            Some(f) => f.drain(self.written, abort, self.halt.as_ref()),
            None => Ok(()),
        }
    }

    // Whether closing may hang: NFS writes dirty data back in close(2), and a Stop or a
    // stall on any file of this output says the storage may not answer.
    fn close_may_hang(&self) -> bool {
        self.flush.close_may_hang() || self.halt.as_ref().is_some_and(Halt::is_cancelled)
    }

    fn check_writeback(&self) -> io::Result<()> {
        if let Some(e) = self.pipeline.error() {
            return Err(e);
        }
        self.flusher
            .as_ref()
            .and_then(Flusher::error)
            .map_or(Ok(()), Err)
    }
}

impl Write for WritebackFile {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.before_write()?;
        let n = self.file.write(buf)?;
        self.after_write(n);
        Ok(n)
    }

    fn write_all(&mut self, buf: &[u8]) -> io::Result<()> {
        self.before_write()?;
        self.file.write_all(buf)?;
        self.after_write(buf.len());
        Ok(())
    }

    // Drains the in-flight chunk and the flusher so their verdict is known: sinks finished
    // by `flush` alone (m2ts behind a BufWriter) must still see a latched error. Stall-bounded
    // but not halt-aware: this is a container's close, which a Stop does not abandon (§2.5).
    fn flush(&mut self) -> io::Result<()> {
        self.flush_with(None)
    }
}

impl Seek for WritebackFile {
    fn seek(&mut self, from: SeekFrom) -> io::Result<u64> {
        let p = self.file.seek(from)?;
        // Only treat seeks that actually move the position as boundaries — sweep does
        // a redundant `seek(Current(pos))` before every write, which shouldn't drain
        // the pipeline on every iteration.
        if p != self.pos {
            // Diagnostic for the NFS mux hang: MKV requires occasional backward seeks
            // (cluster patching, Cues, Segment backpatch), each invalidating writeback
            // chunk tracking. Logging the delta correlates hang offsets with muxer ops.
            let from_pos = self.pos;
            let to_pos = p;
            let delta: i64 = (to_pos as i64).wrapping_sub(from_pos as i64);
            // Per-seek detail is trace-level (L4) — benign and high-frequency.
            // The aggregate (count + total bytes) is logged once at finalize.
            tracing::trace!(
                target: "mux",
                "WritebackFile seek from={from_pos} to={to_pos} delta={delta}"
            );
            self.seek_count += 1;
            self.seek_bytes += delta.unsigned_abs();
            self.pipeline.handle_seek(p);
            self.pos = p;
        }
        Ok(p)
    }
}

impl Drop for WritebackFile {
    fn drop(&mut self) {
        // Finalize the tail (idempotent), else it stays in cache; no `sync_all`, which would
        // swallow its errors. Wait briefly if the storage may not answer.
        // Storage that was given up is not asked for anything more.
        if !self.flush.gave_up() {
            if self.close_may_hang() {
                self.pipeline.hurry();
            }
            self.pipeline.finalize();
        }
        // A wait of this file timed out, now or in a write: the close could hang the same way.
        if self.pipeline.degraded() {
            self.flush.note_slow();
        }
        if let Some(e) = self.pipeline.error() {
            tracing::error!(target: "mux", error = %e, "WritebackFile dropped with a writeback error");
        }
        // Busy, not failed: the closing thread below releases the reservation instead.
        let late = self.late_release
            && self.hinted
            && !self.trims_now()
            && !self.sync_failed
            && !self.flush.gave_up()
            && self.check_writeback().is_ok();
        // `release_reservation` skips it by the same `trims_now`: the flush is busy, slow or given
        // up, or a sync or write failed. Without `late` nobody releases it after this: a later run
        // may already have the file open.
        if self.hinted && !late && !self.trims_now() {
            tracing::warn!(target: "mux", "WritebackFile size-hint reservation kept: the file may hold more disk space than its length");
        }
        // Muxers close via `flush` + drop, never `sync_all`: release the reservation here too.
        if let Err(e) = self.release_reservation() {
            tracing::error!(target: "mux", error = %e, "WritebackFile closed with a wrong length");
        }
        let files: Vec<File> = [self.file.0.take(), self.pipeline.take_handle()]
            .into_iter()
            .flatten()
            .collect();
        let (ops, release) = (self.ops.clone(), self.release);
        let close = move || {
            // The wrapped file comes first.
            if late
                && let Some(f) = files.first()
                && let Err(e) = release(f)
            {
                tracing::warn!(target: "mux", error = %e, "WritebackFile size-hint reservation kept");
            }
            files.into_iter().for_each(|f| ops.close(f));
        };
        match late || self.close_may_hang() {
            true => crate::io::bounded::close_aside(close),
            false => close(),
        }
    }
}

#[cfg(test)]
#[path = "mod_tests.rs"]
mod tests;
