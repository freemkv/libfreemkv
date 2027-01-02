//! The producer thread of a title read: `spawn_producer` walks the extent list in order, reads
//! and decrypts each batch and hands it to a `BatchOut`. The mux's demuxes the batch on this
//! same thread (`mux::demux_thread`), while it is still in the core's cache.
//!
//! [`PrefetchedSectorSource`] sends the plaintext batches through a bounded channel instead;
//! sender drop reads as end-of-stream. Its `read_sectors` ignores its `lba`/`count` args.

use crate::ctx::Ctx;
use crate::error::{Error, Result};
use crate::halt::{DriveHolder, Halt, Recv, SendOutcome};
use crate::sector::SectorSource;
use crate::sector::read_stage::{ExtentWalk, ReadPolicy};
use crossbeam_channel::{Receiver, Sender, bounded};
use std::time::Duration;

const PREFETCH_CHANNEL_DEPTH: usize = 2;

/// Sectors in one AACS aligned unit: reads are whole units, except an extent's shorter tail.
const SECTOR_ALIGNMENT: u16 = crate::aacs::content::ALIGNED_UNIT_SECTORS as u16;

/// Item flowing through the prefetch forward channel.
pub type Batch = std::result::Result<Vec<u8>, std::io::Error>;

/// Producer-thread-backed [`SectorSource`] decorator. Construct it
/// with the real reader, the extent list to walk, and the batch
/// size; the wrapper spawns the producer immediately and starts
/// filling the channel.
///
/// Its [`SectorSource::read_sectors`] is a compatibility path that copies each batch into the
/// caller's buffer; [`into_channels`](Self::into_channels) hands batches over without a copy.
pub(crate) struct PrefetchedSectorSource {
    rx: Receiver<Batch>,
    /// Recycle channel — consumer returns drained buffers here; the
    /// producer re-fills them in place. Lets the producer/consumer
    /// reuse a pool of `PREFETCH_CHANNEL_DEPTH+1` buffers instead of
    /// `Vec::new()`-ing one per batch (musl mallocng cross-thread
    /// alloc/free was the dominant cost in the demux thread before).
    recycle_tx: Sender<Vec<u8>>,
    /// Total sector count across all extents, computed once at
    /// construction (the sum of each extent's `sector_count`) and
    /// returned by [`capacity_sectors`]. Never updated by reads.
    ///
    /// [`capacity_sectors`]: SectorSource::capacity_sectors
    total_sectors: u32,
    /// Latched the moment a terminal error crosses the channel. The
    /// producer NEVER resumes after sending one (every error arm
    /// `return`s), so the closed channel that follows is a dead source,
    /// not end-of-stream — and `read_sectors` must keep saying so instead
    /// of answering `Ok(0)` for the rest of the title.
    producer_failed: bool,
    /// The reader's unmapped stream files, snapshotted before it moved to the producer.
    unmapped: Vec<crate::sector::bus_removal::UnmappedStreamFile>,
    /// The op's token: once cancelled, the closed channel is a stop, not EOF (L096).
    halt: Halt,
    /// Declared after the channels: they drop first, so a producer blocked on one of them
    /// ends, and this then joins it.
    shell: PrefetchShell,
}

// The producer thread: a Drive holder (§2.5) for a disc or image read, a plain thread for a
// file's byte view (`m2ts://`), which holds no Drive.
enum Producer {
    Drive(DriveHolder<()>),
    File(std::thread::JoinHandle<()>),
}

impl Producer {
    fn join(self) {
        match self {
            Producer::Drive(h) => drop(h.join()),
            Producer::File(h) => drop(h.join()),
        }
    }
}

/// A file's byte view through the Read stage (`m2ts://`): `prefix` (the bytes already read
/// past the head scan) goes out first, then the chunks, ending after `len` chunk bytes (the
/// file's real length, short of its zero-padded last sector).
pub(crate) struct ByteView {
    pub(crate) prefix: Vec<u8>,
    pub(crate) len: u64,
}

/// Where the producer thread hands its batches.
pub(crate) trait BatchOut: Send + 'static {
    /// The buffer for the next read; `None` ends the producer.
    fn buffer(&mut self, halt: &Halt) -> Option<Vec<u8>>;

    /// Take the filled buffer, waiting for room; `false` (the consumer is gone, or a Stop)
    /// ends the producer.
    fn batch(&mut self, halt: &Halt, buf: Vec<u8>) -> bool;

    /// The last call: the input ended (`Ok`), failed, or was stopped. None comes once the
    /// consumer is gone.
    fn end(self, halt: &Halt, end: std::io::Result<()>);
}

/// Start the producer over `reader`, as `walk` reads it, each batch going to `out`. `view` is a
/// file's byte view; without one the thread is a Drive holder.
pub(crate) fn spawn_producer<S: SectorSource + Send + 'static>(
    mut reader: S,
    mut walk: ExtentWalk,
    mut view: Option<ByteView>,
    halt: &Halt,
    out: impl BatchOut,
) -> Result<PrefetchShell> {
    #[cfg(test)]
    assert!(
        view.is_some() || crate::halt::DRIVE_HOLDER_TEST_LOCK.try_lock().is_err(),
        "a test that spawns a prefetcher (a Drive holder) must hold DRIVE_HOLDER_TEST_LOCK"
    );
    let holds_drive = view.is_none();
    let next = move |buf: &mut Vec<u8>| -> std::io::Result<bool> {
        let Some(view) = view.as_mut() else {
            return Ok(walk.next(&mut reader, buf)?);
        };
        if !view.prefix.is_empty() {
            *buf = std::mem::take(&mut view.prefix);
            return Ok(true);
        }
        // A byte view ends at the file's real length.
        if view.len == 0 || !walk.next(&mut reader, buf)? {
            return Ok(false);
        }
        buf.truncate(view.len.min(buf.len() as u64) as usize);
        view.len -= buf.len() as u64;
        Ok(true)
    };
    spawn_thread(holds_drive, halt, out, next)
}

/// The producer thread: `next` fills a buffer (`false`: the input ended) and `out` takes it.
pub(crate) fn spawn_thread(
    holds_drive: bool,
    halt: &Halt,
    mut out: impl BatchOut,
    mut next: impl FnMut(&mut Vec<u8>) -> std::io::Result<bool> + Send + 'static,
) -> Result<PrefetchShell> {
    let halt = halt.clone();
    let body = move || {
        // catch_unwind so a panic (decrypt source, read path, demuxer, events) isn't mistaken
        // for clean EOF, which would finalize a TRUNCATED mux as success. After one, only the
        // channel of `out` is used, so this is sound.
        let run = std::panic::AssertUnwindSafe(|| -> Option<std::io::Result<()>> {
            while !halt.is_cancelled() {
                let Some(mut buf) = out.buffer(&halt) else {
                    break;
                };
                match next(&mut buf) {
                    Ok(true) => {}
                    Ok(false) => return Some(Ok(())),
                    Err(e) => return Some(Err(e)),
                }
                if !out.batch(&halt, buf) {
                    break;
                }
            }
            halt.is_cancelled().then(|| Err(Error::Halted.into()))
        });
        let end = std::panic::catch_unwind(run)
            .unwrap_or_else(|_| Some(Err(Error::DemuxThreadPanicked.into())));
        if let Some(end) = end {
            out.end(&halt, end);
        }
    };
    let producer = match holds_drive {
        true => crate::halt::spawn_drive_holder("prefetch", body).map(Producer::Drive),
        false => std::thread::Builder::new()
            .name("freemkv-prefetch".into())
            .spawn(body)
            .map(Producer::File),
    }
    .map_err(|e| Error::IoError { source: e })?;
    Ok(PrefetchShell {
        producer: Some(producer),
    })
}

/// Hand `item` to the consumer, waiting on a full channel; `false` once the consumer is gone
/// or `halt` is cancelled (observed within a slice).
pub(crate) fn send_or_stop<T: Send>(halt: &Halt, tx: &Sender<T>, item: T) -> bool {
    matches!(
        halt.send_timeout(tx, item, Duration::MAX),
        Ok(SendOutcome::Sent)
    )
}

// A `PrefetchedSectorSource`'s channels: its pool of buffers goes round.
struct Channels {
    tx: Sender<Batch>,
    recycle_rx: Receiver<Vec<u8>>,
}

impl BatchOut for Channels {
    // Halt-aware: a cancel does not disconnect the channel. Disconnected: the consumer is gone.
    fn buffer(&mut self, halt: &Halt) -> Option<Vec<u8>> {
        match halt.recv_timeout(&self.recycle_rx, Duration::MAX) {
            Ok(Recv::Item(buf)) => Some(buf),
            _ => None,
        }
    }

    fn batch(&mut self, halt: &Halt, buf: Vec<u8>) -> bool {
        send_or_stop(halt, &self.tx, Ok(buf))
    }

    // The end of the input and a Stop send nothing: the channel closes.
    fn end(self, halt: &Halt, end: std::io::Result<()>) {
        if let Err(e) = end {
            send_or_stop(halt, &self.tx, Err(e));
        }
    }
}

impl PrefetchedSectorSource {
    /// Spawn the producer thread. `reader` must already be the fully
    /// composed read+decrypt stack — every byte the producer emits is
    /// what the consumer's demux will feed to its codec parsers.
    ///
    /// Reads come in whole units; a shorter extent tail is one read the decrypt stage judges.
    /// A non-whole-sector read surfaces [`Error::ExtentNotUnitAligned`] through the channel.
    ///
    /// [`Error::ExtentNotUnitAligned`]: crate::error::Error::ExtentNotUnitAligned
    ///
    /// `ctx.halt` stops the producer; a `BytesRead` event goes to `ctx.events` after every
    /// batch, from the producer thread.
    pub fn new<S>(
        reader: S,
        extents: Vec<crate::disc::Extent>,
        batch_sectors: u16,
        ctx: &Ctx,
    ) -> Result<Self>
    where
        S: SectorSource + Send + 'static,
    {
        Self::with_alignment(reader, extents, batch_sectors, SECTOR_ALIGNMENT, ctx)
    }

    /// [`Self::new`] reading in whole `unit_align`-sector units (1 for CSS/clear).
    pub(crate) fn with_alignment<S>(
        reader: S,
        extents: Vec<crate::disc::Extent>,
        batch_sectors: u16,
        unit_align: u16,
        ctx: &Ctx,
    ) -> Result<Self>
    where
        S: SectorSource + Send + 'static,
    {
        let policy = ReadPolicy::Image {
            batch: batch_sectors,
        };
        Self::spawn(reader, extents, policy, unit_align, ctx, None)
    }

    // The producer running the Read stage over `extents` under `policy` (an image's fixed
    // batches, or a live drive's adaptive, recovering reads), in `unit_align`-sector units.
    fn spawn<S>(
        reader: S,
        extents: Vec<crate::disc::Extent>,
        policy: ReadPolicy,
        unit_align: u16,
        ctx: &Ctx,
        view: Option<ByteView>,
    ) -> Result<Self>
    where
        S: SectorSource + Send + 'static,
    {
        let walk = ExtentWalk::new(extents, policy, unit_align, ctx)?;
        let total_sectors = walk.total_sectors();
        let unmapped = reader.unmapped_stream_files().to_vec();
        let (tx, rx) = bounded::<Batch>(PREFETCH_CHANNEL_DEPTH);
        // Room for every pool buffer and a byte view's prefix, so a recycle never blocks.
        let (recycle_tx, recycle_rx) = bounded::<Vec<u8>>(PREFETCH_CHANNEL_DEPTH + 2);
        // Seed the recycle pool so the producer has a buffer on the first
        // iteration; otherwise the first recycle_rx.recv() blocks forever.
        let batch_bytes = policy.batch() as usize * crate::consts::SECTOR_BYTES;
        for _ in 0..(PREFETCH_CHANNEL_DEPTH + 1) {
            let _ = recycle_tx.send(vec![0u8; batch_bytes]);
        }
        let out = Channels { tx, recycle_rx };
        Ok(Self {
            rx,
            recycle_tx,
            total_sectors,
            producer_failed: false,
            unmapped,
            halt: ctx.halt.clone(),
            shell: spawn_producer(reader, walk, view, &ctx.halt, out)?,
        })
    }

    /// Peel off the channels for zero-copy pipeline mode: the caller pulls buffers from the
    /// receiver and pushes drained ones back through the sender. The shell holds the producer
    /// thread: dropping it joins that thread.
    ///
    /// Drop both channel ends BEFORE the shell, or the join waits forever on a producer blocked
    /// on them. `let (rx, recycle, shell) = …` drops `shell` first at the end of a scope: end it
    /// with `drop((rx, recycle)); drop(shell);`.
    pub(crate) fn into_channels(self) -> (Receiver<Batch>, Sender<Vec<u8>>, PrefetchShell) {
        (self.rx, self.recycle_tx, self.shell)
    }
}

/// Returned from [`PrefetchedSectorSource::into_channels`]: owns the producer thread, which
/// its drop joins. Drop both channel ends first.
pub(crate) struct PrefetchShell {
    producer: Option<Producer>,
}

// Every test that spawns a producer holds this (the halt module's Drive-holder test lock).
#[cfg(test)]
pub(crate) fn holder_test_lock() -> std::sync::MutexGuard<'static, ()> {
    crate::halt::DRIVE_HOLDER_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner())
}

impl Drop for PrefetchShell {
    fn drop(&mut self) {
        if let Some(h) = self.producer.take() {
            h.join();
        }
    }
}

impl SectorSource for PrefetchedSectorSource {
    fn capacity_sectors(&self) -> u32 {
        self.total_sectors
    }

    fn unmapped_stream_files(&self) -> &[crate::sector::bus_removal::UnmappedStreamFile] {
        &self.unmapped
    }

    // The producer decides the next batch; "lba/count are advisory" (read_sectors below).
    fn random_access(&self) -> bool {
        false
    }

    fn read_sectors(
        &mut self,
        _lba: u32,
        _count: u16,
        buf: &mut [u8],
        _recovery: bool,
    ) -> Result<usize> {
        // The producer already decided the next batch: lba and count are advisory, and the caller
        // advances by the returned byte count.
        match self.rx.recv() {
            Ok(Ok(filled)) => {
                // Precondition: buf must hold the whole batch, else we'd
                // silently drop the tail and desync the stream. Production
                // uses `into_channels` directly, so this is a caller bug.
                if filled.len() > buf.len() {
                    // Recycle before erroring, or the pool loses one buffer per
                    // error; after PREFETCH_CHANNEL_DEPTH+1 errors it's exhausted
                    // and producer/consumer deadlock on recycle_rx/rx.recv().
                    let _ = self.recycle_tx.send(filled);
                    return Err(crate::error::Error::IoError {
                        source: std::io::Error::from(std::io::ErrorKind::InvalidInput),
                    });
                }
                let n = filled.len();
                buf[..n].copy_from_slice(&filled[..n]);
                // Recycle so the producer can re-fill: without it the seeded pool
                // drains after PREFETCH_CHANNEL_DEPTH+1 reads and both sides
                // deadlock on recycle_rx/rx.recv(), same as `into_channels`.
                let _ = self.recycle_tx.send(filled);
                Ok(n)
            }
            // Recover the producer's TYPED error, not a blanket `Error::IoError`:
            // that also matches `is_scsi_transport_failure`, so a wrapped MEDIUM
            // ERROR bad sector looked like a wedged bridge instead of skippable.
            Ok(Err(e)) => {
                // The producer `return`s after every error it sends, so
                // this is also the moment the source dies. Latch it: the
                // closed channel that follows must not read as EOF.
                self.producer_failed = true;
                Err(crate::error::Error::from(e))
            }
            // Channel closed. A stop first (L096, LP17): a halted producer returns
            // silently, and `Ok(0)` would read as a short, complete source.
            Err(_) if self.halt.is_cancelled() => Err(crate::error::Error::Halted),
            // Clean EOF only if the producer never signalled a failure: else a dead source would
            // read as a complete one.
            Err(_) if self.producer_failed => Err(crate::error::Error::SourceTerminated),
            Err(_) => Ok(0),
        }
    }
}

#[cfg(test)]
#[path = "prefetched_tests.rs"]
mod tests;
