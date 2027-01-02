//! The producer thread of a title read: `spawn_producer` walks the extent list in order, reads
//! and decrypts each batch and hands it to a `BatchOut`. The mux's passes it on to the demux
//! thread (`mux::demux_thread`), which `spawn_thread` starts too.

use crate::error::{Error, Result};
use crate::halt::{DriveHolder, Halt, SendOutcome};
use crate::sector::SectorSource;
use crate::sector::read_stage::ExtentWalk;
use crossbeam_channel::Sender;
use std::time::Duration;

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
        view.is_some() || DRIVE_HOLDER_TEST_LOCK.try_lock().is_err(),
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
    spawn_thread("prefetch", holds_drive, halt, out, next)
}

/// The thread `freemkv-<role>`: `next` fills a buffer (`false`: the input ended), `out` takes it.
pub(crate) fn spawn_thread(
    role: &'static str,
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
        true => crate::halt::spawn_drive_holder(role, body).map(Producer::Drive),
        false => std::thread::Builder::new()
            .name(format!("freemkv-{role}"))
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

/// Owns the producer thread, which its drop joins. Drop what the thread hands its batches to
/// first, or the join waits on a full channel.
pub struct PrefetchShell {
    producer: Option<Producer>,
}

#[cfg(test)]
static DRIVE_HOLDER_TEST_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

// Every test that spawns a producer holds this: they count the Drive holders of the process.
#[cfg(test)]
pub(crate) fn holder_test_lock() -> std::sync::MutexGuard<'static, ()> {
    DRIVE_HOLDER_TEST_LOCK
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

#[cfg(test)]
#[path = "prefetched_tests.rs"]
mod tests;
