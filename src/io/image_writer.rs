//! `write_image` — write an image-level source out as a sector image.
//!
//! This is the plain image writer: sectors in from any [`SectorSource`], bytes
//! out to a file, in order, once. It is what an `iso://` DESTINATION means when
//! the source is not a physical drive.
//!
//! Drive sources go through `freemkv_engine::copy` (the recovery path) instead; this function
//! is for everything else.

use crate::consts::SECTOR_BYTES;
use crate::ctx::Ctx;
use crate::error::{Error, Result};
use crate::event::Event;
use crate::io::block_sink::{BlockSink, Finish, IsoSink};
use crate::sector::SectorSource;
use std::path::Path;

/// Sectors per read/write batch, the batch every whole-disc read uses: `UnitAligned` sizes the
/// scratch it keeps for it. 3 MiB is large enough that per-call overhead disappears against a
/// file-backed source, and a whole number of 3-sector AACS units, so a stream file on LBA 0's
/// unit grid reads in place, with no unit read twice across a batch boundary.
const BATCH_SECTORS: u32 = crate::sector::read_stage::READ_BATCH_SECTORS;

/// Write `total_sectors` sectors from `reader` to `dest`.
///
/// Reads 1536-sector batches from LBA 0, writing each while the next is read; decrypts nothing.
/// Batches sit on LBA 0's unit grid, not each file's: wrap an AACS decrypting source, or it
/// fails the first misaligned batch ([`Error::DecryptFailed`]). Each written batch emits a
/// cumulative `BytesWritten`; a Stop or an output that stops answering keeps the file, any
/// other failure removes it.
///
/// # Errors
///
/// - [`Error::EmptyImage`] for zero sectors, [`Error::ShortImageRead`] for a short read
///   (never zero-filled), [`Error::Halted`] for a Stop.
/// - [`Error::IoError`], or whatever `read_sectors` or the flush returns.
pub fn write_image(
    reader: &mut dyn SectorSource,
    dest: &Path,
    total_sectors: u32,
    ctx: &Ctx,
) -> Result<u64> {
    write_image_with(
        reader,
        dest,
        total_sectors,
        ctx,
        crate::io::fsync::dir_checked,
    )
}

// `sync_dir` is a seam so tests can make the parent-directory fsync fail.
fn write_image_with(
    reader: &mut dyn SectorSource,
    dest: &Path,
    total_sectors: u32,
    ctx: &Ctx,
    sync_dir: fn(&Path) -> std::io::Result<()>,
) -> Result<u64> {
    if total_sectors == 0 {
        return Err(Error::EmptyImage);
    }
    let mut sink = IsoSink::create(dest)?;
    sink.set_halt(&ctx.halt);
    #[cfg(test)]
    let sink = sink.with_dir_sync(sync_dir);
    #[cfg(not(test))]
    let _ = sync_dir;
    let ours = sink.handle();
    let r = copy_out(reader, Box::new(sink), total_sectors, ctx);
    // A failed copy leaves no truncated image at the final name; a halt keeps its partial.
    match &r {
        // The output stopped answering: removing could hang too. The image is kept and may
        // be cut short.
        Err(e @ (Error::SyncTimeout | Error::SyncWorkerLost)) => {
            tracing::warn!(target: "freemkv::io", error = %e, "the output stopped answering; the image is kept and may be incomplete");
        }
        Err(e) if !matches!(e, Error::Halted) => remove_incomplete(dest, ours),
        _ => {}
    }
    r
}

// Remove a failed copy's image: only the regular file it wrote, through a symlink too.
fn remove_incomplete(dest: &Path, ours: Option<std::fs::File>) {
    use crate::io::artifact_lock::{file_identity, file_identity_of};
    let target = std::fs::canonicalize(dest).unwrap_or_else(|_| dest.to_path_buf());
    let regular = std::fs::symlink_metadata(&target).is_ok_and(|m| m.file_type().is_file());
    let id = ours.as_ref().and_then(|f| file_identity_of(f).ok());
    drop(ours);
    let removed = match regular && id.is_some() && file_identity(&target).ok() == id {
        true => std::fs::remove_file(&target).is_ok(),
        false => false,
    };
    if !removed {
        tracing::warn!(target: "freemkv::io", path = %dest.display(), "a failed copy's output was not removed");
    }
}

// Sectors `0..total_sectors` of `reader`, in order, into `sink`. A writer thread takes each
// batch while the next is read; the first failure in sector order is the one reported.
fn copy_out(
    reader: &mut dyn SectorSource,
    sink: Box<dyn BlockSink>,
    total_sectors: u32,
    ctx: &Ctx,
) -> Result<u64> {
    let total = u64::from(total_sectors) * SECTOR_BYTES as u64;
    let batch_bytes = BATCH_SECTORS as usize * SECTOR_BYTES;
    // Zero capacity: the reader runs one batch ahead of the writer, so two buffers suffice.
    let (to_writer, batches) = crossbeam_channel::bounded::<(u32, usize, Vec<u8>)>(0);
    let (recycle, recycled) = crossbeam_channel::bounded::<Vec<u8>>(BUFFERS);
    std::thread::scope(|scope| {
        let write = move || {
            let mut sink = sink;
            let mut written: u64 = 0;
            for (lba, len, buf) in batches {
                if let Err(e) = sink.write_at(u64::from(lba), &buf[..len]) {
                    return (sink, Err(e));
                }
                written += len as u64;
                ctx.emit(Event::BytesWritten {
                    bytes: written,
                    total,
                });
                let _ = recycle.send(buf);
            }
            (sink, Ok(()))
        };
        // A refused thread drops the sink here, so the caller can remove its empty image.
        let writer = spawn_writer(scope, write).map_err(|source| Error::IoError { source })?;
        let read = read_batches(
            reader,
            total_sectors,
            ctx,
            batch_bytes,
            &to_writer,
            &recycled,
        );
        drop(to_writer);
        let (sink, wrote) = match writer.join() {
            Ok(done) => done,
            Err(panic) => std::panic::resume_unwind(panic),
        };
        // A write failure comes from an earlier batch than any read failure behind it.
        match wrote.and(read) {
            Ok(()) => sink.finish(Finish::Complete),
            Err(e) => {
                let _ = sink.finish(Finish::Incomplete);
                Err(e)
            }
        }
    })
}

// Start the writer thread. `Scope::spawn` panics when the OS refuses a thread; this returns
// the error. A test can have it refused (thread-local seam).
fn spawn_writer<'scope, T: Send + 'scope>(
    scope: &'scope std::thread::Scope<'scope, '_>,
    run: impl FnOnce() -> T + Send + 'scope,
) -> std::io::Result<std::thread::ScopedJoinHandle<'scope, T>> {
    #[cfg(test)]
    if tests::REFUSE_THREAD.with(std::cell::Cell::take) {
        return Err(std::io::ErrorKind::WouldBlock.into());
    }
    std::thread::Builder::new()
        .name("freemkv-image-writer".into())
        .spawn_scoped(scope, run)
}

/// Batch buffers in flight: one being read, one being written.
const BUFFERS: usize = 2;

// Read every batch in order and hand it to the writer; `Ok` also when the writer stopped
// first (its own error is the one to report).
fn read_batches(
    reader: &mut dyn SectorSource,
    total_sectors: u32,
    ctx: &Ctx,
    batch_bytes: usize,
    to_writer: &crossbeam_channel::Sender<(u32, usize, Vec<u8>)>,
    recycled: &crossbeam_channel::Receiver<Vec<u8>>,
) -> Result<()> {
    let mut made = 0;
    let mut lba: u32 = 0;
    while lba < total_sectors {
        if ctx.halt.is_cancelled() {
            return Err(Error::Halted);
        }
        let mut buf = match recycled.try_recv() {
            Ok(buf) => buf,
            Err(_) if made < BUFFERS => {
                made += 1;
                vec![0u8; batch_bytes]
            }
            Err(_) => match recycled.recv() {
                Ok(buf) => buf,
                Err(_) => return Ok(()), // the writer stopped
            },
        };
        let count = BATCH_SECTORS.min(total_sectors - lba);
        let want = count as usize * SECTOR_BYTES;
        // `recovery = false`: a file-backed source ignores the flag, and a
        // retry loop over a local file would only re-read the same bytes.
        let got = reader.read_sectors(lba, count as u16, &mut buf[..want], false)?;
        if got != want {
            return Err(Error::ShortImageRead {
                lba,
                expected: want as u32,
                got: got as u32,
            });
        }
        if to_writer.send((lba, want, buf)).is_err() {
            return Ok(()); // the writer stopped
        }
        lba += count;
    }
    Ok(())
}

#[cfg(test)]
#[path = "image_writer_tests.rs"]
mod tests;
