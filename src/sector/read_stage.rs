//! The Read stage (pipeline design §2.2, slice 6): walks a title's extents over a
//! (decrypting) sector source and yields chunks, under one [`ReadPolicy`]. The prefetch
//! producer runs it for every sector input — a live drive and an image alike — so there is
//! one read loop and one demux behind it.
//!
//! The policy is the transport's (X-1). `Image` reads fixed batches and stops on the first
//! error. `Recover` (whole-disc copies) retries a bounded number of times, narrows to single
//! units, then zero-fills and counts what stays unread. `Live` shrinks its batch on a failing
//! zone, regrows it after a clean streak, gives a unit that still fails one full ECC recovery
//! read, then zero-fills and counts it (`skip_errors`) or fails the read.

use crate::consts::SECTOR_BYTES;
use crate::ctx::Ctx;
use crate::disc::Extent;
use crate::drive::extract_scsi_context;
use crate::error::{Error, Result};
use crate::event::{BatchSizeReason, Event};
use crate::sector::SectorSource;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

// Ramp back to the preferred batch size after this many clean sectors (100
// MiB = 51,200 sectors) — long enough that noisy zones can't trigger a
// premature probe, short enough an isolated failure doesn't lock size 1.
const PROBE_THRESHOLD_SECTORS: u32 = (100 * 1024 * 1024 / SECTOR_BYTES) as u32;

/// How the Read stage reads a source (the transport's policy, X-1).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReadPolicy {
    /// An image or file: `batch`-sector reads in whole decrypt units (an extent tail shorter
    /// than one unit is one read); any read error ends the run.
    Image { batch: u16 },
    /// Bounded retry and unit recovery, with unreadable bytes zero-filled and counted.
    Recover { batch: u16 },
    /// A live drive: adaptive batches from `batch` down, one ECC recovery read for a unit
    /// that still fails, then a zero-filled, counted unit (`skip_errors`) or a `DiscRead`.
    /// A lost drive keeps its own error. The rest of an extent proven to lie past the disc's
    /// end is skipped and counted at once.
    Live { batch: u16, skip_errors: bool },
}

impl ReadPolicy {
    /// The preferred read batch, in sectors.
    pub fn batch(&self) -> u16 {
        match *self {
            ReadPolicy::Image { batch }
            | ReadPolicy::Recover { batch }
            | ReadPolicy::Live { batch, .. } => batch,
        }
    }
}

/// Read loss the stage counted (skip events and zero-filled bytes), shared with the PES
/// stream that reports it as `errors()` / `lost_bytes()`.
#[derive(Debug, Default)]
pub struct ReadLoss {
    skips: AtomicU64,
    bytes: AtomicU64,
}

impl ReadLoss {
    /// Read errors skipped past.
    pub fn skips(&self) -> u64 {
        self.skips.load(Ordering::Relaxed)
    }

    /// Bytes zero-filled in their place.
    pub fn bytes(&self) -> u64 {
        self.bytes.load(Ordering::Relaxed)
    }

    fn add(&self, bytes: u64) {
        self.skips.fetch_add(1, Ordering::Relaxed);
        self.bytes.fetch_add(bytes, Ordering::Relaxed);
    }
}

/// Halve a batch size, keeping 3-sector alignment when >= 6
/// (3-sector alignment = one AACS unit). At sizes < 6 we descend
/// through 3 → 1 without intermediate unaligned sizes.
fn halve_batch_size(size: u16) -> u16 {
    let h = (size / 2).max(1);
    if h >= 6 { h - (h % 3) } else { h }
}

/// Double a batch size toward a preferred max, keeping 3-sector alignment
/// when the result is >= 6.
fn double_batch_size(size: u16, preferred: u16) -> u16 {
    let d = size.saturating_mul(2).min(preferred);
    if d >= 6 { d - (d % 3) } else { d }
}

/// Adaptive batch sizer. Shrinks on read failure, grows after a sustained
/// clean streak. Amortizes the cost of entering a bad zone — descent happens
/// once, not once per bad sector.
#[derive(Debug)]
struct AdaptiveBatch {
    preferred: u16,
    current: u16,
    streak_sectors: u32,
}

impl AdaptiveBatch {
    fn new(preferred: u16) -> Self {
        Self {
            preferred,
            current: preferred,
            streak_sectors: 0,
        }
    }

    fn current(&self) -> u16 {
        self.current
    }

    /// Record a successful read of `sectors`. Returns an event if the
    /// sizer probed up to a larger batch size.
    fn on_success(&mut self, sectors: u16) -> Option<Event<'static>> {
        self.streak_sectors = self.streak_sectors.saturating_add(sectors as u32);
        if self.current < self.preferred && self.streak_sectors >= PROBE_THRESHOLD_SECTORS {
            let new_size = double_batch_size(self.current, self.preferred);
            if new_size != self.current {
                self.current = new_size;
                self.streak_sectors = 0;
                return Some(Event::BatchSizeChanged {
                    new_size,
                    reason: BatchSizeReason::Probed,
                });
            }
        }
        None
    }

    /// Record a read failure. Returns an event if the sizer shrank.
    /// Does nothing at size 1 (caller handles skip/error).
    fn on_failure(&mut self) -> Option<Event<'static>> {
        self.streak_sectors = 0;
        if self.current <= 1 {
            return None;
        }
        let new_size = halve_batch_size(self.current);
        self.current = new_size;
        Some(Event::BatchSizeChanged {
            new_size,
            reason: BatchSizeReason::Shrunk,
        })
    }
}

// A stop for want of a key, never a skippable sector: E7022 (an AACS title), E7032 (an image
// or folder, AACS or CSS), E7023 (a CSS title), E7027 (a CSS disc).
fn is_key_stop(e: &Error) -> bool {
    matches!(
        e,
        Error::NoDiscKey { .. }
            | Error::WholeDiscKeyMissing
            | Error::CssKeyMissing
            | Error::CssNoDiscKey
    )
}

// Sectors skipped in a row as past the disc's end before that is put to the proof.
const PAST_END_SECTORS: u32 = 2 * ECC_BLOCK_SECTORS as u32;
// The volume recognition sequence starts here on every UDF or ISO 9660 disc.
const VRS_LBA: u32 = 16;

// The drive's answer for an address past the end of the disc (SPC-4: ILLEGAL REQUEST, LOGICAL
// BLOCK ADDRESS OUT OF RANGE). A bad drive may give it for a good sector.
fn lba_out_of_range(e: &Error) -> bool {
    e.scsi_sense()
        .is_some_and(|s| s.is_illegal_request() && s.asc == 0x21 && s.ascq == 0)
}

// Live: a read the decrypt stage refused, read again in smaller parts up to its end. The drive
// reads well, so the adaptive batch keeps its size.
#[derive(Clone, Copy)]
struct Narrow {
    extent: usize,
    end: u32,
    batch: u16,
}

/// One title's extent walk under a [`ReadPolicy`]: each [`next`](Self::next) fills a buffer
/// with the next chunk (today's read batch for the source kind).
pub struct ExtentWalk {
    extents: Vec<Extent>,
    idx: usize,
    offset: u32,
    unit_align: u32,
    policy: ReadPolicy,
    adaptive: AdaptiveBatch,
    bytes_read: u64,
    bytes_total: u64,
    loss: Arc<ReadLoss>,
    // Each warned once per walk: a decrypt refusal, a source cut short of a file, and a drive
    // that locked its scrambled sectors again.
    refused: bool,
    short_warned: bool,
    css_locked_warned: bool,
    ctx: Ctx,
    // Live: sectors skipped in a row as past the disc's end.
    beyond: u32,
    // Live: the last unit that read whole, as (unit base, lba, sectors).
    last_good: Option<(u32, u32, u16)>,
    // Live: the extent whose rest is proven missing and counted: zeros, no reads.
    absent: Option<usize>,
    narrow: Option<Narrow>,
    // The zero-filled parts of the last `Recover` chunk: (offset in it, bytes).
    holes: Vec<(u64, u64)>,
    // Recover: sectors lost in a row to an image's I/O errors.
    pub(crate) host_lost: u32,
}

impl ExtentWalk {
    /// Walk `extents` in `unit_align`-sector decrypt units (3 for AACS, 1 for CSS/clear).
    /// A zero batch or alignment is refused (it would never advance).
    pub fn new(
        extents: Vec<Extent>,
        policy: ReadPolicy,
        unit_align: u16,
        ctx: &Ctx,
    ) -> Result<Self> {
        if policy.batch() == 0 {
            return Err(Error::MuxBatchSectorsZero);
        }
        if unit_align == 0 {
            return Err(Error::IoError {
                source: std::io::Error::from(std::io::ErrorKind::InvalidInput),
            });
        }
        // Extents come from untrusted nav/MPLS/UDF data: sum in u64.
        let bytes_total = extents
            .iter()
            .map(|e| e.sector_count as u64 * crate::consts::SECTOR_BYTES_U64)
            .sum();
        Ok(ExtentWalk {
            extents,
            idx: 0,
            offset: 0,
            unit_align: unit_align as u32,
            policy,
            adaptive: AdaptiveBatch::new(policy.batch()),
            bytes_read: 0,
            bytes_total,
            loss: Arc::default(),
            refused: false,
            short_warned: false,
            css_locked_warned: false,
            ctx: ctx.clone(),
            beyond: 0,
            last_good: None,
            absent: None,
            narrow: None,
            holes: Vec::new(),
            host_lost: 0,
        })
    }

    /// The loss this walk counts, for the stream that reports it.
    pub fn loss(&self) -> Arc<ReadLoss> {
        self.loss.clone()
    }

    /// Zero-filled bytes among the first `end` of the last [`ReadPolicy::Recover`] chunk.
    pub(crate) fn lost_before(&self, end: u64) -> u64 {
        let cut = |&(at, n): &(u64, u64)| at.saturating_add(n).min(end).saturating_sub(at);
        self.holes.iter().map(cut).sum()
    }

    /// Total sectors across the extents (advisory; clamped to `u32`).
    pub fn total_sectors(&self) -> u32 {
        self.extents
            .iter()
            .map(|e| e.sector_count as u64)
            .sum::<u64>()
            .min(u32::MAX as u64) as u32
    }

    // The next extent with sectors left, as `(start, sectors, remaining)`; `None` at the end.
    // Iterative, not recursive: a malformed disc can declare thousands of empty extents.
    fn current(&mut self) -> Option<(u32, u32, u32)> {
        loop {
            let ext = self.extents.get(self.idx)?;
            let remaining = ext.sector_count.saturating_sub(self.offset);
            if remaining > 0 {
                return Some((ext.start_lba, ext.sector_count, remaining));
            }
            self.idx += 1;
            self.offset = 0;
        }
    }

    fn advance(&mut self, sectors: u32, ext_sectors: u32) {
        self.offset = self.offset.saturating_add(sectors);
        if self.offset >= ext_sectors {
            self.idx += 1;
            self.offset = 0;
        }
    }

    /// Fill `buf` with the next chunk. `Ok(false)` once every extent is read. A Stop is
    /// `Err(Halted)`, never a skipped sector.
    pub fn next(&mut self, reader: &mut dyn SectorSource, buf: &mut Vec<u8>) -> Result<bool> {
        let Some((start, ext_sectors, remaining)) = self.current() else {
            return Ok(false);
        };
        // AACS aligned units anchor at this extent's start LBA, not absolute disc LBA 0.
        // No-op for CSS / clear sources.
        reader.set_unit_base(start);
        // `start + offset` derives from untrusted extent data: saturate.
        let lba = start.saturating_add(self.offset);
        match self.policy {
            ReadPolicy::Image { batch } => {
                self.next_image(reader, buf, lba, remaining, ext_sectors, batch)
            }
            ReadPolicy::Recover { batch } => {
                self.ctx.halt.check()?;
                // Whole decrypt units per read, so the next one starts on the unit grid.
                let cap = u32::from(batch).min(READ_BATCH_SECTORS);
                let cap = (cap - cap % self.unit_align).max(self.unit_align);
                let sectors = whole_unit_batch(remaining).min(cap);
                let bytes = sectors as usize * SECTOR_BYTES;
                buf.resize(bytes, 0);
                let mut undecryptable = false;
                let mut holes = Vec::new();
                let mut host = None;
                let lost = read_batch_noting(
                    reader,
                    lba,
                    sectors,
                    buf,
                    &mut undecryptable,
                    &mut holes,
                    &mut host,
                )?;
                // One bad range costs itself; this much of them is a source that is gone.
                match host {
                    Some(e) if lost == bytes as u64 => {
                        self.host_lost = self.host_lost.saturating_add(sectors);
                        if self.host_lost >= GONE_SECTORS {
                            return Err(e);
                        }
                    }
                    _ => self.host_lost = 0,
                }
                self.holes.clear();
                let offset = |at: u32| u64::from(at.saturating_sub(lba)) * SECTOR_BYTES as u64;
                self.holes
                    .extend(holes.iter().map(|&(at, n)| (offset(at), n)));
                if undecryptable && !self.refused {
                    self.refused = true;
                    tracing::warn!(target: "freemkv::decrypt", lba, count = sectors, "no held key opens part of this read; each unit that stays closed is zero-filled");
                }
                if lost > 0 {
                    for &(at, bytes) in &holes {
                        self.skip(at, bytes);
                    }
                    let end = u64::from(lba) + u64::from(sectors);
                    let cap = reader.capacity_sectors();
                    if cap != 0 && end > u64::from(cap) && !self.short_warned {
                        self.short_warned = true;
                        tracing::warn!(target: "freemkv::io", lba, capacity = cap, "the source ends before this file does; the missing part is zero-filled, not read damage");
                    }
                }
                self.read_progress(bytes.saturating_sub(lost as usize));
                self.advance(sectors, ext_sectors);
                Ok(true)
            }
            ReadPolicy::Live { skip_errors, .. } => {
                self.next_live(reader, buf, lba, remaining, ext_sectors, skip_errors)
            }
        }
    }

    fn read_progress(&mut self, got: usize) {
        self.bytes_read = self.bytes_read.saturating_add(got as u64);
        self.ctx.emit(Event::BytesRead {
            bytes: self.bytes_read,
            total: self.bytes_total,
        });
    }

    fn next_image(
        &mut self,
        reader: &mut dyn SectorSource,
        buf: &mut Vec<u8>,
        lba: u32,
        remaining: u32,
        ext_sectors: u32,
        batch: u16,
    ) -> Result<bool> {
        self.ctx.halt.check()?;
        let align = self.unit_align;
        let mut sectors = remaining.min(batch as u32);
        // Trim to whole units; a window landing on a sub-unit boundary reads one unit. An
        // extent tail below one unit is read as is: the decrypt stage passes it when clear
        // and refuses it when it is the head of an encrypted unit.
        sectors = if remaining < align {
            remaining
        } else if sectors >= align {
            sectors - sectors % align
        } else {
            align
        };
        let bytes = sectors as usize * SECTOR_BYTES;
        buf.resize(bytes, 0);
        let n = reader.read_sectors(lba, sectors as u16, &mut buf[..bytes], false)?;
        // A short read must not desync the stream: advance by sectors actually read, and
        // reject a non-whole-sector count.
        if n % SECTOR_BYTES != 0 {
            return Err(Error::ExtentNotUnitAligned);
        }
        let read = (n / SECTOR_BYTES) as u32;
        // A zero-byte read with extents left is not EOF and would spin forever.
        if read == 0 {
            return Err(Error::SourceTerminated);
        }
        buf.truncate(n);
        self.read_progress(n);
        self.advance(read, ext_sectors);
        Ok(true)
    }

    // A failed read that Stop caused: the reader reports Halted, or the token fired.
    fn stopped(&self, e: &Error) -> bool {
        matches!(e, Error::Halted) || self.ctx.halt.is_cancelled()
    }

    // The read error to report for a unit that failed at `lba`.
    fn disc_read(lba: u32, e: Option<&Error>) -> Error {
        let (status, sense) = e.map(extract_scsi_context).unwrap_or((0, None));
        Error::DiscRead {
            sector: lba as u64,
            status: Some(status),
            sense,
        }
    }

    // A read failure Live may not skip or retry past (`Err`): Stop, the key set's loud
    // stop, a wedged transport, a dead source, or an image that ends before the read.
    // `Ok` hands a soft failure back.
    fn soft(&self, lba: u32, e: Error) -> std::result::Result<Error, Error> {
        if is_key_stop(&e) || matches!(e, Error::ImageEndsBeforeRead { .. }) {
            return Err(e);
        }
        if self.stopped(&e) {
            return Err(Error::Halted);
        }
        // A transport failure (a crashed bridge, an unplugged drive) is not a bad sector: every
        // later read fails too. It keeps its own error.
        if e.is_scsi_transport_failure() {
            tracing::warn!(target: "freemkv::io", lba, error = ?e, "the drive is gone; the read stops");
            return Err(match e {
                // A bare OS error loses its code on the way out and reads as a failed write.
                Error::IoError { .. } => Error::ScsiError {
                    opcode: crate::scsi::SCSI_READ_10,
                    status: crate::scsi::SCSI_STATUS_TRANSPORT_FAILURE,
                    sense: None,
                },
                e => e,
            });
        }
        // The read SOURCE is gone, not bad media: skipping would zero-fill the rest.
        if e.is_source_terminated() {
            return Err(Error::SourceTerminated);
        }
        Ok(e)
    }

    // Commit a read of `got` of `bytes`: a short read is a `DiscRead`, or zero-filled and
    // counted under `skip_errors` (never a silent hole).
    fn commit(
        &mut self,
        buf: &mut [u8],
        lba: u32,
        got: usize,
        bytes: usize,
        skip_errors: bool,
    ) -> Result<()> {
        if got < bytes {
            if !skip_errors {
                return Err(Error::DiscRead {
                    sector: lba as u64,
                    status: None,
                    sense: None,
                });
            }
            // Clear the tail the source did not write: it holds stale bytes from a
            // previous batch, which would mux as plausible garbage.
            buf[got..bytes].fill(0);
            self.skip(lba, (bytes - got) as u64);
        }
        // Only the bytes the source delivered count as read; the zero-filled tail is loss.
        self.read_progress(got);
        Ok(())
    }

    fn skip(&mut self, lba: u32, bytes: u64) {
        self.loss.add(bytes);
        self.ctx.stats.add_skip(bytes);
        self.ctx.emit(Event::SectorSkipped { lba: lba as u64 });
    }

    fn next_live(
        &mut self,
        reader: &mut dyn SectorSource,
        buf: &mut Vec<u8>,
        lba: u32,
        remaining: u32,
        ext_sectors: u32,
        skip_errors: bool,
    ) -> Result<bool> {
        let align = self.unit_align;
        if self.absent == Some(self.idx) {
            self.ctx.halt.check()?;
            let n = remaining.min(u32::from(self.adaptive.preferred).max(1));
            buf.clear();
            buf.resize(n as usize * SECTOR_BYTES, 0);
            self.advance(n, ext_sectors);
            return Ok(true);
        }
        let start = self.extents.get(self.idx).map_or(lba, |e| e.start_lba);
        // Shrink on failure, grow on success; one attempt per size, no retry loops. Stop
        // is checked every iteration: a bad zone can spend minutes here.
        loop {
            if self.ctx.halt.is_cancelled() {
                return Err(Error::Halted);
            }
            // Every read buffer starts on a real on-disc unit boundary: AACS decrypts whole
            // units keyed off the buffer's first bytes.
            self.narrow = self
                .narrow
                .filter(|n| n.extent == self.idx && self.offset < n.end);
            let current = self.adaptive.current();
            let cap = self.narrow.map_or(current, |n| n.batch.min(current));
            let want = remaining.min(u32::from(cap));
            let sectors: u16 = if align <= 1 {
                want as u16
            } else if remaining < align {
                remaining as u16
            } else if want < align {
                align as u16
            } else {
                (want - want % align) as u16
            };
            let bytes = sectors as usize * SECTOR_BYTES;
            buf.resize(bytes, 0);
            let res = reader.read_sectors(lba, sectors, &mut buf[..bytes], false);
            match res {
                Ok(got) => {
                    debug_assert!(got <= bytes, "read_sectors over-reported byte count");
                    if let Some(ev) = self.adaptive.on_success(sectors) {
                        self.ctx.emit(ev);
                    }
                    self.beyond = 0;
                    if got >= bytes {
                        self.last_good = Some((start, lba, sectors.min(align as u16)));
                    }
                    if let Some(n) = self.narrow.as_mut() {
                        n.batch = n.batch.saturating_mul(2);
                    }
                    self.commit(buf, lba, got.min(bytes), bytes, skip_errors)?;
                    self.advance(sectors as u32, ext_sectors);
                    return Ok(true);
                }
                Err(e) => {
                    let e = self.soft(lba, e)?;
                    if !self.css_locked_warned && e.scsi_sense().is_some_and(|s| s.is_css_locked())
                    {
                        self.css_locked_warned = true;
                        tracing::warn!(target: "freemkv::css", lba, "the drive refuses to read scrambled sectors (05/6F/03), as after a reset; they are counted as lost, not disc damage: open the disc again");
                    }
                    let past = lba_out_of_range(&e);
                    if !past {
                        self.beyond = 0;
                    }
                    if !matches!(e, Error::DecryptFailed) {
                        self.adaptive.streak_sectors = 0;
                    }
                    if matches!(e, Error::DecryptFailed) && !self.refused {
                        self.refused = true;
                        tracing::warn!(target: "freemkv::decrypt", lba, sectors, "no held key opens part of this read; the drive read it");
                    }
                    if (sectors as u32) > align {
                        if matches!(e, Error::DecryptFailed) {
                            let end = self.offset.saturating_add(u32::from(sectors));
                            self.narrow = Some(Narrow {
                                extent: self.idx,
                                end: self.narrow.map_or(end, |n| n.end.max(end)),
                                batch: halve_batch_size(sectors),
                            });
                            continue;
                        }
                        // Shrink until the request itself is smaller, then retry at this LBA.
                        let mut shrunk = None;
                        while let Some(ev) = self.adaptive.on_failure() {
                            shrunk = Some(ev);
                            if self.adaptive.current() < sectors {
                                break;
                            }
                        }
                        if let Some(ev) = shrunk {
                            self.ctx.emit(ev);
                        }
                        continue;
                    }
                    // The drive read it: a recovery read would return the same bytes.
                    if matches!(e, Error::DecryptFailed) {
                        if !skip_errors {
                            return Err(e);
                        }
                        buf[..bytes].fill(0);
                        self.skip(lba, bytes as u64);
                        self.advance(sectors as u32, ext_sectors);
                        return Ok(true);
                    }
                    // Bottomed out with no later pass to recover: one full ECC recovery
                    // read (~60 s) before skip/fail — a single bounded read, never a loop.
                    tracing::debug!(
                        target: "mux",
                        "last-chance recovery read at LBA {lba} ({sectors} sectors, 60s ECC)"
                    );
                    let rec = reader.read_sectors(lba, sectors, &mut buf[..bytes], true);
                    match rec {
                        Ok(got) => {
                            debug_assert!(got <= bytes, "recovery read over-reported byte count");
                            if let Some(ev) = self.adaptive.on_success(sectors) {
                                self.ctx.emit(ev);
                            }
                            self.beyond = 0;
                            if got >= bytes {
                                self.last_good = Some((start, lba, sectors.min(align as u16)));
                            }
                            self.commit(buf, lba, got.min(bytes), bytes, skip_errors)?;
                            self.advance(sectors as u32, ext_sectors);
                            return Ok(true);
                        }
                        Err(rec) => {
                            let rec = self.soft(lba, rec)?;
                            if !skip_errors {
                                return Err(match rec {
                                    Error::DecryptFailed => rec,
                                    rec => Self::disc_read(lba, Some(&rec)),
                                });
                            }
                            // Skip the WHOLE failed unit: advancing by the full unit keeps
                            // the cursor AACS-aligned.
                            buf[..bytes].fill(0);
                            self.skip(lba, bytes as u64);
                            let next = self.offset.saturating_add(sectors as u32);
                            self.advance(sectors as u32, ext_sectors);
                            if !(past && lba_out_of_range(&rec)) {
                                self.beyond = 0;
                                return Ok(true);
                            }
                            self.beyond = self.beyond.saturating_add(sectors as u32);
                            if self.beyond < PAST_END_SECTORS || next >= ext_sectors {
                                return Ok(true);
                            }
                            if !self.past_end(reader, start, next, ext_sectors)? {
                                self.beyond = 0;
                                return Ok(true);
                            }
                            // `beyond` is kept: a later extent out there is proven at once.
                            let left = ext_sectors - next;
                            let at = start.saturating_add(next);
                            tracing::warn!(target: "freemkv::io", lba = at, sectors = left, "the disc ends before this extent does; the rest of it is skipped");
                            self.skip(at, u64::from(left) * crate::consts::SECTOR_BYTES_U64);
                            // Later extents keep their place in the feed: a clip is known by
                            // its bytes there.
                            if self.extents[self.idx + 1..]
                                .iter()
                                .all(|e| e.sector_count == 0)
                            {
                                self.advance(left, ext_sectors);
                            } else {
                                self.absent = Some(self.idx);
                            }
                            return Ok(true);
                        }
                    }
                }
            }
        }
    }

    // Whether the disc ends before `from` sectors into the extent at `start`: units at doubling
    // distances up to its last all answer so, while a sector that did read still reads. Any
    // other answer is no proof. `next` sets the unit base again.
    fn past_end(
        &self,
        reader: &mut dyn SectorSource,
        start: u32,
        from: u32,
        ext_sectors: u32,
    ) -> Result<bool> {
        // A probe delivers nothing: what it blanks is counted when the walk reads it.
        let _probe = super::deferred::hold();
        let align = self.unit_align;
        let mut unit = vec![0u8; align as usize * SECTOR_BYTES];
        let last = (ext_sectors - 1) / align * align;
        let (mut at, mut step) = (from, align);
        // An address past `u32` is no sector at all.
        while let Some(lba) = start.checked_add(at) {
            self.ctx.halt.check()?;
            let n = align.min(ext_sectors - at);
            let dst = &mut unit[..n as usize * SECTOR_BYTES];
            match reader.read_sectors(lba, n as u16, dst, false) {
                Err(e) if lba_out_of_range(&e) => {}
                Err(e) if self.stopped(&e) => return Err(Error::Halted),
                _ => return Ok(false),
            }
            if at >= last {
                break;
            }
            at = at.saturating_add(step).min(last);
            step = step.saturating_mul(2);
        }
        self.ctx.halt.check()?;
        let (base, lba, n) = self.last_good.unwrap_or((VRS_LBA, VRS_LBA, 1));
        reader.set_unit_base(base);
        // Past the drive's cache, which may still hold what it read last.
        let dst = &mut unit[..usize::from(n) * SECTOR_BYTES];
        match reader.read_sectors_fua(lba, n, dst, false, true) {
            Ok(got) => Ok(got > 0),
            // The drive read it.
            Err(Error::DecryptFailed) => Ok(true),
            Err(e) if self.stopped(&e) => Err(Error::Halted),
            Err(_) => Ok(false),
        }
    }
}

#[cfg(test)]
#[path = "read_stage_tests.rs"]
mod live_tests;

/// Content reads are issued in multiples of the AACS aligned unit (3 sectors) so the
/// decrypt step always sees whole units.
pub(crate) const AACS_UNIT_SECTORS: u32 = crate::aacs::content::ALIGNED_UNIT_SECTORS;
/// Read batch in sectors for content streaming and whole-disc copies (a throughput knob,
/// not a correctness one). A multiple of 3 so AACS units stay whole.
pub(crate) const READ_BATCH_SECTORS: u32 = 1536; // 3 MiB, multiple of 3
/// Retries of a failed read of at most one AACS unit before it is a recorded hole.
pub(crate) const READ_RETRIES: u32 = 3;
/// Failed unit reads (one attempt each) per batch after which the rest is zero-filled unread.
pub(crate) const MAX_FAILED_UNIT_READS: u32 = 4;
// Sectors in a row (64 MiB) an image may lose to I/O errors before its disk counts as gone.
const GONE_SECTORS: u32 = if cfg!(test) { 3072 } else { 32_768 };
/// Drive error granularity: a BD ECC cluster (32 sectors), also a whole number of DVD
/// ECC blocks (16). After a bad unit, reading resumes past this boundary.
pub(crate) const ECC_BLOCK_SECTORS: u64 = 32;

// Sizes the next FILE-ANCHORED content read in whole AACS units, capped at READ_BATCH_SECTORS,
// rounded DOWN to 3-sector units unless it's the extent's final tail.
pub(crate) fn whole_unit_batch(remaining: u32) -> u32 {
    let mut batch = remaining.min(READ_BATCH_SECTORS);
    if batch >= AACS_UNIT_SECTORS && batch < remaining {
        batch -= batch % AACS_UNIT_SECTORS;
    }
    batch
}

// Test wrapper of `read_batch_noting`, without the flag.
#[cfg(test)]
pub(crate) fn read_batch_narrowed<S: SectorSource + ?Sized>(
    dec: &mut S,
    lba: u32,
    count: u32,
    buf: &mut [u8],
) -> Result<u64> {
    read_batch_noting(dec, lba, count, buf, &mut false, &mut Vec::new(), &mut None)
}

// Note a zero-filled hole, joined to the one before it when they touch.
fn note_hole(holes: &mut Vec<(u32, u64)>, lba: u32, bytes: u64) {
    match holes.last_mut() {
        Some((at, n)) if u64::from(*at) + *n / SECTOR_BYTES as u64 == u64::from(lba) => *n += bytes,
        _ => holes.push((lba, bytes)),
    }
}

// Reads a batch; returns the zero-filled bytes and notes where (`holes`). Up to one unit:
// `READ_RETRIES` retries. Larger: one retry, then unit by unit; a media-bad unit also skips the
// rest of its ECC block. Sets `undecryptable` when the decrypt, not the drive, refused the batch.
fn read_batch_noting<S: SectorSource + ?Sized>(
    dec: &mut S,
    lba: u32,
    count: u32,
    buf: &mut [u8],
    undecryptable: &mut bool,
    holes: &mut Vec<(u32, u64)>,
    host: &mut Option<Error>,
) -> Result<u64> {
    if count > 0 && lba.checked_add(count - 1).is_none() {
        buf.fill(0);
        note_hole(holes, lba, buf.len() as u64);
        return Ok(buf.len() as u64);
    }
    if count <= AACS_UNIT_SECTORS {
        match read_tries(dec, lba, count, buf, READ_RETRIES, host)? {
            Tried::Good => return Ok(0),
            Tried::Undecryptable => *undecryptable = true,
            Tried::Media => {}
        }
        buf.fill(0);
        note_hole(holes, lba, buf.len() as u64);
        return Ok(buf.len() as u64);
    }
    match read_tries(dec, lba, count, buf, 1, host)? {
        Tried::Good => return Ok(0),
        Tried::Undecryptable => *undecryptable = true,
        Tried::Media => {}
    }
    let mut lost = 0u64;
    let mut off = 0u32;
    let mut failed = 0u32;
    while off < count {
        let n = AACS_UNIT_SECTORS.min(count - off);
        let unit = &mut buf[off as usize * SECTOR_BYTES..(off + n) as usize * SECTOR_BYTES];
        let tried = read_tries(dec, lba + off, n, unit, 0, host)?;
        if tried == Tried::Good {
            off += n;
            continue;
        }
        failed += 1;
        if tried == Tried::Undecryptable {
            unit.fill(0);
            lost += unit.len() as u64;
            note_hole(holes, lba + off, unit.len() as u64);
            off += n;
            if failed >= MAX_FAILED_UNIT_READS {
                buf[off as usize * SECTOR_BYTES..count as usize * SECTOR_BYTES].fill(0);
                let rest = u64::from(count - off) * SECTOR_BYTES as u64;
                if rest > 0 {
                    note_hole(holes, lba + off, rest);
                }
                lost += rest;
                off = count;
            }
            continue;
        }
        // End of the ECC block holding the unit's last sector (a straddled boundary skips
        // the later block), rounded up to a unit start; the rest when over budget.
        let end = u64::from(lba) + u64::from(off + n);
        let gap = (end.div_ceil(ECC_BLOCK_SECTORS) * ECC_BLOCK_SECTORS - end) as u32;
        let next = if failed >= MAX_FAILED_UNIT_READS {
            count
        } else {
            (off + n + gap.div_ceil(AACS_UNIT_SECTORS) * AACS_UNIT_SECTORS).min(count)
        };
        let hole = &mut buf[off as usize * SECTOR_BYTES..next as usize * SECTOR_BYTES];
        hole.fill(0);
        lost += hole.len() as u64;
        note_hole(holes, lba + off, hole.len() as u64);
        off = next;
    }
    Ok(lost)
}

// Test wrapper of `read_tries`: `false` is a hole.
#[cfg(test)]
pub(crate) fn read_batch<S: SectorSource + ?Sized>(
    dec: &mut S,
    lba: u32,
    count: u32,
    buf: &mut [u8],
) -> Result<bool> {
    Ok(read_tries(dec, lba, count, buf, READ_RETRIES, &mut None)? == Tried::Good)
}

#[derive(PartialEq)]
pub(crate) enum Tried {
    Good,
    // Media/read failure: the drive lost the whole ECC block.
    Media,
    // Read fine but the unit cannot be decrypted; the next unit may still be fine.
    Undecryptable,
}

// One read with up to `retries` retries; a short read retries, an undecryptable one does
// not. `Err` = a Stop, a key-set stop, a dead bus or a dead source. `host`: an image's last I/O
// error.
pub(crate) fn read_tries<S: SectorSource + ?Sized>(
    dec: &mut S,
    lba: u32,
    count: u32,
    buf: &mut [u8],
    retries: u32,
    host: &mut Option<Error>,
) -> Result<Tried> {
    let mut attempt = 0;
    loop {
        let last = attempt >= retries;
        match dec.read_sectors(lba, count as u16, buf, true) {
            Ok(n) if n >= buf.len() => return Ok(Tried::Good),
            Ok(_) if last => return Ok(Tried::Media),
            Ok(_) => {}
            Err(Error::Halted) => return Err(Error::Halted),
            // The key set's loud stop (KU §2.4): never a hole, the run stops `.partial`.
            Err(e) if is_key_stop(&e) => return Err(e),
            // An image's failed read is one bad range (a drive states no capacity); the walk tells
            // it from a source that is gone.
            Err(e @ Error::IoError { .. }) if dec.capacity_sectors() != 0 => {
                *host = Some(e);
                if last {
                    return Ok(Tried::Media);
                }
            }
            // A dead bus or gone source is not a hole: zero-filling the rest of the tree
            // would finalize every remaining file as complete (the Read stage's rule too).
            Err(e) if e.is_scsi_transport_failure() || e.is_source_terminated() => return Err(e),
            Err(Error::DecryptFailed) => return Ok(Tried::Undecryptable),
            // The image ends before the read: a hole no retry fills.
            Err(Error::ImageEndsBeforeRead { .. }) => return Ok(Tried::Media),
            Err(_) if last => return Ok(Tried::Media),
            Err(_) => {}
        }
        attempt += 1;
    }
}
