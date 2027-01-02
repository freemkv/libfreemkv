//! The buffered sector reader a scan reads through: a sliding read-ahead window and a
//! permanent prefetch cache.

use crate::consts::SECTOR_BYTES;
use crate::error::Result;
use crate::sector::SectorSource;

// Reads that failed twice at the bus, after which none is repeated: with many hanging sectors
// every repeat costs a whole timeout.
pub(crate) const MAX_FAILED_REPEATS: u8 = 2;

// Buffered sector reader — coalesces single-sector reads into `batch`-sized SCSI commands,
// since per-command latency dominates on USB drives.
pub(crate) struct BufferedSectorReader<'a, S: SectorSource + ?Sized = dyn SectorSource> {
    inner: &'a mut S,
    cache_start: u32,
    cache: Vec<u8>,
    cache_sectors: u32,
    batch: u16,
    /// Pre-fetched sector runs from bulk reads (AACS, MPLS, CLPI, etc.): one contiguous
    /// buffer per run, sorted by start LBA and disjoint, so a lookup is a binary search
    /// and the cache costs no per-sector allocation.
    prefetched: Vec<PrefetchRun>,
    /// The last batch that failed, as (start, sectors): inside it sectors are read one by one.
    failed: Option<(u32, u32)>,
    // Repeats of a single sector that failed at the bus again, in this step.
    pub(crate) failed_repeats: u8,
}

// Prefetch ranges at most this far apart (16 KiB) are read as one: passing over a few sectors
// costs a drive far less than another command, and a scan wants only the first sector of each
// `.clpi`, which lie back to back.
const PREFETCH_GAP_SECTORS: u32 = 8;

// Cap on one contiguous `prefetch` (16 MiB), so a disc-controlled length can't drive a huge alloc.
const MAX_PREFETCH_RUN_SECTORS: u32 = 8192;

// 2048 bytes/sector → 128 Ki sectors ≈ 256 MiB of permanent prefetch cache.
const MAX_PREFETCH_SECTORS: u64 = 128 * 1024;

// What one prefetch (`prefetch` or `prefetch_ranges`) has cached, counted against
// MAX_PREFETCH_SECTORS, and read so far.
struct PrefetchLoad {
    cached: u64,
    done: u64,
    total: u64,
    hb: crate::progress::Heartbeat,
    // Commands in a row that failed at the bus.
    bus_faults: u8,
    // Runs held before this load: sorted and disjoint.
    known: usize,
}

// A hanging range in a joined command fails with it and then alone, so two there already make
// three; alone in its command it fails once. Three in a row: the drive stopped answering.
const MAX_BUS_FAULTS: u8 = 3;

// How one prefetched run ended.
enum PrefetchEnd {
    Done,
    // The cache is full.
    Full,
    Halted,
    // The source no longer answers: the next read reports it.
    Dead,
    // The command over these sectors `[from, to)` failed.
    Failed(u32, u32),
}

// The end of `count` sectors at `start`, clamped to u32 LBA space: both are unconstrained disc
// Uint32s, and a wrapped end would seed the permanent cache at low LBAs.
fn clamped_end(start: u32, count: u32) -> u32 {
    start.saturating_add(count)
}

/// One prefetched run: `data` holds whole sectors starting at `start`.
struct PrefetchRun {
    start: u32,
    data: Vec<u8>,
}

impl PrefetchRun {
    fn sectors(&self) -> u32 {
        (self.data.len() / SECTOR_BYTES) as u32
    }
}

impl<'a, S: SectorSource + ?Sized> BufferedSectorReader<'a, S> {
    pub(crate) fn new(inner: &'a mut S, batch: u16) -> Self {
        Self {
            inner,
            cache_start: u32::MAX,
            cache: Vec::new(),
            cache_sectors: 0,
            batch,
            prefetched: Vec::new(),
            failed: None,
            failed_repeats: 0,
        }
    }

    // The wrapped source, so a live scan can run the handshake on the drive
    // without dropping the prefetched metadata cache.
    pub(crate) fn inner_mut(&mut self) -> &mut S {
        self.inner
    }

    // Ends the buffering and hands the source back (the live scan's bus wiring).
    pub(crate) fn into_inner(self) -> &'a mut S {
        self.inner
    }
}

impl<S: SectorSource + ?Sized> BufferedSectorReader<'_, S> {
    // From here a miss reads only the sector asked for.
    pub(crate) fn no_read_ahead(&mut self) {
        self.batch = 1;
    }

    // Sectors to ask for at `lba`: a batch, short of the last one that failed; one inside it.
    fn window_sectors(&self, lba: u32) -> u16 {
        let Some((at, n)) = self.failed else {
            return self.batch;
        };
        match lba.checked_sub(at) {
            Some(d) if d < n => 1,
            Some(_) => self.batch,
            None => (at - lba).min(u32::from(self.batch)) as u16,
        }
    }

    /// Pre-read a contiguous range of sectors into the permanent cache.
    /// Used to bulk-load the UDF metadata partition so subsequent reads are instant.
    /// A failed batch ends the prefetch (the reads fall back to the sliding window);
    /// a Stop is returned, so the scan never reads on past it (§2.8).
    pub(crate) fn prefetch(&mut self, start_lba: u32, count: u32) -> crate::error::Result<()> {
        // `start_lba` is an unconstrained disc Uint32: the end stays in LBA space.
        let end = clamped_end(start_lba, count.min(MAX_PREFETCH_RUN_SECTORS));
        let mut load = self.prefetch_load(u64::from(end - start_lba));
        let outcome = self.prefetch_run(start_lba, end, &mut load);
        self.prefetched.sort_unstable_by_key(|r| r.start);
        self.merge_overlapping_runs();
        match outcome {
            PrefetchEnd::Halted => Err(crate::error::Error::Halted),
            _ => Ok(()),
        }
    }

    // The state of a load of `total` sectors into the permanent cache.
    fn prefetch_load(&self, total: u64) -> PrefetchLoad {
        PrefetchLoad {
            cached: self.prefetched.iter().map(|r| r.sectors() as u64).sum(),
            done: 0,
            total,
            hb: crate::progress::Heartbeat::new("udf_prefetch"),
            bus_faults: 0,
            known: self.prefetched.len(),
        }
    }

    /// Pre-read multiple sector ranges into the permanent prefetch cache, capped at
    /// MAX_PREFETCH_SECTORS to bound RAM against a crafted UDF. Ranges at most
    /// PREFETCH_GAP_SECTORS apart are read, and kept, as one contiguous run. A Stop ends it with
    /// `Halted`. A gone source, or MAX_BUS_FAULTS bus faults in a row, ends it with `Ok`: the
    /// next read reports it. Any other failed command costs the rest of the range it lay in or,
    /// where it covered more than one range's sectors, has each range it covered read alone.
    pub(crate) fn prefetch_ranges(&mut self, ranges: &[(u32, u32)]) -> crate::error::Result<()> {
        let mut load = self.prefetch_load(ranges.iter().map(|&(_, c)| c as u64).sum());
        let mut result = Ok(());
        let mut next = 0;
        'ranges: while let Some(&(start, count)) = ranges.get(next) {
            let first = next;
            next += 1;
            let mut end = clamped_end(start, count);
            // Join the ranges that follow within the gap.
            while let Some(&(s, c)) = ranges.get(next) {
                if s < start || s > end.saturating_add(PREFETCH_GAP_SECTORS) {
                    break;
                }
                end = end.max(clamped_end(s, c));
                next += 1;
            }
            let (bad, bad_end) = match self.prefetch_run(start, end, &mut load) {
                PrefetchEnd::Done => continue,
                PrefetchEnd::Full | PrefetchEnd::Dead => break,
                PrefetchEnd::Halted => {
                    result = Err(crate::error::Error::Halted);
                    break;
                }
                PrefetchEnd::Failed(bad, bad_end) => (bad, bad_end),
            };
            // The failed command's sectors of each range it covered.
            let hit: Vec<(u32, u32)> = ranges[first..next]
                .iter()
                .map(|&(s, c)| (s.max(bad), clamped_end(s, c)))
                .filter(|&(s, e)| s < e && s < bad_end)
                .collect();
            // Read them alone, unless the command lay inside one range: that one is damaged.
            let inside_one = matches!(hit[..], [(s, e)] if s <= bad && e >= bad_end);
            if !inside_one {
                for (s, e) in hit {
                    match self.prefetch_run(s, e, &mut load) {
                        // A range that fails alone too is left to the sliding window.
                        PrefetchEnd::Done | PrefetchEnd::Failed(..) => {}
                        PrefetchEnd::Full | PrefetchEnd::Dead => break 'ranges,
                        PrefetchEnd::Halted => {
                            result = Err(crate::error::Error::Halted);
                            break 'ranges;
                        }
                    }
                }
            }
            // Go on at the first joined range past the failed command: always a later one.
            while ranges[next - 1].0 >= bad_end {
                next -= 1;
            }
        }
        self.prefetched.sort_unstable_by_key(|r| r.start);
        self.merge_overlapping_runs();
        result
    }

    // Read `[start, end)` into one run, keeping what was read before any failure.
    fn prefetch_run(&mut self, start: u32, end: u32, load: &mut PrefetchLoad) -> PrefetchEnd {
        let room = MAX_PREFETCH_SECTORS.saturating_sub(load.cached);
        let room = room.min((end - start) as u64);
        let mut data = Vec::with_capacity(room as usize * SECTOR_BYTES);
        let mut lba = start;
        let mut outcome = PrefetchEnd::Done;
        while lba < end {
            if load.cached >= MAX_PREFETCH_SECTORS {
                // Cache cap hit: later LBAs are still served by the sliding window.
                outcome = PrefetchEnd::Full;
                break;
            }
            load.hb.tick(load.done.min(load.total), load.total);
            let left = (MAX_PREFETCH_SECTORS - load.cached) as u32;
            // Sectors already here are copied, not asked of the drive again.
            let window = self.window_from(lba, end.min(lba.saturating_add(left)));
            let in_window = !window.is_empty();
            let held = if in_window {
                window
            } else {
                self.run_from(load.known, lba, end)
            };
            if !held.is_empty() {
                let n = (held.len() / SECTOR_BYTES) as u32;
                data.extend_from_slice(held);
                // A held run's sectors are counted already, and the merge drops one copy.
                if in_window {
                    load.cached += u64::from(n);
                }
                load.done += u64::from(n);
                lba += n;
                continue;
            }
            // Stop a command where the window or a held run begins.
            let runs = &self.prefetched[..load.known];
            let to_run = runs
                .get(runs.partition_point(|r| r.start <= lba))
                .map_or(u32::MAX, |r| r.start - lba);
            let to_window = match self.cache_start.checked_sub(lba) {
                Some(d) if d > 0 && self.cache_sectors > 0 => d,
                _ => u32::MAX,
            };
            let batch = (end - lba)
                .min(self.batch as u32)
                .min(left)
                .min(to_window)
                .min(to_run) as u16;
            let at = data.len();
            data.resize(at + batch as usize * SECTOR_BYTES, 0);
            let got = match self.inner.read_sectors(lba, batch, &mut data[at..], true) {
                Ok(n) => {
                    load.bus_faults = 0;
                    ((n / SECTOR_BYTES) as u32).min(u32::from(batch))
                }
                Err(e) => {
                    data.truncate(at);
                    let bus = crate::keys::evidence::fatal_read_of(&*self, &e);
                    load.bus_faults = if bus { load.bus_faults + 1 } else { 0 };
                    outcome = match e {
                        crate::error::Error::Halted => PrefetchEnd::Halted,
                        crate::error::Error::SourceTerminated => PrefetchEnd::Dead,
                        _ if load.bus_faults >= MAX_BUS_FAULTS => PrefetchEnd::Dead,
                        _ => PrefetchEnd::Failed(lba, lba + batch as u32),
                    };
                    break;
                }
            };
            if got < u32::from(batch) {
                data.truncate(at + got as usize * SECTOR_BYTES);
                load.cached += u64::from(got);
                load.done += u64::from(got);
                outcome = PrefetchEnd::Failed(lba + got, lba + batch as u32);
                break;
            }
            load.cached += batch as u64;
            load.done += batch as u64;
            lba += batch as u32;
        }
        self.push_run(start, data);
        outcome
    }

    // The sliding window's bytes from `lba` on, short of `end`; empty when it does not hold `lba`.
    fn window_from(&self, lba: u32, end: u32) -> &[u8] {
        match lba.checked_sub(self.cache_start) {
            Some(at) if at < self.cache_sectors => {
                let n = (self.cache_sectors - at).min(end - lba);
                &self.cache[at as usize * SECTOR_BYTES..(at + n) as usize * SECTOR_BYTES]
            }
            _ => &[],
        }
    }

    // The bytes of the first `known` runs from `lba` on, short of `end`; empty when none holds it.
    fn run_from(&self, known: usize, lba: u32, end: u32) -> &[u8] {
        let runs = &self.prefetched[..known];
        let Some(run) = runs
            .partition_point(|r| r.start <= lba)
            .checked_sub(1)
            .map(|i| &runs[i])
        else {
            return &[];
        };
        let at = lba - run.start;
        if at >= run.sectors() {
            return &[];
        }
        let n = (run.sectors() - at).min(end - lba);
        &run.data[at as usize * SECTOR_BYTES..(at + n) as usize * SECTOR_BYTES]
    }

    fn push_run(&mut self, start: u32, mut data: Vec<u8>) {
        if !data.is_empty() {
            data.shrink_to_fit();
            self.prefetched.push(PrefetchRun { start, data });
        }
    }

    // Keeps the sorted runs disjoint: an overlapping run adds only its tail past the run
    // before it. `metadata_sector_ranges_for` already merges, so this is rare.
    fn merge_overlapping_runs(&mut self) {
        let runs = std::mem::take(&mut self.prefetched);
        for run in runs {
            if let Some(last) = self.prefetched.last_mut() {
                let last_end = last.start as u64 + last.sectors() as u64;
                if (run.start as u64) < last_end {
                    let skip = (last_end - run.start as u64) as usize * SECTOR_BYTES;
                    if let Some(tail) = run.data.get(skip..) {
                        last.data.extend_from_slice(tail);
                    }
                    continue;
                }
            }
            self.prefetched.push(run);
        }
    }

    /// The prefetched bytes of sector `lba`, borrowed from its run.
    fn prefetched_sector(&self, lba: u32) -> Option<&[u8]> {
        self.prefetched_span(lba, 1)
    }

    /// The prefetched bytes of `count` sectors from `lba`, when one run holds them all.
    fn prefetched_span(&self, lba: u32, count: u16) -> Option<&[u8]> {
        let end = lba.saturating_add(u32::from(count));
        let data = self.run_from(self.prefetched.len(), lba, end);
        (data.len() == usize::from(count) * SECTOR_BYTES).then_some(data)
    }

    /// Whether sector `lba` is served from the permanent prefetch cache.
    #[cfg(test)]
    pub(crate) fn is_prefetched(&self, lba: u32) -> bool {
        self.prefetched_sector(lba).is_some()
    }
}

impl<S: SectorSource + ?Sized> SectorSource for BufferedSectorReader<'_, S> {
    fn capacity_sectors(&self) -> u32 {
        self.inner.capacity_sectors()
    }

    fn read_sectors(
        &mut self,
        lba: u32,
        count: u16,
        buf: &mut [u8],
        _recovery: bool,
    ) -> std::result::Result<usize, crate::error::Error> {
        if count == 1 {
            // Contract: a single-sector read needs at least one sector of
            // destination. Return an error rather than panicking on the slice.
            if buf.len() < SECTOR_BYTES {
                return Err(crate::error::Error::UdfBufferTooSmall);
            }
            // Check the permanent prefetch cache first.
            if let Some(data) = self.prefetched_sector(lba) {
                buf[..SECTOR_BYTES].copy_from_slice(data);
                return Ok(SECTOR_BYTES);
            }
            // Tested as a DISTANCE from `cache_start`, not `cache_start + cache_sectors`:
            // `cache_start` is disc-controlled, so the sum overflowed near `u32::MAX`
            // (debug panic; release wrap silently disabled the cache).
            if lba >= self.cache_start && lba - self.cache_start < self.cache_sectors {
                let offset = (lba - self.cache_start) as usize * SECTOR_BYTES;
                buf[..SECTOR_BYTES].copy_from_slice(&self.cache[offset..offset + SECTOR_BYTES]);
                return Ok(SECTOR_BYTES);
            }
            let block = self.window_sectors(lba);
            // Invalidate before the buffer is touched: a failed read below would
            // otherwise leave the old window pointing at shrunk/overwritten bytes.
            self.cache_sectors = 0;
            let mut have = 0;
            if block > 1 {
                self.cache.resize(usize::from(block) * SECTOR_BYTES, 0);
                match self.inner.read_sectors(lba, block, &mut self.cache, true) {
                    // A Stop or a gone source: no further command.
                    Err(
                        e @ (crate::error::Error::Halted | crate::error::Error::SourceTerminated),
                    ) => return Err(e),
                    Ok(n) if n >= SECTOR_BYTES => {
                        have = ((n / SECTOR_BYTES) as u32).min(u32::from(block));
                    }
                    _ => self.failed = Some((lba, u32::from(block))),
                }
            }
            if have == 0 {
                // A batch past the last recorded sector, or over a bad one, fails as a unit: ask
                // for the one sector. With no batch tried, a failed read gets its one repeat here.
                self.cache.resize(SECTOR_BYTES, 0);
                let mut got = self.inner.read_sectors(lba, 1, &mut self.cache, true);
                let settled = match &got {
                    Ok(n) => *n >= SECTOR_BYTES,
                    Err(e) => matches!(
                        e,
                        crate::error::Error::Halted | crate::error::Error::SourceTerminated
                    ),
                };
                let hung = hangs(self, &got);
                if block <= 1 && !settled && !(hung && self.failed_repeats >= MAX_FAILED_REPEATS) {
                    got = self.inner.read_sectors(lba, 1, &mut self.cache, true);
                    if hung && hangs(self, &got) {
                        self.failed_repeats += 1;
                    }
                }
                if got? < SECTOR_BYTES {
                    return Err(crate::error::Error::unread(lba));
                }
                have = 1;
            }
            self.cache_start = lba;
            self.cache_sectors = have;
            buf[..SECTOR_BYTES].copy_from_slice(&self.cache[..SECTOR_BYTES]);
            Ok(SECTOR_BYTES)
        } else {
            // Served only when one prefetched run holds every sector; else the source reads all.
            let want = usize::from(count) * SECTOR_BYTES;
            if let Some(data) = self.prefetched_span(lba, count)
                && let Some(out) = buf.get_mut(..want)
            {
                out.copy_from_slice(data);
                return Ok(want);
            }
            self.inner.read_sectors(lba, count, buf, true)
        }
    }

    // A FUA read asks the medium, not a cache: bypass the prefetch and sliding caches.
    fn read_sectors_fua(
        &mut self,
        lba: u32,
        count: u16,
        buf: &mut [u8],
        recovery: bool,
        fua: bool,
    ) -> std::result::Result<usize, crate::error::Error> {
        if fua {
            return self.inner.read_sectors_fua(lba, count, buf, recovery, true);
        }
        self.read_sectors(lba, count, buf, recovery)
    }

    fn unmapped_stream_files(&self) -> &[crate::sector::bus_removal::UnmappedStreamFile] {
        self.inner.unmapped_stream_files()
    }
    fn random_access(&self) -> bool {
        self.inner.random_access()
    }
}

// Whether a read failed at the bus: a sector that hangs the drive, or a drive that is gone.
fn hangs(source: &dyn SectorSource, got: &Result<usize>) -> bool {
    matches!(got, Err(e) if crate::keys::evidence::fatal_read_of(source, e))
}

#[cfg(test)]
#[path = "buffered_tests.rs"]
mod tests;
