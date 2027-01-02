use super::*;
use crate::error::Error;
use crate::udf::fixture;

#[test]
fn buffered_reader_short_buf_errors_not_panics() {
    let mut inner = CountReader::new();
    let mut br = BufferedSectorReader::new(&mut inner, 8);
    let mut tiny = [0u8; 100];
    let err = br.read_sectors(0, 1, &mut tiny, true);
    assert!(matches!(err, Err(Error::UdfBufferTooSmall)));
}

// A SectorSource whose content is derived from LBA and counts reads: the
// content says which sector a caller got, the count says if cache served it.
struct CountReader {
    calls: usize,
    sectors_read: usize,
}

impl CountReader {
    fn new() -> Self {
        Self {
            calls: 0,
            sectors_read: 0,
        }
    }
    /// Sector `lba` is filled with a byte pattern unique to `lba`.
    fn expected(lba: u32) -> [u8; 2048] {
        let mut s = [0u8; 2048];
        s[0..4].copy_from_slice(&lba.to_le_bytes());
        s[2044..2048].copy_from_slice(&(!lba).to_le_bytes());
        s
    }
}

impl SectorSource for CountReader {
    fn read_sectors(
        &mut self,
        lba: u32,
        count: u16,
        buf: &mut [u8],
        _recovery: bool,
    ) -> Result<usize> {
        let need = count as usize * 2048;
        if buf.len() < need {
            return Err(Error::UdfBufferTooSmall);
        }
        self.calls += 1;
        self.sectors_read += count as usize;
        for i in 0..count as u32 {
            let off = i as usize * 2048;
            buf[off..off + 2048].copy_from_slice(&Self::expected(lba.wrapping_add(i)));
        }
        Ok(need)
    }
}

#[test]
fn read_sectors_batches_a_cold_single_sector_read_into_a_full_window() {
    // One single-sector request should pull a `batch`-sector window so the
    // neighbouring requests UDF parsing issues constantly cost nothing; a
    // wrong window still returns correct bytes, so only the call count shows it.
    let mut inner = CountReader::new();
    {
        let mut br = BufferedSectorReader::new(&mut inner, 4);
        let mut buf = [0u8; 2048];
        for lba in [500u32, 501, 502, 503] {
            br.read_sectors(lba, 1, &mut buf, true)
                .unwrap_or_else(|e| panic!("read of {lba}: {e:?}"));
            assert_eq!(buf, CountReader::expected(lba), "sector {lba}");
        }
    }
    assert_eq!(
        inner.calls, 1,
        "one batch command must serve all four sectors of the window"
    );
    assert_eq!(inner.sectors_read, 4);
}

#[test]
fn prefetch_serves_every_sector_of_the_window_from_the_cache() {
    // `prefetch` turns thousands of single-sector metadata reads into a few
    // batched commands, but only if the window is actually loaded, placed so
    // each sector serves from its own offset, and consulted afterwards.
    let mut inner = CountReader::new();
    {
        let mut br = BufferedSectorReader::new(&mut inner, 3);
        br.prefetch(100, 8).unwrap(); // 8 sectors in batches of 3 → 3 commands
        let mut buf = [0u8; 2048];
        for lba in [100u32, 103, 107] {
            br.read_sectors(lba, 1, &mut buf, true)
                .unwrap_or_else(|e| panic!("cached read of {lba}: {e:?}"));
            assert_eq!(
                buf,
                CountReader::expected(lba),
                "sector {lba} came back as some other sector"
            );
        }
    }
    assert_eq!(
        inner.calls, 3,
        "the window is loaded in batch-sized commands and then answers reads without the drive"
    );
    assert_eq!(inner.sectors_read, 8);
}

#[test]
fn prefetch_window_does_not_answer_for_the_sector_just_past_its_end() {
    // The window covers `count` sectors from `start_lba`; the sector at
    // start_lba + count belongs to whatever is next, and answering for it
    // would hand back bytes from beyond the loaded data.
    let mut inner = CountReader::new();
    let mut br = BufferedSectorReader::new(&mut inner, 8);
    br.prefetch(100, 8).unwrap();
    let mut buf = [0u8; 2048];
    br.read_sectors(108, 1, &mut buf, true)
        .expect("the sector past the window is read from the drive");
    assert_eq!(buf, CountReader::expected(108));
}

#[test]
fn prefetch_ranges_serves_every_sector_of_every_range_from_the_permanent_cache() {
    // `prefetch_ranges` seeds the per-sector cache from the scattered ranges
    // `metadata_sector_ranges` produced; each sector must be keyed at its
    // own LBA, or a wrong-base key answers unrelated later reads (e.g. AVDP/VDS).
    let mut inner = CountReader::new();
    {
        let mut br = BufferedSectorReader::new(&mut inner, 2);
        br.prefetch_ranges(&[(200, 5), (300, 2)]).unwrap();
        let mut buf = [0u8; 2048];
        for lba in [200u32, 202, 204, 300, 301] {
            br.read_sectors(lba, 1, &mut buf, true)
                .unwrap_or_else(|e| panic!("cached read of {lba}: {e:?}"));
            assert_eq!(
                buf,
                CountReader::expected(lba),
                "sector {lba} came back as some other sector"
            );
        }
    }
    // 5 sectors in batches of 2 → 3 commands; 2 sectors → 1 command. The
    // five reads above add none.
    assert_eq!(inner.calls, 4);
    assert_eq!(inner.sectors_read, 7);
}

#[test]
fn prefetch_ranges_keeps_runs_contiguous_disjoint_and_sorted() {
    // Unsorted, overlapping and nested ranges: every sector is served at its own
    // LBA, the runs end up sorted and disjoint, and gaps between runs miss.
    let mut inner = CountReader::new();
    let mut br = BufferedSectorReader::new(&mut inner, 4);
    br.prefetch_ranges(&[(500, 3), (100, 10), (105, 10), (101, 2), (520, 1)])
        .unwrap();
    let starts: Vec<u32> = br.prefetched.iter().map(|r| r.start).collect();
    assert_eq!(starts, [100, 500, 520]);
    assert_eq!(br.prefetched[0].sectors(), 15);
    for lba in (100..115).chain(500..503).chain(520..521) {
        assert_eq!(
            br.prefetched_sector(lba),
            Some(&CountReader::expected(lba)[..])
        );
    }
    for lba in [99u32, 115, 499, 503, 519, 521] {
        assert!(
            !br.is_prefetched(lba),
            "sector {lba} is outside every range"
        );
    }
}

#[test]
fn prefetch_ranges_keeps_the_sectors_before_a_failed_batch() {
    // A failed batch ends its range: the sectors already read stay cached, the
    // rest of that range is left to the sliding window, and later ranges load.
    struct FailsAt(u32);
    impl SectorSource for FailsAt {
        fn read_sectors(&mut self, lba: u32, count: u16, buf: &mut [u8], _: bool) -> Result<usize> {
            if (lba..lba + count as u32).contains(&self.0) {
                return Err(Error::UdfBufferTooSmall);
            }
            for i in 0..count as u32 {
                let off = i as usize * 2048;
                buf[off..off + 2048].copy_from_slice(&CountReader::expected(lba + i));
            }
            Ok(count as usize * 2048)
        }
    }
    let mut inner = FailsAt(13);
    let mut br = BufferedSectorReader::new(&mut inner, 2);
    br.prefetch_ranges(&[(10, 8), (40, 2)]).unwrap();
    for lba in [10u32, 11, 40, 41] {
        assert!(br.is_prefetched(lba), "sector {lba} should be cached");
    }
    for lba in 12..18u32 {
        assert!(!br.is_prefetched(lba), "sector {lba} was past the failure");
    }
}

#[test]
fn prefetch_ranges_reads_ranges_a_few_sectors_apart_in_one_command() {
    // Clip info files laid back to back: only each one's first sector is wanted, and one
    // command per file costs the drive far more than the sectors between them.
    let mut inner = CountReader::new();
    {
        let mut br = BufferedSectorReader::new(&mut inner, 32);
        let heads = [(700, 1), (703, 1), (705, 2), (711, 1)];
        br.prefetch_ranges(&heads).unwrap();
        for (start, count) in heads {
            for lba in start..start + count {
                assert_eq!(
                    br.prefetched_sector(lba),
                    Some(&CountReader::expected(lba)[..])
                );
            }
        }
    }
    assert_eq!(inner.calls, 1);
    assert_eq!(inner.sectors_read, 12);
}

#[test]
fn prefetch_ranges_does_not_read_across_a_wide_gap() {
    let mut inner = CountReader::new();
    BufferedSectorReader::new(&mut inner, 64)
        .prefetch_ranges(&[(700, 1), (717, 1)])
        .unwrap();
    assert_eq!((inner.calls, inner.sectors_read), (2, 2));
}

#[test]
fn prefetch_ranges_keeps_the_near_ranges_after_a_failed_one() {
    // Ranges close enough to share a command still fail alone.
    struct FailsAt(u32);
    impl SectorSource for FailsAt {
        fn read_sectors(&mut self, lba: u32, count: u16, buf: &mut [u8], _: bool) -> Result<usize> {
            if (lba..lba + count as u32).contains(&self.0) {
                return Err(Error::UdfBufferTooSmall);
            }
            buf[..count as usize * 2048].fill(7);
            Ok(count as usize * 2048)
        }
    }
    let mut inner = FailsAt(14);
    let mut br = BufferedSectorReader::new(&mut inner, 2);
    br.prefetch_ranges(&[(10, 2), (14, 2), (18, 2)]).unwrap();
    for lba in [10u32, 11, 18, 19] {
        assert!(br.is_prefetched(lba), "sector {lba} should be cached");
    }
    for lba in [14u32, 15] {
        assert!(
            !br.is_prefetched(lba),
            "sector {lba} is in the failed range"
        );
    }
}

#[test]
fn prefetch_ranges_keeps_the_healthy_ranges_of_a_failed_command() {
    // One command covers three ranges. A bad sector between them costs none of them, and one
    // inside a range costs that range alone.
    struct FailsAt(u32);
    impl SectorSource for FailsAt {
        fn read_sectors(&mut self, lba: u32, count: u16, buf: &mut [u8], _: bool) -> Result<usize> {
            if (lba..lba + count as u32).contains(&self.0) {
                return Err(Error::UdfBufferTooSmall);
            }
            for i in 0..count as u32 {
                let off = i as usize * 2048;
                buf[off..off + 2048].copy_from_slice(&CountReader::expected(lba + i));
            }
            Ok(count as usize * 2048)
        }
    }
    for (bad, lost) in [(701u32, None), (704, None), (703, Some(703u32))] {
        let mut inner = FailsAt(bad);
        let mut br = BufferedSectorReader::new(&mut inner, 32);
        br.prefetch_ranges(&[(700, 1), (703, 1), (706, 1), (900, 2)])
            .unwrap();
        for lba in [700u32, 703, 706, 900, 901] {
            let want = (lost != Some(lba)).then(|| CountReader::expected(lba));
            assert_eq!(
                br.prefetched_sector(lba),
                want.as_ref().map(|s| &s[..]),
                "sector {lba} with {bad} unreadable"
            );
        }
        assert!(!br.is_prefetched(bad), "the bad sector {bad} has no data");
    }
    // The command covers one range and the bad sector in the gap behind it.
    let mut inner = FailsAt(702);
    let mut br = BufferedSectorReader::new(&mut inner, 4);
    br.prefetch_ranges(&[(700, 1), (707, 1)]).unwrap();
    assert!(br.is_prefetched(700) && br.is_prefetched(707));
}

#[test]
fn a_stop_while_a_failed_command_is_read_again_is_halted() {
    struct FailsThenStops(Vec<u32>);
    impl SectorSource for FailsThenStops {
        fn read_sectors(&mut self, lba: u32, count: u16, buf: &mut [u8], _: bool) -> Result<usize> {
            self.0.push(lba);
            if count > 1 {
                return Err(Error::UdfBufferTooSmall);
            }
            if lba == 703 {
                return Err(Error::Halted);
            }
            buf[..2048].fill(7);
            Ok(2048)
        }
    }
    let mut inner = FailsThenStops(Vec::new());
    let r =
        BufferedSectorReader::new(&mut inner, 32).prefetch_ranges(&[(700, 1), (703, 1), (706, 1)]);
    assert!(matches!(r, Err(Error::Halted)), "{r:?}");
    assert_eq!(inner.0, [700, 700, 703], "nothing is read after the Stop");
}

#[test]
fn a_stop_ends_prefetch_ranges_with_halted_and_reads_no_later_range() {
    struct StopsAt(u32, Vec<u32>);
    impl SectorSource for StopsAt {
        fn read_sectors(&mut self, lba: u32, count: u16, buf: &mut [u8], _: bool) -> Result<usize> {
            self.1.push(lba);
            if (lba..lba + count as u32).contains(&self.0) {
                return Err(Error::Halted);
            }
            buf[..count as usize * 2048].fill(7);
            Ok(count as usize * 2048)
        }
    }
    let mut inner = StopsAt(42, Vec::new());
    {
        let mut br = BufferedSectorReader::new(&mut inner, 2);
        let r = br.prefetch_ranges(&[(10, 2), (40, 4), (100, 2)]);
        assert!(matches!(r, Err(Error::Halted)), "{r:?}");
        // What was read before the Stop stays.
        assert!(br.is_prefetched(11) && br.is_prefetched(41));
        assert!(!br.is_prefetched(42) && !br.is_prefetched(100));
    }
    assert_eq!(inner.1, [10, 40, 42]);
}

#[test]
fn prefetch_huge_count_is_capped() {
    // A disc-controlled sector count far exceeding the 8192-sector cap must
    // not allocate more than 8192 * 2048 bytes in the sliding cache.
    let mut inner = CountReader::new();
    let mut br = BufferedSectorReader::new(&mut inner, 32);
    // Pass a count that would allocate ~512 MiB if uncapped (262144 sectors).
    br.prefetch(0, 262_144).unwrap();
    // The cache must be no larger than the cap: 8192 sectors.
    let held: u32 = br.prefetched.iter().map(|r| r.sectors()).sum();
    assert!(held <= 8192, "prefetch cache exceeded cap: {held} sectors");
}

// prefetch's start_lba + offset must not overflow past u32::MAX for a disc-declared
// partition near the top of LBA space.
#[test]
fn prefetch_near_u32_max_does_not_overflow() {
    let mut inner = CountReader::new();
    let mut br = BufferedSectorReader::new(&mut inner, 60);
    // start + count = 0xFFFF_FFC0 + 200 > u32::MAX: the second batch
    // iteration evaluates 0xFFFF_FFC0 + 60.
    br.prefetch(0xFFFF_FFC0, 200).unwrap();
    // The walk must never form an LBA above u32::MAX.
    assert!(
        br.prefetched
            .iter()
            .all(|r| r.start.checked_add(r.sectors()).is_some()),
        "cached runs must stay inside the u32 LBA space"
    );
}

// prefetch_ranges's start + offset + i must not overflow for a disc-derived
// range near u32::MAX, or it wrongly seeds the permanent cache at LBA 0.
#[test]
fn prefetch_ranges_near_u32_max_does_not_overflow() {
    let mut inner = CountReader::new();
    let mut br = BufferedSectorReader::new(&mut inner, 60);
    br.prefetch_ranges(&[(0xFFFF_FFF0, 512)]).unwrap();
    // Every key the permanent cache holds must be a real LBA, i.e. inside
    // the declared range — never a wrapped low sector.
    for run in &br.prefetched {
        assert!(
            run.start >= 0xFFFF_FFF0,
            "prefetch_ranges wrapped a near-u32::MAX LBA to {}",
            run.start
        );
    }
    for lba in 0..600u32 {
        assert!(!br.is_prefetched(lba), "low sector {lba} was seeded");
    }
    // Clamping must drop only unaddressable sectors — dropping addressable
    // ones too silently defeats the bulk read this function exists for.
    for lba in 0xFFFF_FFF0u32..=0xFFFF_FFFE {
        assert!(
            br.is_prefetched(lba),
            "addressable sector {lba} was dropped from the prefetch"
        );
    }
}

// The sliding-cache hit test's cache_start + cache_sectors must not
// overflow when cache_start is a disc-controlled LBA near u32::MAX.
#[test]
fn cache_hit_test_near_u32_max_does_not_overflow() {
    let mut inner = CountReader::new();
    let mut br = BufferedSectorReader::new(&mut inner, 60);
    let mut buf = [0u8; 2048];
    // First read seeds cache_start = 0xFFFF_FFF5, cache_sectors = 60.
    br.read_sectors(0xFFFF_FFF5, 1, &mut buf, true)
        .expect("seed read");
    // Second read of the same LBA evaluates the hit test: 0xFFFF_FFF5 + 60.
    br.read_sectors(0xFFFF_FFF5, 1, &mut buf, true)
        .expect("cache hit test must not overflow");
}

/// Serves `CountReader::expected` data, except reads touching LBA >= `bad`
/// scribble 0xEE into the buffer and fail (a scratched region).
struct FailingTailReader {
    bad: u32,
}

impl SectorSource for FailingTailReader {
    fn read_sectors(
        &mut self,
        lba: u32,
        count: u16,
        buf: &mut [u8],
        _recovery: bool,
    ) -> Result<usize> {
        let need = count as usize * 2048;
        if buf.len() < need {
            return Err(Error::UdfBufferTooSmall);
        }
        if lba.saturating_add(count as u32) > self.bad {
            buf[..need].fill(0xEE);
            return Err(Error::UdfBufferTooSmall);
        }
        for i in 0..count as u32 {
            let off = i as usize * 2048;
            buf[off..off + 2048].copy_from_slice(&CountReader::expected(lba + i));
        }
        Ok(need)
    }
}

// A failed miss (batch AND single retry fail) must not leave the old window
// marked valid over a shrunk/overwritten buffer: the next hit panicked slicing
// past the 2048-byte cache, or served the failed read's bytes.
#[test]
fn buffered_reader_failed_miss_invalidates_the_window() {
    let mut inner = FailingTailReader { bad: 100 };
    let mut br = BufferedSectorReader::new(&mut inner, 8);
    let mut buf = [0u8; 2048];
    br.read_sectors(0, 1, &mut buf, true)
        .expect("seed window 0..8");
    assert!(br.read_sectors(100, 1, &mut buf, true).is_err());
    br.read_sectors(5, 1, &mut buf, true)
        .expect("sector 5 is readable");
    assert_eq!(buf, CountReader::expected(5), "stale window served");
}

// Offset 0 of the old window stays in bounds after the shrink, so a failed
// miss served the failed read's junk instead of panicking.
#[test]
fn buffered_reader_failed_miss_does_not_serve_its_junk_from_the_old_window() {
    let mut inner = FailingTailReader { bad: 100 };
    let mut br = BufferedSectorReader::new(&mut inner, 8);
    let mut buf = [0u8; 2048];
    br.read_sectors(0, 1, &mut buf, true)
        .expect("seed window 0..8");
    assert!(br.read_sectors(100, 1, &mut buf, true).is_err());
    br.read_sectors(0, 1, &mut buf, true).expect("sector 0");
    assert_eq!(buf, CountReader::expected(0), "failed read's bytes served");
}

// 0 sectors means "a live drive" to key acquisition, so a read cache over an image must
// state the image's size.
#[test]
fn the_buffered_reader_states_its_source_s_capacity() {
    struct Image(u32);
    impl SectorSource for Image {
        fn capacity_sectors(&self) -> u32 {
            self.0
        }
        fn read_sectors(&mut self, _: u32, n: u16, buf: &mut [u8], _: bool) -> Result<usize> {
            let bytes = usize::from(n) * 2048;
            buf[..bytes].fill(0);
            Ok(bytes)
        }
    }
    for sectors in [0, 12_345] {
        let mut inner = Image(sectors);
        let br = BufferedSectorReader::new(&mut inner, 8);
        assert_eq!(br.capacity_sectors(), sectors);
    }
}

#[test]
fn prefetch_ranges_stops_at_the_cache_cap() {
    // A crafted UDF can list extents of any size; the permanent cache must not follow them.
    let mut inner = CountReader::new();
    let cap = MAX_PREFETCH_SECTORS as u32;
    {
        let mut br = BufferedSectorReader::new(&mut inner, 1024);
        br.prefetch_ranges(&[(0, cap + 100), (1_000_000, 4)])
            .unwrap();
        assert!(br.is_prefetched(cap - 1));
        assert!(!br.is_prefetched(cap), "past the cap");
        assert!(!br.is_prefetched(1_000_000), "nothing after a full cache");
    }
    assert_eq!(inner.sectors_read, cap as usize);
}

#[test]
fn prefetch_ranges_stops_at_the_cache_cap_when_reading_ranges_alone() {
    // A failed command over two ranges has each read alone; the cap holds there too.
    struct BadSector(CountReader, u32);
    impl SectorSource for BadSector {
        fn read_sectors(&mut self, lba: u32, count: u16, buf: &mut [u8], r: bool) -> Result<usize> {
            if (lba..lba + u32::from(count)).contains(&self.1) {
                return Err(Error::UdfBufferTooSmall);
            }
            self.0.read_sectors(lba, count, buf, r)
        }
    }
    let cap = MAX_PREFETCH_SECTORS as u32;
    // The bad sector lies in the gap between the two near ranges; 6 sectors of room are left.
    let mut inner = BadSector(CountReader::new(), 1_000_002);
    let mut br = BufferedSectorReader::new(&mut inner, 1024);
    br.prefetch_ranges(&[(0, cap - 6), (1_000_000, 2), (1_000_004, 8), (2_000_000, 2)])
        .unwrap();
    let cached: u64 = br.prefetched.iter().map(|r| r.sectors() as u64).sum();
    assert_eq!(cached, MAX_PREFETCH_SECTORS);
    assert!(br.is_prefetched(1_000_007));
    assert!(!br.is_prefetched(1_000_008), "past the cap");
    assert!(!br.is_prefetched(2_000_000), "nothing after a full cache");
}

#[test]
fn prefetch_ranges_does_not_read_the_window_again() {
    let mut inner = CountReader::new();
    {
        let mut br = BufferedSectorReader::new(&mut inner, 4);
        br.prefetch(100, 8).unwrap();
        br.prefetch_ranges(&[(96, 20)]).unwrap();
        let mut buf = [0u8; 2048];
        for lba in 96u32..116 {
            br.read_sectors(lba, 1, &mut buf, true).unwrap();
            assert_eq!(buf, CountReader::expected(lba), "sector {lba}");
        }
    }
    assert_eq!(inner.sectors_read, 20);
}

#[test]
fn a_stop_during_the_contiguous_prefetch_is_halted() {
    struct HaltOver(CountReader, u32);
    impl SectorSource for HaltOver {
        fn read_sectors(&mut self, lba: u32, n: u16, buf: &mut [u8], r: bool) -> Result<usize> {
            if (lba..lba + u32::from(n)).contains(&self.1) {
                return Err(Error::Halted);
            }
            self.0.read_sectors(lba, n, buf, r)
        }
    }
    let mut inner = HaltOver(CountReader::new(), 103);
    let mut br = BufferedSectorReader::new(&mut inner, 3);
    assert!(matches!(br.prefetch(100, 8), Err(Error::Halted)));
}

#[test]
fn prefetch_ranges_stops_when_the_drive_stops_answering() {
    use fixture::{AfterFault, FaultyDisc, MemDisc, timed_out};
    let ranges: Vec<(u32, u32)> = (1..=10).map(|k| (100 * k, 1)).collect();
    let mut src = FaultyDisc::new(MemDisc::new(), &[100], timed_out, 0).after(AfterFault::Dead);
    BufferedSectorReader::new(&mut src, 32)
        .prefetch_ranges(&ranges)
        .expect("read-ahead is optional");
    assert!(src.reads.len() <= 3, "{:?}", src.reads);
}

#[test]
fn one_hanging_sector_does_not_end_the_prefetch() {
    use fixture::{FaultyDisc, MemDisc, timed_out};
    let mut src = FaultyDisc::new(MemDisc::new(), &[103], timed_out, 0);
    let mut br = BufferedSectorReader::new(&mut src, 32);
    br.prefetch_ranges(&[(103, 1), (106, 1), (200, 1), (300, 1)])
        .expect("read-ahead is optional");
    for lba in [106, 200, 300] {
        assert!(br.is_prefetched(lba), "{lba}");
    }
}

#[test]
fn a_failed_batch_is_not_sent_again_for_the_sectors_before_the_bad_one() {
    use fixture::{FaultyDisc, MemDisc, bad_sector};
    let mut src = FaultyDisc::new(MemDisc::new(), &[40], bad_sector, 0);
    let mut br = BufferedSectorReader::new(&mut src, 60);
    let mut sector = [0u8; 2048];
    for lba in 0..40 {
        br.read_sectors(lba, 1, &mut sector, true)
            .unwrap_or_else(|e| panic!("{lba}: {e:?}"));
    }
    let sent = br.inner_mut().reads.len();
    assert!(sent <= 42, "{sent}");
    assert!(br.read_sectors(40, 1, &mut sector, true).is_err());
    br.read_sectors(41, 1, &mut sector, true)
        .expect("past the bad sector");
}

#[test]
fn a_stop_in_a_batch_is_not_followed_by_another_read() {
    use fixture::{FaultyDisc, MemDisc};
    let mut src = FaultyDisc::new(MemDisc::new(), &[0], || Error::Halted, 0);
    let mut sector = [0u8; 2048];
    let got = BufferedSectorReader::new(&mut src, 60).read_sectors(0, 1, &mut sector, true);
    assert!(matches!(got, Err(Error::Halted)), "{got:?}");
    assert_eq!(src.reads, [0]);
}

#[test]
fn an_answer_between_bus_faults_starts_their_count_again() {
    use fixture::{FaultyDisc, MemDisc, timed_out};
    let mut src = FaultyDisc::new(MemDisc::new(), &[100, 300, 500], timed_out, 0);
    let mut br = BufferedSectorReader::new(&mut src, 32);
    br.prefetch_ranges(&[(100, 1), (200, 1), (300, 1), (400, 1), (500, 1), (600, 1)])
        .expect("read-ahead is optional");
    for lba in [200, 400, 600] {
        assert!(br.is_prefetched(lba), "{lba}");
    }
}

#[test]
fn an_empty_answer_for_a_single_sector_is_asked_once_more() {
    struct EmptyFirst(u32);
    impl SectorSource for EmptyFirst {
        fn read_sectors(
            &mut self,
            _lba: u32,
            _count: u16,
            buf: &mut [u8],
            _recovery: bool,
        ) -> Result<usize> {
            self.0 += 1;
            Ok(if self.0 == 1 { 0 } else { buf.len() })
        }
    }
    let mut src = EmptyFirst(0);
    let mut sector = [0u8; 2048];
    BufferedSectorReader::new(&mut src, 1)
        .read_sectors(0, 1, &mut sector, true)
        .expect("second answer");
    assert_eq!(src.0, 2);
}

// Counts how often each sector is read.
struct PerSector {
    disc: fixture::MemDisc,
    reads: std::collections::HashMap<u32, u32>,
}

impl SectorSource for PerSector {
    fn read_sectors(&mut self, lba: u32, n: u16, buf: &mut [u8], r: bool) -> Result<usize> {
        for at in lba..lba + u32::from(n) {
            *self.reads.entry(at).or_default() += 1;
        }
        self.disc.read_sectors(lba, n, buf, r)
    }
}

#[test]
fn the_metadata_partition_is_read_once() {
    use fixture::{PART_START, build_file_icb, dir, file, volume};
    // A Blu-ray's layout: the volume descriptor maps a metadata partition, whose File Entry is at
    // block 900 and whose 64 sectors start with the partition.
    let files = (0..20).map(|i| file(&format!("F{i:02}"), 20 + i, 5_000, 10, false));
    let mut disc = volume(&dir("", 10, files.collect(), vec![]));
    let mut lvd = [0u8; 2048];
    disc.read_sectors(33, 1, &mut lvd, true)
        .expect("descriptor");
    lvd[268..272].copy_from_slice(&2u32.to_le_bytes());
    lvd[440..442].copy_from_slice(&[1, 6]);
    lvd[446..448].copy_from_slice(&[2, 64]);
    lvd[451..474].copy_from_slice(b"*UDF Metadata Partition");
    lvd[486..490].copy_from_slice(&900u32.to_le_bytes());
    disc.put_bytes(33, &lvd);
    disc.put_bytes(PART_START + 900, &build_file_icb(64 * 2048, 0, false));

    let mut src = PerSector {
        disc,
        reads: Default::default(),
    };
    let mut buffered = BufferedSectorReader::new(&mut src, 32);
    let fs = crate::udf::read_filesystem_buffered(&mut buffered, 0).expect("mount");
    assert_eq!(fs.metadata_sectors(), 64);
    let partition = PART_START..PART_START + 64;
    let mut seen = 0;
    for (at, n) in src.reads.iter().filter(|(at, _)| partition.contains(*at)) {
        seen += 1;
        assert_eq!(*n, 1, "sector {at}");
    }
    assert!(seen > 0);
}

// Marks sector data by which entry point served it; forwards the trait's extras.
struct Probe {
    unmapped: Vec<crate::sector::bus_removal::UnmappedStreamFile>,
}

impl SectorSource for Probe {
    fn read_sectors(&mut self, _: u32, count: u16, buf: &mut [u8], _: bool) -> Result<usize> {
        buf[..count as usize * 2048].fill(0x11);
        Ok(count as usize * 2048)
    }
    fn read_sectors_fua(
        &mut self,
        lba: u32,
        count: u16,
        buf: &mut [u8],
        recovery: bool,
        fua: bool,
    ) -> Result<usize> {
        if fua {
            buf[..count as usize * 2048].fill(0x22);
            return Ok(count as usize * 2048);
        }
        self.read_sectors(lba, count, buf, recovery)
    }
    fn unmapped_stream_files(&self) -> &[crate::sector::bus_removal::UnmappedStreamFile] {
        &self.unmapped
    }
    fn random_access(&self) -> bool {
        false
    }
}

#[test]
fn buffered_reader_sends_a_fua_read_to_the_medium_and_forwards_the_source_traits() {
    let mut inner = Probe {
        unmapped: vec![crate::sector::bus_removal::UnmappedStreamFile::new(
            "/BDMV/STREAM/00001.m2ts".into(),
            7,
            &Error::Halted,
        )],
    };
    let mut br = BufferedSectorReader::new(&mut inner, 8);
    let mut buf = [0u8; 2048];
    br.read_sectors(100, 1, &mut buf, true).unwrap();
    assert_eq!(buf[0], 0x11);
    br.read_sectors_fua(100, 1, &mut buf, true, true).unwrap();
    assert_eq!(
        buf[0], 0x22,
        "a FUA read must not be answered from the cache"
    );
    assert!(!br.random_access());
    assert_eq!(br.unmapped_stream_files().len(), 1);
}
