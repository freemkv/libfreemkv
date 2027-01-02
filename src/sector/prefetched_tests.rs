use super::*;
use crate::ctx::Ctx;
use crate::disc::Extent;
use crate::error::Result;
use crate::event::Event;
use crate::sector::read_stage::ReadPolicy;
use crossbeam_channel::{Receiver, bounded};
use std::sync::{Arc, Mutex};

const SECTOR: usize = crate::consts::SECTOR_BYTES;

// The bound on every wait for the producer: a deadlock fails the test instead of hanging it.
const PATIENCE: Duration = Duration::from_secs(10);

// Sends each batch on as it is, and a failure after the batches before it. The channel closes
// at the end.
struct RawOut(Sender<std::io::Result<Vec<u8>>>);

impl BatchOut for RawOut {
    fn buffer(&mut self, _: &Halt) -> Option<Vec<u8>> {
        Some(Vec::new())
    }
    fn batch(&mut self, halt: &Halt, buf: Vec<u8>) -> bool {
        send_or_stop(halt, &self.0, Ok(buf))
    }
    fn end(self, halt: &Halt, end: std::io::Result<()>) {
        if let Err(e) = end {
            send_or_stop(halt, &self.0, Err(e));
        }
    }
}

// A running producer; the channel drops before the shell that joins the thread.
struct Running {
    rx: Receiver<std::io::Result<Vec<u8>>>,
    shell: PrefetchShell,
}

impl Running {
    // Every batch, and how the stream ended.
    fn batches(self) -> (Vec<Vec<u8>>, Result<()>) {
        let mut got = Vec::new();
        loop {
            match self.rx.recv_timeout(PATIENCE) {
                Ok(Ok(batch)) => got.push(batch),
                Ok(Err(e)) => return (got, Err(e.into())),
                Err(crossbeam_channel::RecvTimeoutError::Disconnected) => return (got, Ok(())),
                Err(e) => panic!("the producer is stuck: {e}"),
            }
        }
    }

    // All bytes up to a clean end.
    fn bytes(self) -> Vec<u8> {
        let (batches, end) = self.batches();
        end.expect("a clean end");
        batches.concat()
    }

    // The error a stream without a batch ends with.
    fn error(self) -> crate::error::Error {
        let (batches, end) = self.batches();
        assert!(batches.is_empty(), "{} batches", batches.len());
        end.expect_err("an error, not the end of the input")
    }
}

fn start<S: SectorSource + Send + 'static>(
    reader: S,
    extents: Vec<Extent>,
    policy: ReadPolicy,
    unit_align: u16,
    view: Option<ByteView>,
    ctx: &Ctx,
) -> Running {
    let walk = ExtentWalk::new(extents, policy, unit_align, ctx).expect("walk");
    let (tx, rx) = bounded(2);
    let shell = spawn_producer(reader, walk, view, &ctx.halt, RawOut(tx)).expect("spawn");
    Running { rx, shell }
}

// An image read in AACS units, `batch` sectors at a time.
fn image<S: SectorSource + Send + 'static>(
    reader: S,
    extents: Vec<Extent>,
    batch: u16,
    ctx: &Ctx,
) -> Running {
    start(reader, extents, ReadPolicy::Image { batch }, 3, None, ctx)
}

fn extents(list: &[(u32, u32)]) -> Vec<Extent> {
    let extent = |&(start_lba, sector_count)| Extent {
        start_lba,
        sector_count,
    };
    list.iter().map(extent).collect()
}

// A source that gives each sector the low byte of its LBA and logs its reads.
#[derive(Default)]
struct PatternSource {
    calls: Arc<Mutex<Vec<(u32, u16)>>>,
    // The first read gives one unit only.
    short_first: bool,
}

impl SectorSource for PatternSource {
    fn read_sectors(&mut self, lba: u32, count: u16, buf: &mut [u8], _: bool) -> Result<usize> {
        self.calls.lock().unwrap().push((lba, count));
        let give = match std::mem::take(&mut self.short_first) {
            true => count.min(3),
            false => count,
        } as usize;
        for (i, sector) in buf[..give * SECTOR].chunks_mut(SECTOR).enumerate() {
            sector.fill((lba as usize + i) as u8);
        }
        Ok(give * SECTOR)
    }
}

// What `PatternSource` holds in `list`, in order.
fn pattern(list: &[(u32, u32)]) -> Vec<u8> {
    list.iter()
        .flat_map(|&(start, count)| start..start + count)
        .flat_map(|lba| [lba as u8; SECTOR])
        .collect()
}

// A source that answers every read with what its function says.
struct Answers(Box<dyn FnMut() -> Result<usize> + Send>);

impl SectorSource for Answers {
    fn read_sectors(&mut self, _: u32, _: u16, _: &mut [u8], _: bool) -> Result<usize> {
        (self.0)()
    }
}

// Every test that spawns the producer (a Drive holder, §2.5) serialises on
// this, so a holder-count assertion never sees another test's producer.
fn serial() -> std::sync::MutexGuard<'static, ()> {
    super::holder_test_lock()
}

// Wait (bounded) for the live Drive-holder count to reach `n`.
fn holders_settle_to(n: usize, bound: Duration) -> bool {
    let t = std::time::Instant::now();
    while crate::halt::live_drive_holders() != n {
        if t.elapsed() > bound {
            return false;
        }
        std::thread::sleep(Duration::from_millis(2));
    }
    true
}

// Drops `shell` on a helper thread and fails if the join does not return.
fn join_returns(shell: PrefetchShell) {
    let (done_tx, done_rx) = bounded::<()>(1);
    std::thread::spawn(move || {
        drop(shell);
        let _ = done_tx.send(());
    });
    done_rx.recv_timeout(PATIENCE).expect("the join is stuck");
}

// More than any test reads: the producer never ends on its own.
const ENDLESS: [(u32, u32); 1] = [(0, u32::MAX)];

// A consumer that walks away, before or after it took batches, releases the producer and its
// Drive-holder slot.
#[test]
fn a_gone_consumer_releases_the_producer() {
    let _serial = serial();
    let before = crate::halt::live_drive_holders();
    for taken in [0, 4] {
        let run = image(
            PatternSource::default(),
            extents(&ENDLESS),
            3,
            &Ctx::default(),
        );
        for _ in 0..taken {
            run.rx.recv_timeout(PATIENCE).expect("batch").expect("ok");
        }
        drop(run.rx);
        join_returns(run.shell);
        assert!(
            holders_settle_to(before, Duration::from_secs(2)),
            "the producer kept its drive-holder slot"
        );
    }
}

/// LP7 (§2.5 "Drive-holding threads"): the producer is a Drive holder; a cancel
/// while it is blocked on a full channel ends it within a slice (holders back
/// to 0) even though the consumer keeps the channel open, and drop joins it.
#[test]
fn a_stop_ends_a_producer_blocked_on_a_full_channel() {
    let _serial = serial();
    let before = crate::halt::live_drive_holders();
    let halt = Halt::new();
    let ctx = Ctx::new(halt.clone());
    let run = image(PatternSource::default(), extents(&ENDLESS), 3, &ctx);
    assert_eq!(
        crate::halt::live_drive_holders(),
        before + 1,
        "the producer runs as a Drive holder"
    );
    // Undrained: the forward channel fills and the producer blocks sending.
    std::thread::sleep(Duration::from_millis(100));
    halt.cancel();
    let ended = holders_settle_to(before, Duration::from_secs(1));
    join_returns(run.shell);
    assert!(
        ended,
        "a cancel must end the blocked producer within a slice"
    );
    drop(run.rx);
}

// The same with a consumer that takes every batch: the producer sees the Stop between reads.
#[test]
fn a_stop_ends_a_producer_whose_batches_are_taken() {
    let _serial = serial();
    let halt = Halt::new();
    let ctx = Ctx::new(halt.clone());
    let run = image(PatternSource::default(), extents(&ENDLESS), 3, &ctx);
    let rx = run.rx;
    let drainer = std::thread::spawn(move || rx.iter().count());
    halt.cancel();
    join_returns(run.shell);
    drainer.join().unwrap();
}

// The reads the producer makes for each extent list and batch: in list order, in whole units
// of 3 sectors but for an extent's tail, never below one unit, and none for an empty extent.
// Judging a tail (clear passes, an encrypted fragment is refused) is the decrypt stage's job.
#[test]
fn reads_follow_the_extents_in_whole_units() {
    type Case<'a> = (&'a [(u32, u32)], u16, &'a [(u32, u16)]);
    let cases: [Case; 8] = [
        (&[(1000, 6), (50, 3)], 3, &[(1000, 3), (1003, 3), (50, 3)]),
        (&[(10, 3), (20, 0), (30, 3)], 3, &[(10, 3), (30, 3)]),
        (&[(0, 9)], 5, &[(0, 3), (3, 3), (6, 3)]),
        (&[(0, 6)], 1, &[(0, 3), (3, 3)]),
        (&[(0, 6)], 2, &[(0, 3), (3, 3)]),
        (&[(100, 8)], 3, &[(100, 3), (103, 3), (106, 2)]),
        (&[(0, 4)], 9, &[(0, 3), (3, 1)]),
        (&[], 3, &[]),
    ];
    let _serial = serial();
    for (list, batch, want) in cases {
        let source = PatternSource::default();
        let calls = source.calls.clone();
        let got = image(source, extents(list), batch, &Ctx::default()).bytes();
        assert!(got == pattern(list), "{list:?}, batch {batch}: bytes");
        assert_eq!(*calls.lock().unwrap(), want, "{list:?}, batch {batch}");
    }
}

// The producer thread must emit a `BytesRead` event per batch, cumulative and
// non-decreasing, reaching the full extent size at EOF — the contract autorip's progress
// bar + stall watchdog depend on.
#[test]
fn producer_emits_bytes_read_per_batch() {
    let _serial = serial();
    let seen = Arc::new(Mutex::new(Vec::<(u64, u64)>::new()));
    let seen_cb = seen.clone();
    let ctx = Ctx::default().with_events(Arc::new(move |ev: &Event<'_>| {
        if let Event::BytesRead { bytes, total } = *ev {
            seen_cb.lock().unwrap().push((bytes, total));
        }
    }));
    let list = extents(&[(0, 12), (12, 12)]);
    image(PatternSource::default(), list, 3, &ctx).bytes();
    // One event per batch, each cumulative, all carrying the summed extent total.
    let want: Vec<(u64, u64)> = (1..=8u64).map(|k| (k * 3 * 2048, 24 * 2048)).collect();
    assert_eq!(*seen.lock().unwrap(), want);
}

// A short read must advance the extent cursor by the sectors actually
// read, not the requested count, or bytes are silently skipped.
#[test]
fn short_read_does_not_desync_stream() {
    let _serial = serial();
    let source = PatternSource {
        short_first: true,
        ..Default::default()
    };
    let got = image(source, extents(&[(0, 9)]), 9, &Ctx::default()).bytes();
    assert!(got == pattern(&[(0, 9)]), "{} bytes", got.len());
}

// An inner source that answers a mid-extent read with `Ok(0)` has quit early: the producer
// must say so, not end the stream, which reads as a clean end of the title.
#[test]
fn inner_source_quitting_early_is_not_reported_as_end_of_stream() {
    let _serial = serial();
    let quits = Answers(Box::new(|| Ok(0)));
    let err = image(quits, extents(&[(0, 9)]), 3, &Ctx::default()).error();
    assert!(err.is_source_terminated(), "{err:?}");
}

// A read returning a byte count that is not a whole number of sectors
// must be rejected — never truncated and advanced, which would split
// a sector and hand decrypt a partial unit.
#[test]
fn non_sector_multiple_read_rejected() {
    let _serial = serial();
    let partial = Answers(Box::new(|| Ok(2048 + 100)));
    let err = image(partial, extents(&[(0, 9)]), 3, &Ctx::default()).error();
    assert_eq!(
        std::io::Error::from(err).kind(),
        std::io::ErrorKind::InvalidInput,
        "split-sector read maps to ExtentNotUnitAligned (InvalidInput)"
    );
}

// An error reaches the consumer as the reader gave it: an OS error keeps its kind, a bad
// sector its status and sense (never a transport failure, which stops a rip), and a transport
// failure stays one.
#[test]
fn a_reader_error_keeps_its_type_across_the_channel() {
    use crate::error::Error;
    use crate::scsi::{SCSI_STATUS_CHECK_CONDITION, SCSI_STATUS_TRANSPORT_FAILURE, ScsiSense};
    let _serial = serial();
    let fails = |error: fn() -> Error| {
        let source = Answers(Box::new(move || Err(error())));
        image(source, extents(&[(100, 9)]), 3, &Ctx::default()).error()
    };
    let denied = fails(|| Error::IoError {
        source: std::io::ErrorKind::PermissionDenied.into(),
    });
    assert_eq!(
        std::io::Error::from(denied).kind(),
        std::io::ErrorKind::PermissionDenied
    );

    let bad_sector = fails(|| Error::DiscRead {
        sector: 100,
        status: Some(SCSI_STATUS_CHECK_CONDITION),
        sense: Some(ScsiSense {
            sense_key: 0x03,
            asc: 0x11,
            ascq: 0x00,
        }),
    });
    assert!(!bad_sector.is_scsi_transport_failure(), "{bad_sector:?}");
    assert!(
        matches!(bad_sector, Error::DiscRead { status: Some(s), .. } if s == 0x02),
        "{bad_sector:?}"
    );
    assert_eq!(
        bad_sector
            .scsi_sense()
            .map(|s| (s.sense_key, s.asc, s.ascq)),
        Some((0x03, 0x11, 0x00)),
        "the drive's sense triple must survive the channel"
    );

    let transport = fails(|| Error::DiscRead {
        sector: 100,
        status: Some(SCSI_STATUS_TRANSPORT_FAILURE),
        sense: None,
    });
    assert!(transport.is_scsi_transport_failure(), "{transport:?}");
}

// A byte view serves its prefix first and ends at the file's real length: the zero-padded
// tail of the last sector is cut, and nothing past it is read.
#[test]
fn a_byte_view_is_its_prefix_and_the_real_length() {
    for (prefix, len) in [
        (0, 3 * 2048 + 700),
        (0, 4 * 2048),
        (0, 1000),
        (700, 3 * 2048 + 100),
    ] {
        let view = ByteView {
            prefix: vec![0xAA; prefix],
            len: len as u64,
        };
        let policy = ReadPolicy::Image { batch: 2 };
        let source = PatternSource::default();
        let list = extents(&[(4, 8)]);
        let got = start(source, list, policy, 1, Some(view), &Ctx::default()).bytes();
        let mut want = vec![0xAA; prefix];
        want.extend_from_slice(&pattern(&[(4, 8)])[..len]);
        assert!(got == want, "prefix {prefix}, len {len}: {}", got.len());
    }
}

// ── Keyed reads ────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────

const UNIT_KEY: [u8; 16] = [0x6B; 16];

// One clear BD-TS unit flagged encrypted, as `(plaintext with CPI cleared, ciphertext)`.
fn keyed_unit() -> (Vec<u8>, Vec<u8>) {
    let unit_len = crate::aacs::content::ALIGNED_UNIT_LEN;
    let mut plain: Vec<u8> = (0..unit_len).map(|i| (i % 249) as u8 | 1).collect();
    for p in plain.chunks_mut(crate::consts::BD_SOURCE_PACKET_BYTES) {
        p[0] |= 0xC0;
        p[4] = 0x47;
    }
    let mut cipher = plain.clone();
    assert!(crate::aacs::content::encrypt_unit(&mut cipher, &UNIT_KEY));
    (crate::aacs::content::cpi_cleared(plain), cipher)
}

// Every file (anchored at an `anchors` LBA) repeats one encrypted unit on its own grid.
struct UnitImage {
    unit: Vec<u8>,
    anchors: Vec<u32>,
    fail_at: Option<u32>,
    panic_at: Option<u32>,
}

impl UnitImage {
    fn new(unit: Vec<u8>, anchors: Vec<u32>) -> Self {
        Self {
            unit,
            anchors,
            fail_at: None,
            panic_at: None,
        }
    }
    fn sector<'a>(unit: &'a [u8], anchors: &[u32], lba: u32) -> &'a [u8] {
        let anchor = anchors
            .iter()
            .rev()
            .find(|&&a| a <= lba)
            .copied()
            .unwrap_or(0);
        let k = ((lba - anchor) % 3) as usize * 2048;
        &unit[k..k + 2048]
    }
}

impl SectorSource for UnitImage {
    fn capacity_sectors(&self) -> u32 {
        u32::MAX
    }
    fn read_sectors(&mut self, lba: u32, count: u16, buf: &mut [u8], _: bool) -> Result<usize> {
        let end = lba as u64 + count as u64;
        if self
            .panic_at
            .is_some_and(|p| (lba as u64..end).contains(&(p as u64)))
        {
            panic!("reader panic (expected by the test)");
        }
        if let Some(f) = self
            .fail_at
            .filter(|&f| (lba as u64..end).contains(&(f as u64)))
        {
            return Err(crate::error::Error::DiscRead {
                sector: f as u64,
                status: None,
                sense: None,
            });
        }
        for (i, s) in buf[..count as usize * 2048].chunks_mut(2048).enumerate() {
            s.copy_from_slice(Self::sector(&self.unit, &self.anchors, lba + i as u32));
        }
        Ok(count as usize * 2048)
    }
}

// The key set's reader over `img`: each `(start, end)` file in `files` is keyed content,
// and `[start, content_end)` of the first is content too (an unkeyed tail fails loud).
fn keyed_reader(
    img: UnitImage,
    files: &[(u32, u32)],
    content_end: Option<u32>,
) -> crate::whole_disc::UnitAligned<crate::sector::DecryptingSectorSource<UnitImage>> {
    let keys = crate::decrypt::DecryptKeys::Aacs {
        unit_keys: vec![(0, UNIT_KEY)],
        format: crate::disc::ContentFormat::BdTs,
    };
    let map = crate::decrypt::AacsKeyMap::key_zero_over(files);
    let mut content: Vec<(u32, u32)> = files.iter().map(|&(s, e)| (s, e - s)).collect();
    if let Some(end) = content_end {
        content[0].1 = end - content[0].0;
    }
    let spans = files.iter().map(|&(s, e)| (s, e - s, s as u64)).collect();
    let keying = crate::sector::Keying::ring(keys, Arc::new(map), None);
    let dec = crate::sector::DecryptingSectorSource::new(img, keying)
        .with_content_ranges(Arc::from(content));
    crate::whole_disc::UnitAligned::new(dec, spans)
}

// The producer's output is byte for byte the plaintext, across two files on different unit
// grids, batch sizes that split them every way, and a live drive's recovering reads.
#[test]
fn keyed_batches_are_the_plaintext() {
    let _serial = serial();
    let (plain, cipher) = keyed_unit();
    let files = [(0u32, 60u32), (61, 151)];
    let want: Vec<u8> = files
        .iter()
        .flat_map(|&(s, e)| s..e)
        .flat_map(|lba| UnitImage::sector(&plain, &[0, 61], lba).to_vec())
        .collect();
    let live = ReadPolicy::Live {
        batch: 15,
        skip_errors: false,
    };
    let images = [3u16, 15, 31, 64, 90].map(|batch| ReadPolicy::Image { batch });
    for policy in images.into_iter().chain([live]) {
        let reader = keyed_reader(UnitImage::new(cipher.clone(), vec![0, 61]), &files, None);
        let list = extents(&[(0, 60), (61, 90)]);
        let got = start(reader, list, policy, 3, None, &Ctx::default()).bytes();
        assert!(got == want, "batch {}: output differs", policy.batch());
    }
}

// A widened read, off the unit grid, keeps its place among the batches on it.
#[test]
fn a_widened_batch_keeps_its_place() {
    let _serial = serial();
    let (plain, cipher) = keyed_unit();
    let reader = keyed_reader(UnitImage::new(cipher, vec![0]), &[(0, 6000)], None);
    // 90 sectors on the unit grid, then 3 off it (widened).
    let list: Vec<(u32, u32)> = (0..10)
        .flat_map(|k| [(k * 300, 90), (k * 300 + 100, 3)])
        .collect();
    let want: Vec<u8> = list
        .iter()
        .flat_map(|&(start, count)| start..start + count)
        .flat_map(|l| UnitImage::sector(&plain, &[0], l).to_vec())
        .collect();
    let got = image(reader, extents(&list), 90, &Ctx::default()).bytes();
    assert!(got == want, "a widened batch left its place");
}

// A failure behind decrypted batches arrives after them, never before, and ends the stream:
// a unit the key set does not open, a read error, and a reader panic, which must not read as
// a clean end.
#[test]
fn a_failure_follows_the_batches_before_it() {
    use crate::error::Error;
    let _serial = serial();
    let (plain, cipher) = keyed_unit();
    let want: Vec<u8> = (0..30)
        .flat_map(|l| UnitImage::sector(&plain, &[0], l).to_vec())
        .collect();
    let ends_with = |fail_at, panic_at, keyed: u32| {
        let mut img = UnitImage::new(cipher.clone(), vec![0]);
        img.fail_at = fail_at;
        img.panic_at = panic_at;
        let reader = keyed_reader(img, &[(0, keyed)], Some(60));
        let run = image(reader, extents(&[(0, 60)]), 15, &Ctx::default());
        let (batches, end) = run.batches();
        assert!(batches.concat() == want, "the batches before the failure");
        end.expect_err("an error, not the end of the input")
    };
    let unkeyed = ends_with(None, None, 30);
    assert_eq!(unkeyed.code(), Error::DecryptFailed.code());
    let unreadable = ends_with(Some(33), None, 60);
    assert!(
        matches!(unreadable, Error::DiscRead { sector: 33, .. }),
        "{unreadable:?}"
    );
    let panicked = ends_with(None, Some(31), 60);
    assert!(
        matches!(panicked, Error::DemuxThreadPanicked),
        "{panicked:?}"
    );
}
