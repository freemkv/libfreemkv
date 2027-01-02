use super::super::{dbp, deluxe, fox};
use super::*;
use crate::test_util::bluray::{disc_with_jar, stored_zip_of};
use crate::testlog::{CapturedEvent, capture};
use udf::Fault;
use udf::fixture::{FaultyDisc, MemDisc, PART_START, build_file_icb_ads, dir, file_with, mount};
use zip::CompressionMethod::{Deflated, Stored};

// Magic, versions, an empty constant pool and an empty body: the smallest class that parses.
const MINIMAL_CLASS: &[u8] = &[
    0xCA, 0xFE, 0xBA, 0xBE, 0, 0, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
];
const MINIMAL_LEN: u64 = MINIMAL_CLASS.len() as u64;

fn zip_of(method: zip::CompressionMethod, entries: &[(&str, &[u8])]) -> Vec<u8> {
    use std::io::Write as _;
    let mut w = zip::ZipWriter::new(Cursor::new(Vec::new()));
    let opts = zip::write::SimpleFileOptions::default().compression_method(method);
    for (name, body) in entries {
        if name.ends_with('/') {
            w.add_directory(*name, opts).expect("add_directory");
        } else {
            w.start_file(*name, opts).expect("start_file");
            w.write_all(body).expect("write");
        }
    }
    w.finish().expect("finish").into_inner()
}

// A picture of `len` bytes, then a class of the dbp framework.
fn dbp_jar(len: usize) -> Vec<u8> {
    let picture = vec![0x5A; len];
    zip_of(
        Stored,
        &[
            ("assets/bg.png", &picture),
            ("com/dbp/B.class", MINIMAL_CLASS),
        ],
    )
}

// Overwrites a field of both headers of a one-entry zip; `at` is its place in the local one.
fn forge(zip: &mut [u8], at: usize, field: &[u8]) {
    let central = memchr::memmem::find(zip, CDFH_SIG).expect("directory");
    for at in [at, central + at + 2] {
        zip[at..at + field.len()].copy_from_slice(field);
    }
}

fn open(bytes: Vec<u8>) -> Jar {
    ZipArchive::new(Cursor::new(bytes.into())).expect("valid zip")
}

// Names of the classes a sweep of `jar` offers.
fn swept(jar: &mut Jar, budget: &mut u64) -> Vec<String> {
    let mut names = Vec::new();
    for_each_class_budgeted(jar, budget, |name, _| names.push(name.to_string()));
    names
}

fn warned(events: &[CapturedEvent], text: &str) -> bool {
    events
        .iter()
        .any(|e| e.level == tracing::Level::WARN && e.message().contains(text))
}

// The declared size (4 GiB) is not trusted: the real bytes are read and parsed.
#[test]
fn a_forged_huge_uncompressed_size_still_parses() {
    let mut zip = zip_of(Stored, &[("Evil.class", MINIMAL_CLASS)]);
    forge(&mut zip, 22, &[0xFF; 4]);
    let mut budget = u64::MAX;
    assert_eq!(swept(&mut open(zip), &mut budget), ["Evil.class"]);
}

#[test]
fn a_class_is_inflated_only_up_to_the_class_cap() {
    let mut class = MINIMAL_CLASS.to_vec();
    class.resize(65 << 20, 0);
    let mut jar = open(zip_of(Deflated, &[("Big.class", &class)]));
    let mut budget = u64::MAX;
    swept(&mut jar, &mut budget);
    assert_eq!(u64::MAX - budget, 64 << 20);
}

// A Deflated entry far larger than the cap must stop inflating at the cap.
// The post-read budget check alone would return the same visible result.
#[test]
fn deflated_entry_is_inflated_only_up_to_the_cap() {
    let mut jar = open(zip_of(Deflated, &[("big.xml", &[7; 1 << 20])]));
    let mut budget = u64::MAX;
    let got = try_each_resource_checked(
        &mut jar,
        |_| true,
        1000,
        &mut budget,
        |_, bytes| Some(bytes?.len()),
    );
    assert_eq!(got, Some(1000));
    assert!((1000..8192).contains(&(u64::MAX - budget)));
}

// Only the entry asked for is offered and charged: no class in any case, no directory, nothing
// the name filter rejects.
#[test]
fn a_resource_walk_offers_and_charges_only_what_is_wanted() {
    let xml = b"<dcx><disc/></dcx>";
    let mut jar = open(zip_of(
        Stored,
        &[
            ("com/x/Menu.class", MINIMAL_CLASS),
            ("com/x/Menu.CLASS", MINIMAL_CLASS),
            ("assets/", b""),
            ("menu/bg.png", &[0; 64 * 1024]),
            ("00000/dcx.xml", xml),
        ],
    ));
    let mut seen = Vec::new();
    let mut budget = 1_000_000u64;
    let _: Option<()> = try_each_resource_checked(
        &mut jar,
        |n| !n.ends_with(".png"),
        1024,
        &mut budget,
        |name, bytes| {
            seen.push((name.to_string(), bytes?.to_vec()));
            None
        },
    );
    assert_eq!(seen, [("00000/dcx.xml".to_string(), xml.to_vec())]);
    assert_eq!(budget, 1_000_000 - xml.len() as u64);
}

#[test]
fn is_jar_matches_files_with_a_case_insensitive_extension() {
    for (name, is_dir, want) in [
        ("00000.jar", false, true),
        ("00000.JAR", false, true),
        ("00000.jar", true, false),
        ("00000.xml", false, false),
    ] {
        let entry = udf::DirEntry {
            name: name.to_string(),
            is_dir,
            meta_lba: 0,
            size: 0,
            entries: Vec::new(),
        };
        assert_eq!(super::super::is_file(&entry, ".jar"), want, "{name}");
    }
}

// Inflated bytes are charged to the shared budget; once it is spent the walk stops and the
// entry it cannot cover is not offered. One that exactly fills it is complete.
#[test]
fn budget_bounds_total_inflation() {
    let mut class = MINIMAL_CLASS.to_vec();
    class.resize(4096, 0);
    let mut jar = open(zip_of(Stored, &[("A.class", &class), ("B.class", &class)]));
    for (start, visited, left) in [
        (100, 0, 0),
        (4096, 1, 0),
        (8191, 1, 0),
        (8192, 2, 0),
        (1_000_000, 2, 1_000_000 - 8192),
    ] {
        let mut budget = start;
        let names = swept(&mut jar, &mut budget);
        assert_eq!((names.len(), budget), (visited, left), "{start}");
    }
}

// Three classes of 50 MiB each: the third is past the 128 MiB of one parse.
#[test]
fn one_parse_inflates_at_most_its_budget() {
    let mut class = MINIMAL_CLASS.to_vec();
    class.resize(50 << 20, 0);
    let names = ["A.class", "B.class", "C.class"];
    let mut jar = open(zip_of(Deflated, &names.map(|name| (name, &class[..]))));
    let mut budget = PARSE_INFLATE_BUDGET;
    assert_eq!(swept(&mut jar, &mut budget).len(), 2);
}

// Counts sectors read through it.
struct Counting<'a>(&'a mut MemDisc, u64);

impl SectorRead for Counting<'_> {
    fn read_sectors(&mut self, lba: u32, buf: &mut [u8], retry: bool) -> std::io::Result<usize> {
        self.1 += (buf.len() / 2048) as u64;
        self.0.read_sectors(lba, buf, retry)
    }

    fn capacity_sectors(&self) -> u32 {
        0
    }
}

const DETECTORS: [fn(&mut dyn SectorRead, &UdfFs) -> bool; 3] =
    [dbp::detect, deluxe::detect, fox::detect];

// Framework detection answers from each jar's central directory: a large jar's entry data is
// never read, also when bytes before the zip shift the offsets its end record states.
#[test]
fn framework_detect_reads_only_the_central_directory() {
    let zip = zip_of(
        Stored,
        &[
            ("assets/bg.png", &[0x5A; 1 << 20]),
            ("com/bydeluxe/A.class", MINIMAL_CLASS),
            ("com/dbp/B.class", MINIMAL_CLASS),
            ("com/foxbd/C.class", MINIMAL_CLASS),
        ],
    );
    for prepended in [0, 1000] {
        let jar = [vec![0xA5; prepended], zip.clone()].concat();
        let (mut disc, udf) = disc_with_jar(jar);
        for detect in DETECTORS {
            let mut counting = Counting(&mut disc, 0);
            assert!(detect(&mut counting, &udf));
            assert!(counting.1 < 128, "{} of 512 sectors read", counting.1);
        }
    }
}

// A large jar the in-place check rejects (its real sizes are in a ZIP64 record) but the zip
// reader opens still detects, from a whole read.
#[test]
fn framework_detect_falls_back_when_in_place_open_fails() {
    let mut buf = dbp_jar(100 * 1024);
    // Move the sizes to a ZIP64 end record and its locator.
    let eocd = buf.len() - 22;
    let le32 = |o: usize| u32::from_le_bytes(buf[o..o + 4].try_into().expect("4 bytes"));
    let (cd_size, cd_offset) = (le32(eocd + 12).into(), le32(eocd + 16).into());
    let mut z64 = b"PK\x06\x06".to_vec();
    z64.extend(44u64.to_le_bytes());
    z64.extend([45, 0, 45, 0]); // versions
    z64.extend([0u8; 8]); // disk numbers
    for v in [2, 2, cd_size, cd_offset] {
        z64.extend(u64::to_le_bytes(v));
    }
    z64.extend(ZIP64_LOCATOR_SIG);
    z64.extend([0u8; 4]);
    z64.extend((eocd as u64).to_le_bytes());
    z64.extend(1u32.to_le_bytes());
    buf[eocd + 12..eocd + 20].fill(0xFF);
    buf.splice(eocd..eocd, z64);
    assert!(ZipArchive::new(Cursor::new(buf.clone())).is_ok());
    let (mut disc, udf) = disc_with_jar(buf);
    assert!(any_jar_has_prefix(&mut disc, &udf, DBP_PREFIX));
}

// Sectors read to visit the one jar of a disc, a dbp one.
fn visit_cost(disc: &mut MemDisc, udf: &UdfFs) -> u64 {
    let mut counting = Counting(disc, 0);
    let held = visit_jars(&mut counting, udf, |_, jar| {
        Some(has_path_prefix(jar?, DBP_PREFIX))
    });
    assert_eq!(held, Some(true));
    counting.1
}

// Inside one jar cache, every parser that opens a jar shares one read of it: a second
// whole-jar visit and a detect read nothing more; outside the cache each visit reads.
#[test]
fn jar_cache_reads_each_jar_once_per_scan() {
    let (mut disc, udf) = disc_with_jar(dbp_jar(256 * 1024));
    let uncached = visit_cost(&mut disc, &udf);
    assert!(uncached > 0);
    assert_eq!(visit_cost(&mut disc, &udf), uncached);
    with_jar_cache(|| {
        assert_eq!(visit_cost(&mut disc, &udf), uncached, "the first visit");
        assert_eq!(visit_cost(&mut disc, &udf), 0, "a second visit");
        let mut counting = Counting(&mut disc, 0);
        assert!(any_jar_has_prefix(&mut counting, &udf, DBP_PREFIX));
        assert!(!any_jar_has_prefix(&mut counting, &udf, FOX_PREFIX));
        assert_eq!(counting.1, 0, "a detect re-read a cached jar");
    });
    assert_eq!(
        visit_cost(&mut disc, &udf),
        uncached,
        "the cache outlived its scope"
    );
    with_jar_cache(|| {
        scan_cache(|cache| cache.bytes = MAX_CACHED_JAR_BYTES);
        assert_eq!(visit_cost(&mut disc, &udf), uncached);
        assert_eq!(visit_cost(&mut disc, &udf), uncached, "past the cache cap");
    });
}

// A kept sweep replays exactly as a fresh sweep of the jar: same classes offered in the
// same order, same budget left, the same stopping point when the budget runs out.
#[test]
fn kept_class_sweep_replays_like_a_fresh_sweep() {
    let names = ["a/A.class", "b/B.class", "notes.txt", "c/C.class"];
    let mut jar = open(zip_of(Stored, &names.map(|n| (n, MINIMAL_CLASS))));
    let parsed = ClassFile::parse(MINIMAL_CLASS).expect("class").heap_bytes();
    let starts = [
        u64::MAX,
        2 * MINIMAL_LEN,
        2 * MINIMAL_LEN + 1,
        MINIMAL_LEN - 1,
        0,
    ];
    // Every class held parsed, the first alone, and none: the replay is the same.
    let rooms = [MAX_SWEEP_PARSED_BYTES, parsed, 0];
    for (start, room) in starts.into_iter().flat_map(|s| rooms.map(|r| (s, r))) {
        let mut fresh_budget = start;
        let fresh = swept(&mut jar, &mut fresh_budget);
        let mut kept_budget = start;
        let mut first = Vec::new();
        let sweep = ClassSweep::record_within(&mut jar, &mut kept_budget, room, |n, _| {
            first.push(n.to_string())
        });
        let held = |e: &&SweptClass| matches!(e.class, KeptClass::Parsed(_));
        assert_eq!(
            sweep.entries.iter().filter(held).count(),
            sweep.entries.len().min(room / parsed),
            "parsed classes held at {start} in {room}"
        );
        assert_eq!(
            (first, kept_budget),
            (fresh, fresh_budget),
            "record at {start}"
        );
        // A second pass charges the budget the first one left, as a fresh re-sweep would.
        let again = swept(&mut jar, &mut fresh_budget);
        let mut replayed = Vec::new();
        sweep.for_each(&mut kept_budget, |n, _| replayed.push(n.to_string()));
        assert_eq!(
            (replayed, kept_budget),
            (again, fresh_budget),
            "replay at {start}"
        );
        let is_b = |n: &str| n == "b/B.class";
        let fresh_hit = walk_entries(
            &mut jar,
            is_b,
            MAX_CLASS_BYTES,
            &mut fresh_budget,
            |_, _, bytes, _| ClassFile::parse(bytes?).map(|_| ()),
        );
        let kept_hit = sweep.try_class("b/B.class", &mut kept_budget, |_| Some(()));
        assert_eq!(
            (kept_hit, kept_budget),
            (fresh_hit, fresh_budget),
            "by name at {start}"
        );
    }
}

// A class file of a few dense constant-pool entries parses to many times its size: a sweep
// holds parsed classes up to its cap and the bytes of the rest, and still replays them all.
#[test]
fn a_kept_sweep_bounds_the_parsed_classes_it_holds() {
    // 65534 CONSTANT_Class entries of 3 bytes each, then an empty class body.
    let mut class = vec![0xCA, 0xFE, 0xBA, 0xBE, 0, 0, 0, 52, 0xFF, 0xFF];
    class.extend([7u8, 0, 1].repeat(65_534));
    class.extend([0u8; 14]);
    let parsed = ClassFile::parse(&class).expect("class").heap_bytes();
    assert!(parsed > 4 * class.len(), "{parsed} of {}", class.len());
    let names = ["0.class", "1.class", "2.class", "3.class", "4.class"];
    let mut jar = open(zip_of(Deflated, &names.map(|n| (n, &class[..]))));
    let room = 2 * parsed + parsed / 2;
    let mut budget = PARSE_INFLATE_BUDGET;
    let sweep = ClassSweep::record_within(&mut jar, &mut budget, room, |_, _| {});
    let held: usize = sweep
        .entries
        .iter()
        .map(|e| match &e.class {
            KeptClass::Parsed(c) => c.heap_bytes(),
            KeptClass::Bytes(_) | KeptClass::Unusable => 0,
        })
        .sum();
    assert_eq!(held, 2 * parsed, "two fit in {room}");
    let mut replayed = 0;
    sweep.for_each(&mut budget, |_, c| {
        assert_eq!(c.constant_pool.iter().count(), 65_535);
        replayed += 1;
    });
    assert_eq!(replayed, 5);
    assert_eq!(budget, PARSE_INFLATE_BUDGET - 10 * class.len() as u64);
}

// The archive offset the in-place check finds for `file`.
fn tail_offset(file: Vec<u8>) -> Option<u64> {
    let size = file.len() as u64;
    ChunkReader::new(Cursor::new(file), size).zip_tail_offset()
}

// A file in two pieces, the second one from `split` on: no read crosses it.
struct TwoPieces {
    file: Cursor<Vec<u8>>,
    split: u64,
}

impl Read for TwoPieces {
    fn read(&mut self, out: &mut [u8]) -> std::io::Result<usize> {
        let most = match self.split.checked_sub(self.file.position()) {
            Some(left) if left > 0 => out.len().min(left as usize),
            _ => out.len(),
        };
        self.file.read(&mut out[..most])
    }
}

impl Seek for TwoPieces {
    fn seek(&mut self, to: SeekFrom) -> std::io::Result<u64> {
        self.file.seek(to)
    }
}

#[test]
fn a_tail_split_over_two_extents_opens() {
    let jar = zip_of(Stored, &[("a.bin", &[0x5A; 4096])]);
    let size = jar.len() as u64;
    let pieces = TwoPieces {
        file: Cursor::new(jar),
        split: 2048,
    };
    let offset = ChunkReader::new(pieces, size).zip_tail_offset();
    assert_eq!(offset, Some(0));
}

// A chunk read backwards may end at the border between two pieces, before the byte it is for.
#[test]
fn a_backward_read_over_the_border_of_two_pieces_gives_the_right_bytes() {
    let body: Vec<u8> = (0..40 * 2048u32).map(|n| (n / 2048) as u8).collect();
    let size = body.len() as u64;
    let pieces = TwoPieces {
        file: Cursor::new(body),
        split: 20 * 2048,
    };
    let mut reader = ChunkReader::new(pieces, size);
    for sector in [39u64, 25, 19, 0] {
        let mut byte = [0u8];
        reader.seek(SeekFrom::Start(sector * 2048)).expect("seek");
        reader.read_exact(&mut byte).expect("read");
        assert_eq!(u64::from(byte[0]), sector);
    }
}

// An end-of-central-directory record.
fn eocd(cd_size: u32, cd_offset: u32, comment: u16) -> Vec<u8> {
    let mut out = EOCD_SIG.to_vec();
    out.extend([0u8; 8]); // disk numbers and entry counts
    out.extend(cd_size.to_le_bytes());
    out.extend(cd_offset.to_le_bytes());
    out.extend(comment.to_le_bytes());
    out
}

#[test]
fn an_oversized_central_directory_is_refused() {
    let big = 17 * 1024 * 1024;
    let mut file = vec![0u8; big];
    file[..4].copy_from_slice(CDFH_SIG);
    file.extend(eocd(big as u32, 0, 0));
    assert_eq!(tail_offset(file), None, "a 17 MiB directory");

    let mut file = CDFH_SIG.to_vec();
    file.extend(b"PK\x06\x07");
    file.extend([0u8; 16]);
    file.extend(eocd(4, 0, 0));
    assert_eq!(tail_offset(file), None, "a ZIP64 locator");

    // A comment this long puts the locator's place before the tail that is read.
    let mut file = vec![0u8; 100];
    file[..4].copy_from_slice(CDFH_SIG);
    file.extend(eocd(50, 0, u16::MAX));
    file.resize(file.len() + usize::from(u16::MAX), 0);
    assert_eq!(tail_offset(file), None, "a hidden ZIP64 locator");

    // The stated size is small; the entry count is walked from the directory's start.
    let mut file = vec![0u8; big];
    file[..4].copy_from_slice(CDFH_SIG);
    file.extend(eocd(46, 0, 0));
    assert_eq!(tail_offset(file), None, "an understated directory size");

    // The later record is the zip reader's, whatever size it states.
    for (size, locator) in [(u32::MAX, true), (u32::MAX - 1, false)] {
        let mut file = CDFH_SIG.to_vec();
        file.extend(eocd(4, 0, 0));
        if locator {
            file.extend(b"PK\x06\x07");
            file.extend([0u8; 16]);
        }
        file.extend(eocd(size, 0, 0));
        assert_eq!(tail_offset(file), None, "a later record of size {size:#x}");
    }

    // The zip reader falls back to an earlier record when the later one does not parse.
    let mut file = vec![0u8; big];
    file[..4].copy_from_slice(CDFH_SIG);
    file.extend(eocd(4, 0, 0));
    let at = file.len() as u32;
    file.extend(CDFH_SIG);
    file.extend(eocd(4, at, 0));
    assert_eq!(
        tail_offset(file),
        None,
        "an earlier record far from the end"
    );
}

// The file states more than it gives.
#[test]
fn a_short_read_is_not_file_data() {
    let mut file = ChunkReader::new(Cursor::new(Vec::<u8>::new()), 4096);
    let mut out = [0u8; 16];
    let err = std::io::Read::read(&mut file, &mut out).expect_err("short read");
    assert_eq!(err.kind(), std::io::ErrorKind::UnexpectedEof);
}

// Empty stored deflate blocks: input that yields no output.
#[test]
fn an_entry_that_inflates_to_nothing_is_still_charged() {
    let mut payload = [0u8, 0, 0, 0xFF, 0xFF].repeat(2000);
    payload.extend([1, 0, 0, 0xFF, 0xFF]);
    let mut zip = zip_of(Stored, &[("menu.xml", &payload)]);
    forge(&mut zip, 8, &[8]); // method: deflate
    forge(&mut zip, 14, &[0; 4]); // CRC of the empty output
    forge(&mut zip, 22, &[0; 4]); // and its size
    let start = 1u64 << 20;
    let mut budget = start;
    let _: Option<()> =
        try_each_resource_checked(&mut open(zip), |_| true, 1024, &mut budget, |_, _| None);
    let charged = start - budget;
    assert!(charged >= payload.len() as u64, "charged {charged}");
}

#[test]
fn detectors_share_one_read_of_a_large_jar() {
    let (mut disc, udf) = disc_with_jar(dbp_jar(100 * 1024));
    with_jar_cache(|| {
        assert!(dbp::detect(&mut disc, &udf));
        let mut counting = Counting(&mut disc, 0);
        assert!(!deluxe::detect(&mut counting, &udf));
        assert!(!fox::detect(&mut counting, &udf));
        assert_eq!(counting.1, 0);
    });
}

#[test]
fn jar_reads_are_bounded_per_scan() {
    let (mut disc, udf) = disc_with_jar(dbp_jar((32 << 20) - (64 << 10)));
    let budget: u64 = 64 << 20;
    with_jar_cache(|| {
        scan_cache(|cache| {
            // Nothing is kept, so every use reads the jar again.
            cache.bytes = MAX_CACHED_JAR_BYTES;
            cache.reads_left = budget;
        });
        let mut counting = Counting(&mut disc, 0);
        for _ in 0..4 {
            let _: Option<()> = visit_jars(&mut counting, &udf, |_, _| None);
        }
        assert!(counting.1 > 0);
        assert!(counting.1 <= budget / 2048, "read {} sectors", counting.1);
    });
}

#[test]
fn a_jar_costs_no_more_than_its_stated_size() {
    let jar = zip_of(Stored, &[("a/b", &[0x5A; 5000])]);
    let size = jar.len();
    let (mut disc, udf) = disc_with_jar(jar);
    // The File Entry now allocates 4 MiB; the listing keeps the stated size.
    disc.put_bytes(
        PART_START + 32,
        &build_file_icb_ads(&[(4000, 4 << 20)], true),
    );
    with_jar_cache(|| {
        let mut counting = Counting(&mut disc, 0);
        let opened = visit_jars(&mut counting, &udf, |_, jar| Some(jar.is_some()));
        assert_eq!(opened, Some(true));
        let most = size.div_ceil(2048) as u64 + 8;
        assert!(counting.1 <= most, "read {} sectors", counting.1);
        let held = scan_cache(|cache| cache.jars.values().map(|b| b.0.capacity()).sum());
        let held: usize = held.expect("cache");
        assert!(
            held <= size.next_multiple_of(2048),
            "held {held} for {size}"
        );
    });
}

#[test]
fn in_place_jar_reads_are_bounded_per_scan() {
    let (mut disc, udf) = disc_with_jar(dbp_jar(1 << 20));
    let budget: u64 = 1 << 20;
    with_jar_cache(|| {
        scan_cache(|cache| cache.reads_left = budget);
        let mut counting = Counting(&mut disc, 0);
        for _ in 0..4 {
            let _: Option<()> = visit_jars_limited(&mut counting, &udf, 0, |_, jar| {
                if let Ok(mut entry) = jar?.by_index(0) {
                    let _ = std::io::copy(&mut entry, &mut std::io::sink());
                }
                None
            });
        }
        assert!(read_budget_spent());
        // The File Entry reads are not charged.
        let most = budget / 2048 + 64;
        assert!(counting.1 <= most, "read {} sectors", counting.1);
    });
}

// Also one that is no archive, and by every framework's detector.
#[test]
fn a_jar_is_parsed_once_per_scan() {
    let parsed = |jar: Vec<u8>, use_it: &dyn Fn(&mut MemDisc, &UdfFs)| {
        let (mut disc, udf) = disc_with_jar(jar);
        ZIPS_PARSED.with(|n| n.set(0));
        with_jar_cache(|| use_it(&mut disc, &udf));
        ZIPS_PARSED.with(|n| n.get())
    };
    let visited = parsed(dbp_jar(16), &|disc, udf| {
        let opened = visit_jars(disc, udf, |_, jar| Some(jar.is_some()));
        assert_eq!(opened, Some(true));
    });
    assert_eq!(visited, 1);
    let searched = parsed(vec![0u8; 4096], &|disc, udf| {
        for prefix in FRAMEWORKS {
            assert!(!any_jar_has_prefix(disc, udf, prefix));
        }
    });
    assert_eq!(searched, 1);
}

#[test]
fn a_jar_that_is_no_zip_is_reported() {
    for size in [4096, 100 * 1024] {
        let (mut disc, udf) = disc_with_jar(vec![0u8; size]);
        let (hit, events) = capture(|| any_jar_has_prefix(&mut disc, &udf, DBP_PREFIX));
        assert!(!hit);
        let told = |e: &CapturedEvent| {
            e.level == tracing::Level::WARN
                && e.field("jar").is_some_and(|j| j.contains("00000.jar"))
        };
        assert!(events.iter().any(told), "{size}");
    }
}

// On a drive every request costs time: the directory at the end of a jar is read with one.
#[test]
fn a_detect_in_place_reads_the_end_of_the_jar_with_one_request() {
    let jar = dbp_jar(200 * 1024);
    assert_ne!(jar.len() % 2048, 0);
    let (disc, udf) = disc_with_jar(jar);
    let mut disc = FaultyDisc::new(disc, &[], Fault::Sector, 0);
    assert!(any_jar_has_prefix(&mut disc, &udf, DBP_PREFIX));
    let data = disc.reads.iter().filter(|&&l| l >= PART_START + 4000);
    assert_eq!(data.count(), 1);
}

#[test]
fn a_small_jar_that_cannot_be_read_is_asked_for_once() {
    let (disc, udf) = disc_with_jar(dbp_jar(16));
    let bad = PART_START + 4000;
    let mut disc = FaultyDisc::new(disc, &[bad], Fault::Sector, 0);
    assert!(!any_jar_has_prefix(&mut disc, &udf, DBP_PREFIX));
    assert_eq!(disc.reads.iter().filter(|&&l| l == bad).count(), 1);
}

#[test]
fn a_jar_with_too_many_entries_is_not_opened() {
    for (count, want) in [(10_000, true), (65_536, false)] {
        let mut entries: Vec<(String, Vec<u8>)> =
            (1..count).map(|n| (format!("a/{n}"), Vec::new())).collect();
        entries.push(("com/dbp/x.class".to_string(), Vec::new()));
        let (mut disc, udf) = disc_with_jar(stored_zip_of(&entries));
        let (hit, events) = capture(|| any_jar_has_prefix(&mut disc, &udf, DBP_PREFIX));
        assert_eq!(hit, want, "{count}");
        assert_eq!(warned(&events, "too many entries"), !want, "{count}");
    }
}

// A jar in memory that counts the bytes read from it.
struct Tallied(Cursor<Vec<u8>>, Rc<Cell<u64>>);

impl Read for Tallied {
    fn read(&mut self, out: &mut [u8]) -> std::io::Result<usize> {
        let n = self.0.read(out)?;
        self.1.set(self.1.get() + n as u64);
        Ok(n)
    }
}

impl Seek for Tallied {
    fn seek(&mut self, to: SeekFrom) -> std::io::Result<u64> {
        self.0.seek(to)
    }
}

// `headers` directory headers, then `records` end records: each starts one header later than the
// one before it and states an entry more than there are.
fn jar_of_failing_records(headers: u16, records: u32) -> Vec<u8> {
    let mut jar = Vec::new();
    for _ in 0..headers {
        jar.extend(CDFH_SIG);
        jar.resize(jar.len() + 42, 0);
    }
    for k in 0..records {
        let mut record = eocd(46, k * 46, 0);
        for at in [8, 10] {
            record[at..at + 2].copy_from_slice(&(headers + 1).to_le_bytes());
        }
        jar.extend(record);
    }
    jar
}

// ZIP64 end records back to back, each stating all that follows it but one byte.
fn jar_of_zip64_records(records: u64) -> Vec<u8> {
    let locator = records * 56;
    let mut jar = Vec::new();
    for n in 0..records {
        jar.extend(b"PK\x06\x06");
        jar.extend((locator - n * 56 - 13).to_le_bytes());
        jar.resize(jar.len() + 44, 0);
    }
    jar.extend(ZIP64_LOCATOR_SIG);
    jar.extend([0u8; 12]); // disk 0; the search starts at 0
    jar.extend(1u32.to_le_bytes());
    let mut record = eocd(0, 0, 0);
    record[10..12].fill(0xFF);
    jar.extend(record);
    jar
}

#[test]
fn opening_a_crafted_jar_reads_a_bounded_amount() {
    for jar in [
        jar_of_failing_records(2500, 800),
        jar_of_zip64_records(4096),
    ] {
        let most = 2 * jar.len() as u64 + (33 << 20);
        let read = Rc::new(Cell::new(0));
        assert!(open_zip(Tallied(Cursor::new(jar), read.clone())).is_none());
        assert!(read.get() <= most, "read {} of {most}", read.get());
    }
}

#[test]
fn opening_a_crafted_jar_in_place_is_bounded_too() {
    let (mut disc, udf) = disc_with_jar(jar_of_failing_records(2500, 800));
    let (opened, events) =
        capture(|| visit_jars_limited(&mut disc, &udf, 0, |_, jar| Some(jar.is_some())));
    assert_eq!(opened, Some(false));
    assert!(warned(&events, "costs too much"));
}

#[test]
fn an_open_jar_is_read_without_the_opening_limit() {
    let mut jar = open_zip(Cursor::new(dbp_jar(1 << 20))).expect("jar");
    for _ in 0..40 {
        let mut entry = jar.by_index(0).expect("entry");
        let n = std::io::copy(&mut entry, &mut std::io::sink()).expect("read");
        assert_eq!(n, 1 << 20);
    }
}

// Eight jars that each cost the whole per-open cap: the scan stops opening them.
#[test]
fn opening_jars_is_bounded_per_scan() {
    let jar = jar_of_failing_records(2500, 800);
    let files = (0..8u32)
        .map(|n| {
            let name = format!("{n:05}.jar");
            file_with(&name, 40 + n, 4000 + 100 * n, jar.clone(), true)
        })
        .collect();
    let jar_dir = dir("JAR", 30, files, vec![]);
    let root = dir("", 10, vec![], vec![dir("BDMV", 20, vec![], vec![jar_dir])]);
    let (mut disc, udf) = mount(&root);
    let (hit, events) =
        capture(|| with_jar_cache(|| any_jar_has_prefix(&mut disc, &udf, DBP_PREFIX)));
    assert!(!hit);
    let costly = events
        .iter()
        .filter(|e| e.message().contains("costs too much"))
        .count();
    assert!(costly <= 5, "{costly}");
}

// A jar a parser claimed and found nothing in is not "no parser matched".
#[test]
fn a_detected_jar_without_labels_is_reported_as_detected() {
    let (mut disc, udf) = disc_with_jar(dbp_jar(0));
    let ((labels, _), events) =
        capture(|| super::super::extract(&mut disc, &udf, &Default::default()));
    assert!(labels.is_empty());
    let logged = |text: &str| events.iter().any(|e| e.message().contains(text));
    assert!(logged("produced no labels"), "{events:?}");
    assert!(!logged("no label parser matched"), "{events:?}");
}

// A stored zip of one empty entry whose directory lists it `headers` times, each with `extra`
// bytes of extra fields.
fn zip_with_extra_fields(headers: u16, extra: u16) -> Vec<u8> {
    let mut jar = b"PK\x03\x04".to_vec();
    jar.resize(30, 0);
    let cd_offset = jar.len() as u32;
    for n in 0..headers {
        let name = format!("com/dbp/{n}");
        let mut header = CDFH_SIG.to_vec();
        header.resize(46, 0);
        header[4] = 20;
        header[6] = 20;
        header[28..30].copy_from_slice(&(name.len() as u16).to_le_bytes());
        header[30..32].copy_from_slice(&extra.to_le_bytes());
        jar.extend(header);
        jar.extend(name.as_bytes());
        jar.resize(jar.len() + usize::from(extra), 0);
    }
    let cd_size = jar.len() as u32 - cd_offset;
    let mut end = eocd(cd_size, cd_offset, 0);
    for at in [8, 10] {
        end[at..at + 2].copy_from_slice(&headers.to_le_bytes());
    }
    jar.extend(end);
    jar
}

// The zip reader holds a value for every extra field: too many of their bytes are refused, from
// a jar read whole and from one opened in place.
#[test]
fn a_jar_with_huge_extra_fields_is_not_opened() {
    for (headers, extra, opens) in [(70, 65_532, false), (1000, 36, true)] {
        for in_memory_max in [IN_MEMORY_JAR_BYTES, 0] {
            let (mut disc, udf) = disc_with_jar(zip_with_extra_fields(headers, extra));
            let (opened, events) = capture(|| {
                visit_jars_limited(&mut disc, &udf, in_memory_max, |_, jar| Some(jar.is_some()))
            });
            assert_eq!(opened, Some(opens), "{headers} up to {in_memory_max}");
            assert_eq!(warned(&events, "too many extra fields"), !opens);
        }
    }
}

// Only the end of all reading keeps a jar from a second try in place: a damaged one still gives its
// classes, and a source that is gone is not asked again.
#[test]
fn a_failed_jar_is_tried_in_place_unless_the_source_is_gone() {
    for (fault, opens) in [
        (Fault::Sector, true),
        (Fault::NoAnswer, true),
        (Fault::Source, true),
        (Fault::Ended, false),
    ] {
        let (disc, udf) = disc_with_jar(dbp_jar(200 * 1024));
        let mut disc = FaultyDisc::new(disc, &[PART_START + 4000 + 40], fault, 0);
        let opened = visit_jars(&mut disc, &udf, |_, jar| Some(jar.is_some()));
        assert_eq!(opened, Some(opens), "{fault:?}");
        assert_eq!(disc.failed_at != Some(disc.reads.len()), opens, "{fault:?}");
    }
}

// On a live drive each failed read can be a timeout: one jar costs a few, however many of its
// classes lie beside the bad sector.
#[test]
fn a_jar_beside_a_bad_sector_costs_a_few_failed_reads() {
    // How many of the jar's classes are read, and how many reads fail.
    let read_around = |classes: u32, sectors: &[u32]| {
        let mut entries: Vec<(String, Vec<u8>)> = (0..classes)
            .map(|n| (format!("com/dbp/C{n}.class"), MINIMAL_CLASS.to_vec()))
            .collect();
        entries.push(("assets/bg.png".to_string(), vec![7; 200 * 1024]));
        let (disc, udf) = disc_with_jar(stored_zip_of(&entries));
        let at: Vec<u32> = sectors.iter().map(|s| PART_START + 4000 + s).collect();
        let mut disc = FaultyDisc::new(disc, &at, Fault::Sector, 0);
        let (mut read, mut budget) = (0, PARSE_INFLATE_BUDGET);
        let _: Option<()> = visit_jars(&mut disc, &udf, |_, jar| {
            for_each_class_budgeted(jar?, &mut budget, |_, _| read += 1);
            None
        });
        (read, disc.failures)
    };
    // In the picture.
    let (read, failed) = read_around(200, &[20]);
    assert!(failed <= 5, "{failed}");
    assert_eq!(read, 200);
    // Under the classes: those on the sector are lost, no more.
    let (read, failed) = read_around(200, &[3]);
    assert!(failed <= 5, "{failed}");
    assert!((100..200).contains(&read), "{read}");

    let bad: Vec<u32> = (0..20).map(|n| 2 * n + 1).collect();
    let (read, failed) = read_around(2000, &bad);
    // The whole read, then the jar's own cap.
    assert_eq!(failed, 5);
    assert!(read > 0, "{read}");
}

// A path leads to the first of two files of one name: the size of the second is not that file's.
#[test]
fn two_jars_of_one_name_cost_no_more_than_their_size() {
    const BUDGET: u64 = 2 << 20;
    let (first, second) = (dbp_jar(100_000), dbp_jar(100_001));
    assert_ne!(first.len() % 2048, 0, "the first ends inside a sector");
    let jars = vec![
        file_with("A.jar", 40, 4000, first, true),
        file_with("a.jar", 41, 5000, second, true),
    ];
    let bdmv = dir("BDMV", 20, vec![], vec![dir("JAR", 30, jars, vec![])]);
    let (mut disc, udf) = mount(&dir("", 10, vec![], vec![bdmv]));
    with_jar_cache(|| {
        scan_cache(|cache| cache.reads_left = BUDGET);
        let mut opened = Vec::new();
        let _: Option<()> = visit_jars_limited(&mut disc, &udf, 0, |_, jar| {
            opened.push(jar.is_some());
            None
        });
        assert_eq!(opened, [true, true]);
        let left = scan_cache(|cache| cache.reads_left).expect("in a scan");
        assert!(left > BUDGET / 2, "{left}");
    });
}

// A file that ends before the byte asked for, in the same sector, is read for it once.
#[test]
fn a_file_shorter_than_its_size_is_not_read_again_and_again() {
    const BUDGET: u64 = 100 * 2048;
    with_jar_cache(|| {
        scan_cache(|cache| cache.reads_left = BUDGET);
        let mut jar = ChunkReader::new(Cursor::new(vec![7u8; 100]), 2000);
        jar.seek(SeekFrom::Start(150)).expect("seek");
        let got = jar.read(&mut [0; 4]).map_err(|e| e.kind());
        assert_eq!(got, Err(std::io::ErrorKind::UnexpectedEof));
        assert_eq!(scan_cache(|cache| cache.reads_left), Some(BUDGET - 2048));
    });
}

// Past the size that is read whole a jar has one way to be opened, and it is tried once.
#[test]
fn a_large_jar_that_is_no_zip_is_read_by_one_pass_of_a_scan() {
    let name = ["00000.jar".to_string()];
    let size = IN_MEMORY_JAR_BYTES + 1;
    let (mut disc, udf) = crate::labels::read_budget_tests::repeats("JAR", &name, b"", size);
    with_jar_cache(|| {
        let _: Option<()> = visit_jars(&mut disc, &udf, |_, jar| {
            assert!(jar.is_none());
            None
        });
        let reads = disc.reads.len();
        assert!(reads > 0);
        for pass in DETECTORS {
            assert!(!pass(&mut disc, &udf));
        }
        assert_eq!(disc.reads.len(), reads);
    });
}

// A jar that cannot be opened in any way is not asked for again by a later pass of the scan. Its
// bad sector is in the directory, and each read of that fails.
#[test]
fn a_jar_that_cannot_be_opened_is_read_by_one_pass_of_a_scan() {
    type Pass = fn(&mut dyn SectorRead, &UdfFs) -> bool;
    let visit: Pass = |disc, udf| visit_jars(disc, udf, |_, jar| Some(jar.is_some())) == Some(true);
    for (len, first) in [
        (16, DETECTORS[0]),
        (200 * 1024, DETECTORS[0]),
        (200 * 1024, visit),
    ] {
        let jar = dbp_jar(len);
        let directory = memchr::memmem::find(&jar, CDFH_SIG).expect("directory") / 2048;
        let (disc, udf) = disc_with_jar(jar);
        let bad = PART_START + 4000 + directory as u32;
        let mut disc = FaultyDisc::new(disc, &[bad], Fault::Sector, 0);
        with_jar_cache(|| {
            assert!(!first(&mut disc, &udf));
            let failures = disc.failures;
            assert!(failures > 0);
            for pass in DETECTORS.into_iter().chain([visit]) {
                assert!(!pass(&mut disc, &udf));
            }
            assert_eq!(
                disc.failures, failures,
                "a jar with {len} bytes of pictures"
            );
        });
    }
}
