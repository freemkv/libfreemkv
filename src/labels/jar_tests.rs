use super::*;

// A budget no test fixture can exhaust.
fn unbounded() -> u64 {
    u64::MAX
}

/// Smallest constant-pool-empty `.class`: magic, versions, cp_count=1
/// (zero real entries), then empty access/this/super/interfaces/
/// fields/methods/attributes.
const MINIMAL_CLASS: &[u8] = &[
    0xCA, 0xFE, 0xBA, 0xBE, // magic
    0x00, 0x00, // minor
    0x00, 0x00, // major
    0x00, 0x01, // constant_pool_count = 1 -> no entries
    0x00, 0x00, // access_flags
    0x00, 0x00, // this_class
    0x00, 0x00, // super_class
    0x00, 0x00, // interfaces_count
    0x00, 0x00, // fields_count
    0x00, 0x00, // methods_count
    0x00, 0x00, // attributes_count
];

// Build a raw, single-entry, Stored ZIP whose header declares
// `declared_size` as the uncompressed size while the actual stored
// payload is `payload` — forges an attacker-controlled size field.
fn build_stored_zip(name: &str, payload: &[u8], declared_size: u32) -> Vec<u8> {
    let name_bytes = name.as_bytes();
    let crc: u32 = {
        // CRC-32 (IEEE) over payload.
        let mut crc = 0xFFFF_FFFFu32;
        for &b in payload {
            crc ^= b as u32;
            for _ in 0..8 {
                let mask = (crc & 1).wrapping_neg();
                crc = (crc >> 1) ^ (0xEDB8_8320 & mask);
            }
        }
        !crc
    };
    let mut out = Vec::new();
    // ----- Local file header -----
    let lfh_offset = out.len() as u32;
    out.extend_from_slice(&0x0403_4b50u32.to_le_bytes()); // signature
    out.extend_from_slice(&20u16.to_le_bytes()); // version needed
    out.extend_from_slice(&0u16.to_le_bytes()); // flags
    out.extend_from_slice(&0u16.to_le_bytes()); // method = Stored
    out.extend_from_slice(&0u16.to_le_bytes()); // mod time
    out.extend_from_slice(&0u16.to_le_bytes()); // mod date
    out.extend_from_slice(&crc.to_le_bytes()); // crc-32
    out.extend_from_slice(&(payload.len() as u32).to_le_bytes()); // compressed size
    out.extend_from_slice(&declared_size.to_le_bytes()); // uncompressed size (forged)
    out.extend_from_slice(&(name_bytes.len() as u16).to_le_bytes());
    out.extend_from_slice(&0u16.to_le_bytes()); // extra len
    out.extend_from_slice(name_bytes);
    out.extend_from_slice(payload);
    // ----- Central directory header -----
    let cd_offset = out.len() as u32;
    out.extend_from_slice(&0x0201_4b50u32.to_le_bytes()); // signature
    out.extend_from_slice(&20u16.to_le_bytes()); // version made by
    out.extend_from_slice(&20u16.to_le_bytes()); // version needed
    out.extend_from_slice(&0u16.to_le_bytes()); // flags
    out.extend_from_slice(&0u16.to_le_bytes()); // method = Stored
    out.extend_from_slice(&0u16.to_le_bytes()); // mod time
    out.extend_from_slice(&0u16.to_le_bytes()); // mod date
    out.extend_from_slice(&crc.to_le_bytes());
    out.extend_from_slice(&(payload.len() as u32).to_le_bytes()); // compressed size
    out.extend_from_slice(&declared_size.to_le_bytes()); // uncompressed size (forged)
    out.extend_from_slice(&(name_bytes.len() as u16).to_le_bytes());
    out.extend_from_slice(&0u16.to_le_bytes()); // extra len
    out.extend_from_slice(&0u16.to_le_bytes()); // comment len
    out.extend_from_slice(&0u16.to_le_bytes()); // disk number start
    out.extend_from_slice(&0u16.to_le_bytes()); // internal attrs
    out.extend_from_slice(&0u32.to_le_bytes()); // external attrs
    out.extend_from_slice(&lfh_offset.to_le_bytes()); // local header offset
    out.extend_from_slice(name_bytes);
    let cd_size = out.len() as u32 - cd_offset;
    // ----- End of central directory -----
    out.extend_from_slice(&0x0605_4b50u32.to_le_bytes()); // signature
    out.extend_from_slice(&0u16.to_le_bytes()); // disk number
    out.extend_from_slice(&0u16.to_le_bytes()); // cd start disk
    out.extend_from_slice(&1u16.to_le_bytes()); // entries on this disk
    out.extend_from_slice(&1u16.to_le_bytes()); // total entries
    out.extend_from_slice(&cd_size.to_le_bytes());
    out.extend_from_slice(&cd_offset.to_le_bytes());
    out.extend_from_slice(&0u16.to_le_bytes()); // comment len
    out
}

fn open(bytes: Vec<u8>) -> Jar {
    ZipArchive::new(Cursor::new(bytes.into())).expect("valid zip")
}

// Pins the exact 64 MiB value as a literal (not derived from the
// same expression under test) so an arithmetic mutation is caught
// even though no test builds a full 64 MiB buffer.
#[test]
fn max_class_bytes_is_64_mebibytes() {
    assert_eq!(MAX_CLASS_BYTES, 67_108_864);
}

#[test]
fn has_path_prefix_matches_only_declared_prefix() {
    let jar = open(build_stored_zip(
        "com/dbp/Loader.class",
        MINIMAL_CLASS,
        MINIMAL_CLASS.len() as u32,
    ));
    assert!(has_path_prefix(&jar, "com/dbp/"));
    assert!(!has_path_prefix(&jar, "com/bydeluxe/"));
}

#[test]
fn try_each_class_reads_minimal_class() {
    let mut jar = open(build_stored_zip(
        "Foo.class",
        MINIMAL_CLASS,
        MINIMAL_CLASS.len() as u32,
    ));
    let mut seen = Vec::new();
    let r: Option<()> = try_each_class_budgeted(&mut jar, &mut unbounded(), |name, _class| {
        seen.push(name.to_string());
        None
    });
    assert!(r.is_none());
    assert_eq!(seen, vec!["Foo.class".to_string()]);
}

#[test]
fn for_each_class_visits_every_class() {
    let mut jar = open(build_stored_zip(
        "Bar.class",
        MINIMAL_CLASS,
        MINIMAL_CLASS.len() as u32,
    ));
    let mut count = 0usize;
    for_each_class_budgeted(&mut jar, &mut unbounded(), |_, _| count += 1);
    assert_eq!(count, 1);
}

// The declared size (4 GiB) is not trusted: the real bytes are read and parsed.
#[test]
fn a_forged_huge_uncompressed_size_still_parses() {
    let mut jar = open(build_stored_zip("Evil.class", MINIMAL_CLASS, 0xFFFF_FFFF));
    let mut parsed = false;
    for_each_class_budgeted(&mut jar, &mut unbounded(), |name, _class| {
        assert_eq!(name, "Evil.class");
        parsed = true;
    });
    assert!(parsed);
}

#[test]
fn a_class_is_inflated_only_up_to_the_class_cap() {
    use std::io::Write as _;
    let mut w = zip::ZipWriter::new(Cursor::new(Vec::new()));
    let opts = zip::write::SimpleFileOptions::default()
        .compression_method(zip::CompressionMethod::Deflated);
    w.start_file("Big.class", opts).expect("start_file");
    w.write_all(MINIMAL_CLASS).expect("write");
    let zeros = vec![0u8; 1 << 20];
    for _ in 0..65 {
        w.write_all(&zeros).expect("write");
    }
    let mut jar = open(w.finish().expect("finish").into_inner());

    let mut budget = u64::MAX;
    for_each_class_budgeted(&mut jar, &mut budget, |_, _| {});
    assert_eq!(u64::MAX - budget, MAX_CLASS_BYTES);

    let mut budget = u64::MAX;
    let _: Option<()> = try_class_budgeted(&mut jar, "Big.class", &mut budget, |_| None);
    assert_eq!(u64::MAX - budget, MAX_CLASS_BYTES);
}

// A Deflated entry far larger than the cap must stop inflating at the cap.
// The post-read budget check alone would return the same visible result.
#[test]
fn deflated_entry_is_inflated_only_up_to_the_cap() {
    use std::io::Write as _;
    let mut buf = Vec::new();
    {
        let mut w = zip::ZipWriter::new(Cursor::new(&mut buf));
        let opts = zip::write::SimpleFileOptions::default()
            .compression_method(zip::CompressionMethod::Deflated);
        w.start_file("big.xml", opts).unwrap();
        w.write_all(&vec![7u8; 1 << 20]).unwrap();
        w.finish().unwrap();
    }
    let mut jar = open(buf);
    let mut budget = u64::MAX;
    let got = try_each_resource(
        &mut jar,
        |_| true,
        1000,
        &mut budget,
        |_, bytes| Some(bytes.len()),
    );
    assert_eq!(got, Some(1000));
    assert!((1000..8192).contains(&(u64::MAX - budget)));
}

#[test]
fn try_each_resource_reads_non_class_entries_and_skips_classes() {
    let xml = b"<dcx><disc/></dcx>";
    // A .class entry must be skipped; the .xml resource must be surfaced.
    let mut jar = {
        use std::io::{Cursor, Write as _};
        let mut buf = Vec::new();
        {
            let mut w = zip::ZipWriter::new(Cursor::new(&mut buf));
            let opts = zip::write::SimpleFileOptions::default()
                .compression_method(zip::CompressionMethod::Stored);
            w.start_file("com/x/Menu.class", opts).unwrap();
            w.write_all(MINIMAL_CLASS).unwrap();
            w.start_file("00000/dcx.xml", opts).unwrap();
            w.write_all(xml).unwrap();
            w.finish().unwrap();
        }
        ZipArchive::new(Cursor::new(buf)).expect("valid zip")
    };

    let mut seen: Vec<String> = Vec::new();
    let mut budget = u64::MAX;
    let found: Option<Vec<u8>> = try_each_resource(
        &mut jar,
        |_| true,
        1024,
        &mut budget,
        |name, bytes| {
            seen.push(name.to_string());
            name.ends_with("dcx.xml").then(|| bytes.to_vec())
        },
    );
    assert_eq!(found.as_deref(), Some(&xml[..]));
    assert!(
        !seen.iter().any(|n| n.ends_with(".class")),
        "a .class entry must never be offered as a resource"
    );
}

#[test]
fn is_jar_matches_files_with_a_case_insensitive_extension() {
    let is_jar = |e: &crate::udf::DirEntry| crate::labels::is_file(e, ".jar");
    let entry = |name: &str, is_dir| crate::udf::DirEntry {
        name: name.to_string(),
        is_dir,
        meta_lba: 0,
        size: 0,
        entries: Vec::new(),
    };
    assert!(is_jar(&entry("00000.jar", false)));
    assert!(is_jar(&entry("00000.JAR", false)));
    assert!(!is_jar(&entry("00000.jar", true)));
    assert!(!is_jar(&entry("00000.xml", false)));
}

// Directory entries and upper-case `.CLASS` bytecode are never offered as resources.
#[test]
fn try_each_resource_skips_directory_entries_and_upper_case_class() {
    use std::io::{Cursor, Write as _};
    let mut buf = Vec::new();
    {
        let mut w = zip::ZipWriter::new(Cursor::new(&mut buf));
        let opts = zip::write::SimpleFileOptions::default()
            .compression_method(zip::CompressionMethod::Stored);
        w.add_directory("assets/", opts).unwrap();
        w.start_file("com/x/Menu.CLASS", opts).unwrap();
        w.write_all(MINIMAL_CLASS).unwrap();
        w.start_file("assets/a.xml", opts).unwrap();
        w.write_all(b"<a/>").unwrap();
        w.finish().unwrap();
    }
    let mut jar = open(buf);
    let mut seen: Vec<String> = Vec::new();
    let mut budget = u64::MAX;
    let _: Option<()> = try_each_resource(
        &mut jar,
        |_| true,
        1024,
        &mut budget,
        |name, _| {
            seen.push(name.to_string());
            None
        },
    );
    assert_eq!(seen, ["assets/a.xml"]);
}

// An entry the name filter rejects is never inflated: it costs no budget.
#[test]
fn unwanted_resources_are_not_inflated() {
    let payload = vec![0u8; 64 * 1024];
    let mut jar = open(build_stored_zip(
        "menu/bg.png",
        &payload,
        payload.len() as u32,
    ));
    let mut budget = 1_000_000u64;
    let r: Option<()> = try_each_resource(
        &mut jar,
        |n| n.ends_with(".xml"),
        1024,
        &mut budget,
        |_, _| Some(()),
    );
    assert!(r.is_none());
    assert_eq!(budget, 1_000_000, "a filtered-out entry must not be read");
}

// Inflated bytes are charged to the shared budget; once it is spent the walk
// stops and the truncated entry is not offered.
#[test]
fn budget_bounds_total_inflation() {
    let mut payload = MINIMAL_CLASS.to_vec();
    payload.extend(std::iter::repeat_n(0u8, 4096));
    let mut jar = open(build_stored_zip(
        "Big.class",
        &payload,
        payload.len() as u32,
    ));
    let mut budget = 100u64;
    let mut visited = 0usize;
    let _: Option<()> = try_each_class_budgeted(&mut jar, &mut budget, |_, _| {
        visited += 1;
        None
    });
    assert_eq!((visited, budget), (0, 0));

    // An entry that exactly fills the remaining budget is complete: offered.
    let mut budget = payload.len() as u64;
    let _: Option<()> = try_each_class_budgeted(&mut jar, &mut budget, |_, _| {
        visited += 1;
        None
    });
    assert_eq!((visited, budget), (1, 0));

    let mut budget = 1_000_000u64;
    let _: Option<()> = try_each_class_budgeted(&mut jar, &mut budget, |_, _| {
        visited += 1;
        None
    });
    assert_eq!(visited, 2);
    assert_eq!(budget, 1_000_000 - payload.len() as u64);
}

// Counts sectors read through it.
struct Counting<'a>(&'a mut crate::udf::fixture::MemDisc, u64);

impl SectorSource for Counting<'_> {
    fn read_sectors(
        &mut self,
        lba: u32,
        count: u16,
        buf: &mut [u8],
        recovery: bool,
    ) -> crate::error::Result<usize> {
        self.1 += u64::from(count);
        self.0.read_sectors(lba, count, buf, recovery)
    }
}

// Framework detection answers from each jar's central directory: a large jar's
// entry data is never read.
#[test]
fn framework_detect_reads_only_the_central_directory() {
    use crate::udf::fixture::{DirSpec, MemDisc, build_udf_skeleton, file_with, lay_dir};
    use std::io::Write as _;
    let mut buf = Vec::new();
    {
        let mut w = zip::ZipWriter::new(Cursor::new(&mut buf));
        let opts = zip::write::SimpleFileOptions::default()
            .compression_method(zip::CompressionMethod::Stored);
        w.start_file("assets/bg.png", opts).expect("start_file");
        w.write_all(&vec![0x5Au8; 1024 * 1024]).expect("write");
        for n in [
            "com/bydeluxe/A.class",
            "com/dbp/B.class",
            "com/foxbd/C.class",
        ] {
            w.start_file(n, opts).expect("start_file");
            w.write_all(MINIMAL_CLASS).expect("write");
        }
        w.finish().expect("finish");
    }
    let dir = |name: &str, icb, files, subdirs| DirSpec {
        name: name.to_string(),
        icb_lba: icb,
        dir_data_lba: icb + 1,
        files,
        subdirs,
    };
    let jar_dir = dir(
        "JAR",
        30,
        vec![file_with("00000.jar", 32, 4000, buf, true)],
        vec![],
    );
    let root = dir("", 10, vec![], vec![dir("BDMV", 20, vec![], vec![jar_dir])]);
    let mut disc = MemDisc::new();
    build_udf_skeleton(&mut disc, 10);
    lay_dir(&mut disc, &root);
    let udf = crate::udf::read_filesystem(&mut disc).expect("fs");
    let detects: [fn(&mut dyn SectorSource, &UdfFs) -> bool; 3] = [
        super::super::deluxe::detect,
        super::super::dbp::detect,
        super::super::fox::detect,
    ];
    for detect in detects {
        let mut counting = Counting(&mut disc, 0);
        assert!(detect(&mut counting, &udf));
        assert!(
            counting.1 < 128,
            "read {} sectors of a 512-sector jar",
            counting.1
        );
    }
}

// A jar with bytes prepended still detects in place: the EOCD gives the archive offset.
#[test]
fn framework_detect_reads_only_the_central_directory_of_a_jar_with_prepended_bytes() {
    use crate::udf::fixture::{DirSpec, MemDisc, build_udf_skeleton, file_with, lay_dir};
    use std::io::Write as _;
    let mut zipped = Vec::new();
    {
        let mut w = zip::ZipWriter::new(Cursor::new(&mut zipped));
        let opts = zip::write::SimpleFileOptions::default()
            .compression_method(zip::CompressionMethod::Stored);
        w.start_file("assets/bg.png", opts).expect("start_file");
        w.write_all(&vec![0x5Au8; 1024 * 1024]).expect("write");
        w.start_file("com/dbp/B.class", opts).expect("start_file");
        w.write_all(MINIMAL_CLASS).expect("write");
        w.finish().expect("finish");
    }
    let mut buf = vec![0xA5u8; 1000];
    buf.extend_from_slice(&zipped);
    let dir = |name: &str, icb, files, subdirs| DirSpec {
        name: name.to_string(),
        icb_lba: icb,
        dir_data_lba: icb + 1,
        files,
        subdirs,
    };
    let jar_dir = dir(
        "JAR",
        30,
        vec![file_with("00000.jar", 32, 4000, buf, true)],
        vec![],
    );
    let root = dir("", 10, vec![], vec![dir("BDMV", 20, vec![], vec![jar_dir])]);
    let mut disc = MemDisc::new();
    build_udf_skeleton(&mut disc, 10);
    lay_dir(&mut disc, &root);
    let udf = crate::udf::read_filesystem(&mut disc).expect("fs");
    let mut counting = Counting(&mut disc, 0);
    assert!(super::super::dbp::detect(&mut counting, &udf));
    assert!(
        counting.1 < 128,
        "read {} sectors of a 512-sector jar",
        counting.1
    );
}

// A large jar whose tail the in-place check rejects (EOCD comment length overruns
// the file's ZIP64 sizes) but the zip reader opens still detects, as via `for_each_jar`.
#[test]
fn framework_detect_falls_back_when_in_place_open_fails() {
    use crate::udf::fixture::{DirSpec, MemDisc, build_udf_skeleton, file_with, lay_dir};
    use std::io::Write as _;
    let mut buf = Vec::new();
    {
        let mut w = zip::ZipWriter::new(Cursor::new(&mut buf));
        let opts = zip::write::SimpleFileOptions::default()
            .compression_method(zip::CompressionMethod::Stored);
        w.start_file("assets/bg.png", opts).expect("start_file");
        w.write_all(&vec![0x5Au8; 100 * 1024]).expect("write");
        w.start_file("com/dbp/B.class", opts).expect("start_file");
        w.write_all(MINIMAL_CLASS).expect("write");
        w.finish().expect("finish");
    }
    // Rewrite the tail as ZIP64: real sizes move to a ZIP64 EOCD + locator.
    let eocd = buf.len() - 22;
    let le32 = |o: usize| u32::from_le_bytes([buf[o], buf[o + 1], buf[o + 2], buf[o + 3]]);
    let (cd_size, cd_offset) = (le32(eocd + 12) as u64, le32(eocd + 16) as u64);
    let entries = u16::from_le_bytes([buf[eocd + 10], buf[eocd + 11]]) as u64;
    let mut z64 = Vec::new();
    z64.extend_from_slice(&0x0606_4b50u32.to_le_bytes());
    z64.extend_from_slice(&44u64.to_le_bytes());
    z64.extend_from_slice(&45u16.to_le_bytes());
    z64.extend_from_slice(&45u16.to_le_bytes());
    z64.extend_from_slice(&[0u8; 8]); // disk numbers
    for v in [entries, entries, cd_size, cd_offset] {
        z64.extend_from_slice(&v.to_le_bytes());
    }
    z64.extend_from_slice(&0x0706_4b50u32.to_le_bytes());
    z64.extend_from_slice(&0u32.to_le_bytes());
    z64.extend_from_slice(&(eocd as u64).to_le_bytes());
    z64.extend_from_slice(&1u32.to_le_bytes());
    buf[eocd + 12..eocd + 20].fill(0xFF);
    buf.splice(eocd..eocd, z64);
    assert!(ZipArchive::new(Cursor::new(buf.clone())).is_ok());
    let dir = |name: &str, icb, files, subdirs| DirSpec {
        name: name.to_string(),
        icb_lba: icb,
        dir_data_lba: icb + 1,
        files,
        subdirs,
    };
    let jar_dir = dir(
        "JAR",
        30,
        vec![file_with("00000.jar", 32, 4000, buf, true)],
        vec![],
    );
    let root = dir("", 10, vec![], vec![dir("BDMV", 20, vec![], vec![jar_dir])]);
    let mut disc = MemDisc::new();
    build_udf_skeleton(&mut disc, 10);
    lay_dir(&mut disc, &root);
    let udf = crate::udf::read_filesystem(&mut disc).expect("fs");
    assert!(super::super::dbp::detect(&mut disc, &udf));
}

// High-ratio deflate entries (each under the per-entry cap) stop being offered
// past the per-parse cap.
#[test]
fn try_each_class_bounds_total_inflation() {
    use std::io::Write as _;
    let mut payload = MINIMAL_CLASS.to_vec();
    payload.extend(std::iter::repeat_n(0u8, 50 * 1024 * 1024));
    let mut buf = Vec::new();
    {
        let mut w = zip::ZipWriter::new(Cursor::new(&mut buf));
        let opts = zip::write::SimpleFileOptions::default()
            .compression_method(zip::CompressionMethod::Deflated);
        for n in ["A.class", "B.class", "C.class"] {
            w.start_file(n, opts).expect("start_file");
            w.write_all(&payload).expect("write");
        }
        w.finish().expect("finish");
    }
    let mut jar = open(buf);
    let mut visited = 0usize;
    let mut budget = PARSE_INFLATE_BUDGET;
    for_each_class_budgeted(&mut jar, &mut budget, |_, _| visited += 1);
    assert_eq!(visited, 2, "3 x 50 MiB exceeds the 128 MiB inflate budget");
}

// Inside one jar cache, every parser that opens a jar shares one read of it: a second
// whole-jar visit and a detect read nothing more; outside the cache each visit reads.
#[test]
fn jar_cache_reads_each_jar_once_per_scan() {
    use crate::udf::fixture::{DirSpec, MemDisc, build_udf_skeleton, file_with, lay_dir};
    use std::io::Write as _;
    let mut buf = Vec::new();
    {
        let mut w = zip::ZipWriter::new(Cursor::new(&mut buf));
        let opts = zip::write::SimpleFileOptions::default()
            .compression_method(zip::CompressionMethod::Stored);
        w.start_file("assets/bg.png", opts).expect("start_file");
        w.write_all(&vec![0x5Au8; 256 * 1024]).expect("write");
        w.start_file("com/dbp/B.class", opts).expect("start_file");
        w.write_all(MINIMAL_CLASS).expect("write");
        w.finish().expect("finish");
    }
    let dir = |name: &str, icb, files, subdirs| DirSpec {
        name: name.to_string(),
        icb_lba: icb,
        dir_data_lba: icb + 1,
        files,
        subdirs,
    };
    let jar_dir = dir(
        "JAR",
        30,
        vec![file_with("00000.jar", 32, 4000, buf, true)],
        vec![],
    );
    let root = dir("", 10, vec![], vec![dir("BDMV", 20, vec![], vec![jar_dir])]);
    let mut disc = MemDisc::new();
    build_udf_skeleton(&mut disc, 10);
    lay_dir(&mut disc, &root);
    let udf = crate::udf::read_filesystem(&mut disc).expect("fs");
    let visit = |disc: &mut MemDisc| {
        let mut counting = Counting(disc, 0);
        let names = for_each_jar(&mut counting, &udf, |_, j| {
            Some(has_path_prefix(j, "com/dbp/"))
        });
        assert_eq!(names, Some(true));
        counting.1
    };
    let uncached = (visit(&mut disc), visit(&mut disc));
    assert!(uncached.0 > 0 && uncached.1 == uncached.0, "{uncached:?}");
    with_jar_cache(|| {
        assert_eq!(
            visit(&mut disc),
            uncached.0,
            "the first visit reads the jar"
        );
        assert_eq!(visit(&mut disc), 0, "a second visit re-read the jar");
        let mut counting = Counting(&mut disc, 0);
        assert!(any_jar_has_prefix(&mut counting, &udf, "com/dbp/"));
        assert!(!any_jar_has_prefix(&mut counting, &udf, "com/foxbd/"));
        assert_eq!(counting.1, 0, "a detect re-read a cached jar");
    });
    assert_eq!(visit(&mut disc), uncached.0, "the cache outlived its scope");
}

// A kept sweep replays exactly as a fresh sweep of the jar: same classes offered in the
// same order, same budget left, the same stopping point when the budget runs out.
#[test]
fn kept_class_sweep_replays_like_a_fresh_sweep() {
    use std::io::Write as _;
    let mut buf = Vec::new();
    {
        let mut w = zip::ZipWriter::new(Cursor::new(&mut buf));
        let opts = zip::write::SimpleFileOptions::default()
            .compression_method(zip::CompressionMethod::Stored);
        for n in ["a/A.class", "b/B.class", "notes.txt", "c/C.class"] {
            w.start_file(n, opts).expect("start_file");
            w.write_all(MINIMAL_CLASS).expect("write");
        }
        w.finish().expect("finish");
    }
    let len = MINIMAL_CLASS.len() as u64;
    let parsed = ClassFile::parse(MINIMAL_CLASS).expect("class").heap_bytes();
    let starts = [u64::MAX, 2 * len, 2 * len + 1, len - 1, 0];
    // Every class held parsed, the first alone, and none: the replay is the same.
    let rooms = [MAX_SWEEP_PARSED_BYTES, parsed, 0];
    for (start, room) in starts.into_iter().flat_map(|s| rooms.map(|r| (s, r))) {
        let mut fresh_budget = start;
        let mut fresh = Vec::new();
        for_each_class_budgeted(&mut open(buf.clone()), &mut fresh_budget, |n, _| {
            fresh.push(n.to_string())
        });
        let mut kept_budget = start;
        let mut first = Vec::new();
        let mut jar = open(buf.clone());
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
            (&first, kept_budget),
            (&fresh, fresh_budget),
            "record at {start}"
        );
        // A second pass charges the budget the first one left, as a fresh re-sweep would.
        let mut again = Vec::new();
        for_each_class_budgeted(&mut open(buf.clone()), &mut fresh_budget, |n, _| {
            again.push(n.to_string())
        });
        let mut replayed = Vec::new();
        sweep.for_each(&mut kept_budget, |n, _| replayed.push(n.to_string()));
        assert_eq!(
            (&replayed, kept_budget),
            (&again, fresh_budget),
            "replay at {start}"
        );
        let fresh_hit = try_class_budgeted(
            &mut open(buf.clone()),
            "b/B.class",
            &mut fresh_budget,
            |_| Some(()),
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
    use std::io::Write as _;
    // 65534 CONSTANT_Class entries of 3 bytes each, then an empty class body.
    let mut class = vec![0xCA, 0xFE, 0xBA, 0xBE, 0, 0, 0, 52, 0xFF, 0xFF];
    class.extend([7u8, 0, 1].repeat(65_534));
    class.extend([0u8; 14]);
    let parsed = ClassFile::parse(&class).expect("class").heap_bytes();
    assert!(parsed > 4 * class.len(), "{parsed} of {}", class.len());
    let mut buf = Vec::new();
    {
        let mut w = zip::ZipWriter::new(Cursor::new(&mut buf));
        let opts = zip::write::SimpleFileOptions::default()
            .compression_method(zip::CompressionMethod::Deflated);
        for i in 0..5 {
            w.start_file(format!("{i}.class"), opts)
                .expect("start_file");
            w.write_all(&class).expect("write");
        }
        w.finish().expect("finish");
    }
    let room = 2 * parsed + parsed / 2;
    let mut budget = PARSE_INFLATE_BUDGET;
    let sweep = ClassSweep::record_within(&mut open(buf), &mut budget, room, |_, _| {});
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
        assert_eq!(c.constant_pool.len(), 65_535);
        replayed += 1;
    });
    assert_eq!(replayed, 5);
    assert_eq!(budget, PARSE_INFLATE_BUDGET - 10 * class.len() as u64);
}

// Serves an image from memory; sectors past its end read as zeros.
struct Flat(Vec<u8>);

impl SectorSource for Flat {
    fn read_sectors(
        &mut self,
        lba: u32,
        count: u16,
        buf: &mut [u8],
        _recovery: bool,
    ) -> crate::error::Result<usize> {
        let len = usize::from(count) * 2048;
        buf[..len].fill(0);
        let at = (lba as usize * 2048).min(self.0.len());
        let n = len.min(self.0.len() - at);
        buf[..n].copy_from_slice(&self.0[at..at + n]);
        Ok(len)
    }
}

// The archive offset the in-place check finds for `file`, held in one extent.
fn tail_offset(file: Vec<u8>) -> Option<u64> {
    let size = file.len() as u64;
    let mut src = Flat(file);
    ExtentReader::new(&mut src, vec![(0, size)], size).zip_tail_offset()
}

#[test]
fn a_tail_split_over_two_extents_opens() {
    let payload = vec![0x5Au8; 4096];
    let jar = build_stored_zip("a.bin", &payload, payload.len() as u32);
    let size = jar.len() as u64;
    let mut src = Flat(jar);
    let extents = vec![(0, 2048), (1, size - 2048)];
    let offset = ExtentReader::new(&mut src, extents, size).zip_tail_offset();
    assert_eq!(offset, Some(0));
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

// Answers every read one sector short.
struct Short;

impl SectorSource for Short {
    fn read_sectors(
        &mut self,
        _lba: u32,
        count: u16,
        _buf: &mut [u8],
        _recovery: bool,
    ) -> crate::error::Result<usize> {
        Ok(usize::from(count).saturating_sub(1) * 2048)
    }
}

#[test]
fn a_short_read_is_not_file_data() {
    let mut src = Short;
    let mut file = ExtentReader::new(&mut src, vec![(0, 4096)], 4096);
    let mut out = [0u8; 16];
    let err = std::io::Read::read(&mut file, &mut out).expect_err("short read");
    assert_eq!(err.kind(), std::io::ErrorKind::UnexpectedEof);
}

#[test]
fn an_entry_that_inflates_to_nothing_is_still_charged() {
    // Empty stored deflate blocks: input that yields no output.
    let mut payload = [0u8, 0, 0, 0xFF, 0xFF].repeat(2000);
    payload.extend([1, 0, 0, 0xFF, 0xFF]);
    let name = "menu.xml";
    let mut zip = build_stored_zip(name, &payload, 0);
    let central = 30 + name.len() + payload.len();
    zip[8] = 8; // method: deflate
    zip[14..18].fill(0); // CRC of the empty output
    zip[central + 10] = 8;
    zip[central + 16..central + 20].fill(0);
    let mut jar = open(zip);
    let mut budget = 1u64 << 20;
    let _: Option<()> = try_each_resource(&mut jar, |_| true, 1024, &mut budget, |_, _| None);
    assert!(
        (1u64 << 20) - budget >= payload.len() as u64,
        "charged {}",
        (1u64 << 20) - budget
    );
}

#[test]
fn a_jar_past_the_cache_cap_is_read_each_time() {
    use crate::udf::fixture::{DirSpec, MemDisc, build_udf_skeleton, file_with, lay_dir};
    let jar = build_stored_zip("com/dbp/B.class", MINIMAL_CLASS, MINIMAL_CLASS.len() as u32);
    let dir = |name: &str, icb, files, subdirs| DirSpec {
        name: name.to_string(),
        icb_lba: icb,
        dir_data_lba: icb + 1,
        files,
        subdirs,
    };
    let jar_dir = dir(
        "JAR",
        30,
        vec![file_with("00000.jar", 32, 4000, jar, true)],
        vec![],
    );
    let root = dir("", 10, vec![], vec![dir("BDMV", 20, vec![], vec![jar_dir])]);
    let mut disc = MemDisc::new();
    build_udf_skeleton(&mut disc, 10);
    lay_dir(&mut disc, &root);
    let udf = crate::udf::read_filesystem(&mut disc).expect("fs");
    let visit = |disc: &mut MemDisc| {
        let mut counting = Counting(disc, 0);
        let names = for_each_jar(&mut counting, &udf, |_, j| {
            Some(has_path_prefix(j, "com/dbp/"))
        });
        assert_eq!(names, Some(true));
        counting.1
    };
    with_jar_cache(|| {
        JAR_CACHE.with(|c| {
            c.borrow_mut().as_mut().expect("cache").bytes = MAX_CACHED_JAR_BYTES;
        });
        let first = visit(&mut disc);
        assert!(first > 0);
        assert_eq!(visit(&mut disc), first);
    });
}

// A disc holding `jar` as `/BDMV/JAR/00000.jar`.
fn disc_with_jar(jar: Vec<u8>) -> (crate::udf::fixture::MemDisc, UdfFs) {
    use crate::udf::fixture::{DirSpec, MemDisc, build_udf_skeleton, file_with, lay_dir};
    let dir = |name: &str, icb, files, subdirs| DirSpec {
        name: name.to_string(),
        icb_lba: icb,
        dir_data_lba: icb + 1,
        files,
        subdirs,
    };
    let jar_dir = dir(
        "JAR",
        30,
        vec![file_with("00000.jar", 32, 4000, jar, true)],
        vec![],
    );
    let root = dir("", 10, vec![], vec![dir("BDMV", 20, vec![], vec![jar_dir])]);
    let mut disc = MemDisc::new();
    build_udf_skeleton(&mut disc, 10);
    lay_dir(&mut disc, &root);
    let udf = crate::udf::read_filesystem(&mut disc).expect("fs");
    (disc, udf)
}

// A stored zip of `entries`.
fn stored_zip_of(entries: &[(String, Vec<u8>)]) -> Vec<u8> {
    use std::io::Write as _;
    let mut w = zip::ZipWriter::new(Cursor::new(Vec::new()));
    let opts =
        zip::write::SimpleFileOptions::default().compression_method(zip::CompressionMethod::Stored);
    for (name, body) in entries {
        w.start_file(name.as_str(), opts).expect("start_file");
        w.write_all(body).expect("write");
    }
    w.finish().expect("finish").into_inner()
}

#[test]
fn detectors_share_one_read_of_a_large_jar() {
    let jar = stored_zip_of(&[
        ("assets/bg.png".to_string(), vec![0x5A; 100 * 1024]),
        ("com/dbp/B.class".to_string(), MINIMAL_CLASS.to_vec()),
    ]);
    let (mut disc, udf) = disc_with_jar(jar);
    with_jar_cache(|| {
        assert!(super::super::dbp::detect(&mut disc, &udf));
        let mut counting = Counting(&mut disc, 0);
        assert!(!super::super::deluxe::detect(&mut counting, &udf));
        assert!(!super::super::fox::detect(&mut counting, &udf));
        assert_eq!(counting.1, 0);
    });
}

#[test]
fn jar_reads_are_bounded_per_scan() {
    let body = vec![0x5A; (32 << 20) - (64 << 10)];
    let (mut disc, udf) = disc_with_jar(stored_zip_of(&[("assets/bg.png".to_string(), body)]));
    let budget: u64 = 64 << 20;
    with_jar_cache(|| {
        JAR_CACHE.with(|c| {
            let mut c = c.borrow_mut();
            let cache = c.as_mut().expect("cache");
            // Nothing is kept, so every use reads the jar again.
            cache.bytes = MAX_CACHED_JAR_BYTES;
            cache.reads_left = budget;
        });
        let mut counting = Counting(&mut disc, 0);
        for _ in 0..4 {
            let _: Option<()> = for_each_jar(&mut counting, &udf, |_, _| None);
        }
        assert!(counting.1 > 0);
        assert!(counting.1 <= budget / 2048, "read {} sectors", counting.1);
    });
}

#[test]
fn a_jar_costs_no_more_than_its_stated_size() {
    use crate::udf::fixture::{PART_START, build_file_icb_ads};
    let jar = stored_zip_of(&[("a/b".to_string(), vec![0x5A; 5000])]);
    let size = jar.len();
    let (mut disc, udf) = disc_with_jar(jar);
    // The File Entry now allocates 4 MiB; the listing keeps the stated size.
    disc.put_bytes(
        PART_START + 32,
        &build_file_icb_ads(&[(4000, 4 << 20)], true),
    );
    with_jar_cache(|| {
        let mut counting = Counting(&mut disc, 0);
        let seen: Option<()> = for_each_jar(&mut counting, &udf, |_, _| Some(()));
        assert!(seen.is_some());
        assert!(
            counting.1 <= size.div_ceil(2048) as u64 + 8,
            "read {} sectors",
            counting.1
        );
        let held: usize = JAR_CACHE.with(|c| {
            let c = c.borrow();
            let jars = &c.as_ref().expect("cache").jars;
            jars.values().map(|b| b.0.capacity()).sum()
        });
        assert!(
            held <= size.next_multiple_of(2048),
            "held {held} for {size}"
        );
    });
}

#[test]
fn in_place_jar_reads_are_bounded_per_scan() {
    let body = vec![0x5A; 1 << 20];
    let (mut disc, udf) = disc_with_jar(stored_zip_of(&[("assets/bg.png".to_string(), body)]));
    let budget: u64 = 1 << 20;
    with_jar_cache(|| {
        JAR_CACHE.with(|c| {
            c.borrow_mut().as_mut().expect("cache").reads_left = budget;
        });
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
        assert!(
            counting.1 <= budget / 2048 + 64,
            "read {} sectors",
            counting.1
        );
    });
}

#[test]
fn a_jar_is_parsed_once_when_first_visited() {
    let jar = stored_zip_of(&[("a/b".to_string(), vec![0x5A; 16])]);
    let (mut disc, udf) = disc_with_jar(jar);
    with_jar_cache(|| {
        ZIPS_PARSED.with(|n| n.set(0));
        let seen: Option<()> = for_each_jar(&mut disc, &udf, |_, _| Some(()));
        assert!(seen.is_some());
        assert_eq!(ZIPS_PARSED.with(|n| n.get()), 1);
    });
}

#[test]
fn a_jar_that_is_no_zip_is_reported() {
    for size in [4096, 100 * 1024] {
        let (mut disc, udf) = disc_with_jar(vec![0u8; size]);
        let (hit, events) =
            crate::testlog::capture(|| any_jar_has_prefix(&mut disc, &udf, "com/dbp/"));
        assert!(!hit);
        let told = |e: &crate::testlog::CapturedEvent| {
            e.level == tracing::Level::WARN
                && e.field("jar").is_some_and(|j| j.contains("00000.jar"))
        };
        assert!(events.iter().any(told), "{size}");
    }
}

#[test]
fn a_prefetched_jar_is_not_read_again_in_place() {
    use crate::udf::fixture::{FaultyDisc, PART_START, bad_sector};
    let jar = stored_zip_of(&[
        ("assets/bg.png".to_string(), vec![0x5A; 200 * 1024]),
        ("com/dbp/B.class".to_string(), MINIMAL_CLASS.to_vec()),
    ]);
    let sectors = jar.len().div_ceil(2048) as u32;
    let (disc, udf) = disc_with_jar(jar);
    let mut disc = FaultyDisc::new(disc, &[], bad_sector, 0);
    let mut buffered = crate::udf::BufferedSectorReader::new(&mut disc, 32);
    let start = PART_START + 4000;
    buffered
        .prefetch_ranges(&[(start, sectors)])
        .expect("prefetch");
    buffered.inner_mut().reads.clear();
    assert!(any_jar_has_prefix(&mut buffered, &udf, "com/dbp/"));
    let again = |l: &&u32| (start..start + sectors).contains(*l);
    assert_eq!(buffered.inner_mut().reads.iter().filter(again).count(), 0);
}

#[test]
fn a_small_jar_that_cannot_be_read_is_asked_for_once() {
    use crate::udf::fixture::{FaultyDisc, PART_START, bad_sector};
    let (disc, udf) = disc_with_jar(stored_zip_of(&[("a/b".to_string(), vec![0x5A; 16])]));
    let bad = PART_START + 4000;
    let mut disc = FaultyDisc::new(disc, &[bad], bad_sector, 0);
    assert!(!any_jar_has_prefix(&mut disc, &udf, "com/dbp/"));
    assert_eq!(disc.reads.iter().filter(|&&l| l == bad).count(), 1);
}

#[test]
fn a_jar_with_too_many_entries_is_not_opened() {
    for (count, want) in [(10_000, true), (65_536, false)] {
        let mut entries: Vec<(String, Vec<u8>)> =
            (1..count).map(|n| (format!("a/{n}"), Vec::new())).collect();
        entries.push(("com/dbp/x.class".to_string(), Vec::new()));
        let (mut disc, udf) = disc_with_jar(stored_zip_of(&entries));
        let (hit, events) =
            crate::testlog::capture(|| any_jar_has_prefix(&mut disc, &udf, "com/dbp/"));
        assert_eq!(hit, want, "{count}");
        let warned = events
            .iter()
            .any(|e| e.level == tracing::Level::WARN && e.message().contains("too many entries"));
        assert_eq!(warned, !want, "{count}");
    }
}

// A jar in memory that counts the bytes read from it.
struct Tallied(Cursor<Vec<u8>>, std::rc::Rc<std::cell::Cell<u64>>);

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
        let read = std::rc::Rc::new(std::cell::Cell::new(0));
        assert!(open_zip(Tallied(Cursor::new(jar), read.clone())).is_none());
        assert!(read.get() <= most, "read {} of {most}", read.get());
    }
}

#[test]
fn opening_a_crafted_jar_in_place_is_bounded_too() {
    let (mut disc, udf) = disc_with_jar(jar_of_failing_records(2500, 800));
    let (opened, events) = crate::testlog::capture(|| {
        visit_jars_limited(&mut disc, &udf, 0, |_, jar| Some(jar.is_some()))
    });
    assert_eq!(opened, Some(false));
    assert!(
        events
            .iter()
            .any(|e| e.message().contains("costs too much"))
    );
}

#[test]
fn an_open_jar_is_read_without_the_opening_limit() {
    let zip = stored_zip_of(&[("a".to_string(), vec![0x5A; 1 << 20])]);
    let mut jar = open_zip(Cursor::new(zip)).expect("jar");
    for _ in 0..40 {
        let mut entry = jar.by_index(0).expect("entry");
        let n = std::io::copy(&mut entry, &mut std::io::sink()).expect("read");
        assert_eq!(n, 1 << 20);
    }
}

#[test]
fn a_jar_that_does_not_open_is_tried_once_per_scan() {
    let (mut disc, udf) = disc_with_jar(vec![0u8; 4096]);
    with_jar_cache(|| {
        ZIPS_PARSED.with(|n| n.set(0));
        for prefix in FRAMEWORKS {
            assert!(!any_jar_has_prefix(&mut disc, &udf, prefix));
        }
        assert_eq!(ZIPS_PARSED.with(|n| n.get()), 1);
    });
}

// Eight jars that each cost the whole per-open cap: the scan stops opening them.
#[test]
fn opening_jars_is_bounded_per_scan() {
    use crate::udf::fixture::{DirSpec, MemDisc, build_udf_skeleton, file_with, lay_dir};
    let dir = |name: &str, icb, files, subdirs| DirSpec {
        name: name.to_string(),
        icb_lba: icb,
        dir_data_lba: icb + 1,
        files,
        subdirs,
    };
    let jar = jar_of_failing_records(2500, 800);
    let files = (0..8u32)
        .map(|n| {
            let name = format!("{n:05}.jar");
            file_with(&name, 40 + n, 4000 + 100 * n, jar.clone(), true)
        })
        .collect();
    let jar_dir = dir("JAR", 30, files, vec![]);
    let root = dir("", 10, vec![], vec![dir("BDMV", 20, vec![], vec![jar_dir])]);
    let mut disc = MemDisc::new();
    build_udf_skeleton(&mut disc, 10);
    lay_dir(&mut disc, &root);
    let udf = crate::udf::read_filesystem(&mut disc).expect("fs");
    let (hit, events) = crate::testlog::capture(|| {
        with_jar_cache(|| any_jar_has_prefix(&mut disc, &udf, DBP_PREFIX))
    });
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
    let len = MINIMAL_CLASS.len() as u32;
    let jar = build_stored_zip("com/dbp/B.class", MINIMAL_CLASS, len);
    let (mut disc, udf) = disc_with_jar(jar);
    let ((labels, _), events) = crate::testlog::capture(|| super::super::extract(&mut disc, &udf));
    assert!(labels.is_empty());
    let logged = |text: &str| events.iter().any(|e| e.message().contains(text));
    assert!(logged("produced no labels"), "{events:?}");
    assert!(!logged("no label parser matched"), "{events:?}");
}

#[test]
fn a_bad_sector_in_a_picture_costs_only_the_picture() {
    use crate::udf::fixture::{FaultyDisc, PART_START, bad_sector};
    let jar = stored_zip_of(&[
        ("assets/bg.png".to_string(), vec![7; 200 * 1024]),
        ("com/dbp/B.class".to_string(), MINIMAL_CLASS.to_vec()),
    ]);
    let (disc, udf) = disc_with_jar(jar);
    let mut disc = FaultyDisc::new(disc, &[PART_START + 4000 + 40], bad_sector, 0);
    let classes = visit_jars(&mut disc, &udf, |_, jar| {
        let mut n = 0;
        for_each_class_budgeted(jar?, &mut unbounded(), |_, _| n += 1);
        Some(n)
    });
    assert_eq!(classes, Some(1));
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

// The zip reader holds a value for every extra field: too many of their bytes are refused.
#[test]
fn a_jar_with_huge_extra_fields_is_not_opened() {
    let (mut disc, udf) = disc_with_jar(zip_with_extra_fields(70, 65_532));
    let (opened, events) =
        crate::testlog::capture(|| visit_jars(&mut disc, &udf, |_, jar| Some(jar.is_some())));
    assert_eq!(opened, Some(false));
    assert!(
        events
            .iter()
            .any(|e| e.message().contains("too many extra fields"))
    );
}

// A Stop ends the jar at once: no open in place after it.
#[test]
fn a_stop_while_reading_a_jar_is_not_tried_in_place() {
    use crate::udf::fixture::{FaultyDisc, PART_START};
    let jar = stored_zip_of(&[("assets/bg.png".to_string(), vec![7; 200 * 1024])]);
    let (disc, udf) = disc_with_jar(jar);
    let bad = PART_START + 4000 + 40;
    let mut disc = FaultyDisc::new(disc, &[bad], || crate::error::Error::Halted, 0);
    let opened = visit_jars(&mut disc, &udf, |_, jar| Some(jar.is_some()));
    assert_eq!(opened, Some(false));
    assert_eq!(disc.failed_at, Some(disc.reads.len()));
}

// On a live drive each failed read can be a timeout: one jar costs a few, however many of its
// classes lie beside the bad sector.
#[test]
fn a_jar_beside_a_bad_sector_costs_a_few_failed_reads() {
    use crate::udf::fixture::{FaultyDisc, PART_START, bad_sector};
    thread_local! {
        static FAILED: std::cell::Cell<u32> = const { std::cell::Cell::new(0) };
    }
    fn counted() -> crate::error::Error {
        FAILED.with(|n| n.set(n.get() + 1));
        bad_sector()
    }
    let mut entries: Vec<(String, Vec<u8>)> = (0..200)
        .map(|n| (format!("com/dbp/C{n}.class"), MINIMAL_CLASS.to_vec()))
        .collect();
    entries.push(("assets/bg.png".to_string(), vec![7; 200 * 1024]));
    let jar = stored_zip_of(&entries);
    let read_around = |jar: &[u8], sectors: &[u32]| {
        let (disc, udf) = disc_with_jar(jar.to_vec());
        let at: Vec<u32> = sectors.iter().map(|s| PART_START + 4000 + s).collect();
        let mut disc = FaultyDisc::new(disc, &at, counted, 0);
        let mut classes = 0;
        let _: Option<()> = visit_jars(&mut disc, &udf, |_, jar| {
            for_each_class_budgeted(jar?, &mut unbounded(), |_, _| classes += 1);
            None
        });
        (classes, FAILED.with(|n| n.replace(0)))
    };
    let (classes, failed) = read_around(&jar, &[20]);
    assert!(failed <= 5, "{failed}");
    assert_eq!(classes, 200);
    // Under the classes: those on the sector are lost, no more.
    let (classes, failed) = read_around(&jar, &[3]);
    assert!(failed <= 5, "{failed}");
    assert!((100..200).contains(&classes), "{classes}");

    let mut entries: Vec<(String, Vec<u8>)> = (0..2000)
        .map(|n| (format!("com/dbp/C{n}.class"), MINIMAL_CLASS.to_vec()))
        .collect();
    entries.push(("assets/bg.png".to_string(), vec![7; 200 * 1024]));
    let bad: Vec<u32> = (0..20).map(|n| 2 * n + 1).collect();
    let (classes, failed) = read_around(&stored_zip_of(&entries), &bad);
    // The whole read, then the jar's own cap.
    assert_eq!(failed, 5);
    assert!(classes > 0, "{classes}");
}

#[test]
fn a_jar_with_ordinary_extra_fields_opens() {
    let (mut disc, udf) = disc_with_jar(zip_with_extra_fields(1000, 36));
    let opened = visit_jars(&mut disc, &udf, |_, jar| Some(jar.is_some()));
    assert_eq!(opened, Some(true));
}

// As a jar read whole: a jar opened in place is refused for its extra fields too.
#[test]
fn a_jar_with_huge_extra_fields_is_not_opened_in_place() {
    let opened = |jar: Vec<u8>| {
        let (mut disc, udf) = disc_with_jar(jar);
        crate::testlog::capture(|| {
            visit_jars_limited(&mut disc, &udf, 0, |_, jar| Some(jar.is_some()))
        })
    };
    let (got, events) = opened(zip_with_extra_fields(70, 65_532));
    assert_eq!(got, Some(false));
    assert!(
        events
            .iter()
            .any(|e| e.message().contains("too many extra fields")),
        "{events:?}"
    );
    assert_eq!(opened(zip_with_extra_fields(1000, 36)).0, Some(true));
}
