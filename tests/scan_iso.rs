//! Tests for the `libfreemkv::scan_iso` entry point — the file-backed scan seam
//! that replaced consumers hand-rolling `FileSectorSource::open` +
//! `capacity_sectors` + `Disc::scan_image`.
//!
//! Uses a minimal synthetic UDF image (the same byte-level fixture the
//! `disc_tests.rs` `scan_image` tests build, but materialised to a real file on
//! disk so the file-backed `FileSectorSource` path is exercised end to end).

use libfreemkv::{Disc, ScanOptions, SectorSource};
use std::io::Write;

mod udf_image;
use udf_image::{SECTOR_SIZE, minimal_udf_sectors, write_iso};

// ── Tests ───────────────────────────────────────────────────────────────────

#[test]
fn scan_iso_matches_manual_scan_image_path() {
    let sectors = minimal_udf_sectors();
    let expected_capacity = *sectors.keys().max().unwrap() + 1;
    let tmp = write_iso(&sectors);

    // The new entry point.
    let (disc, mut reader) =
        libfreemkv::scan_iso(tmp.path(), ScanOptions::default()).expect("scan_iso succeeds");

    // Parity with the old hand-rolled triple: open a fresh reader and run the
    // exact composition scan_iso encapsulates. The resulting Disc must match.
    let mut manual_reader = libfreemkv::FileSectorSource::open(tmp.path()).expect("manual open");
    let manual_capacity = manual_reader.capacity_sectors();
    let manual = Disc::scan_image(&mut manual_reader, manual_capacity, &ScanOptions::default())
        .expect("manual scan_image succeeds");

    assert_eq!(disc.capacity_sectors, manual.capacity_sectors, "capacity");
    assert_eq!(disc.titles.len(), manual.titles.len(), "title count");
    assert_eq!(disc.encrypted, manual.encrypted, "encrypted flag");
    assert_eq!(disc.format, manual.format, "disc format");

    // Independent expectations, not parity against a re-run: the scanned Disc
    // must match KNOWN fixture properties (capacity, PVD volume id, unencrypted
    // with no /AACS) — these would fail even if both scan paths drifted together.
    assert_eq!(disc.capacity_sectors, expected_capacity, "capacity value");
    assert_eq!(
        disc.volume_id, "TEST_DISC",
        "PVD volume id from the fixture"
    );
    assert!(!disc.encrypted, "minimal UDF (no /AACS) is not encrypted");

    // The returned reader is usable: correct capacity and a real read of sector
    // 256 (the AVDP) returns the bytes we wrote — proves it is not consumed /
    // exhausted by the scan.
    assert_eq!(
        reader.capacity_sectors(),
        expected_capacity,
        "reader capacity"
    );
    let mut buf = vec![0u8; SECTOR_SIZE];
    let n = reader
        .read_sectors(256, 1, &mut buf, false)
        .expect("read AVDP sector");
    assert_eq!(n, SECTOR_SIZE);
    assert_eq!(&buf[..], &sectors[&256][..], "AVDP sector bytes round-trip");
}

#[test]
fn scan_iso_propagates_open_error() {
    // A path that does not exist must surface an Err (not a panic) — kills a
    // mutant that ignores the open failure.
    let missing = std::path::Path::new("/nonexistent/does-not-exist.iso");
    let result = libfreemkv::scan_iso(missing, ScanOptions::default());
    assert!(result.is_err(), "missing file must error");
}

#[test]
fn scan_iso_propagates_scan_error() {
    // A readable file with no valid UDF (no AVDP at sector 256) must surface the
    // scan failure — kills a mutant that swallows the scan_image error.
    let mut tmp = tempfile::Builder::new()
        .suffix(".iso")
        .tempfile()
        .expect("tempfile create");
    tmp.write_all(&vec![0u8; 300 * SECTOR_SIZE]).expect("write");
    tmp.flush().expect("flush");
    let result = libfreemkv::scan_iso(tmp.path(), ScanOptions::default());
    assert!(
        matches!(result, Err(libfreemkv::error::Error::UdfNotFilesystem)),
        "non-UDF image must surface the not-UDF verdict"
    );
}
