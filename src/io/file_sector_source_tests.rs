use super::*;
use crate::consts::SECTOR_BYTES;
use tempfile::tempdir;

// Undersized `out` must error, not panic: `debug_assert!` alone is compiled out in release,
// letting `out[..bytes]` panic.
#[test]
fn read_sectors_with_an_undersized_buffer_errors_rather_than_panicking() {
    let dir = tempdir().unwrap();
    let iso = dir.path().join("t.iso");
    std::fs::write(&iso, vec![0u8; 8 * SECTOR_BYTES]).unwrap();
    let mut src = FileSectorSource::open(&iso).expect("iso opens");

    // Ask for four sectors but supply room for barely more than one.
    let mut out = vec![0u8; SECTOR_BYTES + 1];
    let err = src
        .read_sectors(0, 4, &mut out, false)
        .expect_err("an undersized buffer must be an error, not a panic");
    assert!(
        matches!(err, Error::DiscRead { .. }),
        "expected DiscRead, got {err:?}"
    );

    // Exactly-sized still works, so the guard is not off by one.
    let mut out = vec![0u8; 4 * SECTOR_BYTES];
    assert_eq!(
        src.read_sectors(0, 4, &mut out, false).unwrap(),
        4 * SECTOR_BYTES
    );
}

// A cut image must not look like a dead bus, which ends a rip.
#[test]
fn a_read_past_the_end_is_no_transport_failure() {
    let dir = tempdir().unwrap();
    let iso = dir.path().join("cut.iso");
    std::fs::write(&iso, vec![0u8; 4 * SECTOR_BYTES]).unwrap();
    let mut src = FileSectorSource::open(&iso).expect("iso opens");
    let mut out = vec![0u8; 2 * SECTOR_BYTES];
    let err = src.read_sectors(3, 2, &mut out, false).unwrap_err();
    assert!(!err.is_scsi_transport_failure(), "got {err:?}");
    assert_eq!(err.code(), crate::error::E_IMAGE_ENDS_BEFORE_READ);
}
