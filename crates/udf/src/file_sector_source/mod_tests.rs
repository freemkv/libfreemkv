use super::*;
use std::io::{Seek, Write};
use tempfile::tempdir;

// How the tests read: `count` sectors, and the error of this crate.
impl FileSectorSource {
    fn read_sectors(&mut self, lba: u32, count: u16, out: &mut [u8], retry: bool) -> Result<usize> {
        let out = &mut out[..usize::from(count) * SECTOR_BYTES];
        SectorRead::read_sectors(self, lba, out, retry).map_err(crate::error::of_read)
    }
}

// An image of `sectors` sectors, each filled with the low byte of its number.
fn iso(sectors: u32) -> (tempfile::TempDir, std::path::PathBuf) {
    let dir = tempdir().unwrap();
    let path = dir.path().join("disc.iso");
    let mut f = std::io::BufWriter::new(File::create(&path).unwrap());
    for n in 0..sectors {
        f.write_all(&[n as u8; SECTOR_BYTES]).unwrap();
    }
    f.flush().unwrap();
    (dir, path)
}

fn holds(buf: &[u8], lba: u32) -> bool {
    let mut sectors = (lba..).zip(buf.chunks(SECTOR_BYTES));
    sectors.all(|(n, s)| s.iter().all(|&b| b == n as u8))
}

#[cfg(target_os = "macos")]
#[test]
fn macos_reads_feed_the_batched_prefetch_window() {
    let (_dir, path) = iso(1024);
    let mut src = FileSectorSource::open(&path).unwrap();
    let mut out = [0u8; SECTOR_BYTES];
    src.read_sectors(0, 1, &mut out, false).unwrap();
    let mib = 1024 * 1024;
    let next = src
        .prefetch_window
        .after_read(SECTOR_BYTES_U64, mib - SECTOR_BYTES_U64, 2 * mib);
    assert_eq!(next, Some((mib, mib)), "the first read counts");
}

// What is dropped from the page cache is what was read, not as many bytes from the start.
#[test]
fn drop_window_tracks_actual_read_offsets() {
    let s = SECTOR_BYTES_U64;
    let mut w = (0, 0);
    let mut read = |off: u64, len: u64| {
        let mut dropped = Vec::new();
        take_drop_window(&mut w, 4 * s, off * s, len * s, |a, l| {
            dropped.push((a / s, l / s))
        });
        dropped
    };
    assert_eq!(read(1000, 2), []);
    assert_eq!(read(1002, 2), [(1000, 4)]);
    assert_eq!(read(1004, 2), []);
    // A jump drops what was read before it.
    assert_eq!(read(5000, 2), [(1004, 2)]);
    assert_eq!(read(5002, 2), [(5000, 4)]);
    // A jump whose read is as long as the window drops both.
    assert_eq!(read(9000, 1), []);
    assert_eq!(read(20, 4), [(9000, 1), (20, 4)]);
}

// A read past the end of an image that was cut short is an error of its own, and never a short
// count.
#[test]
fn read_past_eof_is_image_truncated_not_io_error() {
    let (_dir, path) = iso(4);
    let mut src = FileSectorSource::open(&path).unwrap();
    let mut out = [0u8; 2 * SECTOR_BYTES];
    match src.read_sectors(3, 2, &mut out, false) {
        Err(Error::ImageEndsBeforeRead { lba, have, want }) => {
            let s = SECTOR_BYTES_U64;
            assert_eq!((lba, have, want), (3, 4 * s, 5 * s));
        }
        other => panic!("{other:?}"),
    }
}

#[test]
fn read_sectors_advances_the_drop_window() {
    let (_dir, path) = iso(32);
    let mut src = FileSectorSource::open(&path).unwrap();
    src.drop_chunk_bytes = 64 * SECTOR_BYTES_U64;
    let mut buf = [0u8; 2 * SECTOR_BYTES];
    for (lba, end) in [(10, 12), (12, 14)] {
        src.read_sectors(lba, 2, &mut buf, false).unwrap();
        let want = (10 * SECTOR_BYTES_U64, end * SECTOR_BYTES_U64);
        assert_eq!(src.drop_window, want);
    }
}

// No sectors: nothing is read, wherever it would be. Only the drop window shows that.
#[test]
fn zero_count_returns_zero_no_io() {
    let (_dir, path) = iso(4);
    let mut src = FileSectorSource::open(&path).unwrap();
    let n = src.read_sectors(1_000_000, 0, &mut [0], false).unwrap();
    assert_eq!(n, 0);
    assert_eq!(src.drop_window, (0, 0));
}

#[test]
fn capacity_counts_whole_sectors() {
    let (_dir, path) = iso(4);
    for (len, sectors) in [(4 * SECTOR_BYTES_U64 + 100, 4), (0, 0)] {
        let f = std::fs::OpenOptions::new().write(true).open(&path).unwrap();
        f.set_len(len).unwrap();
        let src = FileSectorSource::open(&path).unwrap();
        assert_eq!(src.capacity_sectors(), sectors, "{len} bytes");
    }
}

#[test]
fn open_missing_file_errors() {
    let dir = tempdir().unwrap();
    let got = FileSectorSource::open(&dir.path().join("does-not-exist.iso"));
    let Err(Error::Read(e)) = got.map(|_| ()) else {
        panic!("a missing file opened");
    };
    assert_eq!(e.kind(), std::io::ErrorKind::NotFound);
}

// Dropping from the page cache is advice: the sectors read before, at and after it are right.
#[test]
fn dontneed_eviction_does_not_affect_data() {
    let total = (READ_DROP_CHUNK_BYTES_DEFAULT / SECTOR_BYTES_U64) as u32 + 64;
    let (_dir, path) = iso(total);
    let mut src = FileSectorSource::open(&path).unwrap();
    assert_eq!(src.capacity_sectors(), total);
    let mut got = [0u8; 16 * SECTOR_BYTES];
    for lba in (0..total).step_by(16) {
        src.read_sectors(lba, 16, &mut got, false).unwrap();
        assert!(holds(&got, lba), "{lba}");
    }
}

// What the environment variable may say, in MiB. Anything else is as if it were not set.
#[test]
fn read_drop_chunk_env_is_bounded_before_the_multiply() {
    const MIB: u64 = 1024 * 1024;
    const MAX: u64 = READ_DROP_CHUNK_MIB_MAX;
    for (mib, bytes) in [
        (None, READ_DROP_CHUNK_BYTES_DEFAULT),
        (Some(0), READ_DROP_CHUNK_BYTES_DEFAULT),
        (Some(1), MIB),
        (Some(MAX), MAX * MIB),
        (Some(MAX + 1), READ_DROP_CHUNK_BYTES_DEFAULT),
        (Some(u64::MAX), READ_DROP_CHUNK_BYTES_DEFAULT),
    ] {
        assert_eq!(resolve_read_drop_chunk(mib), bytes, "{mib:?}");
    }
}

// `open_padded` counts a partial last sector, and fills it up with zeros; `open` leaves it out. A
// read of it takes its own sectors only, and one behind the file is zeros.
#[test]
fn open_padded_keeps_a_partial_tail_sector_zero_filled() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("p.bin");
    std::fs::write(&path, [7; 3 * 2048 + 100]).unwrap();
    assert_eq!(FileSectorSource::open(&path).unwrap().capacity_sectors(), 3);
    let mut s = FileSectorSource::open_padded(&path).unwrap();
    assert_eq!(s.capacity_sectors(), 4);
    for (lba, count, held) in [(2, 2, 2148), (1, 1, 2048), (9, 1, 0)] {
        let mut buf = vec![0xAAu8; usize::from(count) * 2048];
        assert_eq!(
            s.read_sectors(lba, count, &mut buf, false).unwrap(),
            buf.len()
        );
        let (data, pad) = buf.split_at(held);
        assert!(data.iter().all(|&b| b == 7), "{lba}");
        assert!(pad.iter().all(|&b| b == 0), "{lba}");
    }
}

// A file may have u32::MAX sectors and not one more, with or without padding. It is sparse; where
// the file system takes no such length, there is nothing to test.
#[test]
fn open_refuses_a_file_past_the_lba_space() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("huge.bin");
    let f = File::create(&path).unwrap();
    let max = u32::MAX as u64 * SECTOR_BYTES_U64;
    if f.set_len(max).is_err() {
        return;
    }
    for (padded, past) in [(false, SECTOR_BYTES_U64), (true, 1)] {
        f.set_len(max).unwrap();
        let src = FileSectorSource::open_as(&path, padded).unwrap();
        assert_eq!(src.capacity_sectors(), u32::MAX);
        f.set_len(max + past).unwrap();
        let got = FileSectorSource::open_as(&path, padded).map(|_| ());
        assert!(matches!(got, Err(Error::IsoTooLarge { .. })), "{got:?}");
    }
}

// A read returns its own sectors wherever the file was left: forward, back, to the last sector, and
// long enough for the system to be asked to read ahead.
#[test]
fn reads_are_positioned_whatever_the_cursor() {
    let (_dir, path) = iso(8300);
    let mut src = FileSectorSource::open(&path).unwrap();
    for (lba, count) in [(7u32, 1u16), (300, 200), (2, 3), (8290, 10), (0, 8193)] {
        src.file.seek(SeekFrom::Start(123_457)).unwrap();
        let mut buf = vec![0xEEu8; count as usize * SECTOR_BYTES];
        let n = src.read_sectors(lba, count, &mut buf, false).unwrap();
        assert_eq!(n, buf.len());
        assert!(holds(&buf, lba), "{lba}, {count}");
    }
}

// A device node's metadata states length 0: its size is where a seek to the end lands. A
// stated length is taken as it is, and a source that cannot seek stays unknown.
#[test]
fn a_length_the_metadata_does_not_state_is_found_by_a_seek() {
    struct NoSeek;
    impl Seek for NoSeek {
        fn seek(&mut self, _: SeekFrom) -> std::io::Result<u64> {
            Err(std::io::ErrorKind::Unsupported.into())
        }
    }
    let mut device = std::io::Cursor::new(vec![0u8; 5 * SECTOR_BYTES]);
    assert_eq!(source_len(0, &mut device), 5 * SECTOR_BYTES_U64);
    assert_eq!(source_len(7, &mut device), 7);
    assert_eq!(source_len(0, &mut NoSeek), 0);
}
