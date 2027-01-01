use super::*;

#[test]
fn an_iso_sink_writes_sectors_where_addressed() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("o.iso");
    let mut sink = open_block_sink(&format!("iso://{}", path.display())).unwrap();
    sink.write_at(0, &[1u8; 2048]).unwrap();
    sink.write_at(2, &[3u8; 2048]).unwrap();
    sink.write_at(1, &[2u8; 2048]).unwrap();
    assert_eq!(sink.finish(Finish::Complete).unwrap(), 3 * 2048);
    let got = std::fs::read(&path).unwrap();
    assert_eq!(got.len(), 3 * 2048);
    assert!(got[..2048].iter().all(|&b| b == 1));
    assert!(got[2048..4096].iter().all(|&b| b == 2));
    assert!(got[4096..].iter().all(|&b| b == 3));
}

#[test]
fn null_discards_and_counts() {
    let mut sink = open_block_sink("null://").unwrap();
    sink.write_at(7, &[0u8; 4096]).unwrap();
    assert_eq!(sink.finish(Finish::Complete).unwrap(), 4096);
}

#[test]
fn a_pes_scheme_is_not_a_block_sink() {
    assert!(open_block_sink("mkv:///tmp/x.mkv").is_err());
}

#[test]
fn the_null_device_is_recognised() {
    assert!(is_null_device(null_device()));
    assert!(is_null_device(Path::new("/dev/null")));
    assert!(!is_null_device(Path::new("/tmp/x.iso")));
}

// An `IsoSink` output that writes straight through, over `f`.
fn out(f: File) -> BufWriter<WritebackFile> {
    BufWriter::with_capacity(0, WritebackFile::new(f).unwrap())
}

// A failed write moves the file position: the retry must seek back to its sector.
#[test]
fn a_retry_after_a_failed_write_seeks_back() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("retry.iso");
    let mut sink = IsoSink::create(&path).unwrap();
    sink.out = out(File::open(&path).unwrap());
    assert!(sink.write_at(0, &[7u8; 2048]).is_err(), "read-only handle");
    let mut f = std::fs::OpenOptions::new().write(true).open(&path).unwrap();
    f.seek(SeekFrom::Start(5 * 2048)).unwrap();
    sink.out = out(f);
    sink.write_at(0, &[7u8; 2048]).unwrap();
    let got = std::fs::read(&path).unwrap();
    assert_eq!(got.len(), 2048, "written at another sector");
    assert!(got.iter().all(|&b| b == 7));
}

#[test]
fn a_whole_batch_is_written_through() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("batch.iso");
    let mut sink = IsoSink::create(&path).unwrap();
    let batch = vec![1u8; 3 * 1024 * 1024];
    sink.write_at(0, &batch).unwrap();
    assert_eq!(std::fs::metadata(&path).unwrap().len(), batch.len() as u64);
}

// Each write lands at its sector, whether or not it follows the one before.
#[test]
fn sequential_and_seeking_writes_keep_the_position() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("p.iso");
    let mut sink = open_block_sink(&format!("iso://{}", path.display())).unwrap();
    for (lba, byte) in [(0u64, 1u8), (2, 3), (3, 4), (1, 2)] {
        sink.write_at(lba, &[byte; 2048]).unwrap();
    }
    assert_eq!(sink.finish(Finish::Complete).unwrap(), 4 * 2048);
    let got = std::fs::read(&path).unwrap();
    assert_eq!(got.len(), 4 * 2048);
    for (sector, byte) in got.chunks(2048).zip(1u8..) {
        assert!(sector.iter().all(|&b| b == byte), "sector {byte}");
    }
}

#[cfg(windows)]
#[test]
fn the_null_device_ignores_case() {
    assert!(is_null_device(Path::new("nul")));
}
