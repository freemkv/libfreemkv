use super::*;

// A node with no queue in sysfs (here a plain file) gets the fallback limit.
#[test]
fn a_node_without_a_queue_gets_the_fallback_limit() {
    let td = tempfile::tempdir().unwrap();
    let path = td.path().join("node.bin");
    std::fs::write(&path, [0u8; 16]).unwrap();
    let t = SgIoTransport::open(&path).expect("opens");
    assert_eq!(t.max_transfer_bytes(), FALLBACK_TRANSFER_BYTES);
}

// Only an sg node takes the reserve: anything else refuses it and nothing breaks.
#[test]
fn a_non_sg_fd_refuses_the_reserve() {
    assert!(!reserve_sg_buffer(-1));
    let td = tempfile::tempdir().unwrap();
    let f = std::fs::File::create(td.path().join("plain.bin")).unwrap();
    use std::os::fd::AsRawFd;
    assert!(!reserve_sg_buffer(f.as_raw_fd()));
}

// The reserve is best effort: a node that refuses it still opens.
#[test]
fn open_succeeds_where_the_reserve_is_refused() {
    let td = tempfile::tempdir().unwrap();
    let path = td.path().join("plain.bin");
    std::fs::write(&path, [0u8; 16]).unwrap();
    let t = SgIoTransport::open(&path).expect("opens");
    drop(t);
    let fd = SgIoTransport::reopen_fd(&path);
    assert!(fd >= 0, "a reopen also survives a refused reserve");
    unsafe { libc::close(fd) };
}

#[test]
fn the_dropped_range_covers_whole_pages() {
    assert_eq!(page_range(2048, 2048, 4096), (0, 4096));
    assert_eq!(page_range(6144, 6144, 4096), (4096, 8192));
    assert_eq!(page_range(8192, 4096, 4096), (8192, 4096));
    assert_eq!(page_range(2048, 2048, 65536), (0, 65536));
}
