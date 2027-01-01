use super::*;
use std::os::unix::io::AsRawFd;

#[test]
fn a_tmpfs_file_is_local() {
    let f = tempfile::tempfile_in("/dev/shm").expect("tmpfs at /dev/shm");
    assert_eq!(detect_fd(f.as_raw_fd()), FsType::Local);
    assert!(!is_network_fd(f.as_raw_fd()));
}
