use super::*;
use std::time::Duration;

// After a transport failure the fd is reopened in the background and the next
// execute() adopts it. Needs a real device: FREEMKV_TEST_SG_DEVICE (default sg2).
#[test]
#[ignore]
fn timeout_does_not_kill_transport() {
    let device = std::env::var("FREEMKV_TEST_SG_DEVICE").unwrap_or_else(|_| "/dev/sg2".to_string());
    let mut transport = SgIoTransport::open(Path::new(&device)).expect("open device");
    let fd_before = transport.fd;
    // READ(10) with a 1 ms timeout forces a kernel timeout.
    let cdb = [0x28, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00];
    let mut data = vec![0u8; 2048];
    let err = transport
        .execute(&cdb, DataDirection::FromDevice, &mut data, 1)
        .expect_err("1 ms timeout must fail");
    assert!(err.is_scsi_transport_failure(), "got {err:?}");
    assert_eq!(transport.fd, -1, "fd handed to recovery");

    let mut published = false;
    for _ in 0..100 {
        if transport
            .fd_recovery
            .load(std::sync::atomic::Ordering::Acquire)
            >= 0
        {
            published = true;
            break;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    assert!(published, "recovery thread should have produced a new fd");

    let t0 = std::time::Instant::now();
    let r = transport.execute(&cdb, DataDirection::FromDevice, &mut data, 5_000);
    assert!(r.is_ok(), "recovered fd should work: {r:?}");
    assert!(t0.elapsed() < Duration::from_secs(2), "{:?}", t0.elapsed());
    assert_ne!(transport.fd, -1, "fd valid after recovery");
    assert_ne!(transport.fd, fd_before, "fd fresh after recovery");
}

// BU40N field report: the command right after a transport fault ran before the reopen
// thread published and failed as an unplug (E1000). It must wait for the reopen.
#[test]
fn execute_waits_for_a_pending_reopen() {
    let mut transport = SgIoTransport::open(Path::new("/dev/null")).expect("open /dev/null");
    let fd = std::mem::replace(&mut transport.fd, -1);
    transport
        .reopen_pending
        .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
    let (slot, dead) = (transport.fd_recovery.clone(), transport.dead.clone());
    let pending = transport.reopen_pending.clone();
    let reopen = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(100));
        assert_eq!(publish_recovered_fd(&slot, &dead, fd), None);
        pending.fetch_sub(1, std::sync::atomic::Ordering::AcqRel);
    });
    let tur = [0x00, 0, 0, 0, 0, 0];
    let r = transport.execute(&tur, DataDirection::None, &mut [], 5_000);
    reopen.join().unwrap();
    // /dev/null refuses SG_IO: an ioctl error proves the command ran on the reopened fd.
    assert!(matches!(r, Err(Error::IoError { .. })), "got {r:?}");
    assert_eq!(transport.fd, fd);
}

const TUR: [u8; 6] = [0x00, 0, 0, 0, 0, 0];

// A transport whose device can be taken away: its node is a link to a pty's slave end, and
// closing the master end makes ioctl(SG_IO) on it fail with EIO, as a reset USB drive does.
struct PtyDevice {
    dir: tempfile::TempDir,
    master: Option<std::fs::File>,
    transport: SgIoTransport,
}

impl PtyDevice {
    fn open() -> Self {
        use std::os::fd::FromRawFd;
        use std::os::unix::ffi::OsStrExt;
        // SAFETY: plain libc calls on a descriptor this function owns and hands to `File`.
        let (master, slave) = unsafe {
            let fd = libc::posix_openpt(libc::O_RDWR | libc::O_NOCTTY | libc::O_CLOEXEC);
            assert!(fd >= 0, "posix_openpt");
            let master = std::fs::File::from_raw_fd(fd);
            assert_eq!(libc::grantpt(fd), 0);
            assert_eq!(libc::unlockpt(fd), 0);
            let mut name: [libc::c_char; 64] = [0; 64];
            assert_eq!(libc::ptsname_r(fd, name.as_mut_ptr(), name.len()), 0);
            let name = std::ffi::CStr::from_ptr(name.as_ptr()).to_bytes().to_vec();
            (master, name)
        };
        let dir = tempfile::tempdir().unwrap();
        let node = dir.path().join("sg0");
        std::os::unix::fs::symlink(std::ffi::OsStr::from_bytes(&slave), &node).unwrap();
        let transport = SgIoTransport::open(&node).expect("open the slave end");
        PtyDevice {
            dir,
            master: Some(master),
            transport,
        }
    }

    // Takes the device away and issues the command that finds out.
    fn fault(&mut self) {
        drop(self.master.take().expect("one fault per device"));
        let r = self
            .transport
            .execute(&TUR, DataDirection::None, &mut [], 1_000);
        match r {
            Err(Error::IoError { source }) => assert_eq!(source.raw_os_error(), Some(libc::EIO)),
            other => panic!("expected EIO, got {other:?}"),
        }
        assert_eq!(self.transport.fd, -1, "the faulted handle is given up");
    }
}

// The kernel hands a freed device number to the next drive it finds. After a fault the node
// may therefore be another device: it must not be opened in place of the lost one.
#[test]
fn a_node_that_now_is_another_device_is_not_taken() {
    let mut d = PtyDevice::open();
    let node = d.dir.path().join("sg0");
    std::fs::remove_file(&node).unwrap();
    std::os::unix::fs::symlink("/dev/null", &node).unwrap();
    d.fault();
    for _ in 0..2 {
        let r = d
            .transport
            .execute(&TUR, DataDirection::None, &mut [], 1_000);
        assert!(matches!(r, Err(Error::DeviceNotFound { .. })), "{r:?}");
        assert_eq!(d.transport.fd, -1);
    }
}

// A drive that is away gets a bounded wait from the next command with a token, once per fault;
// later commands try once more each, and a Stop ends the wait.
#[test]
fn prepare_waits_a_bounded_time_for_a_drive_that_is_away() {
    use crate::halt::Halt;
    use std::time::Instant;
    let mut d = PtyDevice::open();
    d.fault();
    let halt = Halt::new();

    let t0 = Instant::now();
    let r = d.transport.prepare(600, Some(&halt));
    let took = t0.elapsed();
    assert!(matches!(r, Err(Error::DeviceNotFound { .. })), "{r:?}");
    assert!(took >= Duration::from_millis(600), "gave up after {took:?}");

    let t0 = Instant::now();
    let r = d.transport.prepare(30_000, Some(&halt));
    let took = t0.elapsed();
    assert!(matches!(r, Err(Error::DeviceNotFound { .. })), "{r:?}");
    assert!(took < Duration::from_secs(5), "waited again: {took:?}");

    let mut d = PtyDevice::open();
    d.fault();
    let stop = halt.clone();
    let canceller = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(100));
        stop.cancel();
    });
    let t0 = Instant::now();
    let r = d.transport.prepare(30_000, Some(&halt));
    let took = t0.elapsed();
    canceller.join().unwrap();
    assert!(matches!(r, Err(Error::Halted)), "{r:?}");
    assert!(took < Duration::from_secs(5), "took {took:?}");
}

// A device that is still there after a fault (a timeout, a bridge wedge) is reopened, and the
// next command runs on the new handle.
#[test]
fn a_device_that_stayed_is_reopened_after_a_fault() {
    let mut transport = SgIoTransport::open(Path::new("/dev/null")).expect("open /dev/null");
    transport.schedule_reopen();
    let r = transport.execute(&TUR, DataDirection::None, &mut [], 5_000);
    // /dev/null refuses SG_IO: an ioctl error proves the command reached the reopened node.
    assert!(matches!(r, Err(Error::IoError { .. })), "got {r:?}");
    assert!(transport.fd >= 0);
}

// That a drive was away and is back is said once, before a command is sent; the commands are
// then sent as ever.
#[test]
fn a_drive_that_came_back_says_so_once() {
    let mut transport = SgIoTransport::open(Path::new("/dev/null")).expect("open /dev/null");
    whereabouts(&transport.whereabouts).came_back = true;
    let halt = crate::halt::Halt::new();
    let r = transport.prepare(5_000, Some(&halt));
    assert!(
        matches!(&r, Err(e) if crate::scsi::reports_reset(e)),
        "{r:?}"
    );
    assert!(transport.prepare(5_000, Some(&halt)).is_ok());
    // /dev/null refuses SG_IO: an ioctl error proves the command was sent.
    let r = transport.execute(&TUR, DataDirection::None, &mut [], 5_000);
    assert!(matches!(r, Err(Error::IoError { .. })), "{r:?}");
}

// A drive found again on another node may take smaller transfers there (a USB drive that came
// back at a lower speed): the limit moves with the node.
#[test]
fn a_drive_found_again_brings_its_new_transfer_limit() {
    let transport = SgIoTransport::open(Path::new("/dev/null")).expect("open /dev/null");
    let moved = PathBuf::from("/dev/sg9");
    let drive = SeenDrive::default();
    for limit in [1 << 20, 64 * 1024] {
        whereabouts(&transport.whereabouts).found_at(moved.clone(), limit, drive.clone());
        assert_eq!(transport.max_transfer_bytes(), limit);
        assert_eq!(whereabouts(&transport.whereabouts).path, moved);
    }
}

// A lock set after an ALLOW that died on the transport is owed an ALLOW again.
#[test]
fn a_new_lock_is_unlocked_again_on_drop() {
    let mut transport = SgIoTransport::open(Path::new("/dev/null")).expect("open /dev/null");
    transport.allow_transport_failed = true;
    let prevent = [0x1E, 0, 0, 0, 1, 0];
    // /dev/null refuses SG_IO: only what the transport notes of the attempt counts.
    let _ = transport.execute(&prevent, DataDirection::None, &mut [], 1_000);
    assert!(transport.prevent_held && !transport.allow_transport_failed);
}

#[cfg(feature = "rip")]
#[test]
fn a_failed_unlock_at_teardown_is_logged() {
    use std::os::fd::AsRawFd;
    let null = std::fs::File::open("/dev/null").unwrap();
    let ((), events) = crate::testlog::capture(|| SgIoTransport::unlock_on_drop(null.as_raw_fd()));
    let warned = events
        .iter()
        .filter(|e| e.level == tracing::Level::WARN && e.field("phase") == Some("drop_unlock"));
    assert_eq!(warned.count(), 1, "{events:?}");
}

#[cfg(feature = "rip")]
#[test]
fn a_skipped_unlock_at_teardown_is_logged() {
    use std::os::fd::AsRawFd;
    let null = std::fs::File::open("/dev/null").unwrap();
    let warnings = |unlock| {
        let ((), events) =
            crate::testlog::capture(|| SgIoTransport::finish(unlock, false, Vec::new()));
        events
            .iter()
            .filter(|e| e.level == tracing::Level::WARN && e.field("phase") == Some("drop_unlock"))
            .count()
    };
    assert_eq!(warnings(Some(null.as_raw_fd())), 1);
    assert_eq!(warnings(None), 0);
}

#[test]
fn teardown_waits_for_the_unlock() {
    use std::sync::atomic::AtomicBool;
    let done = Arc::new(AtomicBool::new(false));
    let set = done.clone();
    let job = move || {
        std::thread::sleep(Duration::from_millis(50));
        set.store(true, Ordering::SeqCst);
    };
    let sent = run_bounded(Duration::from_secs(5), job, || {});
    assert!(matches!(sent, Ok(true)), "{sent:?}");
    assert!(done.load(Ordering::SeqCst), "returned before the job ended");

    let (go, hold) = std::sync::mpsc::channel::<()>();
    let job = move || {
        let _ = hold.recv();
    };
    let late = run_bounded(Duration::from_millis(10), job, || {});
    assert!(matches!(late, Ok(false)), "{late:?}");
    drop(go);
}

// A blocking open of an optical drive closes an open tray and fails while no disc is ready.
#[test]
fn the_block_handle_neither_waits_for_a_disc_nor_moves_the_tray() {
    let fd = open_block_ro("/dev/null");
    assert!(fd >= 0, "open /dev/null");
    // SAFETY: F_GETFL takes no argument and passes no pointer.
    let flags = unsafe { libc::fcntl(fd, libc::F_GETFL) };
    close_block_fd(fd);
    assert!(flags & libc::O_NONBLOCK != 0, "flags {flags:#o}");
}

// A socket that lingers over unsent data stands in for a node whose last close waits for a
// wedged drive. The listener must stay alive.
fn lingering_fd() -> (std::net::TcpListener, i32) {
    use std::io::Write;
    use std::os::fd::{AsRawFd, IntoRawFd};
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let mut s = std::net::TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    s.set_nonblocking(true).unwrap();
    let chunk = vec![0u8; 64 * 1024];
    while s.write(&chunk).is_ok_and(|n| n > 0) {}
    std::thread::sleep(Duration::from_millis(50));
    while s.write(&chunk).is_ok_and(|n| n > 0) {}
    let linger = libc::linger {
        l_onoff: 1,
        l_linger: 5,
    };
    // SAFETY: setsockopt reads `linger`, of the length given, during the call only.
    let rc = unsafe {
        libc::setsockopt(
            s.as_raw_fd(),
            libc::SOL_SOCKET,
            libc::SO_LINGER,
            std::ptr::from_ref(&linger).cast(),
            std::mem::size_of::<libc::linger>() as libc::socklen_t,
        )
    };
    assert_eq!(rc, 0, "SO_LINGER");
    (listener, s.into_raw_fd())
}

#[test]
fn closing_the_block_handle_is_bounded() {
    let (_listener, fd) = lingering_fd();
    let t0 = std::time::Instant::now();
    close_block_fd(fd);
    assert!(t0.elapsed() < Duration::from_secs(3), "{:?}", t0.elapsed());
}

// With too many commands stuck to unlock the tray, the teardown only closes: bounded too.
#[test]
fn a_skipped_teardown_close_is_bounded() {
    let (_listener, fd) = lingering_fd();
    let t0 = std::time::Instant::now();
    SgIoTransport::finish(None, false, vec![fd]);
    assert!(t0.elapsed() < Duration::from_secs(3), "{:?}", t0.elapsed());
}

// How many pages of the first `len` bytes of `fd` are in the page cache.
fn resident_pages(fd: i32, len: usize) -> usize {
    // SAFETY: sysconf has no preconditions.
    let page = unsafe { libc::sysconf(libc::_SC_PAGESIZE) } as usize;
    // SAFETY: a fresh shared read mapping of `len` bytes; nothing else points into it.
    let map = unsafe {
        libc::mmap(
            std::ptr::null_mut(),
            len,
            libc::PROT_READ,
            libc::MAP_SHARED,
            fd,
            0,
        )
    };
    assert_ne!(map, libc::MAP_FAILED, "mmap");
    let mut in_core = vec![0u8; len.div_ceil(page)];
    // SAFETY: `in_core` has one byte for each page of the mapping.
    let rc = unsafe { libc::mincore(map, len, in_core.as_mut_ptr()) };
    // SAFETY: the mapping made above, not used after.
    unsafe { libc::munmap(map, len) };
    assert_eq!(rc, 0, "mincore");
    in_core.iter().filter(|&&b| b & 1 != 0).count()
}

// Readahead sends a damaged disc many more reads than were asked for.
#[test]
fn the_block_handle_reads_no_neighbours() {
    use std::io::Write;
    const LEN: usize = 1 << 20;
    let mut file = tempfile::NamedTempFile::new().unwrap();
    file.write_all(&vec![0x5A; LEN]).unwrap();
    file.as_file().sync_all().unwrap();
    let fd = open_block_ro(file.path().to_str().unwrap());
    assert!(fd >= 0, "open");
    // SAFETY: fadvise passes no pointers.
    let rc = unsafe { libc::posix_fadvise(fd, 0, 0, libc::POSIX_FADV_DONTNEED) };
    assert_eq!(rc, 0, "fadvise");
    if resident_pages(fd, LEN) != 0 {
        close_block_fd(fd);
        eprintln!("this file system keeps its pages (tmpfs); nothing to check");
        return;
    }
    assert_eq!(pread_uncached(fd, &mut [0u8; 2048], 0), 2048);
    let pages = resident_pages(fd, LEN);
    close_block_fd(fd);
    assert_eq!(pages, 1);
}
