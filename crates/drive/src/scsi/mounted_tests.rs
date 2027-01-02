use super::*;
use std::sync::{Arc, Mutex};

#[derive(Clone, Default)]
struct Log(Arc<Mutex<Vec<&'static str>>>);

impl Log {
    fn say(&self, what: &'static str) {
        self.0.lock().expect("log").push(what);
    }

    fn all(&self) -> Vec<&'static str> {
        self.0.lock().expect("log").clone()
    }

    fn mount(&self) -> impl FnOnce() + Send + 'static {
        let log = self.clone();
        move || log.say("mount")
    }
}

// Says when it is used and when it is let go.
struct Device(Log);

impl ScsiTransport for Device {
    fn execute(&mut self, _: &[u8], _: DataDirection, _: &mut [u8], _: u32) -> Result<ScsiResult> {
        self.0.say("command");
        Ok(ScsiResult {
            status: 0,
            bytes_transferred: 0,
            sense: [0; 32],
        })
    }

    fn max_transfer_bytes(&self) -> usize {
        4096
    }

    fn last_sense_progress(&self) -> Option<u16> {
        Some(7)
    }
}

impl Drop for Device {
    fn drop(&mut self) {
        self.0.say("let go");
    }
}

fn borrow(log: &Log) -> Box<dyn ScsiTransport> {
    let unmount = || {
        log.say("unmount");
        Ok(())
    };
    let open = || Ok(Box::new(Device(log.clone())) as Box<dyn ScsiTransport>);
    Borrowed::open(unmount, open, log.mount()).expect("open")
}

#[test]
fn a_disc_is_mounted_again_after_its_drive_is_let_go() {
    let log = Log::default();
    let mut drive = borrow(&log);
    drive.prepare(1, None).expect("ready");
    let done = drive.execute(&[0; 6], DataDirection::None, &mut [], 1);
    done.expect("command");
    assert_eq!(drive.max_transfer_bytes(), 4096);
    assert_eq!(drive.last_sense_progress(), Some(7));
    assert_eq!(log.all(), ["unmount", "command"]);
    drop(drive);
    assert_eq!(log.all(), ["unmount", "command", "let go", "mount"]);
}

#[test]
fn a_disc_is_mounted_again_after_a_panic() {
    let log = Log::default();
    let used = log.clone();
    let panicked = std::thread::spawn(move || {
        let _drive = borrow(&used);
        panic!("while the disc is unmounted");
    });
    assert!(panicked.join().is_err());
    assert_eq!(log.all(), ["unmount", "let go", "mount"]);
}

#[test]
fn a_disc_is_mounted_again_when_its_drive_does_not_open() {
    let log = Log::default();
    let fails = || Err(not_found(Path::new("disc")));
    assert!(Borrowed::open(|| Ok(()), fails, log.mount()).is_err());
    assert_eq!(log.all(), ["mount"]);
}

#[test]
fn a_disc_in_use_stays_with_the_system() {
    let log = Log::default();
    let in_use = || {
        Err(Error::DeviceLocked {
            path: String::new(),
            kr: 0,
        })
    };
    let open = || {
        log.say("open");
        Err(not_found(Path::new("disc")))
    };
    let opened = Borrowed::open(in_use, open, log.mount());
    assert!(matches!(opened, Err(Error::DeviceLocked { .. })));
    assert_eq!(log.all(), ["mount"]);
}

#[cfg(unix)]
#[test]
fn a_folder_that_is_on_no_disc_has_no_drive() {
    let here = std::env::temp_dir();
    assert_eq!(device_of(&here), None);
    assert_eq!(device_of(Path::new("/")), None);
    assert_eq!(device_of(Path::new("/dev/null")), None);
    assert_eq!(device_of(&here.join("there is no such folder")), None);
    let opened = open_mounted(&here);
    assert!(matches!(opened, Err(Error::DeviceNotFound { .. })));
}

#[cfg(windows)]
#[test]
fn a_path_has_the_drive_of_its_letter() {
    let of = |path: &str| device_of(Path::new(path));
    assert_eq!(of(r"D:\BDMV"), Some("D:".into()));
    assert_eq!(of(r"\\?\E:\"), Some("E:".into()));
    assert_eq!(of(r"\\server\share"), None);
    assert_eq!(of("BDMV"), None);
}
