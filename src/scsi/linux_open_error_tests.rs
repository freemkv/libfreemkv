use super::*;

#[test]
fn open_errno_maps_to_its_real_cause() {
    let p = Path::new("/dev/sg9");
    let map = |code| SgIoTransport::map_open_error(&std::io::Error::from_raw_os_error(code), p);
    assert!(matches!(map(libc::EACCES), Error::DevicePermission { .. }));
    assert!(matches!(map(libc::ENOENT), Error::DeviceNotFound { .. }));
    assert!(matches!(map(libc::ENODEV), Error::DeviceNotFound { .. }));
    assert!(matches!(map(libc::EMFILE), Error::IoError { .. }));
    assert!(matches!(map(libc::EBUSY), Error::IoError { .. }));
}

#[test]
fn a_bare_node_name_opens_under_dev() {
    assert_eq!(
        SgIoTransport::resolve_to_sg(Path::new("sg3")),
        Path::new("/dev/sg3")
    );
    assert_eq!(
        SgIoTransport::resolve_to_sg(Path::new("/dev/sg3")),
        Path::new("/dev/sg3")
    );
    assert_eq!(
        SgIoTransport::resolve_to_sg(Path::new("./sg3")),
        Path::new("./sg3")
    );
}

// A made-up sysfs and /dev of one drive, sr0 and sg3.
fn drive_tree() -> (tempfile::TempDir, tempfile::TempDir) {
    let (sys, dev) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    std::fs::create_dir_all(sys.path().join("class/block/sr0/device/scsi_generic/sg3")).unwrap();
    for node in ["sr0", "sg3"] {
        std::fs::write(dev.path().join(node), "").unwrap();
    }
    (sys, dev)
}

#[test]
fn a_link_to_the_drive_is_resolved() {
    let (sys, dev) = drive_tree();
    let dev = std::fs::canonicalize(dev.path()).unwrap();
    std::os::unix::fs::symlink("sr0", dev.join("cdrom")).unwrap();
    let resolved = SgIoTransport::resolve_to_sg_in(&dev.join("cdrom"), sys.path(), &dev);
    assert_eq!(resolved, dev.join("sg3"));
}

// A user may be let onto the sr node and not onto the sg node.
#[test]
fn an_sg_node_that_cannot_be_opened_leaves_the_sr_node() {
    use std::os::unix::fs::PermissionsExt;
    // SAFETY: geteuid has no preconditions.
    if unsafe { libc::geteuid() } == 0 {
        return; // root opens any node
    }
    let (sys, dev) = drive_tree();
    let closed = std::fs::Permissions::from_mode(0o000);
    std::fs::set_permissions(dev.path().join("sg3"), closed).unwrap();
    let sr = dev.path().join("sr0");
    let resolved = SgIoTransport::resolve_to_sg_in(&sr, sys.path(), dev.path());
    assert_eq!(resolved, sr);
}

// A container may be given the sr node alone, while sysfs shows the host's sg node.
#[test]
fn a_missing_sg_node_leaves_the_sr_node() {
    let (sys, dev) = drive_tree();
    std::fs::remove_file(dev.path().join("sg3")).unwrap();
    let sr = dev.path().join("sr0");
    let resolved = SgIoTransport::resolve_to_sg_in(&sr, sys.path(), dev.path());
    assert_eq!(resolved, sr);
}

// A container may give the drive's sr node the name another drive has.
#[test]
fn a_renamed_sr_node_leads_to_its_own_sg_node() {
    let (sys, dev) = drive_tree();
    let sr = dev.path().join("sr0");
    std::fs::remove_file(&sr).unwrap();
    std::os::unix::fs::symlink("/dev/null", &sr).unwrap();
    let own = "dev/char/1:3/device/scsi_generic/sg4";
    std::fs::create_dir_all(sys.path().join(own)).unwrap();
    std::fs::write(dev.path().join("sg4"), "").unwrap();
    let resolved = SgIoTransport::resolve_to_sg_in(&sr, sys.path(), dev.path());
    assert_eq!(resolved, dev.path().join("sg4"));
}

// A command the kernel does not let this user send says nothing about the drive's bus.
#[test]
fn a_refused_command_is_a_permission_error() {
    let p = Path::new("/dev/sr0");
    let of = |code| SgIoTransport::ioctl_error(std::io::Error::from_raw_os_error(code), p);
    assert!(matches!(of(libc::EPERM), Error::DevicePermission { .. }));
    for code in [libc::ENOMEM, libc::EIO, libc::ENODEV] {
        assert!(matches!(of(code), Error::IoError { .. }), "{code}");
    }
}
