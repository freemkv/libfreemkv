//! Unit tests for Linux optical-device enumeration ordering.

use super::*;

#[test]
fn device_nodes_sort_numerically_not_lexically() {
    let mut names = vec!["sg10", "sg2", "sr0", "sg0"];
    names.sort_by_key(|name| (name.starts_with("sr"), node_number(name)));
    assert_eq!(names, ["sg0", "sg2", "sg10", "sr0"]);
    assert_eq!(node_number("sg"), u32::MAX);
}

#[test]
fn display_name_is_the_sr_block_device_behind_sg() {
    let class = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(class.path().join("sg3/device/block/sr1")).unwrap();
    assert_eq!(display_name(class.path(), "sg3", "/dev/sg3"), "/dev/sr1");
}

#[test]
fn display_name_falls_back_to_the_path() {
    let class = tempfile::tempdir().unwrap();
    // No sysfs entry for the node.
    assert_eq!(display_name(class.path(), "sg3", "/dev/sg3"), "/dev/sg3");
    // An `sr` node is already the name users know.
    std::fs::create_dir_all(class.path().join("sr0/device/block/sr0")).unwrap();
    assert_eq!(display_name(class.path(), "sr0", "/dev/sr0"), "/dev/sr0");
}

fn write_type(device: &std::path::Path, scsi_type: &str) {
    std::fs::create_dir_all(device).unwrap();
    std::fs::write(device.join("type"), scsi_type).unwrap();
}

#[test]
fn sr_drives_are_listed_while_the_sg_module_is_not_loaded() {
    let sys = tempfile::tempdir().unwrap();
    let dev = tempfile::tempdir().unwrap();
    // No scsi_generic class: only block devices, one optical and one disk.
    write_type(&sys.path().join("block/sr0/device"), "5\n");
    write_type(&sys.path().join("block/sda/device"), "0\n");
    assert_eq!(
        enumerate_sg_names(sys.path(), dev.path()),
        (vec!["sr0".to_string()], true)
    );
}

#[test]
fn sg_nodes_in_dev_are_listed_unfiltered_without_sysfs() {
    let sys = tempfile::tempdir().unwrap();
    let dev = tempfile::tempdir().unwrap();
    for node in ["sg10", "sg2", "sr0", "sg", "sgx"] {
        std::fs::write(dev.path().join(node), "").unwrap();
    }
    assert_eq!(
        enumerate_sg_names(sys.path(), dev.path()),
        (vec!["sg2".to_string(), "sg10".to_string()], false)
    );
}

#[test]
fn a_drive_without_its_sg_node_is_opened_by_its_sr_node() {
    let sys = tempfile::tempdir().unwrap();
    let dev = tempfile::tempdir().unwrap();
    let block = "class/scsi_generic/sg3/device/block/sr0";
    std::fs::create_dir_all(sys.path().join(block)).unwrap();
    assert_eq!(usable_node(sys.path(), dev.path(), "sg3"), None);
    std::fs::write(dev.path().join("sr0"), "").unwrap();
    let sr = dev.path().join("sr0").display().to_string();
    assert_eq!(usable_node(sys.path(), dev.path(), "sg3"), Some(sr));
}

#[test]
fn a_node_that_cannot_be_opened_is_passed_over() {
    let nodes = [PathBuf::from("/dev/sg3"), PathBuf::from("/dev/sr0")];
    let only_sr = |p: &Path| p.ends_with("sr0");
    assert_eq!(first_usable(&nodes, only_sr), Some(&nodes[1]));
    assert_eq!(first_usable(&nodes, |_| false), Some(&nodes[0]));
    assert_eq!(first_usable(&[], |_| true), None);
}

#[test]
fn a_drive_that_came_back_is_tried_by_its_sr_node_too() {
    let sys = tempfile::tempdir().unwrap();
    let block = "class/scsi_generic/sg4/device/block/sr1";
    std::fs::create_dir_all(sys.path().join(block)).unwrap();
    let paths = |old: &str| reopen_paths(Path::new(old), "sg4", sys.path(), Path::new("/dev"));
    assert_eq!(
        paths("/dev/sr0"),
        ["/dev/sr0", "/dev/sg4", "/dev/sr1"].map(PathBuf::from)
    );
    assert_eq!(
        paths("/dev/sr1"),
        ["/dev/sr1", "/dev/sg4"].map(PathBuf::from)
    );
}

#[test]
fn a_bare_node_name_is_looked_up_under_dev() {
    let names = names_of("sr0");
    assert!(names.iter().any(|n| n == "/dev/sr0"), "{names:?}");
}

// A container may map the host's sr1 as its sr0: the name is drive A's, the node drive B's.
#[test]
fn a_node_mapped_under_another_drives_name_is_not_taken() {
    let sys = tempfile::tempdir().unwrap();
    let dev = tempfile::tempdir().unwrap();
    let s = sys.path();
    for dir in [
        "a/block/sr0",
        "b/block/sr1",
        "class/scsi_generic/sg3",
        "class/scsi_generic/sg5",
        "dev/char/1:3",
    ] {
        std::fs::create_dir_all(s.join(dir)).unwrap();
    }
    for (link, drive) in [
        ("class/scsi_generic/sg3/device", "a"),
        ("class/scsi_generic/sg5/device", "b"),
        ("dev/char/1:3/device", "b"),
    ] {
        std::os::unix::fs::symlink(s.join(drive), s.join(link)).unwrap();
    }
    // Char device 1:3, which the made-up sysfs gives to drive B.
    std::os::unix::fs::symlink("/dev/null", dev.path().join("sr0")).unwrap();
    assert_eq!(usable_node(s, dev.path(), "sg3"), None);
    let sr = dev.path().join("sr0").display().to_string();
    assert_eq!(usable_node(s, dev.path(), "sg5"), Some(sr));
}

#[test]
fn the_identity_is_read_from_the_node_s_own_class() {
    let sys = tempfile::tempdir().unwrap();
    for (node, vendor) in [("class/block/sr0", "A"), ("class/scsi_generic/sg0", "B")] {
        let device = sys.path().join(node).join("device");
        std::fs::create_dir_all(&device).unwrap();
        std::fs::write(device.join("vendor"), vendor).unwrap();
    }
    assert_eq!(sysfs_identity(sys.path(), "sr0").0, "A");
    assert_eq!(sysfs_identity(sys.path(), "sg0").0, "B");
}
