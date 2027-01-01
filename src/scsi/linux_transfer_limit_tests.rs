//! Regression tests for Linux SCSI transfer-size detection.

use super::*;

fn queue_limits(sys: &Path, device: &str, hardware: &str, configured: &str) {
    let queue = sys.join("block").join(device).join("queue");
    std::fs::create_dir_all(&queue).unwrap();
    std::fs::write(queue.join("max_hw_sectors_kb"), hardware).unwrap();
    std::fs::write(queue.join("max_sectors_kb"), configured).unwrap();
}

#[test]
fn usb_bluray_transfer_limit() {
    let sys = tempfile::tempdir().unwrap();
    queue_limits(sys.path(), "sr1", "120\n", "120\n");

    std::fs::create_dir_all(sys.path().join("class/scsi_generic/sg7/device/block/sr1")).unwrap();

    assert_eq!(
        detect_transfer_limit(sys.path(), Path::new("/dev/sg7")),
        120 * 1024
    );
}

#[test]
fn sata_dvd_transfer_limit() {
    let sys = tempfile::tempdir().unwrap();
    queue_limits(sys.path(), "sr0", "128\n", "128\n");

    assert_eq!(
        detect_transfer_limit(sys.path(), Path::new("/dev/sr0")),
        128 * 1024
    );
}

#[test]
fn configured_limit_below_hardware_limit() {
    let sys = tempfile::tempdir().unwrap();
    queue_limits(sys.path(), "sr0", "1024\n", "128\n");

    assert_eq!(
        detect_transfer_limit(sys.path(), Path::new("/dev/sr0")),
        128 * 1024
    );
}

#[test]
fn hardware_limit_below_configured_limit() {
    let sys = tempfile::tempdir().unwrap();
    queue_limits(sys.path(), "sr0", "120\n", "1024\n");

    assert_eq!(
        detect_transfer_limit(sys.path(), Path::new("/dev/sr0")),
        120 * 1024
    );
}

#[test]
fn transfer_limit_is_capped_at_one_mib() {
    let sys = tempfile::tempdir().unwrap();
    queue_limits(sys.path(), "sr0", "4096\n", "4096\n");

    assert_eq!(
        detect_transfer_limit(sys.path(), Path::new("/dev/sr0")),
        1024 * 1024
    );
}

#[test]
fn missing_sysfs_uses_fallback() {
    let sys = tempfile::tempdir().unwrap();

    for device in ["/dev/sr0", "/dev/sg7"] {
        assert_eq!(
            detect_transfer_limit(sys.path(), Path::new(device)),
            FALLBACK_TRANSFER_BYTES
        );
    }
}

#[test]
fn invalid_limits_use_fallback() {
    let sys = tempfile::tempdir().unwrap();
    queue_limits(sys.path(), "sr0", "invalid\n", "0\n");

    assert_eq!(
        detect_transfer_limit(sys.path(), Path::new("/dev/sr0")),
        FALLBACK_TRANSFER_BYTES
    );
}
