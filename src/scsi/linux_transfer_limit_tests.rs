//! The transfer limit read from the queue sysfs has behind a device number.

use super::*;

const SR0: DeviceNo = (true, libc::makedev(11, 0));
const SG7: DeviceNo = (false, libc::makedev(21, 7));

// Lays a queue with these limits where sysfs has it for `device`.
fn queue_limits(sys: &Path, (block, dev): DeviceNo, hardware: &str, configured: &str) {
    let class = if block { "block" } else { "char" };
    let number = format!("{}:{}", libc::major(dev), libc::minor(dev));
    let node = sys.join("dev").join(class).join(number);
    let queue = if block {
        node.join("queue")
    } else {
        node.join("device/block/sr1/queue")
    };
    std::fs::create_dir_all(&queue).unwrap();
    std::fs::write(queue.join("max_hw_sectors_kb"), hardware).unwrap();
    std::fs::write(queue.join("max_sectors_kb"), configured).unwrap();
}

fn limit_of(device: DeviceNo, hardware: &str, configured: &str) -> usize {
    let sys = tempfile::tempdir().unwrap();
    queue_limits(sys.path(), device, hardware, configured);
    detect_transfer_limit(sys.path(), Some(device))
}

#[test]
fn usb_bluray_transfer_limit() {
    assert_eq!(limit_of(SG7, "120\n", "120\n"), 120 * 1024);
}

#[test]
fn sata_dvd_transfer_limit() {
    assert_eq!(limit_of(SR0, "128\n", "128\n"), 128 * 1024);
}

#[test]
fn configured_limit_below_hardware_limit() {
    assert_eq!(limit_of(SR0, "1024\n", "128\n"), 128 * 1024);
}

#[test]
fn hardware_limit_below_configured_limit() {
    assert_eq!(limit_of(SR0, "120\n", "1024\n"), 120 * 1024);
}

#[test]
fn transfer_limit_is_capped_at_one_mib() {
    assert_eq!(limit_of(SR0, "4096\n", "4096\n"), 1024 * 1024);
}

#[test]
fn invalid_limits_use_fallback() {
    assert_eq!(limit_of(SR0, "invalid\n", "0\n"), FALLBACK_TRANSFER_BYTES);
}

#[test]
fn missing_sysfs_uses_fallback() {
    let sys = tempfile::tempdir().unwrap();

    for device in [Some(SR0), Some(SG7), None] {
        assert_eq!(
            detect_transfer_limit(sys.path(), device),
            FALLBACK_TRANSFER_BYTES
        );
    }
}
