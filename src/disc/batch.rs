//! How many sectors one read may ask of a device.

pub(super) const MAX_BATCH_SECTORS: u16 = 510;
pub(crate) const DEFAULT_BATCH_SECTORS_OPTICAL: u16 = 60;
const DEFAULT_BATCH_SECTORS_BLOCK: u16 = 8192;
const MIN_BATCH_SECTORS: u16 = 3;

// Whether the Linux-sysfs transfer-size probe applies to this device path.
// The probe reads /sys/block or /sys/class/scsi_generic, Linux-only and only
// for `/`-delimited paths; a Windows `\\.\CdRom0` path has neither.
pub(super) fn sysfs_batch_probe_supported(device_path: &str) -> bool {
    cfg!(target_os = "linux") && device_path.contains('/')
}

/// Detect the maximum transfer size in sectors for a device.
pub fn detect_max_batch_sectors(device_path: &str) -> u16 {
    // The sysfs probe below is Linux-only; Windows-style `\\.\CdRom0` paths
    // have no forward slash, so the parsing below would find no `/sys` node
    // and fall through to the block default (16 MiB), far over the optical cap.
    if !sysfs_batch_probe_supported(device_path) {
        return DEFAULT_BATCH_SECTORS_OPTICAL;
    }

    // sysfs knows the node by its real name; /dev/cdrom and by-id paths are links to it.
    let real = std::fs::canonicalize(device_path);
    let real = real
        .as_deref()
        .ok()
        .and_then(|p| p.to_str())
        .unwrap_or(device_path);
    let dev_name = real.rsplit('/').next().unwrap_or("");
    if dev_name.is_empty() {
        return DEFAULT_BATCH_SECTORS_OPTICAL;
    }

    // Check whether THIS device (not any device on the host) is optical: read
    // the SCSI type of the target node only (0x05 = CD/DVD). A previous version
    // scanned every scsi_device entry, misclassifying a block device as optical.
    let optical = {
        // For an sg node the type lives at scsi_generic/<sg>/device/type;
        // for a block node (sr0/sdX) at /sys/block/<name>/device/type.
        let type_path = if dev_name.starts_with("sg") {
            format!("/sys/class/scsi_generic/{dev_name}/device/type")
        } else {
            format!("/sys/block/{dev_name}/device/type")
        };
        std::fs::read_to_string(&type_path)
            .ok()
            .and_then(|c| c.trim().parse::<u32>().ok())
            .map(|t| t == 5)
    };

    // Only a node known to be something else gets the block default: an unknown one may be a
    // renamed optical drive, which that size would swamp.
    if optical == Some(false) {
        return DEFAULT_BATCH_SECTORS_BLOCK;
    }

    // For sg devices, find the corresponding block device name
    let block_name = if dev_name.starts_with("sg") {
        let block_dir = format!("/sys/class/scsi_generic/{dev_name}/device/block");
        std::fs::read_dir(&block_dir)
            .ok()
            .and_then(|mut entries| entries.next())
            .and_then(|e| e.ok())
            .map(|e| e.file_name().to_string_lossy().to_string())
    } else {
        Some(dev_name.to_string())
    };

    if let Some(bname) = block_name {
        let sysfs_path = format!("/sys/block/{bname}/queue/max_hw_sectors_kb");
        if let Ok(content) = std::fs::read_to_string(&sysfs_path)
            && let Ok(kb) = content.trim().parse::<u32>()
        {
            // Convert KB to sectors (1 sector = 2 KB = 2048 bytes)
            let sectors = (kb / 2).min(u16::MAX as u32) as u16;
            // Align down to 3 (one aligned unit)
            let aligned = (sectors / 3) * 3;
            if aligned >= MIN_BATCH_SECTORS {
                return aligned.min(MAX_BATCH_SECTORS);
            }
        }
    }
    DEFAULT_BATCH_SECTORS_OPTICAL
}
