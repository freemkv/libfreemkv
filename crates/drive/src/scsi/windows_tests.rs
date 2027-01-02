use super::*;

// A drive root like `D:\` must open the volume, not the root directory.
#[test]
fn normalize_device_path_maps_drive_forms_to_the_volume_path() {
    assert_eq!(normalize_device_path("D:"), r"\\.\D:");
    assert_eq!(normalize_device_path(r"D:\"), r"\\.\D:");
    assert_eq!(normalize_device_path(r"\\.\D:"), r"\\.\D:");
    assert_eq!(normalize_device_path("E"), r"\\.\E:");
    assert_eq!(normalize_device_path("e"), r"\\.\e:");
    assert_eq!(normalize_device_path(r"\\.\CdRom0"), r"\\.\CdRom0");
    assert_eq!(normalize_device_path("CdRom0"), r"\\.\CdRom0");
}

// Regression guard: `StorageAdapterDescriptor` must match `STORAGE_ADAPTER_DESCRIPTOR`
// (winioctl.h) field-for-field.
#[test]
fn storage_adapter_descriptor_matches_sdk_layout() {
    use std::mem::{offset_of, size_of};
    assert_eq!(offset_of!(StorageAdapterDescriptor, Version), 0);
    assert_eq!(offset_of!(StorageAdapterDescriptor, Size), 4);
    assert_eq!(
        offset_of!(StorageAdapterDescriptor, MaximumTransferLength),
        8
    );
    assert_eq!(
        offset_of!(StorageAdapterDescriptor, MaximumPhysicalPages),
        12
    );
    assert_eq!(offset_of!(StorageAdapterDescriptor, AlignmentMask), 16);
    assert_eq!(offset_of!(StorageAdapterDescriptor, AdapterUsesPio), 20);
    assert_eq!(offset_of!(StorageAdapterDescriptor, AdapterScansDown), 21);
    assert_eq!(offset_of!(StorageAdapterDescriptor, CommandQueueing), 22);
    assert_eq!(
        offset_of!(StorageAdapterDescriptor, AcceleratedTransfer),
        23
    );
    assert_eq!(offset_of!(StorageAdapterDescriptor, BusType), 24);
    assert_eq!(offset_of!(StorageAdapterDescriptor, BusMajorVersion), 26);
    assert_eq!(offset_of!(StorageAdapterDescriptor, BusMinorVersion), 28);
    assert_eq!(offset_of!(StorageAdapterDescriptor, SrbType), 30);
    assert_eq!(offset_of!(StorageAdapterDescriptor, AddressType), 31);
    assert_eq!(size_of::<StorageAdapterDescriptor>(), 32);
}

// Regression guard for `ScsiPassThroughDirect`, cross-checked against the SDK's
// `SCSI_PASS_THROUGH_DIRECT` (natural alignment, no pack). Do NOT add `packed(4)`
#[test]
#[cfg(target_pointer_width = "64")]
fn scsi_pass_through_direct_matches_sdk_layout_win64() {
    use std::mem::{offset_of, size_of};
    assert_eq!(offset_of!(ScsiPassThroughDirect, Length), 0);
    assert_eq!(offset_of!(ScsiPassThroughDirect, DataTransferLength), 12);
    assert_eq!(offset_of!(ScsiPassThroughDirect, TimeOutValue), 16);
    assert_eq!(offset_of!(ScsiPassThroughDirect, DataBuffer), 24);
    assert_eq!(offset_of!(ScsiPassThroughDirect, SenseInfoOffset), 32);
    assert_eq!(offset_of!(ScsiPassThroughDirect, Cdb), 36);
    assert_eq!(size_of::<ScsiPassThroughDirect>(), 56);
    // `sense` immediately follows the 56-byte spt; SenseInfoOffset points
    // here via offset_of! in execute(), so this must stay consistent.
    assert_eq!(offset_of!(SptwbDirect, spt), 0);
    assert_eq!(offset_of!(SptwbDirect, sense), 56);
    assert_eq!(size_of::<SptwbDirect>(), 56 + K_SENSE_SIZE);
}

// Cross-checked against `STORAGE_PROPERTY_QUERY` (winioctl.h): both
// enums are `int`-sized, so PropertyId@0, QueryType@4,
// AdditionalParameters@8, size 12.
#[test]
fn storage_property_query_matches_sdk_layout() {
    use std::mem::{offset_of, size_of};
    assert_eq!(offset_of!(StoragePropertyQuery, PropertyId), 0);
    assert_eq!(offset_of!(StoragePropertyQuery, QueryType), 4);
    assert_eq!(offset_of!(StoragePropertyQuery, AdditionalParameters), 8);
    assert_eq!(size_of::<StoragePropertyQuery>(), 12);
}

// Cross-checked against the Windows SDK headers: each IOCTL is asserted against an
// independent re-derivation of `CTL_CODE`, not just its literal.
#[test]
fn windows_ffi_constants_match_sdk() {
    // CTL_CODE re-derivation. FILE_DEVICE_CONTROLLER=0x4,
    // FILE_DEVICE_MASS_STORAGE=0x2D, METHOD_BUFFERED=0,
    // FILE_ANY_ACCESS=0, FILE_READ_ACCESS=1, FILE_WRITE_ACCESS=2.
    const fn ctl_code(dev: u32, func: u32, method: u32, access: u32) -> u32 {
        (dev << 16) | (access << 14) | (func << 2) | method
    }
    // ntddscsi.h: CTL_CODE(IOCTL_SCSI_BASE, 0x0405, METHOD_BUFFERED, READ|WRITE)
    assert_eq!(
        IOCTL_SCSI_PASS_THROUGH_DIRECT,
        ctl_code(0x4, 0x405, 0, 1 | 2)
    );
    // winioctl.h: CTL_CODE(IOCTL_STORAGE_BASE, 0x0500, METHOD_BUFFERED, ANY)
    assert_eq!(IOCTL_STORAGE_QUERY_PROPERTY, ctl_code(0x2D, 0x500, 0, 0));

    // winioctl.h STORAGE_PROPERTY_ID / STORAGE_QUERY_TYPE enums.
    assert_eq!(STORAGE_ADAPTER_PROPERTY, 1); // StorageAdapterProperty (Device=0, Adapter=1)
    assert_eq!(PROPERTY_STANDARD_QUERY, 0); // PropertyStandardQuery

    // ntddscsi.h SCSI_IOCTL_DATA_*.
    assert_eq!(SCSI_IOCTL_DATA_OUT, 0);
    assert_eq!(SCSI_IOCTL_DATA_IN, 1);
    assert_eq!(SCSI_IOCTL_DATA_UNSPECIFIED, 2);

    // winnt.h GENERIC_* / FILE_SHARE_* / FILE_ATTRIBUTE_*; fileapi.h OPEN_EXISTING.
    assert_eq!(GENERIC_READ, 0x8000_0000);
    assert_eq!(GENERIC_WRITE, 0x4000_0000);
    assert_eq!(FILE_SHARE_READ, 0x1);
    assert_eq!(FILE_SHARE_WRITE, 0x2);
    assert_eq!(OPEN_EXISTING, 3);
    assert_eq!(FILE_ATTRIBUTE_NORMAL, 0x80);
    assert_eq!(INVALID_HANDLE_VALUE, -1);
}

#[test]
fn cdrom_names_come_from_the_dos_device_list_without_a_number_limit() {
    let multi_sz: Vec<u16> =
        "C:\0CdRom17\0PhysicalDrive0\0CdRom2\0CdRomX\0CdRom\0Volume{1}\0CdRom2\0\0"
            .encode_utf16()
            .collect();
    assert_eq!(cdrom_names_from_multi_sz(&multi_sz), ["CdRom2", "CdRom17"]);
    assert_eq!(cdrom_number("CdRom17"), Some(17));
    assert_eq!(cdrom_number("CdRom"), None);
    assert_eq!(cdrom_number("PhysicalDrive0"), None);
}

// Explorer's letter is the name; the `CdRomN` path stays the selector.
#[test]
fn display_name_is_the_drive_letter_for_its_cdrom_device() {
    let letters = [('D', Some(0)), ('E', Some(3))];
    assert_eq!(display_name(r"\\.\CdRom3", &letters), "E:");
    assert_eq!(display_name(r"\\.\CdRom0", &letters), "D:");
    // A letter-only candidate is opened by its letter.
    assert_eq!(display_name(r"\\.\F:", &letters), "F:");
}

#[test]
fn display_name_without_a_letter_is_the_path() {
    let letters = [('D', Some(0)), ('E', None)];
    assert_eq!(display_name(r"\\.\CdRom2", &letters), r"\\.\CdRom2");
}

#[test]
fn candidates_add_only_letters_without_a_listed_cdrom() {
    let names = vec!["CdRom0".to_string(), "CdRom3".to_string()];
    let letters = [('D', Some(0)), ('E', Some(7)), ('F', None)];
    assert_eq!(
        candidate_paths(names, &letters),
        [r"\\.\CdRom0", r"\\.\CdRom3", r"\\.\E:", r"\\.\F:"]
    );
}

#[test]
fn drives_sort_by_letter_then_unlettered_cdrom_number() {
    let mut drives = [
        (r"\\.\CdRom10", r"\\.\CdRom10"),
        (r"\\.\CdRom0", "F:"),
        (r"\\.\CdRom2", r"\\.\CdRom2"),
        (r"\\.\CdRom5", "D:"),
    ];
    drives.sort_by_key(|(path, name)| sort_key(path, name));
    let names: Vec<_> = drives.iter().map(|(_, name)| *name).collect();
    assert_eq!(names, ["D:", "F:", r"\\.\CdRom2", r"\\.\CdRom10"]);
}

// A drive that is there but does not answer must not look unplugged.
#[test]
fn a_drive_that_does_not_answer_is_listed() {
    let path = r"\\.\CdRom0";
    let denied = Error::DevicePermission { path: path.into() };
    let drive = listed(path, Err(denied)).expect("listed");
    assert_eq!(drive.path, path);
    let gone = Error::DeviceNotFound { path: path.into() };
    assert!(listed(path, Err(gone)).is_none());
}

#[test]
fn open_errors_keep_their_cause() {
    let map = |code| map_open_error(&std::io::Error::from_raw_os_error(code), "D:");
    assert!(matches!(map(5), Error::DevicePermission { .. }));
    assert!(matches!(map(2), Error::DeviceNotFound { .. }));
    assert!(matches!(map(1167), Error::DeviceNotFound { .. }));
    assert!(matches!(map(32), Error::DeviceLocked { kr: 32, .. }));
    assert!(matches!(map(4), Error::IoError { .. }));
}

#[test]
fn the_transfer_limit_honours_the_page_limit() {
    assert_eq!(transfer_limit(1 << 20, 32), 31 * 4096);
    assert_eq!(transfer_limit(65536, 17), 65536);
    assert_eq!(transfer_limit(0, 0), 65536);
    assert_eq!(transfer_limit(1 << 20, 0), 1 << 20);
    assert_eq!(transfer_limit(1 << 20, 1), 4096);
    assert!(transfer_limit(u32::MAX, u32::MAX) <= u32::MAX as usize);
}

#[test]
fn a_drive_letter_is_looked_up_in_every_form() {
    for path in ["E", r"\\.\E:", "E:\\"] {
        let names = names_of(path);
        assert!(names.iter().any(|n| n == "E:"), "{path}: {names:?}");
    }
}

#[test]
fn a_drive_locked_by_another_program_is_not_a_dead_bus() {
    let locked = pass_through_error(5, 0, "D:");
    assert!(
        matches!(locked, Error::DeviceLocked { kr: 5, .. }),
        "{locked:?}"
    );
    for code in [1167, 121] {
        let e = pass_through_error(code, 0, "D:");
        assert!(
            matches!(
                e,
                Error::ScsiError {
                    status: crate::scsi::SCSI_STATUS_TRANSPORT_FAILURE,
                    ..
                }
            ),
            "{code}: {e:?}"
        );
    }
}
