use super::*;

// Magics as literals (<linux/magic.h>), not the constants above, so a wrong
// constant cannot pass by agreeing with itself.
#[test]
fn classify_f_type_maps_magics() {
    assert_eq!(classify_f_type(0x6969), FsType::Nfs);
    for magic in [0xEF53, 0x5846_5342, 0x9123_683E, 0x0102_1994] {
        assert_eq!(classify_f_type(magic), FsType::Local, "{magic:#x}");
    }
    // A 32-bit `f_type` arrives sign-extended.
    let sign_extended = 0x9123_683E_u32 as i32 as i64;
    assert_eq!(classify_f_type(sign_extended), FsType::Local);
    assert_eq!(classify_f_type(0), FsType::Unknown);
    assert_eq!(classify_f_type(0x6969 + 1), FsType::Unknown);
}

// A share can hang for good; a drive cannot, whatever it is formatted with.
#[test]
fn only_network_filesystems_count_as_network() {
    // NFS, CIFS (plain and sign-extended), SMB2, SMB, Ceph, AFS.
    for magic in [
        0x6969,
        0xFF53_4D42,
        0xFF53_4D42_u32 as i32 as i64,
        0xFE53_4D42,
        0x517B,
        0x00C3_6400,
        0x5346_414F,
        0x6B41_4653,
    ] {
        assert!(is_network_f_type(magic), "{magic:#x}");
    }
    // ext4, exFAT, FAT, NTFS (ntfs3), FUSE (ntfs-3g).
    for magic in [0xEF53, 0x2011_BAB0, 0x4D44, 0x7366_746E, 0x6573_5546] {
        assert!(!is_network_f_type(magic), "{magic:#x}");
    }
}
