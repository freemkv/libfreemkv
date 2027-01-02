use super::*;
use crate::test_util::{sealed_key, unit_key_ro, vtkf};

const VUK: [u8; 16] = [0x5C; 16];

#[test]
fn a_title_key_file_gives_the_keys_of_its_present_entries() {
    let all: Vec<_> = (1..=64).map(|n| (n, [n as u8; 16])).collect();
    for keys in [&all[..3], &all[62..], &all[..]] {
        let file = vtkf("VPLST000.XPL", &VUK, keys);
        let read = parse_vtkf(&file).expect("VTKF");
        let sealed: Vec<_> = keys
            .iter()
            .map(|(n, k)| (*n, sealed_key(&VUK, k)))
            .collect();
        assert_eq!(read.encrypted_keys, sealed);
        assert_eq!(read.version, AacsVersion::V10);
        assert_eq!(read.disc_hash, disc_hash(&file));
    }
}

#[test]
fn what_is_no_whole_title_key_file_is_refused() {
    let file = vtkf("VPLST000.XPL", &VUK, &[(1, [0x11; 16])]);
    assert!(parse_vtkf(&file[..VTKF_HEADER_LEN + 10 * VTKF_ENTRY_LEN]).is_none());
    assert!(parse_vtkf(&file[..4]).is_none());
    let mut other = file;
    other[0] = b'X';
    assert!(parse_vtkf(&other).is_none());
}

#[test]
fn the_first_bytes_tell_the_two_kinds_of_key_file_apart() {
    let keys = [(1, [0x44; 16]), (2, [0x55; 16])];
    let file = vtkf("VPLST000.XPL", &VUK, &keys);
    let read = parse_title_keys(&file, AacsVersion::V10).expect("VTKF");
    assert_eq!(read.encrypted_keys.len(), 2);
    let inf = unit_key_ro(AacsVersion::V10, &[[0xAB; 16]], &[]);
    let read = parse_title_keys(&inf, AacsVersion::V10).expect("Unit_Key_RO");
    assert_eq!(read.encrypted_keys, [(1, [0xAB; 16])]);
}

#[test]
fn title_keys_come_from_the_file_of_their_playlist_with_the_right_volume_key() {
    let (vuk, keys) = (
        [0x5E; 16],
        [(1, [0xA1; 16]), (3, [0xA3; 16]), (64, [0xA4; 16])],
    );
    let file = crate::test_util::vtkf("VPLST004.XPL", &vuk, &keys);
    assert_eq!(parse_vtkf(&file).map(|f| f.encrypted_keys.len()), Some(3));
    let read = |file: &[u8], playlist, vuk| vtkf_title_keys(file, playlist, vuk);
    assert_eq!(
        read(&file, "VPLST004.XPL", &vuk).as_deref(),
        Some(&keys[..])
    );
    assert_eq!(read(&file, "VPLST000.XPL", &vuk), None, "another playlist");
    assert_eq!(
        read(&file, "VPLST004.XPL", &[1; 16]),
        None,
        "another disc's key"
    );
    assert_eq!(read(&file[..2479], "VPLST004.XPL", &vuk), None, "cut");
    for at in [0, 12, 200, 2479] {
        let mut damaged = file.clone();
        damaged[at] ^= 1;
        assert_eq!(read(&damaged, "VPLST004.XPL", &vuk), None, "{at}");
    }
}

// BIND_TYPE 001: also to the serial number of one copy, which the volume key does not open.
#[test]
fn a_title_key_bound_to_more_than_the_volume_is_left_out() {
    let vuk = [0x5E; 16];
    let keys = [(1, [0xA1; 16]), (2, [0xA2; 16])];
    let mut file = crate::test_util::vtkf("VPLST000.XPL", &vuk, &keys);
    file[VTKF_HEADER_LEN] = 0x90;
    let (head, mac) = file.split_last_chunk_mut::<16>().expect("MAC");
    *mac = crate::crypto::cmac(&vuk, head);
    let got = vtkf_title_keys(&file, "VPLST000.XPL", &vuk);
    assert_eq!(got.as_deref(), Some(&keys[1..]));
}
