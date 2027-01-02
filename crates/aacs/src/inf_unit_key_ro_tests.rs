use super::*;

// One key at 74..90, the end of the file, and a table of `titles` titles from byte 26 on.
fn file(titles: u16) -> Vec<u8> {
    let mut data = vec![0u8; 90];
    data[..4].copy_from_slice(&26u32.to_be_bytes());
    data[24..26].copy_from_slice(&titles.to_be_bytes());
    data[26..28].copy_from_slice(&1u16.to_be_bytes());
    data[74..].copy_from_slice(&[0xAB; 16]);
    data
}

#[test]
fn a_title_table_that_runs_past_the_file_is_refused() {
    let read = parse_unit_key_ro(&file(15), AacsVersion::V10).expect("it ends at 86");
    assert_eq!(read.encrypted_keys.len(), 1);
    assert_eq!(
        read.title_cps_unit.len(),
        2 + 15,
        "with First Playback and Top Menu"
    );
    assert!(parse_unit_key_ro(&file(20), AacsVersion::V10).is_none());
}

#[test]
fn a_key_block_past_the_file_is_refused() {
    let mut data = vec![0u8; 32];
    data[..4].copy_from_slice(&u32::MAX.to_be_bytes());
    assert!(parse_unit_key_ro(&data, AacsVersion::V10).is_none());
}

// A lost sector reads as zeros. Taken for a file without keys, it would hide the disc's copy.
#[test]
fn a_file_lost_to_a_bad_sector_is_refused() {
    assert!(parse_unit_key_ro(&[0; 4096], AacsVersion::V10).is_none());
    // With 600 titles the keys lie in the second sector.
    let mut file = crate::test_util::unit_key_ro(AacsVersion::V10, &[[7; 16]], &[1; 600]);
    file.resize(3 * 2048, 0);
    assert!(parse_unit_key_ro(&file, AacsVersion::V10).is_some());
    file[2048..4096].fill(0);
    assert!(parse_unit_key_ro(&file, AacsVersion::V10).is_none());
}
