use super::*;
use crate::test_util::bluray::build_clpi;

#[test]
fn the_count_is_the_big_endian_word_at_56() {
    let mut data = build_clpi(0xDEAD_BEEF);
    data[12..16].copy_from_slice(&5000u32.to_be_bytes()); // a ProgramInfo outside the file
    data.extend([0u8, 0, 0, 2, 0, 0]);
    assert_eq!(packet_count(&data).expect("count"), 0xDEAD_BEEF);
    let head = &data[..HEADER_BYTES];
    assert_eq!(packet_count(head).expect("head"), 0xDEAD_BEEF);
    for len in 16..HEADER_BYTES {
        let count = packet_count(&data[..len]).unwrap_or_else(|e| panic!("len {len}: {e:?}"));
        assert_eq!(count, 0, "len {len}");
    }
}

#[test]
fn a_wrong_magic_or_a_head_under_16_bytes_is_refused() {
    let full = build_clpi(1000);
    for magic in [b"INDX", b"XXXX"] {
        let mut data = full.clone();
        data[0..4].copy_from_slice(magic);
        assert!(packet_count(&data).is_err());
    }
    for len in [0, 8, 15] {
        assert!(packet_count(&full[..len]).is_err(), "len {len}");
    }
}
