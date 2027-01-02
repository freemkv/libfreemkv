use super::*;
use crate::test_util::bluray::build_clpi;

#[test]
fn a_cut_head_has_an_unknown_count() {
    let full = build_clpi(1000);
    for len in 16..60usize {
        let count = packet_count(&full[..len]).unwrap_or_else(|e| panic!("len {len}: {e:?}"));
        assert_eq!(count, 0, "len {len}");
    }
    assert_eq!(packet_count(&full[..60]).expect("60"), 1000);
}

/// source_packet_count is a big-endian u32 at offset [56..60]. Verify
/// BE decode of a value with all four bytes distinct (not LE / wrong
/// offset).
#[test]
fn source_packet_count_big_endian_offset_56() {
    let data = build_clpi(0x01020304);
    assert_eq!(packet_count(&data).expect("count"), 0x01020304);
}

/// Magic must be exactly "HDMV" at [0..4]. Anything else → an error.
/// Spec: CLPI files begin with the type_indicator "HDMV".
#[test]
fn wrong_magic_rejected() {
    for magic in [b"INDX", b"XXXX"] {
        let mut data = build_clpi(1000);
        data[0..4].copy_from_slice(magic);
        assert!(packet_count(&data).is_err());
    }
}

/// Input shorter than the 16-byte header is rejected before any field read.
#[test]
fn under_16_bytes_rejected() {
    assert!(packet_count(&[0u8; 15]).is_err());
    assert!(packet_count(b"HDMV0200").is_err());
    assert!(packet_count(&[]).is_err());
    assert!(packet_count(&build_clpi(9)[..15]).is_err());
}

/// What follows the header does not count.
#[test]
fn only_the_head_is_read() {
    let mut data = build_clpi(0xDEAD_BEEF);
    data[12..16].copy_from_slice(&5000u32.to_be_bytes()); // a ProgramInfo outside the file
    data.extend([0u8, 0, 0, 2, 0, 0]);
    assert_eq!(packet_count(&data).expect("count"), 0xDEAD_BEEF);
    assert_eq!(
        packet_count(&data[..HEADER_BYTES]).expect("head"),
        0xDEAD_BEEF
    );
}
