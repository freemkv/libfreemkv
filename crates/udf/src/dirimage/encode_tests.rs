use super::*;

// The published check value of this CRC (polynomial 0x1021 from 0, ECMA-167 1/7.2.6).
#[test]
fn crc16_matches_the_ecma167_check_value() {
    assert_eq!(crc16(b"123456789"), 0x31C3);
}

/// ASCII takes compression ID 8; anything above takes 16 (UTF-16BE),
/// because `parse_udf_name` decodes compression-8 bytes as Latin-1.
#[test]
fn cs0_picks_the_encoding_the_parser_can_decode() {
    assert_eq!(encode_cs0("AB"), vec![8, b'A', b'B']);
    let e = encode_cs0("Ä");
    assert_eq!(e[0], 16);
    assert_eq!(&e[1..], &[0x00, 0xC4]);
    assert_eq!(crate::parse_udf_name(&e), "Ä");
}

/// A d-string records its used length in the field's LAST byte, and the
/// production parser must read the same string back.
#[test]
fn dstring_round_trips_through_the_production_parser() {
    let mut field = [0u8; 32];
    put_dstring(&mut field, "FREEMKV");
    assert_eq!(field[31], 8, "compid byte + 7 characters");
    assert_eq!(crate::parse_dstring(&field), "FREEMKV");
}

// UDF 2.2.2.1: a set of one volume has interchange level 2, and 3 as its maximum.
#[test]
fn primary_volume_states_a_single_volume_set() {
    let pvd = primary_volume("FREEMKV", 16, 0);
    assert_eq!(pvd[60..64], [2, 0, 3, 0]);
}
