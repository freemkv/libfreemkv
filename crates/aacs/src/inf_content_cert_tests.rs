use super::*;

#[test]
fn parse_content_cert_needs_20_bytes() {
    let mut data = vec![0u8; 20];
    data[1] = 0x80;
    data[14] = 0xA0; // certificate ID
    let cert = parse_content_cert(&data).expect("20-byte cert parses");
    assert!(cert.bus_encryption);
    assert!(
        parse_content_cert(&data[..19]).is_none(),
        "19 bytes is short"
    );
}

// An image holds a lost sector as zeros, and zeros read as a type 0x00 certificate.
#[test]
fn a_blank_certificate_does_not_parse() {
    assert!(parse_content_cert(&[0u8; 4096]).is_none());
    let mut data = [0u8; 20];
    data[14] = 1;
    let cert = parse_content_cert(&data).expect("an id makes it a certificate");
    assert_eq!(cert.version, AacsVersion::V10);
    assert!(!cert.bus_encryption);
}
