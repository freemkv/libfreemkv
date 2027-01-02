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

const HASH: [u8; 20] = [0xB7; 20];

/// A certificate of type 0x00 with `units` usage-file hashes, as `[BD]` Table 2-1 lays it out.
fn bd_cert(units: u16) -> Vec<u8> {
    let mut c = vec![0u8; 68 + 20 * usize::from(units) + 40];
    c[14..20].copy_from_slice(&[1, 2, 3, 4, 5, 6]);
    c[24..26].copy_from_slice(&(42 + 20 * units).to_be_bytes());
    c[46..66].copy_from_slice(&HASH);
    c[66..68].copy_from_slice(&units.to_be_bytes());
    c
}

#[test]
fn a_certificate_gives_its_id_and_the_bdj_root_hash() {
    let cert = parse_content_cert(&bd_cert(2)).unwrap();
    assert_eq!(cert.id, [1, 2, 3, 4, 5, 6]);
    assert_eq!(cert.bdj_root_hash, Some(HASH));
    // All zero: the disc has no BD-J root certificate.
    let mut none = bd_cert(2);
    none[46..66].fill(0);
    assert_eq!(parse_content_cert(&none).unwrap().bdj_root_hash, None);
}

/// Cut short, or with a section of another layout: no hash, but still a certificate.
#[test]
fn a_hash_is_read_only_from_a_section_of_the_known_layout() {
    let whole = bd_cert(1);
    for len in 20..whole.len() {
        let cert = parse_content_cert(&whole[..len]).unwrap();
        assert_eq!(cert.id, [1, 2, 3, 4, 5, 6]);
        assert_eq!(cert.bdj_root_hash.is_some(), len >= 68, "{len}");
    }
    let mut other = bd_cert(1);
    other[25] += 1;
    assert_eq!(parse_content_cert(&other).unwrap().bdj_root_hash, None);
}

#[test]
fn an_aacs_2_certificate_gives_its_id_and_bdj_root() {
    let mut cert = vec![0u8; 26 + 102 + 64];
    cert[0] = 0x10;
    cert[14..20].copy_from_slice(&[1, 2, 3, 4, 5, 6]);
    cert[25] = 102;
    let hashes = |cert: &[u8]| {
        let cert = parse_content_cert(cert).expect("certificate");
        assert_eq!(cert.id, [1, 2, 3, 4, 5, 6]);
        (cert.bdj_root_hash, cert.bdj_root_hash_v2)
    };
    assert_eq!(hashes(&cert), (None, None), "zeros are no hash");
    cert[60..92].fill(0xC7);
    assert_eq!(hashes(&cert), (None, Some([0xC7; 32])));
    for len in 20..92 {
        assert_eq!(hashes(&cert[..len]), (None, None), "{len}");
    }
    cert[25] = 65;
    assert_eq!(hashes(&cert), (None, None), "no room for a hash");
    // The layout of AACS 1 says nothing here, and the other way round.
    let mut old = bd_cert(3);
    assert_eq!(hashes(&old), (Some(HASH), None));
    old[0] = 0x10;
    assert_eq!(hashes(&old).0, None);
}
