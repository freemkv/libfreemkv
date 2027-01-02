use super::*;
use crate::login::test_util::{authority, sign_content_cert, signature};
use crate::test_util::{mkb, mkb_record};

// A certificate without its signature: two hashes of stream files and a section of 5 bytes.
fn unsigned(kind: u8) -> Vec<u8> {
    let mut cert: Vec<u8> = (0..26 + 16 + 5).collect();
    cert[0] = kind;
    cert[12..14].copy_from_slice(&[0, 2]);
    cert[24..26].copy_from_slice(&[0, 5]);
    cert
}

#[test]
fn a_content_certificate_is_signed_as_a_whole() {
    for kind in [0x00, 0x10] {
        let mut cert = unsigned(kind);
        let len = cert.len();
        sign_content_cert(&mut cert);
        let signed = |cert: &[u8]| authority().signed_content_cert(cert);
        assert!(signed(&cert), "{kind:#x}");
        // Zeros can follow it in the file.
        assert!(signed(&[&cert[..], &[0; 9]].concat()));
        assert!(!signed(&cert[..cert.len() - 1]));
        for at in [1, 14, len - 1, len, cert.len() - 1] {
            let mut other = cert.clone();
            other[at] ^= 1;
            assert!(!signed(&other), "{kind:#x}, byte {at}");
        }
        assert!(!Authority::new().signed_content_cert(&cert));
    }
}

#[test]
fn what_is_no_content_certificate_is_not_signed() {
    let signed = |cert: &[u8]| authority().signed_content_cert(cert);
    assert!(!signed(&[]));
    assert!(!signed(&[0; 25]));
    assert!(!signed(&[0; 2048]));
    let mut cert = unsigned(0x00);
    sign_content_cert(&mut cert);
    cert[0] = 0x20;
    assert!(!signed(&cert));
}

// An MKB with a list of revoked hosts that claims `total` entries, in signed `blocks`.
fn with_list(total: u32, blocks: &[u32]) -> Vec<u8> {
    let mut disc = mkb(9, &[1; 16], &[2; 16]);
    let version = disc[..12].to_vec();
    let size = 4 + blocks.iter().map(|n| 4 + 8 * n + 40).sum::<u32>();
    // The length of the record is signed too.
    let mut list = mkb_record(0x21, &vec![0; size as usize])[..4].to_vec();
    list.extend(total.to_be_bytes());
    for count in blocks {
        list.extend(count.to_be_bytes());
        list.extend((0..8 * count).map(|i| i as u8));
        let signed = [&version[..], &list].concat();
        list.extend(signature(&signed));
    }
    disc.extend(list);
    disc
}

#[test]
fn every_block_of_a_revocation_list_is_signed() {
    let signed = |mkb: &[u8]| authority().signed_list(mkb, Revoked::Hosts);
    for (total, blocks) in [(3, &[3][..]), (5, &[3, 2]), (0, &[0])] {
        let disc = with_list(total, blocks);
        assert!(signed(&disc), "{blocks:?}");
        assert!(!authority().signed_list(&disc, Revoked::Drives));
        assert!(!Authority::new().signed_list(&disc, Revoked::Hosts));
        // The version, and the last signature.
        for at in [11, disc.len() - 1] {
            let mut other = disc.clone();
            other[at] ^= 1;
            assert!(!signed(&other), "{blocks:?}, byte {at}");
        }
    }
}

#[test]
fn a_list_must_hold_the_entries_it_claims() {
    let signed = |mkb: &[u8]| authority().signed_list(mkb, Revoked::Hosts);
    assert!(!signed(&with_list(4, &[3])));
    assert!(!signed(&with_list(2, &[3])));
    assert!(!signed(&with_list(u32::MAX, &[3])));
    assert!(!signed(&mkb(9, &[1; 16], &[2; 16])));
    assert!(!signed(&[]));
}
