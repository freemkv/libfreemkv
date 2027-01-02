//! Synthetic AACS 1.0 certificates: a made-up authority signs them, so no drive accepts
//! them, and only an unlocker from [`unlocker`] takes them for valid.

use super::{BigUint, to_bytes_be_padded};
use super::{EC_A, EC_GX, EC_GY, EC_P, EcPoint, ec_mul, ecdsa_sign, generate_host_key_pair};
use crate::{AacsUnlocker, HostCert};

/// The made-up authority's private key, below the curve order.
pub(super) const LA_KEY: [u8; 20] = *b"freemkv-test-la-key!";

/// The made-up authority's public key.
pub fn la_anchor() -> ([u8; 20], [u8; 20]) {
    let point = ec_mul(
        &BigUint::from_bytes_be(&LA_KEY),
        &EcPoint::from_bytes(&EC_GX, &EC_GY),
        &BigUint::from_bytes_be(&EC_A),
        &BigUint::from_bytes_be(&EC_P),
    );
    let (mut x, mut y) = ([0u8; 20], [0u8; 20]);
    x.copy_from_slice(&to_bytes_be_padded(&point.x, 20));
    y.copy_from_slice(&to_bytes_be_padded(&point.y, 20));
    (x, y)
}

/// A valid host certificate with a fresh key pair; `bec` is its Bus Encryption Capable bit.
pub fn host_cert(host_id: [u8; 6], bec: bool) -> HostCert {
    let (private_key, x, y) = generate_host_key_pair();
    let mut certificate = vec![0u8; 92];
    certificate[0] = 0x02;
    certificate[1] = u8::from(bec);
    certificate[2..4].copy_from_slice(&[0x00, 0x5C]);
    certificate[4..10].copy_from_slice(&host_id);
    certificate[12..32].copy_from_slice(&x);
    certificate[32..52].copy_from_slice(&y);
    sign(&mut certificate);
    HostCert {
        private_key,
        certificate,
        private_key_v2: None,
        certificate_v2: None,
    }
}

/// Sign `certificate` (at least 92 bytes) as the made-up authority, over its first 52 bytes.
pub fn sign(certificate: &mut [u8]) {
    let (r, s) = ecdsa_sign(&LA_KEY, &certificate[..52]);
    certificate[52..72].copy_from_slice(&r);
    certificate[72..92].copy_from_slice(&s);
}

/// An unlocker without certificates of its own that trusts the made-up authority alone.
pub fn unlocker() -> AacsUnlocker {
    let (x, y) = la_anchor();
    AacsUnlocker::new(Vec::new()).with_test_v1_anchor(x, y)
}
