//! Synthetic AACS 1.0 certificates: a made-up authority signs them, so no drive accepts
//! them, and only the login from [`login`] takes them for valid.

pub use super::test_drive::DriveEmu;
use super::{BigUint, to_bytes_be_padded};
use super::{EC_A, EC_GX, EC_GY, EC_P, EcPoint, ec_mul, ecdsa_sign, generate_host_key_pair};
use super::{P256_A, P256_GX, P256_GY, P256_P, ecdsa_sign_p256};
use crate::login::Login;
use crate::signature::Authority;
use crate::types::HostCert;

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

// Its key for the content certificates of AACS 2, below the order of P-256.
const CONTENT_2_KEY: [u8; 32] = *b"freemkv-test-content-key-aacs-2!";

/// The made-up authority, for the signatures on a disc.
pub fn authority() -> Authority {
    let point = ec_mul(
        &BigUint::from_bytes_be(&CONTENT_2_KEY),
        &EcPoint::from_bytes(&P256_GX, &P256_GY),
        &BigUint::from_bytes_be(&P256_A),
        &BigUint::from_bytes_be(&P256_P),
    );
    let (mut x, mut y) = ([0u8; 32], [0u8; 32]);
    x.copy_from_slice(&to_bytes_be_padded(&point.x, 32));
    y.copy_from_slice(&to_bytes_be_padded(&point.y, 32));
    Authority {
        lists: la_anchor(),
        content: la_anchor(),
        content_2: (x, y),
    }
}

/// The made-up authority's signature of AACS 1 on `data`.
pub fn signature(data: &[u8]) -> [u8; 40] {
    let (r, s) = ecdsa_sign(&LA_KEY, data);
    let mut signature = [0; 40];
    signature[..20].copy_from_slice(&r);
    signature[20..].copy_from_slice(&s);
    signature
}

/// Puts the made-up authority's signature behind a content certificate that has none yet.
pub fn sign_content_cert(certificate: &mut Vec<u8>) {
    if certificate[0] == 0x10 {
        let (r, s) = ecdsa_sign_p256(&CONTENT_2_KEY, certificate);
        certificate.extend([r, s].concat());
    } else {
        let signature = signature(certificate);
        certificate.extend(signature);
    }
}

/// Sign `certificate` (at least 92 bytes) as the made-up authority, over its first 52 bytes.
pub fn sign(certificate: &mut [u8]) {
    let signature = signature(&certificate[..52]);
    certificate[52..92].copy_from_slice(&signature);
}

/// A login that trusts the made-up authority alone.
pub fn login() -> Login {
    let (x, y) = la_anchor();
    Login::new().with_test_v1_anchor(x, y)
}
