//! The signatures of the licensing authority on the files of a disc: its content certificate and
//! its lists of revoked hosts and drives.
//!
//! The parsers of this crate read a file whether it is signed or not. Who relies on what it says
//! asks here.

use crate::login::handshake::{AACS_LA, ecdsa_verify, ecdsa_verify_p256};
use crate::mkb::{REC_TYPE_AND_VERSION, Revoked, find_record};

// The public keys for content certificates, of AACS 1 on its own curve and of AACS 2 on P-256.
// Both open the signatures of certificates from pressed discs.
const CONTENT_X: [u8; 20] = [
    0x78, 0x4C, 0xF5, 0xC3, 0x63, 0x97, 0xA4, 0x39, 0x04, 0x06, 0xA4, 0x9F, 0x78, 0x00, 0xC7, 0x7D,
    0xE9, 0x0C, 0xB3, 0x4C,
];
const CONTENT_Y: [u8; 20] = [
    0x00, 0x1D, 0xF3, 0x6B, 0x8F, 0x2E, 0xCF, 0x83, 0xCD, 0xEE, 0x43, 0x8F, 0x7F, 0xD1, 0xF4, 0x80,
    0x6F, 0xD2, 0x0D, 0xE7,
];
const CONTENT_2_X: [u8; 32] = [
    0xE7, 0x0D, 0x49, 0xD2, 0x6F, 0x45, 0xEA, 0xA7, 0x36, 0x93, 0x9D, 0x72, 0x88, 0x2E, 0xD8, 0xFB,
    0xA1, 0x60, 0x70, 0x26, 0x96, 0x39, 0x49, 0x97, 0x04, 0x96, 0xC9, 0x10, 0xEA, 0x5C, 0x9D, 0xC2,
];
const CONTENT_2_Y: [u8; 32] = [
    0xD1, 0xF5, 0x89, 0x7C, 0xEC, 0xB8, 0x44, 0x01, 0x4E, 0x0F, 0xB0, 0x8C, 0xC7, 0x6E, 0x20, 0xE8,
    0x54, 0x5E, 0xCC, 0x27, 0x1E, 0xE4, 0x6C, 0x4A, 0xEF, 0x81, 0xD9, 0x16, 0x9B, 0xF8, 0x41, 0x72,
];

/// The authority whose signatures are checked, by its public keys.
#[derive(Clone)]
pub struct Authority {
    pub(crate) lists: ([u8; 20], [u8; 20]),
    pub(crate) content: ([u8; 20], [u8; 20]),
    pub(crate) content_2: ([u8; 32], [u8; 32]),
}

impl Default for Authority {
    fn default() -> Self {
        Self::new()
    }
}

impl Authority {
    /// The AACS authority, which signed every pressed disc.
    pub fn new() -> Self {
        Authority {
            lists: (*AACS_LA.0, *AACS_LA.1),
            content: (CONTENT_X, CONTENT_Y),
            content_2: (CONTENT_2_X, CONTENT_2_Y),
        }
    }

    /// Whether the content certificate `file` (`ContentNNN.cer`) has the authority's signature.
    /// It covers all that is before it: 26 bytes, a hash of 8 bytes for each stream file, and the
    /// section whose length is at byte 24 (`[BD]` Table 2-1).
    pub fn signed_content_cert(&self, file: &[u8]) -> bool {
        let Some(head) = file.first_chunk::<26>() else {
            return false;
        };
        let be16 = |at: usize| usize::from(u16::from_be_bytes([head[at], head[at + 1]]));
        let len = 26 + 8 * be16(12) + be16(24);
        let Some((signed, signature)) = file.split_at_checked(len) else {
            return false;
        };
        match head[0] {
            0x00 => verify(&self.content, signature, signed),
            0x10 => signature.get(..64).is_some_and(|signature| {
                let (r, s) = signature.split_at(32);
                ecdsa_verify_p256(&self.content_2.0, &self.content_2.1, r, s, signed)
            }),
            _ => false,
        }
    }

    /// Whether the authority signed all of the MKB's list of revoked hosts or drives. `false` also
    /// when there is none. Each signature block has a signature, over the version record of the MKB
    /// and all of the list before it (`[C]` §3.2.5.1.2).
    pub fn signed_list(&self, mkb: &[u8], who: Revoked) -> bool {
        let version = find_record(mkb, REC_TYPE_AND_VERSION);
        let (Some(version), Some(list)) = (version, find_record(mkb, who.record())) else {
            return false;
        };
        let be32 = |at: usize| Some(u32::from_be_bytes(*list.get(at..)?.first_chunk()?) as usize);
        let Some(total) = be32(4) else { return false };
        let (mut at, mut entries) = (8, 0);
        loop {
            let Some(count) = be32(at).filter(|&n| n <= (total - entries).min(list.len())) else {
                return false;
            };
            let Some((before, signature)) = list.split_at_checked(at + 4 + 8 * count) else {
                return false;
            };
            if !verify(&self.lists, signature, &[version, before].concat()) {
                return false;
            }
            entries += count;
            if entries == total {
                return true;
            }
            at = before.len() + 40;
        }
    }
}

// A signature of AACS 1, which can have more behind it.
fn verify(key: &([u8; 20], [u8; 20]), signature: &[u8], signed: &[u8]) -> bool {
    let Some((r, rest)) = signature.split_first_chunk() else {
        return false;
    };
    let s = rest.first_chunk();
    s.is_some_and(|s| ecdsa_verify(&key.0, &key.1, r, s, signed))
}

#[cfg(test)]
#[path = "signature_tests.rs"]
mod tests;
