//! Blu-ray and UHD content: aligned units of a transport stream, and the bus encryption a UHD
//! drive puts over them.

use crate::crypto::{
    aes_cbc_encrypt, aes_ecb_encrypt, aes_ecb_encrypt_with, cbc_decrypt_blocks, new_cipher_for,
    new_decrypt_cipher, unit_key_cipher,
};
use crate::{BD_SOURCE_PACKET_BYTES, SECTOR_BYTES};

/// Size of an AACS aligned unit (3 × 2048-byte sectors). `[BD]` §3.10.1.
pub const ALIGNED_UNIT_LEN: usize = 6144;

/// TS sync byte.
const TS_SYNC: u8 = 0x47;

// ── What a unit says about itself ───────────────────────────────────────────

/// Whether `unit` is a whole aligned unit flagged encrypted: the Copy Permission Indicator in
/// the top 2 bits of byte 0 (`[BD]` §3.10.2), which lie in the clear 16-byte seed, so no key is
/// needed. Only meaningful for a unit cut on the 6144-byte grid of its clip file.
#[inline]
pub fn is_encrypted(unit: &[u8]) -> bool {
    unit.len() >= ALIGNED_UNIT_LEN && seed_encrypted(unit)
}

/// [`is_encrypted`] for a unit cut short: a fragment cannot be decrypted and must not pass as
/// clear. `false` for an empty slice.
#[inline]
pub fn seed_encrypted(unit: &[u8]) -> bool {
    unit.first().is_some_and(|b| b & 0xC0 != 0)
}

/// Was `unit` cut on its file's unit grid? An encrypted unit's clear seed
/// always starts a source packet, so its TS sync (0x47) sits at byte 4; a chunk
/// read off the grid starts mid-unit on ciphertext. Clear units always pass. A wrong-grid chunk
/// with CPI=0 also passes (~1 in 4 per unit), so single-unit reads can slip; multi-unit reads
/// are caught almost surely. A damaged seed fails it too: either way no key opens the unit.
#[inline]
pub fn on_grid(unit: &[u8]) -> bool {
    !seed_encrypted(unit) || unit.get(4) == Some(&TS_SYNC)
}

/// Clear the Copy_permission_indicator of every source packet of a unit (or a clear file's
/// partial last one) that is now plaintext, so the flag is true of the bytes. Call it after
/// [`UnitCipher::decrypt`], which leaves the flag as it was; never on ciphertext.
pub fn mark_clear(unit: &mut [u8]) {
    // KS-5 [BD] §3.10.2: "shall be set to 11₂ if the data is encrypted, or … 00₂ if the data
    // is not encrypted"; KS-6: CPI is the top 2 of TP_extra_header's 32 bits (ATS kept).
    // KS-22 says the same of every 192-byte packet.
    for packet in unit.chunks_mut(BD_SOURCE_PACKET_BYTES) {
        packet[0] &= 0x3F;
    }
}

/// Test helper: `plain` as a decrypt writes it, CPI cleared in every source packet (KS-5).
/// For a buffer of whole decrypted units only.
#[cfg(any(test, feature = "test-util"))]
pub fn cpi_cleared(mut plain: Vec<u8>) -> Vec<u8> {
    mark_clear(&mut plain);
    plain
}

// ── Did a key open it? ──────────────────────────────────────────────────────

// Minimum synced 0x47 packets (of the ~31/unit) that PROVE a key opened a unit: an ABSOLUTE
// proof floor, NOT a proportion (false-pass ≈ C(31,4)*256^-4 ≈ 1e-5/unit).
const KEY_PROOF_PACKETS: usize = 4;

/// Whether `unit` looks like a plain transport stream: how to check a key. AACS has no
/// cryptographic answer (no MAC), so a key is proven by its plaintext: enough of the packets
/// that hold anything must carry their sync byte. An all-padding unit has nothing to prove and
/// passes. Not a verdict on the content: the right key can decrypt a damaged unit.
#[inline]
pub fn is_clean(unit: &[u8]) -> bool {
    let (content, synced) = ts_packet_counts(unit);
    content == 0 || synced >= content.min(KEY_PROOF_PACKETS)
}

// `(content, synced)`: non-padding packets after packet 0, and those whose sync byte is 0x47.
fn ts_packet_counts(unit: &[u8]) -> (usize, usize) {
    const PKT: usize = BD_SOURCE_PACKET_BYTES; // 192
    let limit = ALIGNED_UNIT_LEN.min(unit.len());
    let mut content = 0usize;
    let mut synced = 0usize;
    // Skip packet 0: its sync byte lives in the clear 16-byte seed (unencrypted),
    // so it is `0x47` regardless of the key and proves nothing about decryption.
    let mut off = PKT;
    while off + PKT <= limit {
        let payload = &unit[off + 4..off + PKT];
        if !payload.iter().all(|&b| b == 0) {
            content += 1;
            if unit[off + 4] == TS_SYNC {
                synced += 1;
            }
        }
        off += PKT;
    }
    (content, synced)
}

/// Does `unit_key` open this encrypted `unit`? One bit, never plaintext.
/// `true` only for a whole 6144-byte unit flagged encrypted whose plaintext would carry at
/// least `KEY_PROOF_PACKETS` content packets with their sync byte, whatever the others hold.
/// Anything else proves nothing and is `false` (short or clear units, too little content).
/// A wrong key passes about once in 10^5 units: confirm on several units.
pub fn ts_key_proven(unit: &[u8], unit_key: &[u8; 16]) -> bool {
    if unit.len() != ALIGNED_UNIT_LEN || !is_encrypted(unit) {
        return false;
    }
    let (content, synced) = ts_unit_key_proof(unit, unit_key);
    content >= KEY_PROOF_PACKETS && synced >= KEY_PROOF_PACKETS
}

/// What [`is_clean`] would say after a decrypt with `unit_key`, from one AES block per packet
/// head and with no copy. `false` for anything but one whole unit.
pub fn ts_key_opens(unit: &[u8], unit_key: &[u8; 16]) -> bool {
    if unit.len() != ALIGNED_UNIT_LEN {
        return false;
    }
    let (content, synced) = ts_unit_key_proof(unit, unit_key);
    content == 0 || synced >= content.min(KEY_PROOF_PACKETS)
}

/// The `(content, synced)` counts `ts_packet_counts` would see after [`UnitCipher::decrypt`], from
/// one AES block per source packet. CBC decrypts any block alone
/// (`P[i] = AES_dec(C[i]) ⊕ C[i-1]`), and packet heads sit at block-aligned offsets ≥ 192.
/// Packet 0 is skipped (its sync byte is in the clear seed), as are all-zero padding
/// packets, which that zeroes.
fn ts_unit_key_proof(unit: &[u8], unit_key: &[u8; 16]) -> (usize, usize) {
    use aes::cipher::{Array, BlockCipherDecrypt, BlockCipherEncrypt, KeyInit};
    use aes::{Aes128, Block};
    const PKT: usize = BD_SOURCE_PACKET_BYTES; // 192
    const NPKT: usize = ALIGNED_UNIT_LEN / PKT;
    debug_assert_eq!(unit.len(), ALIGNED_UNIT_LEN);
    let block_at =
        |o: usize| -> Block { Array::try_from(&unit[o..o + 16]).expect("16-byte block") };

    // Block key = AES-128E(unit_key, seed) ⊕ seed, as [`UnitCipher::decrypt`] has it.
    let mut bk = block_at(0);
    Aes128::new(&(*unit_key).into()).encrypt_block(&mut bk);
    for (b, s) in bk.iter_mut().zip(&unit[..16]) {
        *b ^= s;
    }
    let cipher = Aes128::new(&bk);
    // Plaintext of the 16-byte block at `o` (o ≥ 192, so C[i-1] is ciphertext).
    let plain = |o: usize| {
        let mut b = block_at(o);
        cipher.decrypt_block(&mut b);
        for (x, c) in b.iter_mut().zip(&unit[o - 16..o]) {
            *x ^= c;
        }
        b
    };

    // Batch the head block of every non-padding packet (the backend pipelines it).
    let mut offs = [0usize; NPKT];
    let mut heads = [Block::default(); NPKT];
    let mut n = 0;
    for p in 1..NPKT {
        let off = p * PKT;
        if unit[off..off + PKT].iter().all(|&b| b == 0) {
            continue; // padding — decrypt_unit restores it to zeros: not content
        }
        offs[n] = off;
        heads[n] = block_at(off);
        n += 1;
    }
    cipher.decrypt_blocks(&mut heads[..n]);

    let (mut content, mut synced) = (0usize, 0usize);
    for (head, &off) in heads[..n].iter().zip(&offs[..n]) {
        match head[4] ^ unit[off - 16 + 4] {
            TS_SYNC => {
                content += 1;
                synced += 1;
            }
            0 => {
                // Sync byte decrypted to 0x00: content only if the rest of the
                // payload isn't all zero too.
                let first = plain(off);
                let nonzero = first[4..].iter().any(|&b| b != 0)
                    || (1..PKT / 16).any(|j| plain(off + 16 * j).iter().any(|&b| b != 0));
                if nonzero {
                    content += 1;
                }
            }
            _ => content += 1,
        }
    }
    (content, synced)
}

/// How many source packets of `unit` have their sync byte: in plain content nearly all, in
/// ciphertext nearly none.
pub fn ts_sync_count(unit: &[u8]) -> usize {
    let heads = unit.iter().skip(4).step_by(BD_SOURCE_PACKET_BYTES);
    heads.filter(|&&b| b == TS_SYNC).count()
}

// ── Ciphers ─────────────────────────────────────────────────────────────────

/// A unit key made ready for use; make one per key, not one per unit.
#[derive(Clone)]
pub struct UnitCipher(aes::Aes128Enc);

impl UnitCipher {
    /// Makes `unit_key` ready.
    pub fn new(unit_key: &[u8; 16]) -> Self {
        Self(unit_key_cipher(unit_key))
    }

    /// Decrypts one 6144-byte unit in place. Applies the key unconditionally and gives no
    /// verdict: ask [`is_encrypted`] before and [`is_clean`] after. A short slice is left alone.
    ///
    /// Block Key = AES-128E(Kcu, seed) ⊕ seed, then AES-128-CBC decrypt of bytes 16..6144 under
    /// the AACS IV. A packet that is all zeros on the disc is padding and stays so.
    pub fn decrypt(&self, unit: &mut [u8]) {
        if unit.len() < ALIGNED_UNIT_LEN {
            return;
        }
        const PKT: usize = BD_SOURCE_PACKET_BYTES; // 192
        let npkt = ALIGNED_UNIT_LEN / PKT;
        let mut pad = [false; ALIGNED_UNIT_LEN / PKT];
        for (p, slot) in pad.iter_mut().enumerate().take(npkt) {
            let off = p * PKT;
            *slot = unit[off..off + PKT].iter().all(|&b| b == 0);
        }

        let mut header = [0u8; 16];
        header.copy_from_slice(&unit[..16]);
        let derived = aes_ecb_encrypt_with(&self.0, &header);
        let mut decrypt_key = [0u8; 16];
        for i in 0..16 {
            decrypt_key[i] = derived[i] ^ header[i];
        }
        let block_key = new_decrypt_cipher(&decrypt_key);
        cbc_decrypt_blocks(&block_key, &mut unit[16..ALIGNED_UNIT_LEN]);

        for (p, &is_pad) in pad.iter().enumerate().take(npkt) {
            if is_pad {
                let off = p * PKT;
                for b in unit[off..off + PKT].iter_mut() {
                    *b = 0;
                }
            }
        }
    }

    /// [`decrypt`](Self::decrypt), and whether every packet has its sync byte afterwards, which
    /// is stricter than [`is_clean`]. Only then are the flags of the unit cleared. `false` leaves
    /// what the key made of it: of a damaged unit the packets that are whole.
    pub fn open(&self, unit: &mut [u8]) -> bool {
        self.decrypt(unit);
        let whole = ts_sync_count(unit) == ALIGNED_UNIT_LEN / BD_SOURCE_PACKET_BYTES;
        if whole {
            mark_clear(unit);
        }
        whole
    }
}

/// [Opens](UnitCipher::open) one encrypted unit in place with the first of `keys` that does, and
/// returns its place; a key that is not known is passed over. Without one the unit is unchanged.
pub fn open_with_any<'a>(
    unit: &mut [u8],
    keys: impl IntoIterator<Item = Option<&'a UnitCipher>>,
) -> Option<usize> {
    let sealed = unit.to_vec();
    let found = keys.into_iter().position(|key| {
        unit.copy_from_slice(&sealed);
        key.is_some_and(|key| key.open(unit))
    });
    if found.is_none() {
        unit.copy_from_slice(&sealed);
    }
    found
}

/// Encrypts one 6144-byte unit in place, the exact inverse of [`UnitCipher::decrypt`]. Set the
/// encrypted flag before. `false` for a slice that is too short, which stays plain.
#[must_use = "returns false when the slice is too short to encrypt, leaving \
              plaintext behind a flag that already says 'encrypted'"]
pub fn encrypt_unit(unit: &mut [u8], unit_key: &[u8; 16]) -> bool {
    if unit.len() < ALIGNED_UNIT_LEN {
        return false;
    }
    let mut header = [0u8; 16];
    header.copy_from_slice(&unit[..16]);
    let derived = aes_ecb_encrypt(unit_key, &header);
    let mut k = [0u8; 16];
    for i in 0..16 {
        k[i] = derived[i] ^ header[i];
    }
    aes_cbc_encrypt(&k, &mut unit[16..ALIGNED_UNIT_LEN]);
    true
}

/// The read data key of a UHD drive made ready for use; make one per buffer or longer.
#[derive(Clone)]
pub struct BusCipher(aes::Aes128);

impl BusCipher {
    /// Makes `read_data_key` ready.
    pub fn new(read_data_key: &[u8; 16]) -> Self {
        Self(new_cipher_for(read_data_key))
    }

    /// Removes the bus encryption of one 2048-byte sector in place: bytes 16..2048, as the first
    /// 16 are plaintext on the wire. A slice of another length is left alone.
    pub fn decrypt_sector(&self, sector: &mut [u8]) {
        if sector.len() == SECTOR_BYTES {
            cbc_decrypt_blocks(&self.0, &mut sector[16..]);
        }
    }
}

/// Test helper: the bus encryption a drive puts on an aligned unit, in place. Encrypts bytes
/// 16..2048 of each whole sector under `read_data_key`; the exact inverse of
/// [`BusCipher::decrypt_sector`].
#[cfg(any(test, feature = "test-util"))]
pub fn encrypt_bus(unit: &mut [u8], read_data_key: &[u8; 16]) {
    for sector_start in (0..ALIGNED_UNIT_LEN).step_by(SECTOR_BYTES) {
        if sector_start + SECTOR_BYTES > unit.len() {
            break;
        }
        aes_cbc_encrypt(
            read_data_key,
            &mut unit[sector_start + 16..sector_start + SECTOR_BYTES],
        );
    }
}

#[cfg(test)]
#[path = "content_tests.rs"]
mod tests;

// What the specification says of the unit decrypt. Vectors come from the `aes` crate.
#[cfg(test)]
#[path = "content_spec_guards_tests.rs"]
mod spec_guards;
