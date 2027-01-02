//! AACS common cryptographic primitives — `[C]` Chapter 2 / §3.2.2.
//!
//! Source: `[C]` = AACS Introduction and Common Cryptographic Elements Book,
//! Rev 0.953. The shared low-level building blocks — AES-128 ECB E/D, AES-G,
//! the AES-G3 Triple Generator, AES-CBC decrypt — and their fixed constants
//! (`iv0`, `s0`). Used by every AACS generation. They live here once, for the
//! content, derive and variant modules.

use aes::cipher::consts::U16;
use aes::cipher::{Array, BlockCipherDecrypt, BlockCipherEncrypt, KeyInit};
use aes::{Aes128, Aes128Dec, Aes128Enc};

/// Fixed IV used by AACS for all AES-CBC operations. `[C]` §2.1.2 (default CBC IV, `iv0`).
pub(crate) const AACS_IV: [u8; 16] = [
    0x0B, 0xA0, 0xF8, 0xDD, 0xFE, 0xA6, 0x1F, 0xB3, 0xD8, 0xDF, 0x9F, 0x56, 0x6A, 0x05, 0x0F, 0x78,
];

// Per-thread count of key schedules built through `new_cipher_for` and `new_decrypt_cipher`.
// Test-only: lets tests assert the CBC decrypt hot path builds one schedule
// per loop-invariant key. Thread-local, not atomic, since `cargo test` runs concurrently.
#[cfg(any(test, feature = "test-util"))]
thread_local! {
    pub static KEY_EXPANSIONS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Build an AES-128 key schedule to share over several blocks or regions under one key.
/// `KEY_EXPANSIONS` counts this and [`new_decrypt_cipher`] under test; the one-block ECB
/// helpers build their own schedule, uncounted.
pub(crate) fn new_cipher_for(key: &[u8; 16]) -> Aes128 {
    #[cfg(any(test, feature = "test-util"))]
    KEY_EXPANSIONS.with(|c| c.set(c.get() + 1));
    Aes128::new(&(*key).into())
}

// Per-thread count of unit-key schedules built (test-only): a read builds one per key it uses.
#[cfg(any(test, feature = "test-util"))]
thread_local! {
    pub static UNIT_KEY_SCHEDULES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// The encrypt-only key schedule of a CPS unit key, built once and reused for every unit
/// under it ([`aes_ecb_encrypt_with`]; KS-4: Block Key = AES-128E(Kcu, seed) ⊕ seed).
pub(crate) fn unit_key_cipher(key: &[u8; 16]) -> Aes128Enc {
    #[cfg(any(test, feature = "test-util"))]
    UNIT_KEY_SCHEDULES.with(|c| c.set(c.get() + 1));
    Aes128Enc::new(&(*key).into())
}

/// [`aes_ecb_encrypt`] under an already-expanded encrypt schedule.
pub(crate) fn aes_ecb_encrypt_with(cipher: &Aes128Enc, data: &[u8; 16]) -> [u8; 16] {
    let mut block: Array<u8, _> = (*data).into();
    cipher.encrypt_block(&mut block);
    block.into()
}

/// A decrypt-only key schedule for [`cbc_decrypt_blocks`] (a unit's one-off block key).
pub(crate) fn new_decrypt_cipher(key: &[u8; 16]) -> Aes128Dec {
    #[cfg(any(test, feature = "test-util"))]
    KEY_EXPANSIONS.with(|c| c.set(c.get() + 1));
    Aes128Dec::new(&(*key).into())
}

/// AES-128-ECB encrypt a single 16-byte block. `[C]` §2.1.1 (`AES-128E`).
pub(crate) fn aes_ecb_encrypt(key: &[u8; 16], data: &[u8; 16]) -> [u8; 16] {
    let cipher = Aes128::new(&(*key).into());
    let mut block: Array<u8, _> = (*data).into();
    cipher.encrypt_block(&mut block);
    let mut out = [0u8; 16];
    out.copy_from_slice(&block);
    out
}

/// AES-CMAC of `data` (NIST SP 800-38B, RFC 4493).
pub(crate) fn cmac(key: &[u8; 16], data: &[u8]) -> [u8; 16] {
    let cipher = new_cipher_for(key);
    let encrypt = |n: u128| {
        let mut block: Array<u8, _> = n.to_be_bytes().into();
        cipher.encrypt_block(&mut block);
        u128::from_be_bytes(block.into())
    };
    // A subkey is twice the one before it, in the field of the cipher.
    let double = |n: u128| (n << 1) ^ if n >> 127 == 1 { 0x87 } else { 0 };
    let whole = double(encrypt(0));
    let blocks = data.len().div_ceil(16).max(1);
    let (head, last) = data.split_at((blocks - 1) * 16);
    let head = head.as_chunks::<16>().0.iter();
    let mac = head.fold(0, |mac, block| encrypt(mac ^ u128::from_be_bytes(*block)));
    let mut end = [0u8; 16];
    end[..last.len()].copy_from_slice(last);
    let subkey = match end.get_mut(last.len()) {
        None => whole,
        Some(pad) => {
            *pad = 0x80;
            double(whole)
        }
    };
    encrypt(mac ^ subkey ^ u128::from_be_bytes(end)).to_be_bytes()
}

/// AES-128-ECB decrypt a single 16-byte block. `[C]` §2.1.1 (`AES-128D`).
pub(crate) fn aes_ecb_decrypt(key: &[u8; 16], data: &[u8; 16]) -> [u8; 16] {
    let cipher = Aes128::new(&(*key).into());
    aes_ecb_decrypt_with_cipher(&cipher, data)
}

/// AES-128-ECB decrypt a single block under an already-expanded key schedule. Split out of
/// [`aes_ecb_decrypt`] for a candidate-scan loop that reuses one Processing Key's schedule
/// across many `(uv, cvalue)` pairs instead of rebuilding it per candidate.
pub(crate) fn aes_ecb_decrypt_with_cipher(cipher: &Aes128, data: &[u8; 16]) -> [u8; 16] {
    let mut block: Array<u8, _> = (*data).into();
    cipher.decrypt_block(&mut block);
    let mut out = [0u8; 16];
    out.copy_from_slice(&block);
    out
}

// AES-128-CBC encrypt in place under AACS_IV. Forward direction / exact inverse of
// cbc_decrypt_blocks (`[C]` §2.1.2, AES-128CBCE).
pub(crate) fn aes_cbc_encrypt(key: &[u8; 16], data: &mut [u8]) {
    debug_assert!(
        data.len().is_multiple_of(16),
        "aes_cbc_encrypt requires a block-aligned slice"
    );
    let cipher = new_cipher_for(key);
    let num_blocks = data.len() / 16;
    let mut prev = AACS_IV;
    // Forward order: each block is XORed with the PRECEDING ciphertext block.
    for i in 0..num_blocks {
        let offset = i * 16;
        let mut block = [0u8; 16];
        for j in 0..16 {
            block[j] = data[offset + j] ^ prev[j];
        }
        let mut ga: Array<u8, _> = block.into();
        cipher.encrypt_block(&mut ga);
        data[offset..offset + 16].copy_from_slice(&ga);
        prev.copy_from_slice(&ga);
    }
}

// AES-128-CBC decrypt in-place under AACS_IV (`[C]` §2.1.2, AES-128CBCD).
#[cfg(test)]
pub(crate) fn aes_cbc_decrypt(key: &[u8; 16], data: &mut [u8]) {
    debug_assert!(
        data.len().is_multiple_of(16),
        "aes_cbc_decrypt requires a block-aligned slice"
    );
    cbc_decrypt_blocks(&new_cipher_for(key), data);
}

// AES-128-CBC decrypt in place under AACS_IV (`[C]` §2.1.2, AES-128CBCD), with an
// already-expanded key schedule that callers share across several regions.
pub(crate) fn cbc_decrypt_blocks<C: BlockCipherDecrypt<BlockSize = U16>>(
    cipher: &C,
    data: &mut [u8],
) {
    // CBC decrypt parallelises: AES-decrypt a batch of blocks in one call (the
    // backend pipelines them), then XOR each with its preceding ciphertext.
    const BATCH: usize = 32;
    let len = data.len() / 16 * 16;
    let mut prev = AACS_IV;
    let mut blocks = [aes::Block::default(); BATCH];
    for chunk in data[..len].chunks_mut(16 * BATCH) {
        let n = chunk.len() / 16;
        // Out of place, straight from the ciphertext: no copy of it into `blocks` first.
        let (ciphertext, _) = aes::Block::slice_as_chunks(chunk);
        cipher
            .decrypt_blocks_b2b(ciphertext, &mut blocks[..n])
            .expect("one output block per ciphertext block");
        // The next batch chains off this batch's last CIPHERTEXT block.
        let mut last = [0u8; 16];
        last.copy_from_slice(&chunk[(n - 1) * 16..]);
        // Walk backwards so each block's preceding ciphertext is still intact.
        for i in (1..n).rev() {
            let (before, here) = chunk.split_at_mut(i * 16);
            let iv = &before[(i - 1) * 16..];
            for (d, (x, v)) in here[..16].iter_mut().zip(blocks[i].iter().zip(iv)) {
                *d = x ^ v;
            }
        }
        for (d, (x, v)) in chunk[..16]
            .iter_mut()
            .zip(blocks[0].iter().zip(prev.iter()))
        {
            *d = x ^ v;
        }
        prev = last;
    }
}

// Per-thread count of `aes_g` calls. Test-only: the variant chain hoists the slot-independent
// `aes_g(kp, nonce)` out of the AACS 2.1 variant per-slot loop (~46k slots/disc), so a test
// can assert it now runs once per variant MKB, not once per slot.
#[cfg(any(test, feature = "test-util"))]
thread_local! {
    pub static AES_G_CALLS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

// AES-G(x1, x2) = AES-128D(x1, x2) XOR x2 (`[C]` §2.1.3, uses AES-128D). Used by the Media Key
// Variant chain to derive Kvn and Kvu.
pub(crate) fn aes_g(x1: &[u8; 16], x2: &[u8; 16]) -> [u8; 16] {
    #[cfg(any(test, feature = "test-util"))]
    AES_G_CALLS.with(|c| c.set(c.get() + 1));
    let mut out = aes_ecb_decrypt(x1, x2);
    for i in 0..16 {
        out[i] ^= x2[i];
    }
    out
}

/// AACS-G3 seed constant (`s0`). `[C]` §3.2.2.
pub(crate) const AESG3_SEED: [u8; 16] = [
    0x7B, 0x10, 0x3C, 0x5D, 0xCB, 0x08, 0xC4, 0xE5, 0x1A, 0x27, 0xB0, 0x17, 0x99, 0x05, 0x3B, 0xD9,
];

// AACS-G3: derive a subkey from a parent key (`[C]` §3.2.2, Triple AES Generator). Shared with
// super::variant so both SD-tree walks stay byte-identical.
pub(crate) fn aesg3(key: &[u8; 16], inc: u8) -> [u8; 16] {
    let mut seed = AESG3_SEED;
    seed[15] = seed[15].wrapping_add(inc);
    aes_g(key, &seed)
}

#[cfg(test)]
#[path = "crypto_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "crypto_spec_guards_tests.rs"]
mod spec_guards;
