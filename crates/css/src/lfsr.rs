//! CSS content cipher (constants in `super::tables`). Two table-driven
//! linear-feedback circuits:
//! - **LFSR1** — 17-bit register seeded from `key[0..2] XOR seed[0..2]`,
//!   stepped through `TAB2`/`TAB3`/`TAB5`.
//! - **LFSR0** — 24-bit register seeded from `key[2..5] XOR seed[2..5]`,
//!   stepped through a feedback polynomial and `TAB4`.
//!
//! Output byte = sum-with-carry of both registers; body byte recovered as `plain = TAB1[cipher]
//! ^ keystream`.
//!
//! Both registers are linear, so eight steps are one table lookup per state byte. `TAB4` and
//! `TAB5` reverse bits (`TAB5` also inverts), so the last eight output bytes of a register, read
//! as a little-endian word, hold its whole state in their top bits: each word gives the next.

use super::keyless::lfsr0_output_tap;
use super::tables::{TAB1, TAB2, TAB3, TAB4, TAB5};

// The eight LFSR0 output bytes after the word `w`, from its top 25 bits.
const fn lfsr0_word(w: u64) -> u64 {
    let mut r0 = (w.reverse_bits() & 0x1FF_FFFF) as u32;
    let mut out = [0u8; 8];
    let mut i = 0;
    while i < 8 {
        let o = lfsr0_output_tap(r0);
        r0 = (r0 << 8) | o;
        out[i] = TAB4[o as usize];
        i += 1;
    }
    u64::from_le_bytes(out)
}

// The eight LFSR1 output bytes after the word `w`, from its top 17 bits.
const fn lfsr1_word(w: u64) -> u64 {
    let state = (!w).reverse_bits();
    let (mut r1a, mut r1b) = ((state & 0x1FF) as usize, ((state >> 9) & 0xFF) as usize);
    let mut out = [0u8; 8];
    let mut i = 0;
    while i < 8 {
        let o = TAB2[r1b] ^ TAB3[r1a];
        r1b = r1a >> 1;
        r1a = ((r1a & 1) << 8) ^ o as usize;
        out[i] = TAB5[o as usize];
        i += 1;
    }
    u64::from_le_bytes(out)
}

// What the state bits from `shift` up add to a register's next word.
const fn word_table<const N: usize>(lfsr1: bool, shift: u32) -> [u64; N] {
    let mut table = [0; N];
    let mut i = 0;
    while i < N {
        let w = (i as u64) << shift;
        table[i] = if lfsr1 {
            lfsr1_word(w) ^ lfsr1_word(0)
        } else {
            lfsr0_word(w)
        };
        i += 1;
    }
    table
}

static LFSR0_HIGH: [u64; 256] = word_table(false, 56);
static LFSR0_MID: [u64; 256] = word_table(false, 48);
static LFSR0_LOW: [u64; 512] = word_table(false, 39);
static LFSR1_HIGH: [u64; 256] = word_table(true, 56);
static LFSR1_LOW: [u64; 512] = word_table(true, 47);
const LFSR1_ZERO: u64 = lfsr1_word(0);

/// Descramble a CSS-encrypted DVD sector in place.
///
/// Seeded from `title_key XOR sector_seed` (bytes `0x54..0x59`); transforms only
/// the body `0x80..0x800`: `body[i] = TAB1[body[i]] ^ (keystream & 0xff)`.
/// Flag bits 4-5 at byte `0x14` are cleared afterwards.
///
/// No-op if `sector.len() < 2048` or the scramble flag bits are already zero.
#[doc(hidden)]
pub fn descramble_sector(title_key: &[u8; 5], sector: &mut [u8]) {
    if sector.len() < 2048 {
        return;
    }

    // Not scrambled (flag bits 4-5 clear) → nothing to do.
    if sector[0x14] & 0x30 == 0 {
        return;
    }

    // LFSR1, seeded from (key ^ seed) bytes 0-1, with a set bit 8 as its running marker.
    let r1 = u64::from(title_key[0] ^ sector[0x54])
        | 0x100
        | (u64::from(title_key[1] ^ sector[0x55]) << 9);

    // LFSR0 (24-bit), seeded from the remaining three key/seed bytes, then
    // pre-conditioned `r0 = r0*2 + 8 - (r0 & 7)`.
    let r0 = u64::from(title_key[2] ^ sector[0x56])
        | (u64::from(title_key[3] ^ sector[0x57]) << 8)
        | (u64::from(title_key[4] ^ sector[0x58]) << 16);
    let r0 = r0 * 2 + 8 - (r0 & 7);

    let (mut w0, mut w1) = (r0.reverse_bits(), !r1.reverse_bits());
    let mut carry = false;
    for body in sector[128..2048].as_chunks_mut::<8>().0 {
        w0 = LFSR0_HIGH[(w0 >> 56) as usize]
            ^ LFSR0_MID[((w0 >> 48) & 0xFF) as usize]
            ^ LFSR0_LOW[((w0 >> 39) & 0x1FF) as usize];
        w1 =
            LFSR1_ZERO ^ LFSR1_HIGH[(w1 >> 56) as usize] ^ LFSR1_LOW[((w1 >> 47) & 0x1FF) as usize];
        // The bytewise sum with carry is one little-endian addition.
        let (sum, over) = w0.overflowing_add(w1);
        let (sum, over_carry) = sum.overflowing_add(u64::from(carry));
        carry = over | over_carry;
        let plain = body.map(|b| TAB1[usize::from(b)]);
        *body = (u64::from_le_bytes(plain) ^ sum).to_le_bytes();
    }

    // Clear the scramble bits so downstream code and tests can tell a sector was
    // descrambled; bits 6-7 of byte 0x14 are preserved.
    sector[0x14] &= 0xCF;
}

/// The exact inverse of [`descramble_sector`], for tests: it makes known scrambled packs.
#[cfg(any(test, feature = "test-util"))]
pub fn scramble_sector(title_key: &[u8; 5], sector: &mut [u8]) {
    if sector.len() < 2048 {
        return;
    }

    let mut r1a: u32 = ((title_key[0] ^ sector[0x54]) as u32) | 0x100;
    let mut r1b: u32 = (title_key[1] ^ sector[0x55]) as u32;
    let mut r0: u32 = (((title_key[2] as u32)
        | ((title_key[3] as u32) << 8)
        | ((title_key[4] as u32) << 16))
        ^ ((sector[0x56] as u32) | ((sector[0x57] as u32) << 8) | ((sector[0x58] as u32) << 16)))
        & 0xFF_FFFF;
    r0 = r0 * 2 + 8 - (r0 & 7);

    let mut acc: u32 = 0;

    for byte in sector.iter_mut().take(2048).skip(128) {
        let mut o1 = (TAB2[r1b as usize] ^ TAB3[r1a as usize]) as u32;
        r1b = r1a >> 1;
        r1a = ((r1a & 1) << 8) ^ o1;
        o1 = TAB5[o1 as usize] as u32;

        let mut o0 = (((((((r0 >> 3) ^ r0) >> 1) ^ r0) >> 8) ^ r0) >> 5) & 0xFF;
        r0 = (r0 << 8) | o0;
        o0 = TAB4[o0 as usize] as u32;
        acc += o0 + o1;

        // Inverse of `*p = TAB1[*p] ^ ks`: apply ks then TAB1's inverse.
        *byte = (*TAB1_INV)[(*byte ^ (acc & 0xFF) as u8) as usize];
        acc >>= 8;
    }

    // Mark the sector scrambled so the descrambler will process it.
    sector[0x14] = (sector[0x14] & 0xCF) | 0x10;
}

/// Inverse permutation of [`TAB1`], built at first use. `TAB1` is a bijection on
/// `0..256`, so `TAB1_INV[TAB1[x]] == x`.
#[cfg(any(test, feature = "test-util"))]
static TAB1_INV: std::sync::LazyLock<[u8; 256]> = std::sync::LazyLock::new(|| {
    let mut inv = [0u8; 256];
    for (i, &v) in TAB1.iter().enumerate() {
        inv[v as usize] = i as u8;
    }
    inv
});

#[cfg(test)]
#[path = "lfsr_tests.rs"]
mod tests;
