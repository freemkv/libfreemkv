//! Finds the title key of a pack from plaintext that can be foreseen: a divide-and-conquer attack
//! on the two registers, from the published analysis of the cipher. No player key is needed.

use super::lfsr::descramble_sector;
use super::tables::{TAB1, TAB2, TAB3, TAB4, TAB5};

use crate::SECTOR_LEN;
pub(super) const ENCRYPTED_START: usize = 0x80; // byte 128
const SEED_OFFSET: usize = 0x54; // sector seed at bytes 0x54-0x58
const FLAG_BYTE: usize = 0x14;

/// LFSR0's output tap: the 24-bit register folded down to the byte it feeds
/// into TAB4. Used both to validate a candidate against the keystream and to
/// re-derive the byte shifted in during the backward-clocking search.
#[inline]
pub(super) const fn lfsr0_output_tap(x: u32) -> u32 {
    (((((((x >> 3) ^ x) >> 1) ^ x) >> 8) ^ x) >> 5) & 0xff
}

// The title key under which `crypted` reads `plain`. `seed` is sector[0x54..0x59].
fn recover_title_key_from_plain(
    crypted: &[u8; 10],
    plain: &[u8; 10],
    seed: &[u8; 5],
) -> Option<[u8; 5]> {
    // The keystream.
    let buffer: [u8; 10] = std::array::from_fn(|i| TAB1[usize::from(crypted[i])] ^ plain[i]);

    for i_try in 0u32..0x1_0000 {
        let mut i_t1 = (i_try >> 8) | 0x100;
        let mut i_t2 = i_try & 0xff;
        let mut i_t3: u32 = 0; // not needed yet
        let mut i_t5: u32 = 0;

        // Iterate the cipher 4 times to reconstruct LFSR0 (i_t3).
        for &b in buffer.iter().take(4) {
            let i_t4 = (TAB2[i_t2 as usize] ^ TAB3[i_t1 as usize]) as u32;
            i_t2 = i_t1 >> 1;
            i_t1 = ((i_t1 & 1) << 8) ^ i_t4;
            let i_t4 = TAB5[i_t4 as usize] as u32;

            // Deduce i_t6 (LFSR0 output, pre-TAB4) and the carry.
            let mut i_t6 = b as u32;
            if i_t5 != 0 {
                i_t6 = (i_t6 + 0xff) & 0xff;
            }
            if i_t6 < i_t4 {
                i_t6 += 0x100;
            }
            i_t6 -= i_t4;
            i_t5 += i_t6 + i_t4;
            let i_t6 = TAB4[i_t6 as usize] as u32;

            i_t3 = (i_t3 << 8) | i_t6;
            i_t5 >>= 8;
        }

        let i_candidate = i_t3;

        // Iterate 6 more times to validate the candidate.
        let mut i = 4usize;
        while i < 10 {
            let i_t4 = (TAB2[i_t2 as usize] ^ TAB3[i_t1 as usize]) as u32;
            i_t2 = i_t1 >> 1;
            i_t1 = ((i_t1 & 1) << 8) ^ i_t4;
            let i_t4 = TAB5[i_t4 as usize] as u32;
            let mut i_t6 = lfsr0_output_tap(i_t3);
            i_t3 = (i_t3 << 8) | i_t6;
            i_t6 = TAB4[i_t6 as usize] as u32;
            i_t5 += i_t6 + i_t4;
            if (i_t5 & 0xff) as u8 != buffer[i] {
                break;
            }
            i_t5 >>= 8;
            i += 1;
        }

        if i != 10 {
            continue;
        }

        // Four backward steps of iterating i_t3 to deduce the initial state.
        i_t3 = i_candidate;
        for _ in 0..4 {
            let i_t1_byte = i_t3 & 0xff;
            i_t3 >>= 8;
            // Brute-force the byte shifted in (top byte of the 24-bit reg).
            for j in 0u32..256 {
                i_t3 = (i_t3 & 0x1_ffff) | (j << 17);
                let i_t6 = lfsr0_output_tap(i_t3);
                if i_t6 == i_t1_byte {
                    break;
                }
            }
        }

        // Undo `i_t3 = i_t3*2 + 8 - (i_t3 & 7)` to recover key[2..5].
        let i_t4 = (i_t3 >> 1).wrapping_sub(4);
        for i_t5 in 0u32..8 {
            let val = i_t4.wrapping_add(i_t5);
            if val.wrapping_mul(2).wrapping_add(8).wrapping_sub(val & 7) == i_t3 {
                // 48 bits of keystream fit: a second key that does is as good as impossible.
                let [_, _, k0, k1] = i_try.to_be_bytes();
                let [_, k4, k3, k2] = val.to_be_bytes();
                let key = [k0, k1, k2, k3, k4];
                return Some(std::array::from_fn(|k| key[k] ^ seed[k]));
            }
        }
    }
    None
}

// Whether `key` gives `plain` at byte 0x80 of a scrambled sector.
fn descramble_matches(sector: &[u8], key: &[u8; 5], plain: &[u8; 10]) -> bool {
    let mut test = sector.to_vec();
    descramble_sector(key, &mut test);
    test[ENCRYPTED_START..].starts_with(plain)
}

/// The title key of one scrambled sector (flags at 0x14), by the plaintext of [`attack_crib`].
pub fn crack_title_key(sector: &[u8]) -> Option<[u8; 5]> {
    let plain = attack_crib(sector)?;
    let crypted = sector[ENCRYPTED_START..].first_chunk()?;
    let seed = sector[SEED_OFFSET..].first_chunk()?;
    let key = recover_title_key_from_plain(crypted, &plain, seed)?;
    descramble_matches(sector, &key, &plain).then_some(key)
}

/// The first ten encrypted bytes as plaintext, foreseen from the longest run in the clear header
/// that repeats itself; `None` without one. It also tells whether a key at hand still fits.
pub fn attack_crib(sector: &[u8]) -> Option<[u8; 10]> {
    if sector.len() < SECTOR_LEN || sector[FLAG_BYTE] & 0x30 == 0 {
        return None;
    }
    let clear = &sector[..ENCRYPTED_START];
    let mut best_plen: usize = 0;
    let mut best_p: usize = 0;

    // For all cycle lengths from 2 to 0x2F.
    for i in 2usize..0x30 {
        // Count bytes that repeat with cycle length i, scanning backward from
        // 0x7F. `sec[0x7F - (j % i)] == sec[0x7F - j]`; `k` is `j % i`.
        let (mut j, mut k) = (i + 1, 1);
        while j < ENCRYPTED_START
            && clear[ENCRYPTED_START - 1 - k] == clear[ENCRYPTED_START - 1 - j]
        {
            if j > best_plen {
                best_plen = j;
                best_p = i;
            }
            j += 1;
            k = if k + 1 == i { 0 } else { k + 1 };
        }
    }

    // Need at least a few repeated bytes and at least two full cycles.
    if best_plen > 3 && best_p > 0 && best_plen / best_p >= 2 {
        // Crib starts at `0x80 - cycles*best_p`; bytes at/after 0x80 are
        // predicted by the run repeating with period best_p.
        let cycles = best_plen / best_p;
        let plain_start = ENCRYPTED_START - cycles * best_p;

        // Must wrap within the period (not read `&sec[plain_start..+10]`
        // directly), since past 0x80 the raw byte is ciphertext, not plaintext.
        let mut plain = [0u8; 10];
        for (i, p) in plain.iter_mut().enumerate() {
            *p = sector[plain_start + (i % best_p)];
        }
        Some(plain)
    } else {
        None
    }
}

#[cfg(test)]
#[path = "keyless_tests.rs"]
mod tests;
