//! CSS specification tables — mathematical constants defining the cipher.
//!
//! These 5 tables are the fixed permutations and substitutions of the
//! Content Scramble System. They are mathematical constants derived from
//! the CSS specification, published in academic literature since 1999.

// A table whose entry `i` is a formula; `tables_tests.rs` pins the contents.
macro_rules! table {
    ($n:literal, |$i:ident| $entry:expr) => {{
        let mut t = [0u8; $n];
        let mut $i = 0usize;
        while $i < $n {
            t[$i] = $entry;
            $i += 1;
        }
        t
    }};
}

/// Table 1: content-cipher substitution table, `plain = TAB1[cipher] ^ keystream`
/// (used by descramble/recover in lfsr.rs and keyless.rs). Each output bit is a few gates
/// over the input bits.
pub(crate) const TAB1: [u8; 256] = table!(256, |i| {
    let (and, or) = (i & (i >> 1), i | (i >> 1));
    let (a, b) = ((and ^ (i >> 2)) & 1, (and ^ (i >> 3)) & 1);
    let (c, d) = (((and ^ (i >> 2)) >> 4) & 1, ((or ^ (i >> 3)) >> 4) & 1);
    let low = (b ^ 1)
        | ((c ^ 1) << 1)
        | ((((i >> 5) ^ (b | c)) & 1) << 2)
        | ((((i >> 1) ^ (b | c)) & 1) << 3);
    let high =
        (a ^ 1) | ((d ^ 1) << 1) | (((i ^ (a | d)) & 1) << 2) | ((((i >> 4) ^ (a & d)) & 1) << 3);
    (low | (high << 4)) as u8
});

/// Table 2: LFSR1 high-byte feedback permutation — a fixed constant of the CSS
/// cipher (per the published algorithm).
pub(crate) const TAB2: [u8; 256] = table!(256, |i| (i ^ (i >> 3) ^ (i >> 6)) as u8);

/// Table 3: LFSR1 9-bit low-word feedback table (512 entries) — a fixed constant
/// of the CSS cipher (per the published algorithm).
///
/// The LFSR1 step indexes it with the 9-bit low register (0x100..=0x1FF), but only the low 3
/// bits select the output. The 512-entry width lets that index be used without masking.
pub(crate) const TAB3: [u8; 512] = table!(512, |i| [0x00, 0x24, 0x49, 0x6d, 0x92, 0xb6, 0xdb, 0xff]
    [i & 7]);

/// Table 4: permutes the LFSR0 output byte (`o0 = TAB4[o0]`).
pub(crate) const TAB4: [u8; 256] = table!(256, |i| (i as u8).reverse_bits());

/// Table 5: LFSR1 output permutation used in the keystream combiner.
/// `TAB5[i] == TAB4[i] ^ 0xFF` (bitwise complement of the TAB4 bit-reversal
/// table). Applied by the descrambler ([`super::lfsr`]) and by the key recovery
/// ([`super::keyless`]), the only source of a title key.
pub(crate) const TAB5: [u8; 256] = table!(256, |i| !TAB4[i]);

#[cfg(test)]
#[path = "tables_tests.rs"]
mod tests;
