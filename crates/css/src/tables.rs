//! The fixed tables of the CSS cipher, published since 1999: no keys.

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

/// `plain = TAB1[cipher] ^ keystream`. Each output bit is a few gates over the input bits.
pub const TAB1: [u8; 256] = table!(256, |i| {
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

/// Feedback of LFSR1, from its high byte.
pub const TAB2: [u8; 256] = table!(256, |i| (i ^ (i >> 3) ^ (i >> 6)) as u8);

/// Feedback of LFSR1, from its low 9 bits. Only the lowest three count; 512 entries save a mask.
pub const TAB3: [u8; 512] = table!(512, |i| [0x00, 0x24, 0x49, 0x6d, 0x92, 0xb6, 0xdb, 0xff]
    [i & 7]);

/// The output byte of LFSR0, its bits reversed.
pub const TAB4: [u8; 256] = table!(256, |i| (i as u8).reverse_bits());

/// The output byte of LFSR1, its bits reversed and inverted.
pub const TAB5: [u8; 256] = table!(256, |i| !TAB4[i]);

#[cfg(test)]
#[path = "tables_tests.rs"]
mod tests;
