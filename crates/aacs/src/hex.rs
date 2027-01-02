//! Keys and ids in hexadecimal digits. Every `parse_` function takes digits of either case, with
//! or without a `0x` or `0X` before them and blanks around them, and gives `None` for anything else.

/// The bytes of an even number of digits; none for an empty text.
pub fn parse_hex_bytes(s: &str) -> Option<Vec<u8>> {
    let body = strip_hex_prefix(s.trim());
    let bytes = body.as_bytes();
    if !bytes.len().is_multiple_of(2) {
        return None;
    }
    let mut out = Vec::with_capacity(bytes.len() / 2);
    for pair in bytes.as_chunks::<2>().0 {
        out.push(byte(pair[0], pair[1])?);
    }
    Some(out)
}

/// The `N` bytes of exactly `2 * N` digits.
pub fn parse_hex_fixed<const N: usize>(s: &str) -> Option<[u8; N]> {
    let body = strip_hex_prefix(s.trim());
    let bytes = body.as_bytes();
    if bytes.len() != 2 * N {
        return None;
    }
    let mut out = [0u8; N];
    for (i, slot) in out.iter_mut().enumerate() {
        *slot = byte(bytes[2 * i], bytes[2 * i + 1])?;
    }
    Some(out)
}

/// The number that the digits make, when it fits.
pub fn parse_hex_u16(s: &str) -> Option<u16> {
    u16::from_str_radix(hex_int_body(s)?, 16).ok()
}

/// As [`parse_hex_u16`].
pub fn parse_hex_u32(s: &str) -> Option<u32> {
    u32::from_str_radix(hex_int_body(s)?, 16).ok()
}

/// As [`parse_hex_u16`].
pub fn parse_hex_u8(s: &str) -> Option<u8> {
    u8::from_str_radix(hex_int_body(s)?, 16).ok()
}

// The digits of a number. `from_str_radix` would take a `+` before them.
fn hex_int_body(s: &str) -> Option<&str> {
    let body = strip_hex_prefix(s.trim());
    (!body.starts_with('+')).then_some(body)
}

/// `s` without the one `0x` or `0X` it may start with.
pub fn strip_hex_prefix(s: &str) -> &str {
    s.strip_prefix("0x")
        .or_else(|| s.strip_prefix("0X"))
        .unwrap_or(s)
}

fn byte(hi: u8, lo: u8) -> Option<u8> {
    let hi = (hi as char).to_digit(16)?;
    let lo = (lo as char).to_digit(16)?;
    Some((hi * 16 + lo) as u8)
}

#[cfg(test)]
#[path = "hex_tests.rs"]
mod tests;
