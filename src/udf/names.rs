//! UDF string decoding: OSTA CS0 file names and fixed-length d-strings.

// Decode an OSTA CS0 string: first byte is a compression ID (8 = one byte per code point,
// i.e. Latin-1; 16 = UTF-16BE, surrogate pairs combined). Control characters (NUL included)
// are dropped.
fn decode_cs0(data: &[u8]) -> String {
    let Some((&comp, rest)) = data.split_first() else {
        return String::new();
    };
    let s: String = match comp {
        16 => char::decode_utf16(
            rest.as_chunks::<2>()
                .0
                .iter()
                .map(|&c| u16::from_be_bytes(c)),
        )
        .filter_map(|c| c.ok())
        .collect(),
        8 => rest.iter().map(|&b| b as char).collect(),
        _ => String::from_utf8_lossy(rest).into_owned(),
    };
    // Names reach error text and logs: no control characters. A '/' is kept so the
    // structure-file filter still rejects the name.
    s.chars()
        .filter(|c| !c.is_control())
        .collect::<String>()
        .trim()
        .to_string()
}

// Parse a UDF filename (an OSTA CS0 string).
pub(crate) fn parse_udf_name(data: &[u8]) -> String {
    decode_cs0(data)
}

/// Parse a UDF d-string (fixed-length field with length byte at the end).
/// Used for Volume Identifier and other UDF descriptor strings.
/// The first byte of content is a compression ID: 8 = Latin-1, 16 = UTF-16BE.
pub(crate) fn parse_dstring(data: &[u8]) -> String {
    let Some(&len) = data.last() else {
        return String::new();
    };
    let len = len as usize;
    if len == 0 || len > data.len() {
        return String::new();
    }
    decode_cs0(&data[..len])
}
