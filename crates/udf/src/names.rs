//! UDF string decoding: OSTA CS0 file names and fixed-length d-strings.

/// Decodes a file name, an OSTA CS0 string: the first byte is a compression ID (8 = one byte per
/// code point, i.e. Latin-1; 16 = UTF-16BE, surrogate pairs combined). Control characters (NUL
/// included) are dropped.
pub fn parse_udf_name(data: &[u8]) -> String {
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

/// Parse a UDF d-string, as the Volume Identifier is: a CS0 string in a field of fixed length,
/// whose last byte is the length used. One that is out of range gives an empty string.
pub fn parse_dstring(data: &[u8]) -> String {
    let len = data.last().map_or(0, |&len| usize::from(len));
    data.get(..len).map(parse_udf_name).unwrap_or_default()
}
