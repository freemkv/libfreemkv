//! UDF string decoding: OSTA CS0 file names and fixed-length d-strings.

/// The text of an OSTA CS0 string as recorded. Its first byte is the compression ID: 8 = one byte
/// per character (Latin-1), 16 = UTF-16BE, where U+FFFD stands for half of a surrogate pair. 254
/// and 255 mark a name that counts as empty (UDF 2.1.1). `None` for any other.
pub(crate) fn recorded_name(data: &[u8]) -> Option<String> {
    let Some((&comp, rest)) = data.split_first() else {
        return Some(String::new());
    };
    match comp {
        8 => Some(rest.iter().map(|&b| b as char).collect()),
        16 => {
            let units = rest.as_chunks::<2>().0.iter();
            let units: Vec<u16> = units.map(|&c| u16::from_be_bytes(c)).collect();
            Some(String::from_utf16_lossy(&units))
        }
        254 | 255 => Some(String::new()),
        _ => None,
    }
}

/// Decodes a file name, an OSTA CS0 string, for use in paths, messages and logs: without control
/// characters (NUL included), halves of surrogate pairs and blanks at its ends.
pub fn parse_udf_name(data: &[u8]) -> String {
    let lossy = || String::from_utf8_lossy(data.get(1..).unwrap_or_default()).into_owned();
    plain(&recorded_name(data).unwrap_or_else(lossy))
}

// A '/' is kept so the structure-file filter still rejects the name.
pub(crate) fn plain(name: &str) -> String {
    let kept = |c: &char| !c.is_control() && *c != char::REPLACEMENT_CHARACTER;
    name.chars()
        .filter(kept)
        .collect::<String>()
        .trim()
        .to_string()
}

/// Parse a UDF d-string, as the Volume Identifier is: a CS0 string in a field of fixed length,
/// whose last byte is the length used. One that is out of range gives an empty string.
pub fn parse_dstring(data: &[u8]) -> String {
    plain(&recorded_dstring(data))
}

/// [`parse_dstring`] as recorded.
pub(crate) fn recorded_dstring(data: &[u8]) -> String {
    let len = data.last().map_or(0, |&len| usize::from(len));
    (data.get(..len).and_then(recorded_name)).unwrap_or_default()
}
