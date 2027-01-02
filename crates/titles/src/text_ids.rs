//! Text values the disc model holds: clip ids, language codes, and XML file text.

// What lets a type be read, compared, printed and stored as the `str` it holds. It brings its own
// `as_str` and `From<&str>`.
macro_rules! like_str {
    ($type:ident, $($text:ty),+) => {
        impl std::ops::Deref for $type {
            type Target = str;
            fn deref(&self) -> &str {
                self.as_str()
            }
        }
        impl AsRef<str> for $type {
            fn as_ref(&self) -> &str {
                self.as_str()
            }
        }
        impl std::fmt::Debug for $type {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                std::fmt::Debug::fmt(self.as_str(), f)
            }
        }
        impl std::fmt::Display for $type {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.pad(self.as_str())
            }
        }
        impl serde::Serialize for $type {
            fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
                s.serialize_str(self.as_str())
            }
        }
        impl From<String> for $type {
            fn from(s: String) -> Self {
                Self::from(s.as_str())
            }
        }
        impl From<&String> for $type {
            fn from(s: &String) -> Self {
                Self::from(s.as_str())
            }
        }
        impl From<$type> for String {
            fn from(s: $type) -> Self {
                s.as_str().to_string()
            }
        }
        $(
            impl PartialEq<$text> for $type {
                fn eq(&self, other: &$text) -> bool {
                    *self.as_str() == other[..]
                }
            }
            impl PartialEq<$type> for $text {
                fn eq(&self, other: &$type) -> bool {
                    self[..] == *other.as_str()
                }
            }
        )+
    };
}

/// A clip's id (e.g. "00001"). In a Blu-ray scan every title and content segment that names the
/// clip shares one allocation.
#[derive(Clone, Default, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct ClipId(std::sync::Arc<str>);

like_str!(ClipId, str, &str, String);

impl ClipId {
    /// The id as a string slice.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl From<&str> for ClipId {
    fn from(s: &str) -> Self {
        ClipId(s.into())
    }
}

impl std::borrow::Borrow<str> for ClipId {
    fn borrow(&self) -> &str {
        &self.0
    }
}

/// A stream's language code (ISO 639-2, e.g. "eng"), held inline with no heap allocation.
/// Up to [`Lang::CAPACITY`] bytes: a 3-byte code, or its lossy decode, always fits; a longer
/// value is cut at a char boundary.
#[derive(Clone, Default, PartialEq, Eq, Hash)]
pub struct Lang {
    len: u8,
    bytes: [u8; Lang::CAPACITY],
}

like_str!(Lang, str, &str, String);

impl Lang {
    /// Bytes a `Lang` holds.
    pub const CAPACITY: usize = 15;

    /// The code as a string slice.
    pub fn as_str(&self) -> &str {
        std::str::from_utf8(&self.bytes[..self.len as usize]).unwrap_or_default()
    }
}

impl From<&str> for Lang {
    fn from(s: &str) -> Self {
        let s = crate::text::truncate_str(s, Self::CAPACITY);
        let len = s.len();
        let mut bytes = [0u8; Self::CAPACITY];
        bytes[..len].copy_from_slice(s.as_bytes());
        Lang {
            len: len as u8,
            bytes,
        }
    }
}

impl PartialOrd for Lang {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Lang {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.as_str().cmp(other.as_str())
    }
}

// The text of a disc's XML file: UTF-16 when it opens with that byte order mark, else UTF-8.
// Bytes that decode to nothing become U+FFFD.
pub(crate) fn xml_text(bytes: &[u8]) -> std::borrow::Cow<'_, str> {
    use std::borrow::Cow;
    fn utf16(body: &[u8], unit: fn([u8; 2]) -> u16) -> String {
        let units: Vec<u16> = body.as_chunks::<2>().0.iter().map(|&c| unit(c)).collect();
        String::from_utf16_lossy(&units)
    }
    match bytes {
        [0xFF, 0xFE, body @ ..] => Cow::Owned(utf16(body, u16::from_le_bytes)),
        [0xFE, 0xFF, body @ ..] => Cow::Owned(utf16(body, u16::from_be_bytes)),
        _ => String::from_utf8_lossy(bytes),
    }
}
