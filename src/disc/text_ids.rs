//! Text values the disc model holds: clip ids, language codes, and XML file text.

/// A clip's id (e.g. "00001"), interned by the scan: every title and content segment
/// naming the clip shares one allocation. Reads as a `str` and compares with string
/// types as the `String` it replaces did.
#[derive(Clone, Default, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub(crate) struct ClipId(std::sync::Arc<str>);

impl ClipId {
    /// The id as a string slice.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl std::ops::Deref for ClipId {
    type Target = str;
    fn deref(&self) -> &str {
        &self.0
    }
}

impl AsRef<str> for ClipId {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

impl std::borrow::Borrow<str> for ClipId {
    fn borrow(&self) -> &str {
        &self.0
    }
}

impl std::fmt::Debug for ClipId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Debug::fmt(&*self.0, f)
    }
}

impl std::fmt::Display for ClipId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.pad(&self.0)
    }
}

impl From<&str> for ClipId {
    fn from(s: &str) -> Self {
        ClipId(s.into())
    }
}

impl From<String> for ClipId {
    fn from(s: String) -> Self {
        ClipId(s.into())
    }
}

impl From<&String> for ClipId {
    fn from(s: &String) -> Self {
        ClipId(s.as_str().into())
    }
}

impl From<std::sync::Arc<str>> for ClipId {
    fn from(s: std::sync::Arc<str>) -> Self {
        ClipId(s)
    }
}

impl From<ClipId> for String {
    fn from(id: ClipId) -> Self {
        id.0.to_string()
    }
}

impl PartialEq<str> for ClipId {
    fn eq(&self, other: &str) -> bool {
        &*self.0 == other
    }
}

impl PartialEq<&str> for ClipId {
    fn eq(&self, other: &&str) -> bool {
        &*self.0 == *other
    }
}

impl PartialEq<String> for ClipId {
    fn eq(&self, other: &String) -> bool {
        &*self.0 == other.as_str()
    }
}

impl PartialEq<ClipId> for str {
    fn eq(&self, other: &ClipId) -> bool {
        self == &*other.0
    }
}

impl PartialEq<ClipId> for &str {
    fn eq(&self, other: &ClipId) -> bool {
        *self == &*other.0
    }
}

impl PartialEq<ClipId> for String {
    fn eq(&self, other: &ClipId) -> bool {
        self.as_str() == &*other.0
    }
}

impl serde::Serialize for ClipId {
    fn serialize<S: serde::Serializer>(&self, s: S) -> std::result::Result<S::Ok, S::Error> {
        s.serialize_str(&self.0)
    }
}

const LANG_CAPACITY: usize = 15;

/// A stream's language code (ISO 639-2, e.g. "eng"), held inline with no heap allocation.
/// Up to [`Lang::CAPACITY`] bytes: a 3-byte code, or its lossy decode, always fits; a longer
/// value is cut at a char boundary. Reads as a `str` and compares with string types.
#[derive(Clone, Default, PartialEq, Eq, Hash)]
pub struct Lang {
    len: u8,
    bytes: [u8; LANG_CAPACITY],
}

impl Lang {
    /// Bytes a `Lang` holds.
    pub const CAPACITY: usize = LANG_CAPACITY;

    /// The code as a string slice.
    pub fn as_str(&self) -> &str {
        std::str::from_utf8(&self.bytes[..self.len as usize]).unwrap_or_default()
    }
}

impl From<&str> for Lang {
    fn from(s: &str) -> Self {
        let s = crate::labels::truncate_str(s, Self::CAPACITY);
        let len = s.len();
        let mut bytes = [0u8; Self::CAPACITY];
        bytes[..len].copy_from_slice(s.as_bytes());
        Lang {
            len: len as u8,
            bytes,
        }
    }
}

impl From<String> for Lang {
    fn from(s: String) -> Self {
        Lang::from(s.as_str())
    }
}

impl From<&String> for Lang {
    fn from(s: &String) -> Self {
        Lang::from(s.as_str())
    }
}

impl From<Lang> for String {
    fn from(l: Lang) -> Self {
        l.as_str().to_string()
    }
}

impl std::ops::Deref for Lang {
    type Target = str;
    fn deref(&self) -> &str {
        self.as_str()
    }
}

impl AsRef<str> for Lang {
    fn as_ref(&self) -> &str {
        self.as_str()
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

impl std::fmt::Debug for Lang {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Debug::fmt(self.as_str(), f)
    }
}

impl std::fmt::Display for Lang {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.pad(self.as_str())
    }
}

impl PartialEq<str> for Lang {
    fn eq(&self, other: &str) -> bool {
        self.as_str() == other
    }
}

impl PartialEq<&str> for Lang {
    fn eq(&self, other: &&str) -> bool {
        self.as_str() == *other
    }
}

impl PartialEq<String> for Lang {
    fn eq(&self, other: &String) -> bool {
        self.as_str() == other.as_str()
    }
}

impl PartialEq<Lang> for str {
    fn eq(&self, other: &Lang) -> bool {
        self == other.as_str()
    }
}

impl PartialEq<Lang> for &str {
    fn eq(&self, other: &Lang) -> bool {
        *self == other.as_str()
    }
}

impl PartialEq<Lang> for String {
    fn eq(&self, other: &Lang) -> bool {
        self.as_str() == other.as_str()
    }
}

impl serde::Serialize for Lang {
    fn serialize<S: serde::Serializer>(&self, s: S) -> std::result::Result<S::Ok, S::Error> {
        s.serialize_str(self.as_str())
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
