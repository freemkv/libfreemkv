//! Tolerant XML scraping helpers — promoted from two near-duplicate
//! hand-rolls in `paramount.rs` and `criterion.rs`.
//!
//! Handles the subset of XML the BD-J authoring tools we've seen actually emit:
//! case-insensitive tag/attribute names, optional `ns:` namespace prefixes, whitespace-tolerant
//! `=` between attribute name and value, both `"value"` and `'value'` quoting, and self-closing
//! tags (`<tag />`, `<tag/>`; [`text`] returns `Some("")` for empty content). Not a full XML
//! parser.

// Out of scope (intentionally simple): entity decoding, CDATA, comments,
// processing instructions, DTD declarations — none of the BD-J authored
// disc data observed exercises those; labels are plain ASCII/Latin-1.

/// Extract the value of attribute `name` from one XML element
/// fragment (e.g. `<playlist name="Feature" id="00222" />`).
///
/// Only the first tag is read. Returns the raw attribute text (no entity decoding) or `None`
/// if the attribute isn't present. Empty string for `name=""` is
/// represented as `Some("")`.
pub fn attr(element: &str, name: &str) -> Option<String> {
    let (bytes, name) = (element.as_bytes(), name.as_bytes());
    let mut i = 0;
    while i + name.len() < bytes.len() {
        match bytes[i] {
            // A quoted value is opaque: a name inside it (`y="name='inner'"`) is no attribute.
            b'"' | b'\'' => {
                i = past_quoted(bytes, i);
                continue;
            }
            // The opening tag ends here: what follows belongs to a child or to the text.
            b'>' => return None,
            _ => {}
        }
        // The whole name only: `lang` is neither in `lang_id` nor in `q-lang`.
        let end = i + name.len();
        if (i > 0 && is_name_char(bytes[i - 1]))
            || !bytes[i..end].eq_ignore_ascii_case(name)
            || is_name_char(bytes[end])
        {
            i += 1;
            continue;
        }
        let equals = skip_ws(bytes, end);
        if bytes.get(equals) != Some(&b'=') {
            i = equals;
            continue;
        }
        let open = skip_ws(bytes, equals + 1);
        let quote = *bytes.get(open)?;
        if quote != b'"' && quote != b'\'' {
            // Unquoted attribute values aren't part of well-formed
            // XML (HTML5 allows them, XML doesn't). Skip.
            i = open;
            continue;
        }
        let value = &element[open + 1..];
        return Some(value[..value.find(char::from(quote))?].to_string());
    }
    None
}

/// Extract the trimmed text content of the first occurrence of
/// `<tag>...</tag>` in `xml`. Returns `None` if the tag isn't found
/// or its opening tag is malformed.
///
/// Whitespace around the inner text is stripped. Self-closing
/// `<tag />` yields `Some("")`. Nested same-name tags are NOT
/// handled — the first close encountered wins (this matches the
/// prior behavior in criterion.rs).
pub fn text(xml: &str, tag: &str) -> Option<String> {
    let (start, _) = find_element(xml, tag, 0)?;
    let (body_start, self_closing) = open_tag_end(xml.as_bytes(), start + 1)?;
    if self_closing {
        return Some(String::new());
    }
    // Find the matching close tag. Case-insensitive + namespace-aware.
    let close_start = find_close_tag(xml, tag, body_start)?;
    Some(xml[body_start..close_start].trim().to_string())
}

/// Every `<tag>` element of `xml` in order, each whole (see [`find_element`]).
pub fn elements<'a>(xml: &'a str, tag: &'a str) -> impl Iterator<Item = &'a str> {
    let mut from = 0;
    std::iter::from_fn(move || {
        let (start, end) = find_element(xml, tag, from)?;
        from = end;
        Some(&xml[start..end])
    })
}

/// Locate the next `<tag>` opening AND its closing `</tag>` in `xml`,
/// starting at byte offset `from`. Returns `(element_start, element_end)`
/// — `element_start` is the `<` of the opening tag, `element_end` is one
/// past the `>` of the closing tag.
///
/// For self-closing elements, `element_end` points just past `/>` — there
/// is no separate body range.
pub(crate) fn find_element(xml: &str, tag: &str, from: usize) -> Option<(usize, usize)> {
    let bytes = xml.as_bytes();
    let start = (from..bytes.len())
        .find(|&i| bytes[i] == b'<' && matches_tag_name_at(bytes, i + 1, tag))?;
    let (body, self_closing) = open_tag_end(bytes, start + 1)?;
    if self_closing {
        return Some((start, body));
    }
    // Find matching close. Doesn't handle nested same-name; OK
    // for our authoring-tool subset.
    let close = find_close_tag(xml, tag, body)?;
    let len = bytes[close..].iter().position(|&b| b == b'>')? + 1;
    Some((start, close + len))
}

// ── Internal helpers ───────────────────────────────────────────────────────

// True if `bytes[start..]` opens a tag named `tag` (optional `ns:` prefix,
// case-insensitive); char after the name must not be a name-continuation.
fn matches_tag_name_at(bytes: &[u8], start: usize, tag: &str) -> bool {
    // Compare case-insensitively without allocating a lowercased copy
    // of `tag` on every call (hot path: once per `<`/`</`).
    let (rest, tag) = (&bytes[start..], tag.as_bytes());
    // Skip optional `prefix:` (one or more name chars + `:`).
    let name = match rest.iter().position(|&b| !is_name_char(b)) {
        Some(colon) if rest[colon] == b':' => &rest[colon + 1..],
        _ => rest,
    };
    name.len() > tag.len()
        && name[..tag.len()].eq_ignore_ascii_case(tag)
        && matches!(name[tag.len()], b'>' | b'/' | b' ' | b'\t' | b'\n' | b'\r')
}

/// Find the offset of the next `</tag>` (or `</ns:tag>`) in `xml`
/// starting at `from`. Case-insensitive; returns the offset of the
/// `<`. None if not found.
fn find_close_tag(xml: &str, tag: &str, from: usize) -> Option<usize> {
    let bytes = xml.as_bytes();
    (from..bytes.len())
        .find(|&i| bytes[i..].starts_with(b"</") && matches_tag_name_at(bytes, i + 2, tag))
}

// The end of the open tag whose `<` is just before `from`: one past its `>`, and whether it
// closes itself. Quoted attribute values are opaque. None when it never ends.
fn open_tag_end(bytes: &[u8], from: usize) -> Option<(usize, bool)> {
    let mut i = from;
    while i < bytes.len() {
        match bytes[i] {
            b'>' => return Some((i + 1, false)),
            b'/' if bytes.get(i + 1) == Some(&b'>') => return Some((i + 2, true)),
            b'"' | b'\'' => i = past_quoted(bytes, i),
            _ => i += 1,
        }
    }
    None
}

// One past the quoted value whose opening quote is at `open`; the end of `bytes` when it is
// never closed.
fn past_quoted(bytes: &[u8], open: usize) -> usize {
    let value = &bytes[open + 1..];
    let close = value.iter().position(|&b| b == bytes[open]);
    close.map_or(bytes.len(), |len| open + len + 2)
}

// The first byte at or after `from` that is not white space, else the end of `bytes`.
fn skip_ws(bytes: &[u8], from: usize) -> usize {
    let is_ws = |b: &u8| matches!(b, b' ' | b'\t' | b'\n' | b'\r');
    let text = bytes[from..].iter().position(|b| !is_ws(b));
    text.map_or(bytes.len(), |len| from + len)
}

/// True if `c` can be part of an XML name token (rough). We accept
/// alphanumerics, `_`, `-`, `.`.
fn is_name_char(c: u8) -> bool {
    c.is_ascii_alphanumeric() || c == b'_' || c == b'-' || c == b'.'
}

#[cfg(test)]
#[path = "xml_tests.rs"]
mod tests;
