//! Tolerant scraping of the XML that BD-J authoring tools write, which need not be well formed.
//!
//! Tag and attribute names match in any case, tags with or without a `ns:` prefix. Entities,
//! CDATA, comments and DTDs are not understood: these files have none.

use std::ops::Range;

/// The value of the attribute `name` in the first tag of `element`, as it is written. `None` when
/// the tag has no such attribute, or the value is not quoted.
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
            i = open;
            continue;
        }
        let value = &element[open + 1..];
        return Some(value[..value.find(char::from(quote))?].to_string());
    }
    None
}

/// The text of the first `<tag>` in `xml`, trimmed, up to the first `</tag>`. `Some("")` for a
/// self-closing tag, `None` when there is no tag or the element never ends.
pub fn text(xml: &str, tag: &str) -> Option<String> {
    let (_, body, _) = find_element(xml, tag, 0)?;
    Some(xml[body].trim().to_string())
}

/// Every `<tag>` element of `xml` in order, each whole, up to the first `</tag>`.
pub fn elements<'a>(xml: &'a str, tag: &'a str) -> impl Iterator<Item = &'a str> {
    let mut from = 0;
    std::iter::from_fn(move || {
        let (start, _, end) = find_element(xml, tag, from)?;
        from = end;
        Some(&xml[start..end])
    })
}

// The next whole `<tag>` element at or after `from`: where it starts, its body, and where it ends.
fn find_element(xml: &str, tag: &str, from: usize) -> Option<(usize, Range<usize>, usize)> {
    let bytes = xml.as_bytes();
    let start = (from..bytes.len())
        .find(|&i| bytes[i] == b'<' && matches_tag_name_at(bytes, i + 1, tag))?;
    let (body, self_closing) = open_tag_end(bytes, start + 1)?;
    if self_closing {
        return Some((start, body..body, body));
    }
    let close = (body..bytes.len())
        .find(|&i| bytes[i..].starts_with(b"</") && matches_tag_name_at(bytes, i + 2, tag))?;
    let end = close + xml[close..].find('>')? + 1;
    Some((start, body..close, end))
}

// Whether `bytes[start..]` opens with the name `tag`, whole.
fn matches_tag_name_at(bytes: &[u8], start: usize, tag: &str) -> bool {
    let (rest, tag) = (&bytes[start..], tag.as_bytes());
    let name = match rest.iter().position(|&b| !is_name_char(b)) {
        Some(colon) if rest[colon] == b':' => &rest[colon + 1..],
        _ => rest,
    };
    name.len() > tag.len()
        && name[..tag.len()].eq_ignore_ascii_case(tag)
        && matches!(name[tag.len()], b'>' | b'/' | b' ' | b'\t' | b'\n' | b'\r')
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

fn is_name_char(c: u8) -> bool {
    c.is_ascii_alphanumeric() || c == b'_' || c == b'-' || c == b'.'
}

#[cfg(test)]
#[path = "xml_tests.rs"]
mod tests;
