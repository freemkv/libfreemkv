//! The name of a Blu-ray from the XML files under `BDMV/META`.

use crate::text::display_text;
use crate::{xml, xml_text};
use udf::{SectorRead, UdfFs};

// Title files tried per folder: one per language.
const MAX_META_FILES: usize = 32;
// Folders of META looked at, and title files read over all of them: room for three full
// folders, so the one with the name is reached in any order.
const MAX_META_FOLDERS: usize = 32;
const MAX_META_TRIES: usize = 3 * MAX_META_FILES;
// Most bytes of a disc-title XML file read, and characters of the title kept: a real file is a
// few KB, and 255 characters bounds a crafted name.
const MAX_META_BYTES: usize = 1024 * 1024;
const MAX_TITLE_CHARS: usize = 255;

/// The name of a Blu-ray from the XML files of every folder under `BDMV/META`: a `bdmt_*.xml`
/// (Blu-ray Disc Meta Table) title, or a literal `<di:name>` in any other. In a folder
/// English goes first, then the listed order. `None` when no file states a usable title.
pub fn disc_name<R: SectorRead + ?Sized>(mut reader: &mut R, udf_fs: &UdfFs) -> Option<String> {
    let reader: &mut dyn SectorRead = &mut reader;
    let meta_dir = udf_fs.find_dir("/BDMV/META")?;
    let mut tries = MAX_META_TRIES;
    let folders = meta_dir.entries.iter().filter(|e| e.is_dir);
    for sub in folders.take(MAX_META_FOLDERS) {
        let dl_path = format!("/BDMV/META/{}", sub.name);
        if let Some(dl_dir) = udf_fs.find_dir(&dl_path) {
            let mut xml_files: Vec<_> = dl_dir
                .entries
                .iter()
                .filter(|e| !e.is_dir && e.name.to_ascii_lowercase().ends_with(".xml"))
                .collect();

            // English first, then the listed order.
            xml_files.sort_by_key(|e| !e.name.to_lowercase().contains("eng"));
            for entry in xml_files.into_iter().take(MAX_META_FILES.min(tries)) {
                tries -= 1;
                let path = format!("{}/{}", dl_path, entry.name);
                let data = match udf_fs.read_file_prefix(reader, &path, MAX_META_BYTES) {
                    Ok(data) => data,
                    // The scan's reads keep a Stop or a dead bus and end with it.
                    Err(e) if e.ends(reader) => return None,
                    Err(e) => {
                        // Only this file's name is lost; the volume id can stand in.
                        tracing::warn!(
                            target: "titles",
                            phase = "meta_title",
                            error = %e,
                            "disc title file unreadable"
                        );
                        continue;
                    }
                };
                let xml = xml_text(&data);
                // Other metadata may name a chapter or a scene: there only a literal `di:name`
                // counts.
                let stated = if is_bdmt_filename(&entry.name) {
                    Some(&*xml)
                } else {
                    xml.find("<di:name>").and_then(|at| {
                        let len = xml[at..].find("</di:name>")? + "</di:name>".len();
                        Some(&xml[at..at + len])
                    })
                };
                // Control characters are dropped there: this text reaches terminals and
                // file names.
                if let Some(title) = stated.and_then(title_element) {
                    return Some(title.chars().take(MAX_TITLE_CHARS).collect());
                }
            }
        }
    }
    None
}

// Whether `name` is `bdmt_<lang>.xml` in any case, with the three letters of an ISO 639-2 code. They
// are not checked against the code list.
fn is_bdmt_filename(name: &str) -> bool {
    let name = name.to_ascii_lowercase();
    let lang = name
        .strip_suffix(".xml")
        .and_then(|n| n.strip_prefix("bdmt_"));
    lang.is_some_and(|l| l.len() == 3 && l.bytes().all(|b| b.is_ascii_alphabetic()))
}

// Whether `s` holds markup: a `<` that begins an element, a close tag, a comment or a processing
// instruction. `xml::text` returns child elements as they are, tags and all. A bare `<` in prose
// (`a < b`) is none.
fn looks_like_xml(s: &str) -> bool {
    let bytes = s.as_bytes();
    bytes.iter().enumerate().any(|(i, &b)| {
        b == b'<'
            && matches!(
                bytes.get(i + 1),
                Some(&c) if c.is_ascii_alphabetic() || matches!(c, b'/' | b'!' | b'?')
            )
    })
}

/// Turn a raw element body into display text: a whole-value CDATA section is
/// unwrapped, otherwise the predefined and numeric character entities are decoded.
/// `None` for empty values and for values carrying element markup.
fn field_text(raw: &str) -> Option<String> {
    let raw = raw.trim();
    let out = match raw
        .strip_prefix("<![CDATA[")
        .and_then(|r| r.strip_suffix("]]>"))
    {
        Some(inner) if !inner.contains("]]>") && !looks_like_xml(inner) => display_text(inner),
        Some(_) => return None,
        None if looks_like_xml(raw) => return None,
        None => display_text(&decode_entities(raw)),
    };
    // The text is character data once decoded: only raw markup is refused.
    if out.is_empty() {
        return None;
    }
    Some(out)
}

// Decode `&amp; &lt; &gt; &quot; &apos; &#N; &#xH;`; anything else is kept verbatim.
fn decode_entities(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let mut rest = s;
    while let Some(i) = rest.find('&') {
        out.push_str(&rest[..i]);
        rest = &rest[i..];
        let decoded = rest.bytes().take(11).position(|b| b == b';').and_then(|e| {
            let c = match &rest[1..e] {
                "amp" => '&',
                "lt" => '<',
                "gt" => '>',
                "quot" => '"',
                "apos" => '\'',
                n => {
                    let n = n.strip_prefix('#')?;
                    let cp = match n.strip_prefix(['x', 'X']) {
                        Some(h) => u32::from_str_radix(h, 16).ok()?,
                        None => n.parse().ok()?,
                    };
                    char::from_u32(cp)?
                }
            };
            Some((c, e + 1))
        });
        match decoded {
            Some((c, len)) => {
                out.push(c);
                rest = &rest[len..];
            }
            None => {
                out.push('&');
                rest = &rest[1..];
            }
        }
    }
    out.push_str(rest);
    out
}

/// True for the generic `Blu-ray` some discs (Warner's non-English bdmt files) put where
/// the title belongs: not a title, so callers skip to the next candidate.
fn is_placeholder_title(title: &str) -> bool {
    title.trim().eq_ignore_ascii_case("Blu-ray")
}

/// The title a bdmt document states as its `name`, else its `title` element, in any namespace
/// prefix. `None` for markup, an empty element or a placeholder.
fn title_element(xml_text: &str) -> Option<String> {
    ["name", "title"]
        .into_iter()
        .find_map(|tag| title_text(xml_text, tag))
}

// The text of the first `<tag>` element, unless it is no title.
fn title_text(xml_text: &str, tag: &str) -> Option<String> {
    field_text(&xml::text(xml_text, tag)?).filter(|s| !is_placeholder_title(s))
}

#[cfg(test)]
#[path = "disc_name_tests.rs"]
mod tests;
