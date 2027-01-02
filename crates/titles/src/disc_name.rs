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
// Most bytes of a title file read, where a real one is a few KB, and characters of the title kept.
const MAX_META_BYTES: usize = 1024 * 1024;
const MAX_TITLE_CHARS: usize = 255;

/// The name of a Blu-ray from the XML files of every folder under `BDMV/META`: a `bdmt_*.xml`
/// (Blu-ray Disc Meta Table) title, or a literal `<di:name>` in any other. In a folder
/// English goes first, then the listed order. `None` when no file states a usable title.
pub fn disc_name<R: SectorRead + ?Sized>(mut reader: &mut R, udf_fs: &UdfFs) -> Option<String> {
    let reader: &mut dyn SectorRead = &mut reader;
    let mut tries = MAX_META_TRIES;
    let folders = udf_fs.find_dir("/BDMV/META")?.entries.iter();
    for folder in folders.filter(|e| e.is_dir).take(MAX_META_FOLDERS) {
        let is_xml = |name: &str| name.to_ascii_lowercase().ends_with(".xml");
        let files = folder.entries.iter();
        let mut files: Vec<_> = files.filter(|e| !e.is_dir && is_xml(&e.name)).collect();
        files.sort_by_key(|e| !e.name.to_lowercase().contains("eng"));
        for file in files.into_iter().take(MAX_META_FILES.min(tries)) {
            tries -= 1;
            let path = format!("/BDMV/META/{}/{}", folder.name, file.name);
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
            let stated = if is_bdmt_filename(&file.name) {
                Some(&*xml)
            } else {
                xml.find("<di:name>").and_then(|at| {
                    let len = xml[at..].find("</di:name>")? + "</di:name>".len();
                    Some(&xml[at..at + len])
                })
            };
            if let Some(title) = stated.and_then(title_element) {
                return Some(title.chars().take(MAX_TITLE_CHARS).collect());
            }
        }
    }
    None
}

// The title a document states as its `name`, else its `title` element, in any namespace prefix.
// The bare `Blu-ray` that some discs put there is none.
fn title_element(xml_text: &str) -> Option<String> {
    ["name", "title"].into_iter().find_map(|tag| {
        let title = field_text(&xml::text(xml_text, tag)?)?;
        (!title.eq_ignore_ascii_case("Blu-ray")).then_some(title)
    })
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
    let tag = |b: u8| b.is_ascii_alphabetic() || matches!(b, b'/' | b'!' | b'?');
    s.as_bytes().windows(2).any(|w| w[0] == b'<' && tag(w[1]))
}

// An element's body as shown: the text of one CDATA section, else with its entities decoded.
// Control characters are dropped. `None` when it is empty or has markup.
fn field_text(raw: &str) -> Option<String> {
    let raw = raw.trim();
    let cdata = raw
        .strip_prefix("<![CDATA[")
        .and_then(|r| r.strip_suffix("]]>"));
    let text = cdata.unwrap_or(raw);
    if (cdata.is_some() && text.contains("]]>")) || looks_like_xml(text) {
        return None;
    }
    // Once decoded the text is character data: only raw markup is refused.
    let shown = match cdata {
        Some(text) => display_text(text),
        None => display_text(&decode_entities(text)),
    };
    (!shown.is_empty()).then_some(shown)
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

#[cfg(test)]
#[path = "disc_name_tests.rs"]
mod tests;
