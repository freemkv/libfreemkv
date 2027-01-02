//! BDMV disc-library metadata (`/BDMV/META/DL/bdmt_<lang>.xml`).
//!
//! Parses the Blu-ray disc-library metadata XML (a `urn:BDA:bdmv;disclib` root
//! holding a `di:discinfo` element in `urn:BDA:bdmv;discinfo`) into title,
//! description, and disc-set position per language. Invoked from the disc-scan path in [`labels`](super)
//! ([`detect`] then [`parse`]); [`DiscMetadata`] is re-exported there.
//! Extraction is best-effort — a malformed file yields `None`, other
//! sibling-language files can still supply metadata.

use super::xml;
use crate::sector::SectorSource;
use crate::udf::UdfFs;
use std::collections::BTreeMap;
use titles::text::display_text;

// Upper bound on a single bdmt_<lang>.xml we will read. Size is attacker-controlled UDF
// metadata; real files are a few KB.
const MAX_BDMT_BYTES: u64 = 1024 * 1024;

// Retained title/description cap (bytes): bounds memory across up to 26^3 languages.
const MAX_BDMT_TEXT: usize = 1024;

// Truncate to at most `MAX_BDMT_TEXT` bytes on a char boundary.
fn cap_text(mut s: String) -> String {
    if s.len() > MAX_BDMT_TEXT {
        let end = super::truncate_str(&s, MAX_BDMT_TEXT).len();
        s.truncate(end);
        s.shrink_to_fit();
    }
    s
}

/// Disc-level metadata extracted from `/BDMV/META/DL/bdmt_*.xml`.
///
/// All maps are keyed by 3-char ISO 639-2 language code (e.g.
/// `"eng"`, `"fra"`, `"jpn"`) — the same key segment used in the
/// `bdmt_<lang>.xml` filename.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, Default)]
pub struct DiscMetadata {
    /// Localized titles, keyed by 3-char ISO 639-2 lang code
    /// (e.g. "eng" → "Aurora Drift")
    pub titles: BTreeMap<String, String>,
    /// Text of `<di:description>` per lang. On real discs that element is a
    /// container (`di:thumbnail` / `di:tableOfContents`), not text, so this is
    /// normally empty.
    pub descriptions: BTreeMap<String, String>,
    /// Disc N of M, returned whenever both `<di:setNumber>` (or the
    /// `<di:discNumber>` fallback) and `<di:numSets>` are present and sane (including `(1, 1)` for a
    /// single-disc release); `None` if either is missing or invalid.
    pub disc_number: Option<(u32, u32)>,
}

/// True if `/BDMV/META/DL/` exists and contains at least one
/// `bdmt_*.xml` file.
pub fn detect(udf: &UdfFs) -> bool {
    let Some(dir) = udf.find_dir("/BDMV/META/DL") else {
        return false;
    };
    dir.entries
        .iter()
        .any(|e| !e.is_dir && is_bdmt_filename(&e.name))
}

/// Read every `bdmt_<lang>.xml` under `/BDMV/META/DL/` and return the
/// aggregated [`DiscMetadata`]. Returns `None` if no titles could be
/// extracted from any file.
pub fn parse(reader: &mut dyn SectorSource, udf: &UdfFs) -> Option<DiscMetadata> {
    let dir = udf.find_dir("/BDMV/META/DL")?;
    let mut out = DiscMetadata::default();

    let mut budget = super::ReadBudget::new();
    for entry in &dir.entries {
        if entry.is_dir {
            continue;
        }
        let Some(lang) = lang_code_from_filename(&entry.name) else {
            continue;
        };
        // The size is attacker-controlled: real files are a few KB.
        if !bdmt_size_acceptable(entry.size) {
            tracing::warn!(
                file = ?entry.name,
                size = entry.size,
                "disc title file is too large; skipped"
            );
            continue;
        }
        let Some(read) = budget.read(reader, udf, entry) else {
            break;
        };
        let bytes = match read {
            Ok(bytes) => bytes,
            Err(e) => {
                tracing::warn!(
                    file = ?entry.name,
                    error_code = e.code(),
                    "disc title file cannot be read"
                );
                continue;
            }
        };
        let text = match bytes.as_slice() {
            // XML's other encoding, told by its byte order mark.
            [0xFF, 0xFE, ..] | [0xFE, 0xFF, ..] => crate::disc::xml_text(&bytes),
            _ => match std::str::from_utf8(&bytes) {
                Ok(text) => std::borrow::Cow::Borrowed(text),
                Err(_) => {
                    tracing::warn!(
                        file = ?entry.name,
                        "disc title file is neither UTF-8 nor UTF-16; skipped"
                    );
                    continue;
                }
            },
        };
        let Some((title, description, disc_set)) = parse_bdmt_xml(&text) else {
            continue;
        };
        out.titles.insert(lang.clone(), title);
        if let Some(desc) = description {
            out.descriptions.insert(lang.clone(), desc);
        }
        // Disc-set position is disc-global; first one we successfully
        // read wins. (All bdmt_*.xml on a given disc carry the same
        // value in practice.)
        if out.disc_number.is_none()
            && let Some(ds) = disc_set
        {
            out.disc_number = Some(ds);
        }
    }

    if out.titles.is_empty() {
        None
    } else {
        Some(out)
    }
}

/// Gate a `bdmt_<lang>.xml` file by its declared (untrusted) UDF size
/// before reading it. Anything over [`MAX_BDMT_BYTES`] is skipped to
/// avoid an oversized allocation.
fn bdmt_size_acceptable(size: u64) -> bool {
    size <= MAX_BDMT_BYTES
}

/// True if `name` matches the `bdmt_<lang>.xml` convention with a
/// 3-character ISO 639-2 lang code segment. Case-insensitive.
pub(crate) fn is_bdmt_filename(name: &str) -> bool {
    lang_code_from_filename(name).is_some()
}

/// Extract the 3-char language code from a `bdmt_<lang>.xml` filename.
/// Returns `None` if the filename doesn't match. Lang code is
/// lowercased so callers always see e.g. `"eng"` not `"ENG"`.
fn lang_code_from_filename(name: &str) -> Option<String> {
    let lower = name.to_ascii_lowercase();
    let stem = lower.strip_suffix(".xml")?;
    let lang = stem.strip_prefix("bdmt_")?;
    // ISO 639-2 codes are exactly 3 ASCII letters: `bdmt_extra.xml` is no title file. The
    // letters are not checked against the code list.
    if lang.len() != 3 || !lang.chars().all(|c| c.is_ascii_alphabetic()) {
        return None;
    }
    Some(lang.to_string())
}

/// Tuple returned by [`parse_bdmt_xml`]: `(title, description?, disc_set?)`.
/// Aliased so the function signature isn't a clippy::type-complexity offender.
type BdmtFields = (String, Option<String>, Option<(u32, u32)>);

// Parse one bdmt_<lang>.xml document into (title, description?, disc_set?). None if no title
// could be located.
fn parse_bdmt_xml(xml_text: &str) -> Option<BdmtFields> {
    let title = cap_text(extract_title(xml_text)?);
    let description = xml::text(xml_text, "description")
        .and_then(|s| field_text(&s))
        .map(cap_text);
    let disc_set = extract_disc_set(xml_text);
    Some((title, description, disc_set))
}

/// Reject description candidates that are themselves XML fragments (e.g. only <di:thumbnail/>
/// children, no prose) OR mixed content — prose with an embedded child element, which
/// `xml::text` returns verbatim (tags and all). The old `starts_with('<')` only caught
/// fragments that LED with a tag, so a description like `Real prose <di:thumbnail/>` leaked its
/// markup through. Any `<` that begins an element / close tag / comment / PI marks the value as
/// XML-tainted; a bare `<` used as prose (e.g. `a < b`) is left alone.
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
pub(crate) fn title_element(xml_text: &str) -> Option<String> {
    ["name", "title"]
        .into_iter()
        .find_map(|tag| title_text(xml_text, tag))
}

// The text of the first `<tag>` element, unless it is no title.
fn title_text(xml_text: &str, tag: &str) -> Option<String> {
    field_text(&xml::text(xml_text, tag)?).filter(|s| !is_placeholder_title(s))
}

/// Try title-bearing element variants in priority order. The `xml`
/// helpers are case- and namespace-insensitive, so callers pass the
/// bare local name (no `di:` prefix).
fn extract_title(xml_text: &str) -> Option<String> {
    // Priority: <di:name> (Paramount-style), then <di:title>, then nested
    // tableOfContents/titleName. xml::text trims, so an empty string here
    // means a genuinely empty element.
    title_element(xml_text).or_else(|| {
        // tableOfContents/titleName: search inside the toc block so we
        // don't accidentally pick a stray <titleName> from elsewhere.
        let block = xml::elements(xml_text, "tableOfContents").next()?;
        title_text(block, "titleName")
    })
}

/// Extract `(setNumber, numSets)` if both are present and parse as
/// `u32`. Accepts either `<di:numSets>` or `<di:numberOfSets>` for
/// the denominator (both forms appear in the wild).
fn extract_disc_set(xml_text: &str) -> Option<(u32, u32)> {
    // Real discs carry <di:setNumber>; <di:discNumber> is kept as a fallback.
    let num = |tag| xml::text(xml_text, tag).and_then(|t| t.trim().parse::<u32>().ok());
    let n = num("setNumber").or_else(|| num("discNumber"))?;
    let total = xml::text(xml_text, "numSets")
        .or_else(|| xml::text(xml_text, "numberOfSets"))?
        .trim()
        .parse::<u32>()
        .ok()?;
    // Reject nonsensical "Disc N of M" values: (0,0), (0,5), (5,2)...
    // These serialize to JSON and reach downstream consumers as
    // meaningless metadata.
    if n < 1 || total < 1 || n > total {
        return None;
    }
    Some((n, total))
}

//! The name of a Blu-ray from the XML files under `BDMV/META`.

use super::*;
use crate::keys::evidence::fatal_read_of;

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

impl Disc {
    /// The disc title from the XML files of every folder under `BDMV/META`: a `bdmt_*.xml`
    /// (Blu-ray Disc Meta Table) title, or a literal `<di:name>` in any other. In a folder
    /// English goes first, then the listed order. `None` when no file states a usable title.
    pub(super) fn read_meta_title(
        reader: &mut dyn SectorSource,
        udf_fs: &udf::UdfFs,
    ) -> Option<String> {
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
                    let data = match udf_fs
                        .read_file_prefix(reader, &path, MAX_META_BYTES)
                        .map_err(Error::from)
                    {
                        Ok(data) => data,
                        // The scan's reads keep a Stop or a dead bus and end with it.
                        Err(e) if fatal_read_of(reader, &e) => return None,
                        Err(e) => {
                            // Only this file's name is lost; the volume id can stand in.
                            tracing::warn!(
                                target: "freemkv::scan",
                                phase = "meta_title",
                                error_code = e.code(),
                                "disc title file unreadable"
                            );
                            continue;
                        }
                    };
                    let xml = xml_text(&data);
                    // Other metadata may name a chapter or a scene: there only a literal `di:name`
                    // counts.
                    let stated = if crate::labels::is_bdmt_filename(&entry.name) {
                        Some(&*xml)
                    } else {
                        xml.find("<di:name>").and_then(|at| {
                            let len = xml[at..].find("</di:name>")? + "</di:name>".len();
                            Some(&xml[at..at + len])
                        })
                    };
                    // Control characters are dropped there: this text reaches terminals and
                    // file names.
                    if let Some(title) = stated.and_then(crate::labels::title_element) {
                        return Some(title.chars().take(MAX_TITLE_CHARS).collect());
                    }
                }
            }
        }
        None
    }
}

#[cfg(test)]
#[path = "disc_name_tests.rs"]
mod tests;
