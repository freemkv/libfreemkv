//! Warner CTRM — `menu_base.prop` and/or `language_streams.txt`
//!
//! Two sub-formats from the same framework. A disc may have one or both.
//! When both exist, language_streams.txt provides structured types while
//! menu_base.prop provides stream number → button name mapping.

use super::{LabelPurpose, LabelQualifier, ParseResult, StreamLabel, StreamLabelType, vocab};
use crate::sector::SectorSource;
use crate::udf::UdfFs;
use std::collections::{BTreeMap, HashMap, HashSet};

// Untrusted-input caps: labels per language_streams, distinct menu_base prefixes,
// and properties kept per prefix.
const MAX_CTRM_LABELS: usize = 4096;
const MAX_PROPS_PER_PREFIX: usize = 64;
// Menu entries kept per slot: a real slot has one per language.
const MAX_ENTRIES_PER_SLOT: usize = 64;

/// Cheap signature check: a CTRM disc ships `menu_base.prop` and/or
/// `language_streams.txt` inside a `/BDMV/JAR/*` archive.
pub fn detect(_reader: &mut dyn SectorSource, udf: &UdfFs) -> bool {
    super::jar_file_exists(udf, "menu_base.prop")
        || super::jar_file_exists(udf, "language_streams.txt")
}

/// Full extraction: parses `language_streams.txt` (structured types) and
/// `menu_base.prop` (stream numbers + button names), merging when both
/// are present. Returns `None` when neither file is present/parseable or
/// no labels result.
pub fn parse(reader: &mut dyn SectorSource, udf: &UdfFs) -> Option<ParseResult> {
    let mut labels_of = |file: &str, parse: fn(&str) -> Vec<StreamLabel>| {
        let data = super::read_jar_file(reader, udf, file)?;
        let labels = parse(&super::manifest_text(data, file));
        (!labels.is_empty()).then_some(labels)
    };
    // Try language_streams.txt first (richer structured data)
    let ls_labels = labels_of("language_streams.txt", parse_language_streams_text);

    // Try menu_base.prop (stream numbers + key names)
    let mb_labels = labels_of("menu_base.prop", parse_menu_base_text);

    // A manifest the disc ships that gave nothing leaves the other one's labels incomplete.
    let mut lost = false;
    for (file, labels) in [
        ("language_streams.txt", &ls_labels),
        ("menu_base.prop", &mb_labels),
    ] {
        if labels.is_none() && super::jar_file_exists(udf, file) {
            tracing::warn!(
                file,
                "ctrm: this label manifest gave no labels; the other one is used alone"
            );
            lost = true;
        }
    }

    // If we have both, merge: language_streams for structure, menu_base for names
    let labels = match (ls_labels, mb_labels) {
        (Some(ls), Some(mb)) => merge(ls, mb),
        (Some(ls), None) => ls,
        (None, Some(mb)) => mb,
        (None, None) => return None,
    };
    if labels.is_empty() {
        return None;
    }
    // High confidence: both language_streams.txt and menu_base.prop
    // are structured key-value formats with documented types.
    if lost {
        return Some(ParseResult::medium(labels));
    }
    Some(ParseResult::high(labels))
}

// language_streams.txt has the stream types, menu_base the button names, and what only a
// name says (SDH, a descriptive or score track).
fn merge(ls: Vec<StreamLabel>, mb: Vec<StreamLabel>) -> Vec<StreamLabel> {
    // Match by stream number + type: the first menu_base entry wins, unless it states another
    // language.
    let mut mb_at: HashMap<(StreamLabelType, u16), Vec<&StreamLabel>> = HashMap::new();
    for m in &mb {
        let at = mb_at.entry((m.stream_type, m.stream_number)).or_default();
        if at.len() < MAX_ENTRIES_PER_SLOT {
            at.push(m);
        }
    }
    let mut result = ls;
    for label in &mut result {
        let entry = mb_at
            .get(&(label.stream_type, label.stream_number))
            .and_then(|at| {
                let first = at.first()?;
                if super::languages_compatible(&label.language, &first.language) {
                    return Some(first);
                }
                // The first speaks of another language: only one that states this one will do.
                at.iter()
                    .find(|m| super::languages_agree(&label.language, &m.language))
            });
        let Some(m) = entry else {
            continue;
        };
        if label.name.is_empty() {
            label.name = m.name.clone();
        }
        // language_streams.txt states forced and commentary itself; it has no SDH and no score.
        if m.qualifier == LabelQualifier::Sdh && label.qualifier == LabelQualifier::None {
            label.qualifier = m.qualifier;
        }
        if matches!(m.purpose, LabelPurpose::Descriptive | LabelPurpose::Score)
            && label.purpose == LabelPurpose::Normal
        {
            label.purpose = m.purpose;
        }
    }
    // Append menu_base-only streams (present in mb but not in ls by
    // (stream_type, stream_number)); language_streams is authoritative for
    // type/purpose but not necessarily a superset of menu_base.
    let mut seen: HashSet<(StreamLabelType, u16)> = result
        .iter()
        .map(|l| (l.stream_type, l.stream_number))
        .collect();
    for mb_label in mb {
        if seen.insert((mb_label.stream_type, mb_label.stream_number)) {
            result.push(mb_label);
        }
    }
    result
}

// Prefix denotes a commentary group if it has a `commentary`/`comm`
// segment (split on `_`) — not a substring scan, which used to
// over-match `common_*`/`community_*`.
fn prefix_is_commentary(prefix: &str) -> bool {
    prefix
        .split('_')
        .any(|seg| seg.eq_ignore_ascii_case("commentary") || seg.eq_ignore_ascii_case("comm"))
}

// ── language_streams.txt parser ────────────────────────────────────────────

// The stream types of language_streams.txt: what each says of its stream.
const STREAM_TYPES: &[(&str, StreamLabelType, LabelPurpose, LabelQualifier)] = {
    use super::{LabelPurpose as P, LabelQualifier as Q, StreamLabelType as T};
    &[
        ("audio_production", T::Audio, P::Normal, Q::None),
        ("audio_commentary", T::Audio, P::Commentary, Q::None),
        ("audio_ime", T::Audio, P::Ime, Q::None),
        ("subtitle_production", T::Subtitle, P::Normal, Q::None),
        ("subtitle_commentary", T::Subtitle, P::Commentary, Q::None),
        ("subtitle_narrative", T::Subtitle, P::Normal, Q::Forced),
        ("subtitle_dual", T::Subtitle, P::Normal, Q::None),
        ("subtitle_bonus", T::Subtitle, P::Normal, Q::None),
        ("subtitle_ime", T::Subtitle, P::Ime, Q::None),
        ("subtitle_ime_narrative", T::Subtitle, P::Ime, Q::Forced),
    ]
};

// Parses language_streams.txt body into labels: no I/O, so tests run this production code.
fn parse_language_streams_text(text: &str) -> Vec<StreamLabel> {
    let mut labels = Vec::new();
    // Rows of an audio or subtitle type not known here: the first such type, and how many.
    let mut unknown: Option<(&str, usize)> = None;

    for line in text.lines() {
        if labels.len() >= MAX_CTRM_LABELS {
            break;
        }
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }

        let parts: Vec<&str> = line.splitn(6, ',').map(str::trim).collect();
        let [_, kind, number, language, rest @ ..] = &parts[..] else {
            continue;
        };
        // STN indices are 1-based; apply_labels pre-increments from 0 and
        // never matches a 0, so a 0 here would emit a dead label. Skip it
        // (matching the `n > 0` guard in parse_menu_base_text).
        let Some(stream_num) = number.parse().ok().filter(|&n: &u16| n > 0) else {
            continue;
        };
        let Some(&(_, stream_type, purpose, qualifier)) =
            STREAM_TYPES.iter().find(|(name, ..)| name == kind)
        else {
            // Any other kind of row describes no stream a label could go to.
            if kind.starts_with("audio_") || kind.starts_with("subtitle_") {
                unknown.get_or_insert((*kind, 0)).1 += 1;
            }
            continue;
        };
        let mut label = StreamLabel {
            purpose,
            qualifier,
            ..StreamLabel::slot(stream_type, stream_num, *language)
        };
        match rest.first().copied().unwrap_or_default() {
            "" => {}
            // Purpose variants
            "eda" => label.purpose = LabelPurpose::Descriptive,
            // Dialect variants — pass through raw code from disc
            code @ ("csp" | "cs" | "lsp" | "ls" | "cf" | "pf" | "bp" | "pp") => {
                label.variant = code.to_string();
            }
            // Everything else: defer to vocab::codec as the single source of
            // codec-name truth — a known token gets its canonical name,
            // otherwise it's stored as-is.
            code => label.codec_hint = vocab::codec(code).to_string(),
        }
        labels.push(label);
    }

    if let Some((first, rows)) = unknown {
        tracing::warn!(
            rows,
            first = ?super::cut_label(first),
            "ctrm: stream types this parser does not know; those streams get no label from this file"
        );
    }

    labels
}

// ── menu_base.prop parser ──────────────────────────────────────────────────

// `text` with its `\uXXXX` escapes decoded, as in a Java `.properties` value. Anything that is
// not a whole escape, or follows another backslash, is kept as written.
fn decode_unicode_escapes(text: &str) -> String {
    let unit = |s: &str| {
        let hex = s.strip_prefix("\\u")?.get(..4)?;
        let digits = hex.bytes().all(|b| b.is_ascii_hexdigit());
        digits.then(|| u16::from_str_radix(hex, 16).ok()).flatten()
    };
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(at) = rest.find("\\u") {
        out.push_str(&rest[..at]);
        rest = &rest[at..];
        let decoded = unit(rest)
            .filter(|_| !out.ends_with('\\'))
            .and_then(|first| {
                // A character past U+FFFF is written as two escapes.
                let units = std::iter::once(first).chain(unit(&rest[6..]));
                char::decode_utf16(units).next()?.ok()
            });
        match decoded {
            Some(c) => {
                out.push(c);
                rest = &rest[6 * c.len_utf16()..];
            }
            None => {
                out.push_str("\\u");
                rest = &rest[2..];
            }
        }
    }
    out.push_str(rest);
    out
}

// Parses menu_base.prop body into labels: no I/O, so tests exercise real parsing logic.
// Returns labels sorted by (type, number).
fn parse_menu_base_text(text: &str) -> Vec<StreamLabel> {
    // Parse key=value, group by prefix
    // BTreeMap: deterministic prefix order so equal (type, number) ties sort stably.
    let mut entries: BTreeMap<String, HashMap<String, String>> = BTreeMap::new();

    for line in text.lines() {
        let line = line.trim();
        if line.is_empty() || line.starts_with(['#', '!']) {
            continue;
        }
        let Some((full_key, value)) = line.split_once('=') else {
            continue;
        };
        let Some((prefix, key)) = full_key.trim().rsplit_once('.') else {
            continue;
        };
        if !entries.contains_key(prefix) && entries.len() >= MAX_CTRM_LABELS {
            continue;
        }
        let props = entries.entry(prefix.to_string()).or_default();
        if props.len() < MAX_PROPS_PER_PREFIX || props.contains_key(key) {
            props.insert(key.to_string(), value.trim_start().to_string());
        }
    }

    let mut labels = Vec::new();

    for (prefix, props) in &entries {
        // Audio by its class or its `audio_` prefix; the stream number is checked below.
        // When an entry trips both (e.g. an `audio_` prefix with a class containing
        // "SubtitleButton"), audio wins the type.
        let class = props.get("class").map_or("", String::as_str);
        let stream_type = if class.contains("AudioButton") || prefix.starts_with("audio_") {
            StreamLabelType::Audio
        } else if class.contains("SubtitleButton") || prefix.starts_with("subtitle_") {
            StreamLabelType::Subtitle
        } else {
            continue;
        };
        // An entry may name both streams of a menu choice: only its own type's number is its
        // slot; the other type's language still tells its language.
        let (nums, langs) = match stream_type {
            StreamLabelType::Audio => (
                ["streamNumber", "audioStream"],
                ["audioLanguage", "subtitleLanguage"],
            ),
            StreamLabelType::Subtitle => (
                ["streamNumber", "subtitleStream"],
                ["subtitleLanguage", "audioLanguage"],
            ),
        };
        let stream_num_str = nums.iter().find_map(|k| props.get(*k));

        let stream_num: u16 = match stream_num_str.and_then(|s| s.parse().ok()) {
            Some(n) if n > 0 => n,
            _ => continue,
        };

        let name = decode_unicode_escapes(props.get("name").map_or("", String::as_str));

        // Ask vocab first (word-boundary matched, avoiding the "Commenter"
        // false positive of the old `name.contains("comment")`), then fall
        // back to the structural prefix check (`audio_commentary.foo`-style).
        let purpose = match vocab::purpose(&name) {
            LabelPurpose::Normal if prefix_is_commentary(prefix) => LabelPurpose::Commentary,
            p => p,
        };

        // Qualifier (SDH/Forced) is a subtitle-only concept. Gate on the
        // resolved type: an entry that resolved to Audio never carries one.
        let qualifier = if stream_type == StreamLabelType::Subtitle {
            vocab::qualifier(&name)
        } else {
            LabelQualifier::None
        };

        // Try to extract language from audioLanguage/subtitleLanguage prop
        let language = langs
            .iter()
            .find_map(|k| props.get(*k))
            .map_or("", String::as_str);

        labels.push(StreamLabel {
            name: super::label_text(&name),
            purpose,
            qualifier,
            ..StreamLabel::slot(stream_type, stream_num, language)
        });
    }

    labels.sort_by_key(|l| (l.stream_type as u8, l.stream_number));
    labels
}

#[cfg(test)]
#[path = "ctrm_tests.rs"]
mod tests;
