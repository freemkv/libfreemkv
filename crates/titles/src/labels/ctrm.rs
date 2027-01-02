//! Warner CTRM: `language_streams.txt` states the type of each stream, `menu_base.prop` the
//! stream number and name of each menu button. A disc may have one or both.

use super::{LabelPurpose, LabelQualifier, ParseResult, StreamLabel, StreamLabelType, vocab};
use std::collections::{BTreeMap, HashMap, HashSet};
use udf::{SectorRead, UdfFs};

// The files are untrusted: most labels of `language_streams.txt` and most prefixes of
// `menu_base.prop`, and most properties kept per prefix.
const MAX_CTRM_LABELS: usize = 4096;
const MAX_PROPS_PER_PREFIX: usize = 64;
// Menu entries kept per slot: a real slot has one per language.
const MAX_ENTRIES_PER_SLOT: usize = 64;

pub fn detect(_reader: &mut dyn SectorRead, udf: &UdfFs) -> bool {
    super::jar_file_exists(udf, "menu_base.prop")
        || super::jar_file_exists(udf, "language_streams.txt")
}

pub fn parse(reader: &mut dyn SectorRead, udf: &UdfFs) -> Option<ParseResult> {
    // A file the disc ships that gave nothing leaves the other one's labels incomplete.
    let mut lost = false;
    let mut labels_of = |file: &str, parse: fn(&str) -> Vec<StreamLabel>| {
        let labels = super::read_jar_file(reader, udf, file)
            .map(|data| parse(&super::manifest_text(data, file)))
            .unwrap_or_default();
        if labels.is_empty() && super::jar_file_exists(udf, file) {
            tracing::warn!(
                file,
                "ctrm: this label manifest gave no labels; the other one is used alone"
            );
            lost = true;
        }
        labels
    };
    let streams = labels_of("language_streams.txt", parse_language_streams_text);
    let buttons = labels_of("menu_base.prop", parse_menu_base_text);
    let labels = if streams.is_empty() {
        buttons
    } else {
        merge(streams, buttons)
    };
    if labels.is_empty() {
        return None;
    }
    Some(if lost {
        ParseResult::medium(labels)
    } else {
        ParseResult::high(labels)
    })
}

// `streams` of language_streams.txt with the button names of menu_base.prop, and what only a
// name says (SDH, a descriptive service or score track); then the buttons of any other stream.
fn merge(mut streams: Vec<StreamLabel>, buttons: Vec<StreamLabel>) -> Vec<StreamLabel> {
    let slot = |l: &StreamLabel| (l.stream_type, l.stream_number);
    let mut by_slot: HashMap<(StreamLabelType, u16), Vec<&StreamLabel>> = HashMap::new();
    for button in &buttons {
        let at = by_slot.entry(slot(button)).or_default();
        if at.len() < MAX_ENTRIES_PER_SLOT {
            at.push(button);
        }
    }
    for label in &mut streams {
        // The first button of the slot, unless it states another language: then only one that
        // states this language will do.
        let button = by_slot.get(&slot(label)).and_then(|at| {
            let first = at.first()?;
            if super::languages_compatible(&label.language, &first.language) {
                return Some(first);
            }
            at.iter()
                .find(|b| super::languages_agree(&label.language, &b.language))
        });
        let Some(button) = button else {
            continue;
        };
        if label.name.is_empty() {
            label.name = button.name.clone();
        }
        // language_streams.txt states forced and commentary itself; it has no other qualifier
        // and no score.
        if button.qualifier != LabelQualifier::Forced && label.qualifier == LabelQualifier::None {
            label.qualifier = button.qualifier;
        }
        if matches!(
            button.purpose,
            LabelPurpose::Descriptive | LabelPurpose::Score
        ) && label.purpose == LabelPurpose::Normal
        {
            label.purpose = button.purpose;
        }
    }
    let mut seen: HashSet<(StreamLabelType, u16)> = streams.iter().map(slot).collect();
    streams.extend(buttons.into_iter().filter(|b| seen.insert(slot(b))));
    streams
}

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

// A stream number as written; slots start at 1, so 0 is none.
fn stream_number(s: &str) -> Option<u16> {
    s.parse::<u16>().ok().filter(|&n| n > 0)
}

// Rows of `id,type,stream number,language,variant or codec`.
fn parse_language_streams_text(text: &str) -> Vec<StreamLabel> {
    let mut labels = Vec::new();
    // Rows of an audio or subtitle type not known here: the first such type, and how many.
    let mut unknown: Option<(&str, usize)> = None;

    for line in text.lines() {
        if labels.len() >= MAX_CTRM_LABELS {
            break;
        }
        let line = line.trim();
        if line.starts_with('#') {
            continue;
        }
        let parts: Vec<&str> = line.splitn(6, ',').map(str::trim).collect();
        let [_, kind, number, language, rest @ ..] = &parts[..] else {
            continue;
        };
        let Some(stream_number) = stream_number(number) else {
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
            ..StreamLabel::slot(stream_type, stream_number, *language)
        };
        match rest.first().copied().unwrap_or_default() {
            "" => {}
            "eda" => label.purpose = LabelPurpose::Descriptive,
            // A region.
            code @ ("csp" | "cs" | "lsp" | "ls" | "cf" | "pf" | "bp" | "pp") => {
                label.variant = code.to_string();
            }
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

// Rows of `prefix.key=value`, one prefix per button. The labels are sorted by type and number.
fn parse_menu_base_text(text: &str) -> Vec<StreamLabel> {
    // In prefix order, so that two buttons of one slot always come in the same order.
    let mut buttons: BTreeMap<&str, HashMap<&str, &str>> = BTreeMap::new();
    for line in text.lines() {
        let line = line.trim();
        if line.starts_with(['#', '!']) {
            continue;
        }
        let Some((full_key, value)) = line.split_once('=') else {
            continue;
        };
        let Some((prefix, key)) = full_key.trim().rsplit_once('.') else {
            continue;
        };
        if !buttons.contains_key(prefix) && buttons.len() >= MAX_CTRM_LABELS {
            continue;
        }
        let props = buttons.entry(prefix).or_default();
        if props.len() < MAX_PROPS_PER_PREFIX || props.contains_key(key) {
            props.insert(key, value.trim_start());
        }
    }

    let mut labels: Vec<StreamLabel> = buttons
        .iter()
        .filter_map(|(prefix, props)| button_label(prefix, props))
        .collect();
    labels.sort_by_key(|l| (l.stream_type as u8, l.stream_number));
    labels
}

// The label of one menu button, if it selects a stream.
fn button_label(prefix: &str, props: &HashMap<&str, &str>) -> Option<StreamLabel> {
    let first = |keys: [&str; 2]| keys.iter().find_map(|k| props.get(*k)).copied();
    let class = props.get("class").copied().unwrap_or_default();
    // A button may name both streams of a menu choice: only its own type's number is its slot;
    // the other type's language still tells its language.
    let (stream_type, number, language) =
        if class.contains("AudioButton") || prefix.starts_with("audio_") {
            (
                StreamLabelType::Audio,
                first(["streamNumber", "audioStream"]),
                first(["audioLanguage", "subtitleLanguage"]),
            )
        } else if class.contains("SubtitleButton") || prefix.starts_with("subtitle_") {
            (
                StreamLabelType::Subtitle,
                first(["streamNumber", "subtitleStream"]),
                first(["subtitleLanguage", "audioLanguage"]),
            )
        } else {
            return None;
        };
    let stream_number = stream_number(number?)?;
    let name = decode_unicode_escapes(props.get("name").copied().unwrap_or_default());

    let mut label = StreamLabel::slot(stream_type, stream_number, language.unwrap_or_default());
    label.purpose = vocab::purpose(&name);
    // A whole segment of the prefix, as in `audio_commentary_1`: not `common` or `community`.
    let is_commentary =
        |s: &str| s.eq_ignore_ascii_case("commentary") || s.eq_ignore_ascii_case("comm");
    if label.purpose == LabelPurpose::Normal && prefix.split('_').any(is_commentary) {
        label.purpose = LabelPurpose::Commentary;
    }
    // Only a subtitle track is SDH or forced.
    if stream_type == StreamLabelType::Subtitle {
        label.qualifier = vocab::qualifier(&name);
    }
    label.name = super::label_text(&name);
    Some(label)
}

#[cfg(test)]
#[path = "ctrm_tests.rs"]
mod tests;
