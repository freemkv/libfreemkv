//! Pixelogic: `bluray_project.bin`, a binary file with the streams of each playlist section as
//! token strings in STN order, `{lang}_{codec?}_{purpose?}_{region?}_`.

use super::{LabelPurpose, LabelQualifier, ParseResult, StreamLabel, StreamLabelType, text, vocab};
use udf::{SectorRead, UdfFs};

// Most streams of one type in a section: a crafted list must not overflow a slot number.
const MAX_STREAMS_PER_TYPE: u16 = 512;
// Most different video slots one section may list before the walk gives up on it.
const MAX_VIDEO_SLOTS: usize = 33;
const REGIONS: &[&str] = &[
    "US", "UK", "CF", "PF", "CS", "LS", "BP", "PP", "SM", "TM", "CAN", "DUM", "FLE",
];
// Most unknown components named in the report, and the characters kept of each.
const MAX_REPORTED_UNKNOWN: usize = 16;
const MAX_UNKNOWN_LEN: usize = 32;

// The token components one parse did not know, for a single report at its end.
#[derive(Debug, Default)]
struct UnknownParts {
    // At most MAX_REPORTED_UNKNOWN.
    seen: std::collections::BTreeSet<String>,
    // Every occurrence, those not in `seen` too.
    total: usize,
    // A component was left out of `seen`.
    truncated: bool,
}

impl UnknownParts {
    fn record(&mut self, part: &str) {
        self.total = self.total.saturating_add(1);
        let name: String = part.chars().take(MAX_UNKNOWN_LEN).collect();
        if self.seen.len() < MAX_REPORTED_UNKNOWN {
            self.seen.insert(name);
        } else if !self.seen.contains(&name) {
            self.truncated = true;
        }
    }

    fn is_empty(&self) -> bool {
        self.total == 0
    }

    fn report(&self) {
        if self.is_empty() {
            return;
        }
        let names: Vec<&String> = self.seen.iter().collect();
        tracing::warn!(
            components = ?names,
            distinct = self.seen.len(),
            occurrences = self.total,
            truncated = self.truncated,
            "pixelogic: uncatalogued token components in this disc's label blob; \
             any editorial meaning they carry (forced / SDH / commentary / dub) \
             was NOT applied to the affected streams"
        );
    }
}

pub fn detect(_reader: &mut dyn SectorRead, udf: &UdfFs) -> bool {
    super::jar_file_exists(udf, "bluray_project.bin")
}

pub fn parse(reader: &mut dyn SectorRead, udf: &UdfFs) -> Option<ParseResult> {
    let data = super::read_jar_file(reader, udf, "bluray_project.bin")?;
    let start = feature_start(&data)?;
    // The shortest token is a language and its underscore.
    let strings = text::extract_ascii_strings(&data[start..], 4);

    let mut unknown = UnknownParts::default();
    // The first string is the tag that opens the section.
    let labels = section_labels(strings.iter().skip(1).copied(), &mut unknown);
    unknown.report();

    if labels.is_empty() {
        return None;
    }
    Some(if unknown.is_empty() {
        ParseResult::high(labels)
    } else {
        ParseResult::medium(labels)
    })
}

// Where the feature section starts: at the first printable run that begins with `FPL_`, the
// playlist with its full stream list, else with `SEG_MainFeature`, a menu segment that can
// carry stray tokens.
fn feature_start(data: &[u8]) -> Option<usize> {
    ["FPL_", "SEG_MainFeature"].into_iter().find_map(|tag| {
        memchr::memmem::find_iter(data, tag)
            .find(|&at| at == 0 || !text::PRINTABLE.contains(&data[at - 1]))
    })
}

// The labels of the section that `strings` continues, each with its STN slot.
fn section_labels<'a>(
    strings: impl Iterator<Item = &'a str>,
    unknown: &mut UnknownParts,
) -> Vec<StreamLabel> {
    let mut labels = Vec::new();
    // STN slots taken per type (audio, subtitle).
    let mut taken = [0u16; 2];
    // The list a slot of unknown type belongs to: a section lists video, audio, then PG.
    let mut domain = StreamLabelType::Audio;
    let mut video_slots: Vec<&str> = Vec::new();

    for s in strings {
        if ["SEG_", "SF_", "FPL_"].iter().any(|tag| s.starts_with(tag)) {
            break;
        }
        // The next section need not be named. Every section opens with its video slots, so one
        // this section has listed before is the next one's.
        if s.starts_with("Video Stream") {
            if video_slots.contains(&s) || video_slots.len() >= MAX_VIDEO_SLOTS {
                break;
            }
            video_slots.push(s);
            continue;
        }
        if taken.iter().all(|&n| n >= MAX_STREAMS_PER_TYPE) {
            break;
        }

        // Each entry holds a slot, also one that gives no label: else the labels after it would
        // go to the wrong streams.
        if let Some(kind) = placeholder_kind(s) {
            domain = kind;
            take_slot(&mut taken, kind);
        } else if let Some(label) = parse_token(s, unknown) {
            domain = label.stream_type;
            if let Some(stream_number) = take_slot(&mut taken, domain) {
                labels.push(StreamLabel {
                    stream_number,
                    ..label
                });
            }
        } else if stream_token(s).is_some() {
            take_slot(&mut taken, domain);
        }
    }

    labels
}

// The next slot of `kind`'s stream list, or `None` once it holds MAX_STREAMS_PER_TYPE.
fn take_slot(taken: &mut [u16; 2], kind: StreamLabelType) -> Option<u16> {
    let n = &mut taken[kind as usize];
    if *n >= MAX_STREAMS_PER_TYPE {
        return None;
    }
    *n += 1;
    Some(*n)
}

// The list of a stream named only by its number, `Audio Stream N` or `PG Stream N`.
fn placeholder_kind(s: &str) -> Option<StreamLabelType> {
    if s.starts_with("Audio Stream") {
        Some(StreamLabelType::Audio)
    } else if s.starts_with("PG Stream") {
        Some(StreamLabelType::Subtitle)
    } else {
        None
    }
}

// A stream token `{lang3}_{components}` split at its first `_`; the components may be empty.
fn stream_token(s: &str) -> Option<(&str, &str)> {
    let (lang, rest) = s.trim().split_once('_')?;
    (lang.len() == 3 && lang.bytes().all(|b| b.is_ascii_lowercase())).then_some((lang, rest))
}

// The label of a token, its slot not set; `None` when nothing tells audio from subtitle.
fn parse_token(s: &str, unknown: &mut UnknownParts) -> Option<StreamLabel> {
    let (lang, rest) = stream_token(s)?;
    let mut label = StreamLabel::slot(StreamLabelType::Audio, super::NO_STN_SLOT, lang);
    let (mut is_audio, mut is_subtitle) = (false, false);

    for part in rest.split('_').filter(|part| !part.is_empty()) {
        // Written in upper case by rule, not on every disc.
        let part = part.to_ascii_uppercase();
        match part.as_str() {
            "MLP" | "AC3" | "DTS" | "DDL" | "WAV" | "AC" => {
                label.codec_hint = vocab::codec(&part).to_string();
                is_audio = true;
            }
            "ADES" => {
                label.purpose = LabelPurpose::Descriptive;
                is_audio = true;
            }
            "ACOM" => {
                label.purpose = LabelPurpose::Commentary;
                is_audio = true;
            }
            "ADLG" | "ATRI" => is_audio = true,
            "SDH" => {
                label.qualifier = LabelQualifier::Sdh;
                is_subtitle = true;
            }
            "SCOM" => {
                label.purpose = LabelPurpose::Commentary;
                is_subtitle = true;
            }
            // `DUB` is the forced narrative that goes with a dubbed audio track.
            "FOR" | "DUB" => {
                label.qualifier = LabelQualifier::Forced;
                is_subtitle = true;
            }
            "SDLG" | "STRI" | "TXT" => is_subtitle = true,
            other if other.starts_with("PGSTREAM") => is_subtitle = true,
            region if REGIONS.contains(&region) => label.variant = part,
            _ => {
                tracing::debug!(?part, "pixelogic: unrecognized token component, skipping");
                unknown.record(&part);
            }
        }
    }

    // A codec is the stronger sign: `eng_MLP_SDH_` is audio.
    if is_subtitle && label.codec_hint.is_empty() {
        label.stream_type = StreamLabelType::Subtitle;
    }
    (is_audio || is_subtitle).then_some(label)
}

#[cfg(test)]
#[path = "pixelogic_tests.rs"]
mod tests;
