//! dbp: discs with `com/dbp/` classes in a top-level jar, seen on UHD.
//!
//! The stream labels are string constants of those classes. What stands before `TextField`
//! varies and says nothing; `Subtitle0` is the button that turns subtitles off.
//!
//! ```text
//! LTextField,Audio1,English Dolby Atmos,Fontstrip_Composite,...
//! RTextField,Audio2,English Descriptive Audio,Fontstrip_Composite,...
//! HTextField,Subtitle1,English SDH,Fontstrip_Composite,...
//! ATextField,Subtitle0,None,Fontstrip_Composite,...
//! ```

use super::class_reader::CpInfo;
use super::{ParseResult, StreamLabel, StreamLabelType, jar, vocab};
use std::collections::BTreeMap;
use udf::{SectorRead, UdfFs};

pub fn detect(reader: &mut dyn SectorRead, udf: &UdfFs) -> bool {
    jar::any_jar_has_prefix(reader, udf, jar::DBP_PREFIX)
}

/// The labels of the first dbp jar that has any.
pub fn parse(reader: &mut dyn SectorRead, udf: &UdfFs) -> Option<ParseResult> {
    // One inflate budget for every jar.
    let mut budget = jar::PARSE_INFLATE_BUDGET;
    // A jar, or a class in one, could not be read: it may have held labels.
    let mut lost = false;
    let found = jar::for_each_jar_with(
        reader,
        udf,
        jar::DBP_PREFIX,
        &|_| false,
        |_entry_name, archive| {
            let Some(archive) = archive else {
                lost = true;
                return None;
            };
            if !jar::has_path_prefix(archive, jar::DBP_PREFIX) {
                return None;
            }
            let labels = scan_jar(archive, &mut budget, &mut lost);
            if labels.is_empty() {
                return None;
            }
            if lost || budget == 0 {
                tracing::warn!("dbp: not every jar and class was read; labels may be incomplete");
                return Some(ParseResult::medium(labels));
            }
            Some(ParseResult::high(labels))
        },
    );
    if found.is_none() && (lost || budget == 0) {
        tracing::warn!("dbp: not every jar and class was read, and no label was found");
    }
    found
}

fn scan_jar<Z: std::io::Read + std::io::Seek>(
    archive: &mut zip::ZipArchive<Z>,
    budget: &mut u64,
    lost: &mut bool,
) -> Vec<StreamLabel> {
    let mut fields = TextFields::default();
    let _: Option<()> = jar::try_each_class_checked(archive, budget, |_class_name, class| {
        let Some(class) = class else {
            *lost = true;
            return None;
        };
        for (_idx, cp) in class.constant_pool.iter() {
            if let CpInfo::Utf8(s) = cp {
                fields.collect(s);
            }
        }
        None
    });

    let of_type = |fields: BTreeMap<u16, String>, stream_type: StreamLabelType| {
        fields
            .into_iter()
            .map(move |(slot, text)| make_label(slot, text, stream_type))
    };
    of_type(fields.audio, StreamLabelType::Audio)
        .chain(of_type(fields.subtitle, StreamLabelType::Subtitle))
        .collect()
}

// Most bytes kept of one label: a string constant can have 65,535.
const MAX_LABEL_BYTES: usize = 256;

// Most slots kept per type, of the 65,535 a disc can name.
const MAX_LABELS_PER_TYPE: usize = 512;

// The label texts by slot. Several classes can hold one field; the last one counts.
#[derive(Default)]
struct TextFields {
    audio: BTreeMap<u16, String>,
    subtitle: BTreeMap<u16, String>,
}

impl TextFields {
    // Takes the field of the string constant `s`, if it is one of a stream.
    fn collect(&mut self, s: &str) {
        let Some((_, field)) = s.split_once("TextField,") else {
            return;
        };
        let mut parts = field.splitn(3, ',').map(str::trim);
        let (kind, label) = (parts.next(), parts.next());
        let (kind, label) = (kind.unwrap_or_default(), label.unwrap_or_default());
        let (fields, slot) = if let Some(slot) = kind.strip_prefix("Audio") {
            (&mut self.audio, slot)
        } else if let Some(slot) = kind.strip_prefix("Subtitle") {
            (&mut self.subtitle, slot)
        } else {
            return;
        };
        if let Ok(slot @ 1..) = slot.parse::<u16>()
            && !label.is_empty()
            && label.len() <= MAX_LABEL_BYTES
            && (fields.len() < MAX_LABELS_PER_TYPE || fields.contains_key(&slot))
        {
            fields.insert(slot, label.to_string());
        }
    }
}

fn make_label(slot: u16, text: String, stream_type: StreamLabelType) -> StreamLabel {
    let (language, variant) = vocab::lang(&text).map_or(("", ""), |l| (l.code, l.variant));
    // A track with a variant does not show its name, which has the object audio.
    let codec_hint = if variant.is_empty() {
        ""
    } else {
        vocab::object_audio(&text)
    };
    StreamLabel {
        variant: variant.to_string(),
        codec_hint: codec_hint.to_string(),
        qualifier: vocab::qualifier(&text),
        purpose: vocab::purpose(&text),
        name: text,
        ..StreamLabel::slot(stream_type, slot, language)
    }
}

#[cfg(test)]
#[path = "dbp_tests.rs"]
mod tests;
