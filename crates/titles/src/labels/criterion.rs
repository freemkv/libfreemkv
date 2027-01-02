//! Criterion Collection: `streamproperties.xml` describes each stream, `playbackconfig.xml`
//! maps it to its stream number.
//!
//! A stream the map does not name gets the next number of its type, in file order, that the map
//! gives to none. But a map that is there and cannot be read, that a damaged folder list may
//! hide, or that names no stream of a type, is a lost map for that type: only the labels the
//! language check can verify are kept, at Medium.

use super::{LabelPurpose, LabelQualifier, ParseResult, StreamLabel, StreamLabelType, xml};
use std::collections::{HashMap, HashSet};
use udf::{SectorRead, UdfFs};

// Info id -> stream number, per type (see `tag`): the two lists number their ids separately.
type NumberMap = [HashMap<String, u16>; 2];

// A stream of `streamproperties.xml`; its label has no number yet.
struct StreamInfo {
    id: String,
    label: StreamLabel,
}

pub fn detect(_reader: &mut dyn SectorRead, udf: &UdfFs) -> bool {
    super::jar_file_exists(udf, "streamproperties.xml")
}

pub fn parse(reader: &mut dyn SectorRead, udf: &UdfFs) -> Option<ParseResult> {
    let sp_data = super::read_jar_file(reader, udf, "streamproperties.xml")?;
    let infos = parse_stream_infos(&String::from_utf8_lossy(&sp_data));
    if infos.is_empty() {
        return None;
    }

    let mut map = NumberMap::default();
    // Per type: its numbers are lost, so file order is a guess.
    let lost = match super::read_jar_file(reader, udf, "playbackconfig.xml") {
        Some(pc_data) => {
            let pc = String::from_utf8_lossy(&pc_data);
            parse_playback_config(&pc, &mut map);
            lost_maps(&pc, &infos, &map)
        }
        None => {
            // A cut list of its folder may hide the file.
            let hidden = super::jar_files(udf, "streamproperties.xml")
                .any(|(dir, _)| udf.cut_short(dir).is_some());
            [hidden || super::jar_file_exists(udf, "playbackconfig.xml"); 2]
        }
    };
    let any_lost = lost != [false; 2];
    if any_lost {
        tracing::warn!(
            audio = lost[0],
            subtitle = lost[1],
            "criterion: playbackconfig.xml cannot be read, may be hidden by a damaged folder list, or maps no stream; streams numbered in file order"
        );
    }

    let numbers = assign_stream_numbers(&infos, &map);
    let mut labels: Vec<StreamLabel> = infos
        .into_iter()
        .zip(numbers)
        .filter(|&(_, n)| n != super::NO_STN_SLOT)
        .map(|(info, stream_number)| StreamLabel {
            stream_number,
            ..info.label
        })
        .collect();

    // These numbers are guesses: the language check can catch a swap only between languages, and
    // only when every stream of the type states one.
    if any_lost {
        let key = |l: &StreamLabel| {
            let code = super::stated(&l.language);
            let code = crate::language::iso639_b_to_t(code).unwrap_or(code);
            let code = crate::language::general_language(code).unwrap_or(code);
            (l.stream_type, code.to_ascii_lowercase())
        };
        let mut seen: HashMap<(StreamLabelType, String), usize> = HashMap::new();
        for l in &labels {
            *seen.entry(key(l)).or_default() += 1;
        }
        labels.retain(|l| {
            !lost[tag(l)]
                || (!seen.contains_key(&(l.stream_type, String::new()))
                    && seen.get(&key(l)) == Some(&1))
        });
    }

    if labels.is_empty() {
        return None;
    }
    Some(if any_lost {
        ParseResult::medium(labels)
    } else {
        ParseResult::high(labels)
    })
}

// The index of a label's type in a per-type pair.
fn tag(label: &StreamLabel) -> usize {
    label.stream_type as usize
}

// Which types have streams but lost their numbers: the map names none of them, and the file
// lists the type or maps nothing at all. A type it just does not list is numbered in file order.
fn lost_maps(pc: &str, infos: &[StreamInfo], map: &NumberMap) -> [bool; 2] {
    let (mut listed, mut mapped) = ([false; 2], [false; 2]);
    for info in infos {
        let t = tag(&info.label);
        listed[t] = true;
        mapped[t] |= map[t].contains_key(&info.id);
    }
    let has = |needle| super::contains_ci(pc, needle);
    // An element of that name, with or without a namespace prefix.
    let named = [
        has("<audiostreams") || has(":audiostreams"),
        has("<subtitlesstreams") || has(":subtitlesstreams"),
    ];
    [0, 1].map(|t: usize| listed[t] && !mapped[t] && (named[t] || !(mapped[0] || mapped[1])))
}

// The 1-based number of each stream: the map's, else the next of its type that the map gives to
// none. NO_STN_SLOT for a second stream of one number, and when a type has no number left.
fn assign_stream_numbers(infos: &[StreamInfo], map: &NumberMap) -> Vec<u16> {
    let mapped = |info: &StreamInfo| map[tag(&info.label)].get(&info.id).copied();
    // Per type: the numbers the map gives, and those of them already taken.
    let (mut claimed, mut used) = <([HashSet<u16>; 2], [HashSet<u16>; 2])>::default();
    for info in infos {
        claimed[tag(&info.label)].extend(mapped(info));
    }

    let mut free = [1..=u16::MAX, 1..=u16::MAX];
    let number = |info: &StreamInfo| {
        let t = tag(&info.label);
        match mapped(info) {
            Some(n) => used[t].insert(n).then_some(n),
            None => free[t].find(|n| !claimed[t].contains(n)),
        }
        .unwrap_or(super::NO_STN_SLOT)
    };
    infos.iter().map(number).collect()
}

// Cap on stream infos, and on number-map entries, kept per type: far above any real disc.
const MAX_INFOS_PER_TYPE: usize = 4096;

fn parse_stream_infos(text: &str) -> Vec<StreamInfo> {
    let mut infos = Vec::new();
    for (tag_name, stream_type) in [
        ("AudioStreamInfos", StreamLabelType::Audio),
        ("SubtitleStreamInfos", StreamLabelType::Subtitle),
    ] {
        for (kept, block) in xml::elements(text, tag_name).enumerate() {
            if kept >= MAX_INFOS_PER_TYPE {
                tracing::warn!(
                    tag = tag_name,
                    "criterion: too many stream infos; the rest are not read"
                );
                break;
            }
            let field = |name| xml::text(block, name).unwrap_or_default();
            // `POR_BP`: a language and its region.
            let lang_id = field("LangInfoID");
            let (language, variant) = lang_id.split_once('_').unwrap_or((lang_id.as_str(), ""));
            let mut label =
                StreamLabel::slot(stream_type, super::NO_STN_SLOT, language.to_lowercase());
            label.variant = variant.to_string();
            if field("Content").eq_ignore_ascii_case("COMMENTARY") {
                label.purpose = LabelPurpose::Commentary;
            }
            label.qualifier = match field("Qualifier").to_ascii_uppercase().as_str() {
                "SDH" => LabelQualifier::Sdh,
                "DS" => LabelQualifier::DescriptiveService,
                _ => LabelQualifier::None,
            };
            infos.push(StreamInfo {
                id: field("ID"),
                label,
            });
        }
    }
    infos
}

fn parse_playback_config(text: &str, map: &mut NumberMap) {
    for (tag_name, map) in ["AudioStreams", "SubtitlesStreams"]
        .into_iter()
        .zip(map.iter_mut())
    {
        for block in xml::elements(text, tag_name) {
            // 0 names no stream: numbers start at 1.
            if let Some(number) = xml::text(block, "StreamID")
                && let Some(info_id) = xml::text(block, "StreamInfo_ID")
                && let Ok(number) = number.parse::<u16>()
                && number != 0
                && (map.len() < MAX_INFOS_PER_TYPE || map.contains_key(&info_id))
            {
                map.insert(info_id, number);
            }
        }
    }
}

#[cfg(test)]
#[path = "criterion_tests.rs"]
mod tests;
