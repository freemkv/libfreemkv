//! Criterion Collection — `streamproperties.xml` + `playbackconfig.xml`
//!
//! Clean structured XML with Content/Qualifier per stream and
//! stream number mapping via playbackconfig.
//!
//! When `playbackconfig.xml` is absent or maps only some streams,
//! unmapped streams get 1-based-per-type stream numbers synthesized in
//! `streamproperties.xml` order, skipping any number already claimed by
//! the map so synthesized and mapped numbers never collide. See
//! [`assign_stream_numbers`].
//!
//! A file that is there but cannot be read, that a damaged folder list may hide, or whose
//! entries map no stream of a type, is a lost map for that type: only its labels the language
//! check can verify are kept, at Medium.

use super::{LabelPurpose, LabelQualifier, ParseResult, StreamLabel, StreamLabelType, xml};
use crate::sector::SectorSource;
use crate::udf::UdfFs;
use std::collections::{HashMap, HashSet};

// Info id -> stream number, one map per stream type (indexed by `type_tag`): the two lists
// number their ids separately.
type NumberMap = [HashMap<String, u16>; 2];

/// Cheap signature check: a Criterion disc ships `streamproperties.xml`
/// inside a `/BDMV/JAR/*` archive.
pub fn detect(_reader: &mut dyn SectorSource, udf: &UdfFs) -> bool {
    super::jar_file_exists(udf, "streamproperties.xml")
}

/// Parse `streamproperties.xml` (+ optional `playbackconfig.xml`) into
/// per-stream labels. Returns `None` if `streamproperties.xml` is
/// absent/unparseable or yields no streams. Stream numbering follows
/// the contract documented at module level (see
/// [`assign_stream_numbers`]).
pub fn parse(reader: &mut dyn SectorSource, udf: &UdfFs) -> Option<ParseResult> {
    let sp_data = super::read_jar_file(reader, udf, "streamproperties.xml")?;
    let sp_text = String::from_utf8_lossy(&sp_data);

    let stream_infos = parse_stream_infos(&sp_text);
    if stream_infos.is_empty() {
        return None;
    }

    // Stream number mapping from playbackconfig.xml
    let mut stream_map = NumberMap::default();
    // Per type (audio, subtitle): its numbers are lost, so file order is a guess.
    let lost = match super::read_jar_file(reader, udf, "playbackconfig.xml") {
        Some(pc_data) => {
            let pc = String::from_utf8_lossy(&pc_data);
            parse_playback_config(&pc, &mut stream_map);
            lost_maps(&pc, &stream_infos, &stream_map)
        }
        None => {
            // A cut list of its folder may hide the file.
            let hidden = super::jar_files(udf, "streamproperties.xml")
                .any(|(dir, _)| udf.cut_short(dir).is_some());
            [hidden || super::jar_file_exists(udf, "playbackconfig.xml"); 2]
        }
    };
    if lost[0] || lost[1] {
        tracing::warn!(
            audio = lost[0],
            subtitle = lost[1],
            "criterion: playbackconfig.xml cannot be read, may be hidden by a damaged folder list, or maps no stream; streams numbered in file order"
        );
    }

    let stream_nums = assign_stream_numbers(&stream_infos, &stream_map)?;

    let mut labels = Vec::new();
    for (info, &stream_num) in stream_infos.iter().zip(stream_nums.iter()) {
        if stream_num == super::NO_STN_SLOT {
            continue; // dropped: contradictory stream-number map
        }
        labels.push(StreamLabel {
            stream_id: None,
            stream_number: stream_num,
            stream_type: info.stream_type,
            language: info.language.clone(),
            name: String::new(),
            purpose: info.purpose,
            qualifier: info.qualifier,
            codec_hint: String::new(),
            variant: info.variant.clone(),
        });
    }

    // Numbers are guesses now: the language check can catch a swap only between languages, and
    // only when every stream of the type states one.
    if lost[0] || lost[1] {
        let key = |l: &StreamLabel| {
            let code = super::stated(&l.language);
            let code = super::iso639_b_to_t(code).unwrap_or(code);
            let code = super::general_language(code).unwrap_or(code);
            (l.stream_type, code.to_ascii_lowercase())
        };
        let mut seen: HashMap<(StreamLabelType, String), usize> = HashMap::new();
        for l in &labels {
            *seen.entry(key(l)).or_default() += 1;
        }
        labels.retain(|l| {
            !lost[usize::from(super::type_tag(l.stream_type))]
                || (!seen.contains_key(&(l.stream_type, String::new()))
                    && seen.get(&key(l)) == Some(&1))
        });
    }

    if labels.is_empty() {
        return None;
    }
    // High: streamproperties.xml is fully structured. Medium: its number map was lost.
    Some(if lost[0] || lost[1] {
        ParseResult::medium(labels)
    } else {
        ParseResult::high(labels)
    })
}

// Which types have streams but lost their numbers: the map names none of them, and the file
// lists the type or maps nothing at all. A type it just does not list is numbered in file order.
fn lost_maps(pc: &str, infos: &[StreamInfo], map: &NumberMap) -> [bool; 2] {
    let (mut listed, mut mapped) = ([false; 2], [false; 2]);
    for info in infos {
        let t = usize::from(super::type_tag(info.stream_type));
        listed[t] = true;
        mapped[t] |= map[t].contains_key(&info.id);
    }
    let pc = super::AsciiFolded(pc);
    // An element of that name, with or without a namespace prefix.
    let named = [
        pc.contains("<audiostreams") || pc.contains(":audiostreams"),
        pc.contains("<subtitlesstreams") || pc.contains(":subtitlesstreams"),
    ];
    [0, 1].map(|t: usize| listed[t] && !mapped[t] && (named[t] || !(mapped[0] || mapped[1])))
}

// Assign a 1-based stream number per StreamInfo. Map-assigned numbers win; unmapped streams get
// the next free per-type number, skipping map claims so the two domains never collide. None if the
// u16 space runs out, which the cap in `parse_stream_infos` keeps out of reach.
fn assign_stream_numbers(infos: &[StreamInfo], stream_map: &NumberMap) -> Option<Vec<u16>> {
    /// One past the last assignable stream number, as a `u32` so the
    /// counters can step off the end of the `u16` domain without wrapping.
    const NUMBER_SPACE_END: u32 = u16::MAX as u32 + 1;

    // Numbers already claimed by the map, per type. A map value of 0 is NOT a
    // claim (apply_labels binds 1-based numbers, so 0 is unmatchable); treat it
    // as unmapped so the stream gets a real number instead of colliding with 1.
    let mut taken_audio: HashSet<u16> = HashSet::new();
    let mut taken_sub: HashSet<u16> = HashSet::new();
    for info in infos {
        if let Some(&n) = stream_map[usize::from(super::type_tag(info.stream_type))].get(&info.id) {
            if n == 0 {
                continue;
            }
            match info.stream_type {
                StreamLabelType::Audio => taken_audio.insert(n),
                StreamLabelType::Subtitle => taken_sub.insert(n),
            };
        }
    }

    let mut audio_idx: u32 = 1;
    let mut sub_idx: u32 = 1;
    // Numbers already EMITTED per type. A duplicate map claim yields NO_STN_SLOT (dropped).
    let mut used_audio: HashSet<u16> = HashSet::new();
    let mut used_sub: HashSet<u16> = HashSet::new();
    let mut out = Vec::with_capacity(infos.len());
    for info in infos {
        let (idx, taken, used) = match info.stream_type {
            StreamLabelType::Audio => (&mut audio_idx, &taken_audio, &mut used_audio),
            StreamLabelType::Subtitle => (&mut sub_idx, &taken_sub, &mut used_sub),
        };
        // A map value of 0 is unmatchable (apply_labels is 1-based); treat it as
        // unmapped. A mapped number already claimed by an earlier stream of the
        // same type is contradictory and is dropped (NO_STN_SLOT).
        let mapped = stream_map[usize::from(super::type_tag(info.stream_type))]
            .get(&info.id)
            .copied()
            .filter(|&n| n != 0);
        let n = match mapped {
            Some(n) if !used.contains(&n) => n,
            // Contradictory map (a second stream claims a used number): drop it.
            Some(_) => {
                out.push(super::NO_STN_SLOT);
                continue;
            }
            None => {
                // Advance past any number already claimed via the map or already emitted.
                while *idx < NUMBER_SPACE_END
                    && (taken.contains(&(*idx as u16)) || used.contains(&(*idx as u16)))
                {
                    *idx += 1;
                }
                if *idx >= NUMBER_SPACE_END {
                    // Backstop: a number past the space would wrap to 0 or repeat another stream's.
                    tracing::warn!(
                        streams = infos.len(),
                        "criterion: 1-based u16 stream-number space exhausted; \
                         refusing to synthesize a colliding stream number"
                    );
                    return None;
                }
                let n = *idx as u16;
                *idx += 1;
                n
            }
        };
        used.insert(n);
        out.push(n);
    }
    Some(out)
}

struct StreamInfo {
    id: String,
    stream_type: StreamLabelType,
    language: String,
    variant: String,
    purpose: LabelPurpose,
    qualifier: LabelQualifier,
}

// Cap on stream infos, and on number-map entries, kept per type: far above any real disc.
const MAX_INFOS_PER_TYPE: usize = 4096;

fn parse_stream_infos(text: &str) -> Vec<StreamInfo> {
    let mut infos = Vec::new();

    for (tag_name, stream_type) in [
        ("AudioStreamInfos", StreamLabelType::Audio),
        ("SubtitleStreamInfos", StreamLabelType::Subtitle),
    ] {
        let mut from = 0;
        let mut kept = 0usize;
        while let Some((start, end)) = xml::find_element(text, tag_name, from) {
            if kept >= MAX_INFOS_PER_TYPE {
                tracing::warn!(
                    tag = tag_name,
                    "criterion: too many stream infos; the rest are not read"
                );
                break;
            }
            kept += 1;
            let block = &text[start..end];
            let id = xml::text(block, "ID").unwrap_or_default();
            let lang_id = xml::text(block, "LangInfoID").unwrap_or_default();
            let content = xml::text(block, "Content").unwrap_or_default();
            let qualifier_str = xml::text(block, "Qualifier").unwrap_or_default();

            let (language, variant) = if lang_id.contains('_') {
                let parts: Vec<&str> = lang_id.splitn(2, '_').collect();
                (parts[0].to_lowercase(), parts[1].to_string())
            } else {
                (lang_id.to_lowercase(), String::new())
            };

            let purpose = if content.eq_ignore_ascii_case("COMMENTARY") {
                LabelPurpose::Commentary
            } else {
                LabelPurpose::Normal
            };

            let qualifier = match qualifier_str.to_ascii_uppercase().as_str() {
                "SDH" => LabelQualifier::Sdh,
                "DS" => LabelQualifier::DescriptiveService,
                _ => LabelQualifier::None,
            };

            infos.push(StreamInfo {
                id,
                stream_type,
                language,
                variant,
                purpose,
                qualifier,
            });
            from = end;
        }
    }
    infos
}

fn parse_playback_config(text: &str, map: &mut NumberMap) {
    for (tag_name, map) in ["AudioStreams", "SubtitlesStreams"]
        .into_iter()
        .zip(map.iter_mut())
    {
        let mut from = 0;
        while let Some((start, end)) = xml::find_element(text, tag_name, from) {
            let block = &text[start..end];
            if let (Some(stream_id_str), Some(info_id)) = (
                xml::text(block, "StreamID"),
                xml::text(block, "StreamInfo_ID"),
            ) && let Ok(stream_num) = stream_id_str.parse::<u16>()
            {
                // Stream numbers are 1-based per the apply_labels
                // contract; a mapped 0 is unmatchable and silently
                // drops the label. Skip it rather than store it.
                if stream_num != 0 && (map.len() < MAX_INFOS_PER_TYPE || map.contains_key(&info_id))
                {
                    map.insert(info_id, stream_num);
                }
            }
            from = end;
        }
    }
}

#[cfg(test)]
#[path = "criterion_tests.rs"]
mod tests;
