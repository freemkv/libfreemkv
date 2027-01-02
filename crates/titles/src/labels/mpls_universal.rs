//! Labels from the STN tables of the playlists, which every Blu-ray has: language and codec, never
//! an editorial fact. So they are always Low, and any parser of an authoring tool wins.

use super::{ParseResult, StreamLabel, StreamLabelType, vocab};
use crate::CodecKind;
use crate::language::iso639_b_to_t;
use crate::mpls::{PlaylistStreams, Playlists, StreamEntry, numbered};
use std::collections::HashSet;
use udf::{SectorRead, UdfFs};

// Most labels kept: a crafted disc can have tens of thousands of playlists, each naming clips
// of its own with a full STN table.
const MAX_MPLS_LABELS: usize = 4096;

pub fn detect(_reader: &mut dyn SectorRead, udf: &UdfFs) -> bool {
    super::dir_files(udf, "/BDMV/PLAYLIST", ".mpls")
        .next()
        .is_some()
}

/// One label for each audio and subtitle stream (clip and PID) the playlists list.
pub fn parse(
    reader: &mut dyn SectorRead,
    udf: &UdfFs,
    playlists: &Playlists,
) -> Option<ParseResult> {
    // One playlist at a time, so that many huge ones are never in memory together.
    let mut labels: Vec<StreamLabel> = Vec::new();
    let mut seen: HashSet<super::StreamId> = HashSet::new();
    let mut budget = super::ReadBudget::new();
    for entry in super::dir_files(udf, "/BDMV/PLAYLIST", ".mpls") {
        // The scan already tried most playlists: no second read of those.
        let read: PlaylistStreams;
        let playlist = match playlists.streams(&entry.name) {
            Some(kept) => kept,
            None if playlists.is_unread(&entry.name) => continue,
            None => {
                let Some(data) = budget.read(reader, udf, entry) else {
                    break;
                };
                let Ok(parsed) = data.and_then(|d| crate::mpls::parse(&d)) else {
                    continue;
                };
                read = parsed.into();
                &read
            }
        };
        if !add_stream_labels(playlist, &mut labels, &mut seen) {
            tracing::warn!(
                kept = labels.len(),
                "the playlists list too many streams; the rest get no label from them"
            );
            break;
        }
    }

    (!labels.is_empty()).then(|| ParseResult::low(labels).structural())
}

/// The audio and subtitle slots of playlist `{id:05}.mpls` in table order, each with the stream it
/// is (PID 0 when it is none of its list) and the language it states; None when the disc has no
/// readable one or `budget` has run out.
pub(super) fn playlist_slots(
    reader: &mut dyn SectorRead,
    udf: &UdfFs,
    budget: &mut super::ReadBudget,
    playlists: &Playlists,
    id: u32,
) -> Option<Vec<(StreamLabelType, super::StreamId, String)>> {
    let file = format!("{id:05}.mpls");
    let entry = udf
        .find_dir("/BDMV/PLAYLIST")?
        .entries
        .iter()
        .find(|e| !e.is_dir && e.name.eq_ignore_ascii_case(&file))?;
    let slots = |p: &PlaylistStreams| {
        let Some(clips) = &p.clips else {
            return Vec::new();
        };
        numbered(&p.streams)
            .filter_map(|(list, _, entry)| {
                let own = crate::stream_kind(entry) == Some(list);
                let pid = if own { entry.pid } else { 0 };
                let clip_id = clips.clip(pid).to_string();
                let id = super::StreamId { clip_id, pid };
                Some((label_type(list)?, id, normalize_language(&entry.language)))
            })
            .collect()
    };
    if let Some(p) = playlists.streams(&entry.name) {
        return Some(slots(p));
    }
    // The scan has said why.
    if playlists.is_unread(&entry.name) {
        return None;
    }
    let parsed = budget
        .read(reader, udf, entry)?
        .and_then(|data| crate::mpls::parse(&data));
    match parsed {
        Ok(playlist) => Some(slots(&playlist.into())),
        Err(e) => {
            tracing::warn!(file = ?entry.name, error = %e, "playlist cannot be read");
            None
        }
    }
}

fn label_type(kind: CodecKind) -> Option<StreamLabelType> {
    match kind {
        CodecKind::Audio => Some(StreamLabelType::Audio),
        CodecKind::Subtitle => Some(StreamLabelType::Subtitle),
        CodecKind::Video | CodecKind::Unknown => None,
    }
}

// The entries of a playlist that are audio or subtitles, each with its type, its slot and the
// stream it is. None without a clip: only a clip makes a PID an identity.
fn label_streams(
    playlist: &PlaylistStreams,
) -> impl Iterator<Item = (StreamLabelType, u16, super::StreamId, &StreamEntry)> {
    playlist.clips.iter().flat_map(move |clips| {
        numbered(&playlist.streams).filter_map(move |(list, number, entry)| {
            // By the rule that gives the title its streams.
            let kind = crate::stream_kind(entry)?;
            // One that stands in the other list has no slot of its type.
            let number = if kind == list { number } else { 0 };
            let id = super::StreamId {
                clip_id: clips.clip(entry.pid).to_string(),
                pid: entry.pid,
            };
            Some((label_type(kind)?, super::slot_number(number), id, entry))
        })
    })
}

// Adds a label for each stream not seen before. False when one does not fit.
fn add_stream_labels(
    playlist: &PlaylistStreams,
    labels: &mut Vec<StreamLabel>,
    seen: &mut HashSet<super::StreamId>,
) -> bool {
    // The slot is for show: these labels bind by their stream.
    for (kind, slot, id, entry) in label_streams(playlist) {
        if !seen.insert(id.clone()) {
            continue;
        }
        if labels.len() >= MAX_MPLS_LABELS {
            return false;
        }
        let language = normalize_language(&entry.language);
        labels.push(StreamLabel {
            stream_id: Some(id),
            name: language_display_name(&language),
            codec_hint: codec_name(entry.coding_type).to_string(),
            ..StreamLabel::slot(kind, slot, language)
        });
    }
    true
}

pub(super) fn normalize_language(raw: &str) -> String {
    raw.trim().to_ascii_lowercase()
}

// The English name of an ISO 639-2 code, or empty if it is unknown.
fn language_display_name(iso: &str) -> String {
    let code = iso639_b_to_t(iso).unwrap_or(iso);
    let known = vocab::BARE_LANGS.iter().find(|(_, c)| *c == code);
    let mut name = known.map_or_else(String::new, |(name, _)| name.to_string());
    if let Some(first) = name.get_mut(..1) {
        first.make_ascii_uppercase();
    }
    name
}

// The name of a coding type; empty for one with no name here (VC-1, MVC, text subtitles) and
// for a value that is not defined.
fn codec_name(coding_type: u8) -> &'static str {
    use crate::coding_type as c;
    match coding_type {
        c::MPEG2_VIDEO => "MPEG-2",
        c::H264 => "H.264",
        c::HEVC => "HEVC",
        c::LPCM => "LPCM",
        c::AC3 => "AC-3",
        c::DTS => "DTS",
        c::TRUEHD => "TrueHD",
        c::AC3_PLUS => "AC-3+",
        c::DTS_HD_HR => "DTS-HD HR",
        c::DTS_HD_MA => "DTS-HD MA",
        c::PG => "PG",
        c::IG => "IG",
        c::AC3_PLUS_SECONDARY => "AC-3+ Secondary",
        c::DTS_HD_SECONDARY => "DTS-HD Secondary",
        _ => "",
    }
}

#[cfg(test)]
#[path = "mpls_universal_tests.rs"]
mod tests;
