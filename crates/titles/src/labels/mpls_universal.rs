//! Labels from the STN tables of the playlists, which every Blu-ray has: language and codec, never
//! an editorial fact. So they are always Low, and any parser of an authoring tool wins.

use super::{ParseResult, StreamLabel, StreamLabelType, vocab};
use crate::CodecKind;
use crate::language::iso639_b_to_t;
use crate::mpls::{PlaylistStreams, Playlists, StreamEntry};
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
        if labels.len() >= MAX_MPLS_LABELS {
            break;
        }
        // The scan already parsed most playlists: no second read of those.
        if let Some(p) = playlists.streams(&entry.name) {
            add_stream_labels(p, &mut labels, &mut seen);
            continue;
        }
        let Some(data) = budget.read(reader, udf, entry) else {
            break;
        };
        if let Ok(playlist) = data.and_then(|d| crate::mpls::parse(&d)) {
            add_stream_labels(&playlist.into(), &mut labels, &mut seen);
        }
    }

    (!labels.is_empty()).then(|| ParseResult::low(labels).structural())
}

/// The STN slots of playlist `{id:05}.mpls` that carry a label type, in table order, each with
/// the stream it is and that stream's language; None when the disc has no readable one or
/// `budget` has run out.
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
        label_streams(p)
            .map(|(kind, id, entry)| (kind, id, normalize_language(&entry.language)))
            .collect()
    };
    if let Some(p) = playlists.streams(&entry.name) {
        return Some(slots(p));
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

// The entries of a playlist that are audio or subtitles, each with its type and the stream it
// is. None without a clip: only a clip makes a PID an identity.
fn label_streams(
    playlist: &PlaylistStreams,
) -> impl Iterator<Item = (StreamLabelType, super::StreamId, &StreamEntry)> {
    playlist.clips.iter().flat_map(move |clips| {
        playlist.streams.iter().filter_map(move |entry| {
            // By the rule that gives the title its streams.
            let kind = match crate::stream_kind(entry)? {
                CodecKind::Audio => StreamLabelType::Audio,
                CodecKind::Subtitle => StreamLabelType::Subtitle,
                CodecKind::Video | CodecKind::Unknown => return None,
            };
            let id = super::StreamId {
                clip_id: clips.clip(entry.pid).to_string(),
                pid: entry.pid,
            };
            Some((kind, id, entry))
        })
    })
}

fn add_stream_labels(
    playlist: &PlaylistStreams,
    labels: &mut Vec<StreamLabel>,
    seen: &mut HashSet<super::StreamId>,
) {
    // The streams of each type so far, so the STN slot in this playlist. It is for show: these
    // labels bind by their stream.
    let mut slots = [0usize; 2];
    for (kind, id, entry) in label_streams(playlist) {
        let slot = &mut slots[kind as usize];
        *slot += 1;
        if labels.len() >= MAX_MPLS_LABELS {
            return;
        }
        if !seen.insert(id.clone()) {
            continue;
        }
        let language = normalize_language(&entry.language);
        labels.push(StreamLabel {
            stream_id: Some(id),
            name: language_display_name(&language),
            codec_hint: build_codec_hint(kind, entry),
            ..StreamLabel::slot(kind, super::slot_number(*slot), language)
        });
    }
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

// The codec, and for audio what the table states of its channels and any rate but 48 kHz.
fn build_codec_hint(kind: StreamLabelType, entry: &StreamEntry) -> String {
    use crate::coding_type as c;
    let codec = codec_name(entry.coding_type);
    if codec.is_empty() || kind != StreamLabelType::Audio {
        return codec.to_string();
    }
    let channels = match entry.audio_format {
        1 => " mono",
        3 => " 2.0",
        // Multi-channel: 5.1 at most for AC-3 and DTS. The other codecs go to 7.1, so the
        // count is not stated.
        6 if matches!(entry.coding_type, c::AC3 | c::DTS) => " 5.1",
        // 12 is a stereo core with a multi-channel extension: the count is not known either.
        _ => "",
    };
    // 12 and 14 are a 48 kHz core with a 192 or 96 kHz extension.
    let rate = match entry.audio_rate {
        4 | 14 => " 96kHz",
        5 | 12 => " 192kHz",
        _ => "",
    };
    format!("{codec}{channels}{rate}")
}

#[cfg(test)]
#[path = "mpls_universal_tests.rs"]
mod tests;
