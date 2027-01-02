//! Universal MPLS-based stream labels: the confidence-tier floor.
//!
//! Every Blu-ray ships MPLS playlists under `/BDMV/PLAYLIST/` with an
//! STN table giving per-stream language codes plus coding-type /
//! channel-layout / sample-rate bytes. Framework-specific parsers
//! (dbp, pixelogic, ctrm, criterion, ...) extract richer editorial
//! labels when the disc matches a recognized authoring tool; this
//! module is the fallback, always Low confidence.

use super::{ParseResult, StreamLabel, StreamLabelType};
use crate::disc::DiscTitle;
use crate::mpls::{Playlists, StreamClips};
use crate::sector::SectorSource;
use crate::udf::UdfFs;
use std::borrow::Cow;
use std::collections::HashSet;

// Retained-label cap: a crafted image can carry tens of thousands of playlists, each
// naming distinct clips with a full STN table.
const MAX_MPLS_LABELS: usize = 4096;

/// True iff `/BDMV/PLAYLIST/` exists and contains at least one
/// `.mpls` file. Cheap directory walk only — no sector reads.
pub fn detect(_reader: &mut dyn SectorSource, udf: &UdfFs) -> bool {
    super::dir_files(udf, "/BDMV/PLAYLIST", ".mpls")
        .next()
        .is_some()
}

/// Walk every `*.mpls` in `/BDMV/PLAYLIST/`, parse it, and convert
/// each StreamEntry to a [`StreamLabel`]. Streams shared across
/// playlists (same clip and PID) are deduped.
///
/// Returns `None` if no labels could be produced (e.g. no .mpls files
/// parsed successfully, or every parsed stream was a type we skip
/// like IG / DV EL).
pub fn parse(
    reader: &mut dyn SectorSource,
    udf: &UdfFs,
    playlists: &Playlists,
) -> Option<ParseResult> {
    // Labels are built per playlist and each Playlist dropped, so a crafted
    // directory of huge playlists never holds more than one in memory.
    let mut labels: Vec<StreamLabel> = Vec::new();
    let mut seen: HashSet<super::StreamId> = HashSet::new();
    let mut budget = super::ReadBudget::new();
    for entry in super::dir_files(udf, "/BDMV/PLAYLIST", ".mpls") {
        if labels.len() >= MAX_MPLS_LABELS {
            break;
        }
        // The scan already parsed most playlists: reuse its STN tables, no second read.
        if let Some(p) = playlists.streams(&entry.name) {
            add_stream_labels(p.clips.as_ref(), &p.streams, &mut labels, &mut seen);
            continue;
        }
        let Some(data) = budget.read(reader, udf, entry) else {
            break;
        };
        let Ok(playlist) = data.and_then(|d| Ok(crate::mpls::parse(&d)?)) else {
            continue;
        };
        add_playlist_labels(&playlist, &mut labels, &mut seen);
    }

    if labels.is_empty() {
        return None;
    }

    // MPLS gives language + codec but never editorial info. Low confidence
    // means framework parsers always win when they match; MPLS is only
    // chosen when nothing else fired — the universal-fallback role we want.
    Some(ParseResult::low(labels).structural())
}

// Converts stream entries into StreamLabels; identity is (clip, PID).
#[cfg(test)]
fn build_labels(playlists: &[crate::mpls::Playlist]) -> Vec<StreamLabel> {
    let mut labels: Vec<StreamLabel> = Vec::new();
    let mut seen: HashSet<super::StreamId> = HashSet::new();
    for playlist in playlists {
        add_playlist_labels(playlist, &mut labels, &mut seen);
    }
    labels
}

fn add_playlist_labels(
    playlist: &crate::mpls::Playlist,
    labels: &mut Vec<StreamLabel>,
    seen: &mut HashSet<super::StreamId>,
) {
    let clips = StreamClips::of(playlist);
    add_stream_labels(clips.as_ref(), &playlist.streams, labels, seen);
}

/// The clips carrying `title`'s streams, as the scan of its playlist recorded them. Without a
/// record only a title on one clip says which clip that is; `None` otherwise.
pub(super) fn title_clips<'a>(
    title: &DiscTitle,
    playlists: &'a Playlists,
) -> Option<Cow<'a, StreamClips>> {
    if let Some(recorded) = playlists.title_clips(&title.playlist) {
        return Some(Cow::Borrowed(recorded));
    }
    let first = &title.clips.first()?.clip_id;
    let one_clip = title.clips.iter().all(|c| c.clip_id == *first);
    one_clip.then(|| Cow::Owned(StreamClips::all_in(first.clone())))
}

/// The STN slots of playlist `{id:05}.mpls` that carry a label type, in table order, each with
/// the stream it is and that stream's language; None when the disc has no readable one or
/// `budget` has run out.
pub(super) fn playlist_slots(
    reader: &mut dyn SectorSource,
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
    let name = &entry.name;
    if let Some(p) = playlists.streams(name) {
        return Some(slots_of(p.clips.as_ref(), &p.streams));
    }
    let parsed = budget
        .read(reader, udf, entry)?
        .and_then(|data| Ok(crate::mpls::parse(&data)?));
    match parsed {
        Ok(p) => Some(slots_of(StreamClips::of(&p).as_ref(), &p.streams)),
        Err(e) => {
            tracing::warn!(file = ?name, error_code = e.code(), "playlist cannot be read");
            None
        }
    }
}

fn slots_of(
    clips: Option<&StreamClips>,
    streams: &[crate::mpls::StreamEntry],
) -> Vec<(StreamLabelType, super::StreamId, String)> {
    let Some(clips) = clips else {
        return Vec::new();
    };
    streams
        .iter()
        .filter_map(|entry| {
            let id = super::StreamId {
                clip_id: clips.clip(entry.pid).to_string(),
                pid: entry.pid,
            };
            Some((
                label_type_for(entry)?,
                id,
                normalize_language(&entry.language),
            ))
        })
        .collect()
}

fn add_stream_labels(
    clips: Option<&StreamClips>,
    streams: &[crate::mpls::StreamEntry],
    labels: &mut Vec<StreamLabel>,
    seen: &mut HashSet<super::StreamId>,
) {
    // `Playlist::streams` is a union over the play items' STN tables, so each entry is
    // named by the clip whose table lists it: only that pairing makes a PID an identity.
    let Some(clips) = clips else {
        return;
    };

    // 1-based STN slot within THIS playlist's table, per type — matches how
    // `titles::bluray` counts the same entries. Nothing binds through it (labels
    // bind by id); it's stated truthfully so the label list shows real slots.
    let mut slots = [0usize; 2];

    for entry in streams {
        let Some(label_type) = label_type_for(entry) else {
            continue;
        };
        let slot = &mut slots[usize::from(super::type_tag(label_type))];
        *slot += 1;
        let stream_number = super::slot_number(*slot);

        let stream_id = super::StreamId {
            clip_id: clips.clip(entry.pid).to_string(),
            pid: entry.pid,
        };
        if labels.len() >= MAX_MPLS_LABELS {
            return;
        }
        if !seen.insert(stream_id.clone()) {
            continue;
        }

        let language = normalize_language(&entry.language);
        let name = language_display_name(&language);
        let codec_hint = build_codec_hint(label_type, entry);

        labels.push(StreamLabel {
            stream_id: Some(stream_id),
            name,
            codec_hint,
            ..StreamLabel::slot(label_type, stream_number, language)
        });
    }
}

// Per-type numbering list an STN entry belongs to, or None if unlabellable. MUST agree with
// titles::bluray's stream list.
fn label_type_for(entry: &crate::mpls::StreamEntry) -> Option<StreamLabelType> {
    use crate::consts::coding_type as c;
    use crate::mpls as m;
    if entry.coding_type == 0 || entry.pid == 0 {
        return None;
    }
    match entry.stream_type {
        m::STREAM_CATEGORY_AUDIO | m::STREAM_CATEGORY_SECONDARY_AUDIO
            if entry.coding_type == c::IG =>
        {
            None
        }
        m::STREAM_CATEGORY_AUDIO | m::STREAM_CATEGORY_SECONDARY_AUDIO
            if entry.coding_type == c::PG =>
        {
            Some(StreamLabelType::Subtitle)
        }
        m::STREAM_CATEGORY_AUDIO | m::STREAM_CATEGORY_SECONDARY_AUDIO => {
            Some(StreamLabelType::Audio)
        }
        // PiP PG is the secondary-video overlay, not a stream of the title.
        m::STREAM_CATEGORY_PG_SUBTITLE if entry.secondary => None,
        m::STREAM_CATEGORY_PG_SUBTITLE => Some(StreamLabelType::Subtitle),
        _ => None,
    }
}

// Lowercase and trim the raw 3-char ISO 639-2 code.
pub(super) fn normalize_language(raw: &str) -> String {
    raw.trim().to_ascii_lowercase()
}

/// Human-readable English name for an ISO 639-2 code, or empty if
/// the code is unknown. Kept inline rather than in vocab because
/// vocab is the *reverse* mapping (name → code).
fn language_display_name(iso: &str) -> String {
    match iso {
        "eng" => "English",
        "fra" | "fre" => "French",
        "spa" => "Spanish",
        "deu" | "ger" => "German",
        "ita" => "Italian",
        "jpn" => "Japanese",
        "zho" | "chi" => "Chinese",
        "kor" => "Korean",
        "por" => "Portuguese",
        "pol" => "Polish",
        "ces" | "cze" => "Czech",
        "hun" => "Hungarian",
        "nld" | "dut" => "Dutch",
        "ara" => "Arabic",
        "hin" => "Hindi",
        "tur" => "Turkish",
        "tha" => "Thai",
        "swe" => "Swedish",
        "nor" => "Norwegian",
        "dan" => "Danish",
        "fin" => "Finnish",
        "heb" => "Hebrew",
        "rus" => "Russian",
        "ell" | "gre" => "Greek",
        "vie" => "Vietnamese",
        "ind" => "Indonesian",
        "msa" | "may" => "Malay",
        "ukr" => "Ukrainian",
        "ron" | "rum" => "Romanian",
        "bul" => "Bulgarian",
        "hrv" => "Croatian",
        "srp" => "Serbian",
        "slk" | "slo" => "Slovak",
        "slv" => "Slovenian",
        "est" => "Estonian",
        "lav" => "Latvian",
        "lit" => "Lithuanian",
        "isl" | "ice" => "Icelandic",
        "eus" | "baq" => "Basque",
        "cat" => "Catalan",
        "glg" => "Galician",
        _ => "",
    }
    .to_string()
}

/// BD coding_type byte to codec name. Empty for a byte with no name here: VC-1, MVC, text
/// subtitles, and values the spec does not define.
fn codec_name(coding_type: u8) -> &'static str {
    use crate::consts::coding_type as c;
    match coding_type {
        c::MPEG2_VIDEO => "MPEG-2",
        c::H264 => "H.264",
        c::HEVC => "HEVC",
        c::LPCM => "LPCM",
        c::AC3 => "AC-3",
        c::DTS => "DTS",
        c::TRUEHD => "TrueHD",
        c::AC3_PLUS => "AC-3+",
        c::DTS_HD_HR => "DTS-HD HR", // BD-ROM Part 3-1: 0x85 = DTS-HD High Resolution
        c::DTS_HD_MA => "DTS-HD MA",
        c::PG => "PG",
        c::IG => "IG",
        c::AC3_PLUS_SECONDARY => "AC-3+ Secondary",
        c::DTS_HD_SECONDARY => "DTS-HD Secondary",
        _ => "",
    }
}

/// Build the final `codec_hint`. For audio streams, optionally
/// append `" <channels>"` and/or `" <rate>"` suffixes. Sample rate is
/// only spelled out for non-48k (the universal default).
fn build_codec_hint(label_type: StreamLabelType, entry: &crate::mpls::StreamEntry) -> String {
    use crate::consts::coding_type as c;
    let base = codec_name(entry.coding_type);
    if base.is_empty() {
        return String::new();
    }

    if label_type != StreamLabelType::Audio {
        return base.to_string();
    }

    let mut out = base.to_string();

    let channels = match entry.audio_format {
        1 => Some("mono"),
        3 => Some("2.0"),
        // 6 = multi-channel: 5.1 at most for AC-3 and DTS. The other codecs go to 7.1, so
        // the count is not stated.
        6 if matches!(entry.coding_type, c::AC3 | c::DTS) => Some("5.1"),
        // 12 is the BD "combo" type (stereo core + extension), not 7.1: state no channels.
        _ => None,
    };
    if let Some(ch) = channels {
        out.push(' ');
        out.push_str(ch);
    }

    // 1 = 48 kHz (universal default, omit). 12 and 14 are a 48 kHz core with a 192 / 96 kHz
    // extension.
    let rate = match entry.audio_rate {
        4 | 14 => Some("96kHz"),
        5 | 12 => Some("192kHz"),
        _ => None,
    };
    if let Some(r) = rate {
        out.push(' ');
        out.push_str(r);
    }

    out
}

// ── Tests ────────────────────────────────────────────────────────────

#[cfg(test)]
#[path = "mpls_universal_tests.rs"]
mod tests;
