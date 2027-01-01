//! Universal MPLS-based stream labels: the confidence-tier floor.
//!
//! Every Blu-ray ships MPLS playlists under `/BDMV/PLAYLIST/` with an
//! STN table giving per-stream language codes plus coding-type /
//! channel-layout / sample-rate bytes. Framework-specific parsers
//! (dbp, pixelogic, ctrm, criterion, ...) extract richer editorial
//! labels when the disc matches a recognized authoring tool; this
//! module is the fallback, always Low confidence.

use super::{LabelPurpose, LabelQualifier, ParseResult, StreamLabel, StreamLabelType};
use crate::disc::{ClipId, DiscTitle};
use crate::sector::SectorSource;
use crate::udf::UdfFs;
use std::collections::{HashMap, HashSet};
use std::rc::Rc;

// Retained-label cap: a crafted image can carry tens of thousands of playlists, each
// naming distinct clips with a full STN table.
const MAX_MPLS_LABELS: usize = 4096;

/// True iff `/BDMV/PLAYLIST/` exists and contains at least one
/// `.mpls` file. Cheap directory walk only — no sector reads.
pub fn detect(_reader: &mut dyn SectorSource, udf: &UdfFs) -> bool {
    let Some(dir) = udf.find_dir("/BDMV/PLAYLIST") else {
        return false;
    };
    dir.entries
        .iter()
        .any(|e| !e.is_dir && has_mpls_extension(&e.name))
}

/// Walk every `*.mpls` in `/BDMV/PLAYLIST/`, parse it, and convert
/// each StreamEntry to a [`StreamLabel`]. Streams shared across
/// playlists (same clip and PID) are deduped.
///
/// Returns `None` if no labels could be produced (e.g. no .mpls files
/// parsed successfully, or every parsed stream was a type we skip
/// like IG / DV EL).
pub fn parse(reader: &mut dyn SectorSource, udf: &UdfFs) -> Option<ParseResult> {
    let playlist_dir = udf.find_dir("/BDMV/PLAYLIST")?;

    // Labels are built per playlist and each Playlist dropped, so a crafted
    // directory of huge playlists never holds more than one in memory.
    let mut labels: Vec<StreamLabel> = Vec::new();
    let mut seen: HashSet<super::StreamId> = HashSet::new();
    let mut budget = super::ReadBudget::new();
    for entry in playlist_dir
        .entries
        .iter()
        .filter(|e| !e.is_dir && has_mpls_extension(&e.name))
    {
        if labels.len() >= MAX_MPLS_LABELS {
            break;
        }
        // The scan already parsed most playlists: reuse its STN tables, no second read.
        if let Some(p) = take_stashed(&entry.name) {
            add_stream_labels(p.clips.as_ref(), &p.streams, &mut labels, &mut seen);
            continue;
        }
        let Some(data) = budget.read(reader, udf, entry) else {
            break;
        };
        let Ok(playlist) = data.and_then(|d| crate::mpls::parse(&d)) else {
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

/// The clip that carries each stream of one playlist: the primary PlayItem's
/// ([`Playlist::primary_clip_id`](crate::mpls::Playlist::primary_clip_id)), except for the
/// PIDs only another PlayItem's STN lists.
pub(super) struct StreamClips {
    primary: ClipId,
    added: HashMap<u16, ClipId>,
}

impl StreamClips {
    // `None` for a playlist with no play item.
    fn of(playlist: &crate::mpls::Playlist) -> Option<Self> {
        let primary = playlist.primary_clip_id()?;
        let mut added = HashMap::new();
        for (i, s) in playlist.streams.iter().enumerate() {
            if let Some(clip) = playlist.stream_clip_id(i).filter(|&c| c != primary) {
                added.entry(s.pid).or_insert_with(|| ClipId::from(clip));
            }
        }
        Some(StreamClips {
            primary: primary.into(),
            added,
        })
    }

    /// The clip that carries the stream `pid`.
    pub(super) fn clip(&self, pid: u16) -> &str {
        self.added.get(&pid).unwrap_or(&self.primary)
    }
}

/// The clips carrying `title`'s streams, as the scan of its playlist recorded them. Without a
/// record only a title on one clip says which clip that is; `None` otherwise.
pub(super) fn title_clips(title: &DiscTitle) -> Option<Rc<StreamClips>> {
    let recorded = STASH.with(|s| s.borrow().as_ref()?.titles.get(&title.playlist).cloned());
    recorded.or_else(|| {
        let first = &title.clips.first()?.clip_id;
        let one_clip = title.clips.iter().all(|c| c.clip_id == *first);
        one_clip.then(|| {
            Rc::new(StreamClips {
                primary: first.clone(),
                added: HashMap::new(),
            })
        })
    })
}

// What `parse` needs of one playlist the scan parsed: its STN tables' streams and their clips.
pub(crate) struct PlaylistStreams {
    clips: Option<StreamClips>,
    streams: Vec<crate::mpls::StreamEntry>,
}

// Cap on STN entries the stash holds; past it a playlist is read again, as before.
const MAX_STASHED_ENTRIES: usize = 65_536;

// Cap on the PIDs the title records name by another clip than their primary one. A real title
// adds a handful; a crafted one could add 65,535.
const MAX_TITLE_PIDS: usize = 65_536;

#[derive(Default)]
struct Stash {
    by_name: HashMap<String, PlaylistStreams>,
    entries: usize,
    // Per title playlist: the clips carrying its streams, for the binding pass.
    titles: HashMap<String, Rc<StreamClips>>,
    // PIDs those records name besides their primary clip's.
    title_pids: usize,
    // Files whose play item list was cut short.
    cut: HashSet<String>,
}

thread_local! {
    // Active only inside a scan's `stash_scope`.
    static STASH: std::cell::RefCell<Option<Stash>> = const { std::cell::RefCell::new(None) };
}

/// Holds the playlist stash open; dropping it clears the stash.
pub(crate) struct StashScope(bool);

impl Drop for StashScope {
    fn drop(&mut self) {
        if self.0 {
            STASH.with(|s| *s.borrow_mut() = None);
        }
    }
}

/// Open the per-scan playlist stash: the BD title scan stashes each playlist it parses
/// and [`parse`] takes it instead of reading and parsing the `.mpls` again.
pub(crate) fn stash_scope() -> StashScope {
    StashScope(STASH.with(|s| {
        let mut s = s.borrow_mut();
        let fresh = s.is_none();
        if fresh {
            *s = Some(Stash::default());
        }
        fresh
    }))
}

/// Record which clip carries each stream of the title scanned from the file `name`, when a
/// scope is open. Past [`MAX_TITLE_PIDS`] none is kept: that title's streams then bind as
/// those of an unknown clip do.
pub(crate) fn stash_title_clips(name: &str, playlist: &crate::mpls::Playlist) {
    STASH.with(|s| {
        if let Some(stash) = s.borrow_mut().as_mut()
            && let Some(clips) = StreamClips::of(playlist)
        {
            let pids = stash.title_pids.saturating_add(clips.added.len());
            if pids <= MAX_TITLE_PIDS {
                stash.title_pids = pids;
                stash.titles.insert(name.to_string(), Rc::new(clips));
            }
        }
    });
}

/// Keep `playlist`'s streams and their clips under its file `name`, when a scope is open.
pub(crate) fn stash_playlist(name: &str, playlist: crate::mpls::Playlist) {
    STASH.with(|s| {
        let mut s = s.borrow_mut();
        let Some(stash) = s.as_mut() else { return };
        if playlist.truncated {
            stash.cut.insert(name.to_string());
        }
        let n = playlist.streams.len();
        if stash.entries.saturating_add(n) > MAX_STASHED_ENTRIES {
            return;
        }
        stash.entries += n;
        let clips = StreamClips::of(&playlist);
        let streams = playlist.streams;
        stash
            .by_name
            .insert(name.to_string(), PlaylistStreams { clips, streams });
    });
}

/// Whether the scan found the playlist file `name` cut short.
pub(super) fn was_cut(name: &str) -> bool {
    STASH.with(|s| s.borrow().as_ref().is_some_and(|s| s.cut.contains(name)))
}

/// The STN slots of playlist `{id:05}.mpls` that carry a label type, in table order, each with
/// the stream it is and that stream's language; None when the disc has no readable one or
/// `budget` has run out.
pub(super) fn playlist_slots(
    reader: &mut dyn SectorSource,
    udf: &UdfFs,
    budget: &mut super::ReadBudget,
    id: u32,
) -> Option<Vec<(StreamLabelType, super::StreamId, String)>> {
    let file = format!("{id:05}.mpls");
    let entry = udf
        .find_dir("/BDMV/PLAYLIST")?
        .entries
        .iter()
        .find(|e| !e.is_dir && e.name.eq_ignore_ascii_case(&file))?;
    let name = &entry.name;
    // Read, not taken: `parse` still wants the stashed tables.
    let stashed = STASH.with(|s| {
        let stash = s.borrow();
        let p = stash.as_ref()?.by_name.get(name)?;
        Some(slots_of(p.clips.as_ref(), &p.streams))
    });
    if stashed.is_some() {
        return stashed;
    }
    let parsed = budget
        .read(reader, udf, entry)?
        .and_then(|data| crate::mpls::parse(&data));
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

fn take_stashed(name: &str) -> Option<PlaylistStreams> {
    STASH.with(|s| s.borrow_mut().as_mut()?.by_name.remove(name))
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
    // `disc::bluray` counts the same entries. Nothing binds through it (labels
    // bind by id); it's stated truthfully so the label list shows real slots.
    let mut audio_idx = 0usize;
    let mut sub_idx = 0usize;

    for entry in streams {
        let Some(label_type) = label_type_for(entry) else {
            continue;
        };
        let stream_number = match label_type {
            StreamLabelType::Audio => {
                audio_idx += 1;
                super::slot_number(audio_idx)
            }
            StreamLabelType::Subtitle => {
                sub_idx += 1;
                super::slot_number(sub_idx)
            }
        };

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
            stream_number,
            stream_type: label_type,
            language,
            name,
            purpose: LabelPurpose::Normal,
            qualifier: LabelQualifier::None,
            codec_hint,
            variant: String::new(),
        });
    }
}

// Per-type numbering list an STN entry belongs to, or None if unlabellable. MUST agree with
// disc::bluray's stream list.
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

fn has_mpls_extension(name: &str) -> bool {
    // Case-insensitive ".mpls" suffix (discs use both cases). Compared on a lowercased
    // copy, never by slicing: UDF names are lossily decoded, so byte n-5 may fall
    // inside a multi-byte replacement char.
    name.to_ascii_lowercase().ends_with(".mpls")
}

// Lowercase and trim the raw 3-char ISO 639-2 code.
pub(super) fn normalize_language(raw: &str) -> String {
    raw.trim().to_ascii_lowercase()
}

/// Human-readable English name for an ISO 639-2 code, or empty if
/// the code is unknown. Kept inline rather than in vocab because
/// vocab is the *reverse* mapping (name → code).
pub(crate) fn language_display_name(iso: &str) -> String {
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
pub(crate) fn codec_name(coding_type: u8) -> &'static str {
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
