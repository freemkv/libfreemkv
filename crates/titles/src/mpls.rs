//! Blu-ray playlists (`BDMV/PLAYLIST/*.mpls`): clips, in/out times, stream tables and marks.
//!
//! The STN table begins at PlayItem offset 32 for single-angle items. Multi-angle
//! items insert a two-byte header and ten bytes per additional angle before STN,
//! so its offset is `32 + 2 + (number_of_angles - 1) * 10`. The primary angle's
//! clip is already present at the start of the PlayItem.

use crate::bytes::{be16, be16_at, be32};
use crate::error::{Error, Result};
use crate::{ClipId, CodecKind};
use std::cmp::Reverse;
use std::collections::hash_map::Entry;
use std::collections::{BTreeSet, HashMap, HashSet};

// Cap on the STN entries one playlist holds: a 64 MiB file could name 17 million. 262,144 x 40
// bytes, doubled by `Vec` growth, plus the languages is about 25 MB; a playlist of 1000 items
// reaches it only with 262 streams in every item, where real items list a few dozen.
const MAX_STN_ENTRIES: usize = 262_144;

// The highest PID an elementary stream can have: PIDs are 13 bits and 0x1FFF is the null packet.
// Entries above it are dropped, which bounds the streams of one playlist.
const MAX_STREAM_PID: u16 = 0x1FFE;

// MPLS timestamps tick at 45 kHz.
pub const MPLS_TICKS_PER_SEC: f64 = 45000.0;

/// Parsed MPLS playlist.
#[derive(Debug, Default)]
pub struct Playlist {
    /// Play items in playback order
    pub play_items: Vec<PlayItem>,
    /// The STN table of the primary play item, then the streams only other items list.
    pub streams: Vec<StreamEntry>,
    /// Index in `play_items` of the longest item that lists a usable stream.
    pub primary_play_item: usize,
    /// Index in `play_items` whose STN table supplied each entry of `streams`.
    pub stream_items: Vec<usize>,
    /// Playlist marks (chapter points, etc.)
    pub marks: Vec<PlaylistMark>,
    /// AppInfoPlayList PlayList_playback_type (byte 45): 1 sequential, 2 random,
    /// 3 shuffle. `None` when the header has no AppInfoPlayList before the PlayList.
    pub playback_type: Option<u8>,
    /// A PlayItem or an STN table was dropped or the list was cut short: `play_items` or
    /// `streams` is not the whole playlist, or a play item ends before it starts.
    pub truncated: bool,
}

/// An entry of the PlayListMark section.
#[derive(Debug)]
pub struct PlaylistMark {
    /// 0 = reserved, 1 = entry mark (chapter), 2 = link point.
    pub mark_type: u8,
    /// The play item whose clock `timestamp` runs on.
    pub play_item_ref: u16,
    /// Timestamp in 45kHz PTS ticks
    pub timestamp: u32,
}

impl PlaylistMark {
    pub fn is_chapter_mark(&self) -> bool {
        self.mark_type == 1
    }
}

/// A play item — one clip reference with in/out times.
#[derive(Debug, Default)]
pub struct PlayItem {
    /// Clip filename without extension (e.g. "00001")
    pub clip_id: String,
    /// In-time in 45kHz ticks
    pub in_time: u32,
    /// Out-time in 45kHz ticks
    pub out_time: u32,
}

impl PlayItem {
    /// Running time; 0 for an item that ends before it starts.
    pub fn secs(&self) -> f64 {
        f64::from(self.out_time.saturating_sub(self.in_time)) / MPLS_TICKS_PER_SEC
    }
}

/// A stream entry from the STN table.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct StreamEntry {
    /// Stream category: 1=video, 2=audio, 3=PG subtitle, 5=secondary audio,
    /// 6=secondary video, 7=DV EL. IG (4) is parsed only to find the next entry.
    pub stream_type: u8,
    /// MPEG-TS PID
    pub pid: u16,
    /// Coding type (0x24=HEVC, 0x1B=H264, 0x83=TrueHD, etc.)
    pub coding_type: u8,
    /// Video format (1=480i, 4=1080i, 5=720p, 6=1080p, 8=2160p)
    pub video_format: u8,
    /// Video frame rate (1=23.976, 2=24, 3=25, 4=29.97, 6=50, 7=59.94)
    pub video_rate: u8,
    /// Audio channel layout (1=mono, 3=stereo, 6=multi-channel, the count not stated, 12=combo)
    pub audio_format: u8,
    /// Audio sample rate (1=48kHz, 4=96kHz, 5=192kHz)
    pub audio_rate: u8,
    /// ISO 639-2 language code (e.g. "eng")
    pub language: String,
    /// HDR dynamic range (0=SDR, 1=HDR10, 2=Dolby Vision)
    pub dynamic_range: u8,
    /// Color space (0=unknown, 1=BT.709, 2=BT.2020)
    pub color_space: u8,
    /// HEVC `hdr_plus_flag`: bit 6 of the byte after `color_space` (bit 7 is
    /// `cr_flag`), set when the stream carries HDR10+ (ST 2094-40) metadata.
    pub hdr_plus: bool,
    /// Whether this is a secondary stream (commentary, PiP, DV EL)
    pub secondary: bool,
    /// Whether an entry before it in the table has its PID: it is no stream of its own, but it has
    /// a number.
    pub repeat: bool,
}

impl StreamEntry {
    /// Whether the entry names a stream: an empty or padding one has no coding type, and one
    /// without a PID nothing to read.
    pub fn is_assigned(&self) -> bool {
        self.coding_type != 0 && self.pid != 0
    }

    // Whether it is a stream of the feature, which a PiP subtitle is not.
    fn is_usable(&self) -> bool {
        self.is_assigned() && !(self.stream_type == STREAM_CATEGORY_PG_SUBTITLE && self.secondary)
    }
}

// Play items with one kind of defect: how many, and the first.
#[derive(Clone, Copy, Default)]
struct Defects {
    count: usize,
    first: usize,
}

impl Defects {
    fn note(&mut self, item_idx: usize) {
        if self.count == 0 {
            self.first = item_idx;
        }
        self.count += 1;
    }

    fn warn(&self, what: &str) {
        if self.count > 0 {
            tracing::warn!(target: "titles", items = self.count, first = self.first, "{what}");
        }
    }
}

/// Parses a `BDMV/PLAYLIST/*.mpls` file. Returns
/// [`Error::Mpls`] on a malformed header, or when truncation leaves no play item. The
/// items before the damage are kept, and the STN tables up to `MAX_STN_ENTRIES` stream
/// entries; either cut is warned about and sets `truncated`.
///
/// [`Playlist::streams`] is the STN table of the longest PlayItem that lists a usable
/// stream (so a short intro bumper never hides feature tracks), plus the PIDs only other
/// PlayItems list. The PID alone is the key: of entries with one PID the first usable one is
/// the stream, and the others of that table are [repeats](StreamEntry::repeat). That table keeps
/// every entry in its place, also one that is no stream. Only streams in sub-path clips may share
/// a PID, as text subtitles do. A primary video of another PlayItem is added only when there is
/// none yet.
pub fn parse(data: &[u8]) -> Result<Playlist> {
    if data.len() < 40 || !data.starts_with(b"MPLS") {
        return Err(Error::Mpls);
    }

    let playlist_start = be32(data, 8) as usize;
    let mark_start = be32(data, 12) as usize;

    // PlayList: length(4), reserved(2), number of PlayItems(2), number of SubPaths(2).
    let pl = data.get(playlist_start..).filter(|pl| pl.len() >= 10);
    let pl = pl.ok_or(Error::Mpls)?;
    let num_play_items = be16(pl, 6) as usize;

    // AppInfoPlayList sits at byte 40: length(4), reserved(1), playback type(1).
    let playback_type = (playlist_start >= 46 && be32(data, 40) >= 2).then(|| data[45]);

    let mut play_items = Vec::new();
    let mut item_stns: Vec<(usize, u32, Vec<StreamEntry>)> = Vec::new();
    let mut stn_entries = 0usize;
    let mut stn_full = false;
    let mut impossible_pids = 0usize;
    let mut no_pid = 0usize;
    let mut pos = 10;
    let mut truncated = false;
    let [mut short, mut cut, mut unreadable, mut inverted] = [Defects::default(); 4];
    let mut unreadable_kind = "";
    // Where each listed play item is in `play_items`; `None` for a dropped one.
    let mut kept: Vec<Option<u16>> = Vec::new();
    // PIDs some play item lists as being in a sub-path clip.
    let mut subclip = BTreeSet::new();

    for item_idx in 0..num_play_items {
        // A truncated item ends the list; the items parsed so far are kept.
        let item = be16_at(pl, pos).and_then(|len| pl.get(pos + 2..pos + 2 + usize::from(len)));
        let Some(item) = item else {
            truncated = true;
            break;
        };
        pos += 2 + item.len();
        if item.len() < 20 {
            short.note(item_idx);
            kept.push(None);
            continue;
        }

        // clip_id(5), codec_id(4), then is_multi_angle in bit 4 of byte 10, the times at 12 and
        // 16. As UDF names: no control characters, so the name still finds its file.
        let clip_id: String = String::from_utf8_lossy(&item[0..5])
            .chars()
            .filter(|c| !c.is_control())
            .collect();
        let in_time = be32(item, 12);
        let out_time = be32(item, 16);
        if out_time < in_time {
            inverted.note(item_idx);
        }

        let is_multi_angle = (item[10] & 0x10) != 0;
        let stn_offset = if is_multi_angle && item.len() > 32 {
            let number_of_angles = item[32] as usize;
            32 + 2 + number_of_angles.saturating_sub(1) * 10
        } else {
            32
        };
        if item.len() < stn_offset + 16 {
            // 32 bytes hold no STN table; more must hold its whole header.
            if item.len() > 32 {
                cut.note(item_idx);
            }
        } else if !stn_full {
            let (mut parsed, lost) = parse_stn_table(item, stn_offset, &mut subclip);
            // A padding entry has no coding type either.
            no_pid += parsed
                .iter()
                .filter(|e| e.pid == 0 && e.coding_type != 0)
                .count();
            if let Some(kind) = lost {
                if unreadable.count == 0 {
                    unreadable_kind = kind;
                }
                unreadable.note(item_idx);
            }
            stn_entries += parsed.len();
            for entry in parsed.iter_mut().filter(|e| e.pid > MAX_STREAM_PID) {
                entry.pid = 0;
                impossible_pids += 1;
            }
            if stn_entries > MAX_STN_ENTRIES {
                tracing::warn!(
                    target: "titles",
                    item_idx,
                    cap = MAX_STN_ENTRIES,
                    "too many stream entries; the tables of this and the later items are dropped"
                );
                stn_full = true;
            } else if !parsed.is_empty() {
                let dur = out_time.saturating_sub(in_time);
                item_stns.push((play_items.len(), dur, parsed));
            }
        }

        kept.push(Some(play_items.len() as u16));
        play_items.push(PlayItem {
            clip_id,
            in_time,
            out_time,
        });
    }

    short.warn("play items too short to read are dropped from the playlist");
    cut.warn("play items end inside their stream table; their streams are dropped");
    inverted.warn("play items end before they start; they count as no time");
    if unreadable.count > 0 {
        tracing::warn!(
            target: "titles",
            items = unreadable.count,
            first = unreadable.first,
            kind = unreadable_kind,
            "unreadable STN stream entry; it and the later entries of its play item are dropped"
        );
    }
    if impossible_pids > 0 {
        tracing::warn!(
            target: "titles",
            dropped = impossible_pids,
            "stream entries naming a PID above 0x1FFE are not used"
        );
    }
    if no_pid > 0 {
        tracing::warn!(
            target: "titles",
            entries = no_pid,
            "stream entries that name no PID (unknown type, too short, or PID 0) are not used"
        );
    }
    let (streams, stream_items, primary_play_item) = merge_play_item_stns(item_stns, &subclip);
    let listed = streams.iter().filter(|e| subclip.contains(&e.pid)).count();
    if listed > 0 {
        tracing::warn!(
            target: "titles",
            streams = listed,
            "streams of a sub-path clip are listed, but that clip is not read: such a track may stay empty"
        );
    }

    if truncated {
        if play_items.is_empty() {
            return Err(Error::Mpls);
        }
        tracing::warn!(
            target: "titles",
            kept = play_items.len(),
            declared = num_play_items,
            "truncated playlist: keeping the play items parsed so far"
        );
    }

    let damaged = [&short, &cut, &unreadable, &inverted];
    Ok(Playlist {
        play_items,
        streams,
        primary_play_item,
        stream_items,
        marks: parse_marks(data, mark_start, &kept),
        playback_type,
        truncated: truncated || stn_full || damaged.iter().any(|d| d.count > 0),
    })
}

// The PlayListMark section at `mark_start` (0: there is none): length(4), number of marks(2), the
// marks. `kept` says where each listed play item went.
fn parse_marks(data: &[u8], mark_start: usize, kept: &[Option<u16>]) -> Vec<PlaylistMark> {
    let mut marks = Vec::new();
    if mark_start == 0 {
        return marks;
    }
    let Some(num_marks) = mark_start.checked_add(4).and_then(|o| be16_at(data, o)) else {
        tracing::warn!(
            target: "titles",
            mark_start,
            "chapter mark table lies outside the playlist file; it has no chapters"
        );
        return marks;
    };
    let entries = &data[mark_start + 6..];
    for i in 0..usize::from(num_marks) {
        let Some(m) = entries.get(i * 14..(i + 1) * 14) else {
            tracing::warn!(
                target: "titles",
                kept = marks.len(),
                declared = num_marks,
                "chapter mark table is cut short; the later marks are dropped"
            );
            break;
        };
        // reserved(1), mark_type(1), ref_to_PlayItem_id(2), mark_time_stamp(4),
        // entry_ES_PID(2), duration(4).
        let listed = be16(m, 2);
        let play_item_ref = match kept.get(usize::from(listed)) {
            Some(&Some(i)) => i,
            // The mark's play item was dropped, and the mark with it.
            Some(None) => continue,
            None => listed,
        };
        marks.push(PlaylistMark {
            mark_type: m[1],
            play_item_ref,
            timestamp: be32(m, 4),
        });
    }
    marks
}

// The groups of an STN table, in the order their entries follow its header: where in the table the
// group's count is, the category its entries are laid out as, the one they are tagged with,
// `secondary`, the reference lists after each entry, and the group's name.
const STN_GROUPS: [(usize, u8, u8, bool, usize, &str); 8] = {
    use self::{
        STREAM_CATEGORY_AUDIO as AUDIO, STREAM_CATEGORY_DV_EL as DV_EL, STREAM_CATEGORY_IG as IG,
        STREAM_CATEGORY_PG_SUBTITLE as PG, STREAM_CATEGORY_SECONDARY_AUDIO as AUDIO_2,
        STREAM_CATEGORY_SECONDARY_VIDEO as VIDEO_2, STREAM_CATEGORY_VIDEO as VIDEO,
    };
    [
        (4, VIDEO, VIDEO, false, 0, "primary video"),
        (5, AUDIO, AUDIO, false, 0, "primary audio"),
        // PG/TextST, then PiP PG, before IG.
        (6, PG, PG, false, 0, "PG subtitle"),
        (10, PG, PG, true, 0, "PG subtitle"),
        (7, IG, IG, false, 0, "IG"),
        (8, AUDIO, AUDIO_2, true, 1, "secondary audio"),
        // Its lists: the audio it plays with, then the PiP PG.
        (9, VIDEO, VIDEO_2, true, 2, "secondary video"),
        (11, VIDEO, DV_EL, true, 0, "Dolby Vision enhancement layer"),
    ]
};

// Parse one PlayItem's STN table starting at `stn_offset`, and the kind of the entry that cannot
// be read, if any: it ends the table. `subclip` gets the PIDs of streams in a sub-path clip.
fn parse_stn_table(
    item: &[u8],
    stn_offset: usize,
    subclip: &mut BTreeSet<u16>,
) -> (Vec<StreamEntry>, Option<&'static str>) {
    let mut streams = Vec::new();
    // STN header: length(2) + reserved(2) + counts(8) + reserved(4) = 16 bytes
    let mut pos = stn_offset + 16;
    for (count_at, layout, stream_type, secondary, ref_lists, name) in STN_GROUPS {
        for _ in 0..item[stn_offset + count_at] {
            let Some((entry, mut next)) = parse_stream_entry(item, pos, layout) else {
                return (streams, Some(name));
            };
            // A list: count(1) + reserved(1) + one byte each, padded to an even number.
            for _ in 0..ref_lists {
                if let Some(&n) = item.get(next) {
                    next += 2 + usize::from(n).next_multiple_of(2);
                }
            }
            if stream_type != STREAM_CATEGORY_IG {
                if item[pos + 1] == STREAM_ENTRY_SUBPATH_SUBCLIP {
                    subclip.insert(entry.pid);
                }
                streams.push(StreamEntry {
                    stream_type,
                    secondary,
                    ..entry
                });
            }
            pos = next;
        }
    }
    (streams, None)
}

// The STN table of the longest play item with a usable stream, and the PIDs only other items list,
// but no second primary video of theirs. `subclip` has the PIDs of sub-path clips. Returns the
// streams, the play item each came from and the primary play item.
fn merge_play_item_stns(
    mut item_stns: Vec<(usize, u32, Vec<StreamEntry>)>,
    subclip: &BTreeSet<u16>,
) -> (Vec<StreamEntry>, Vec<usize>, usize) {
    let longest = item_stns
        .iter()
        .enumerate()
        .max_by_key(|(idx, (_, dur, entries))| {
            let usable = entries.iter().any(StreamEntry::is_usable);
            (usable, *dur, Reverse(*idx))
        });
    let Some((best, &(primary, ..))) = longest else {
        return Default::default();
    };
    // The primary item's table first, the others in their order.
    item_stns[..=best].rotate_right(1);
    let (mut out, mut items) = (Vec::new(), Vec::new());
    // First position of each PID: the tables are disc-controlled, so no scan of `out` per entry.
    let mut at: HashMap<u16, usize> = HashMap::new();
    let mut has_video = false;

    for (item, _, entries) in item_stns {
        let own = item == primary;
        for entry in entries {
            if !entry.is_assigned() {
                // The primary item's entries all keep their place.
                if own {
                    at.entry(entry.pid).or_insert(out.len());
                    out.push(entry);
                    items.push(item);
                }
                continue;
            }
            let video = entry.stream_type == STREAM_CATEGORY_VIDEO;
            if video && has_video && !own {
                continue;
            }
            match at.entry(entry.pid) {
                Entry::Occupied(mut known) => {
                    let pos = *known.get();
                    let first = entry.is_usable() && !out[pos].is_usable();
                    if own {
                        if first {
                            known.insert(out.len());
                        }
                        // Each text subtitle has a clip of its own, and all have PID 0x1800.
                        let repeat = !first && !subclip.contains(&entry.pid);
                        out.push(StreamEntry { repeat, ..entry });
                        items.push(item);
                    } else if first {
                        out[pos] = entry;
                        items[pos] = item;
                    } else {
                        continue;
                    }
                }
                Entry::Vacant(new) => {
                    new.insert(out.len());
                    out.push(entry);
                    items.push(item);
                }
            }
            has_video |= video;
        }
    }
    (out, items, primary)
}

impl Playlist {
    /// The items play once each, in order, with none missing.
    pub fn plays_in_order(&self) -> bool {
        self.playback_type == Some(1) && !self.truncated
    }

    /// Total play-item running time in 45 kHz ticks (out_time - in_time, summed).
    pub fn duration_ticks(&self) -> u64 {
        self.play_items
            .iter()
            .map(|pi| pi.out_time.saturating_sub(pi.in_time) as u64)
            .sum()
    }
}

// BD `stream_entry()` type codes; the type decides where the PID sits.
const STREAM_ENTRY_PLAYITEM_CLIP: u8 = 0x01; // stream in the PlayItem's Clip
const STREAM_ENTRY_SUBPATH_SUBCLIP: u8 = 0x02; // stream in a SubPath SubClip
const STREAM_ENTRY_SUBPATH_CLIP: u8 = 0x03; // stream in a SubPath clip
const STREAM_ENTRY_SUBPATH_DV_EL: u8 = 0x04; // SubPath Dolby Vision enhancement layer

/// STN-table stream categories — the `stream_type` tag carried on each
/// [`StreamEntry`]. `parse` re-tags secondary audio/video and the DV
/// enhancement layer with the SECONDARY_*/DV_EL codes and sets `secondary`.
pub const STREAM_CATEGORY_VIDEO: u8 = 1;
pub const STREAM_CATEGORY_AUDIO: u8 = 2;
pub const STREAM_CATEGORY_PG_SUBTITLE: u8 = 3;
const STREAM_CATEGORY_IG: u8 = 4;
pub const STREAM_CATEGORY_SECONDARY_AUDIO: u8 = 5;
pub const STREAM_CATEGORY_SECONDARY_VIDEO: u8 = 6;
pub const STREAM_CATEGORY_DV_EL: u8 = 7;

// Parse one stream entry from the STN table: the entry and the next position, or `None`.
fn parse_stream_entry(item: &[u8], pos: usize, stream_type: u8) -> Option<(StreamEntry, usize)> {
    use crate::coding_type as c;
    // Stream entry: length(1) + data
    let se_end = pos + 1 + usize::from(*item.get(pos)?);
    let se = item.get(pos..se_end)?;

    // PID location depends on stream-entry type (BD spec stream_entry()): type 1
    // (PlayItem's Clip) → +2; type 2 (SubPath SubClip) → +4; type 3/4 (SubPath
    // clip / DV enhancement layer) → +3.
    let pid_off = match se.get(1) {
        Some(&STREAM_ENTRY_PLAYITEM_CLIP) => Some(2),
        Some(&STREAM_ENTRY_SUBPATH_SUBCLIP) => Some(4),
        Some(&(STREAM_ENTRY_SUBPATH_CLIP | STREAM_ENTRY_SUBPATH_DV_EL)) => Some(3),
        _ => None,
    };
    // Read within the entry's declared end: a short entry must not take PID bytes out of the
    // stream_attributes that follow.
    let pid = pid_off.and_then(|o| be16_at(se, o)).unwrap_or(0);

    // Stream attributes: length(1) + coding_type(1) + format-specific data
    let sa_end = se_end + 1 + usize::from(*item.get(se_end)?);
    let sa = item.get(se_end + 1..sa_end)?;
    let coding_type = *sa.first()?;
    let mut entry = StreamEntry {
        stream_type,
        pid,
        coding_type,
        ..Default::default()
    };
    // An attribute the entry is too short for stays 0 or empty.
    let nibbles = |at: usize| sa.get(at).map_or((0, 0), |b| (b >> 4, b & 0x0F));
    let lang = |at: usize| sa.get(at..at + 3).map(decode_bd_lang).unwrap_or_default();

    // `stream_type` is the STN category from the caller — always a primary category
    // (VIDEO/AUDIO/PG_SUBTITLE/IG). Secondary audio/video and the DV enhancement layer
    // share the primary's attribute layout and are re-tagged by the caller afterward.
    match (stream_type, coding_type) {
        (STREAM_CATEGORY_VIDEO, _) => {
            // Video: coding_type(1) + format_rate(1) + [hdr_info(1) if HEVC]
            (entry.video_format, entry.video_rate) = nibbles(1);
            if coding_type == c::HEVC {
                (entry.dynamic_range, entry.color_space) = nibbles(2);
                entry.hdr_plus = sa.get(3).is_some_and(|b| b & 0x40 != 0);
            }
        }
        // PG/IG in an audio slot uses PG layout: coding_type(1) + language(3)
        (STREAM_CATEGORY_AUDIO, c::PG | c::IG) => entry.language = lang(1),
        // Audio: coding_type(1) + format_rate(1) + language(3)
        (STREAM_CATEGORY_AUDIO, _) => {
            (entry.audio_format, entry.audio_rate) = nibbles(1);
            entry.language = lang(2);
        }
        // PG: coding_type(1) + language(3); TextST adds character_code(1) first.
        (STREAM_CATEGORY_PG_SUBTITLE, c::TEXT_SUBTITLE) => entry.language = lang(2),
        (STREAM_CATEGORY_PG_SUBTITLE, _) => entry.language = lang(1),
        // IG is parsed only to find the next entry and is then discarded by the caller.
        _ => {}
    }
    Some((entry, sa_end))
}

// Decode a 3-byte BD-ROM ISO 639-2 language field; NUL/blank/non-letter bytes become empty.
fn decode_bd_lang(raw: &[u8]) -> String {
    let mut words = raw
        .split(|&b| b == 0 || b.is_ascii_whitespace())
        .filter(|w| !w.is_empty());
    match (words.next(), words.next()) {
        (Some(w), None) if w.iter().all(u8::is_ascii_alphabetic) => {
            String::from_utf8_lossy(w).into_owned()
        }
        _ => String::new(),
    }
}

/// The audio and subtitle entries of a playlist, each with the list it stands in and its number
/// there. A player counts from 1 and counts every entry, also one that is no stream.
pub fn numbered(streams: &[StreamEntry]) -> impl Iterator<Item = (CodecKind, usize, &StreamEntry)> {
    let (mut audio, mut subtitles) = (0, 0);
    streams.iter().filter_map(move |s| {
        let (list, last) = match s.stream_type {
            STREAM_CATEGORY_AUDIO | STREAM_CATEGORY_SECONDARY_AUDIO => {
                (CodecKind::Audio, &mut audio)
            }
            STREAM_CATEGORY_PG_SUBTITLE if !s.secondary => (CodecKind::Subtitle, &mut subtitles),
            _ => return None,
        };
        *last += 1;
        Some((list, *last, s))
    })
}

/// The numbers of a title's streams of one kind in the list of its playlist.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct StreamNumbers {
    // Of each stream, in order; 0 for one that stands in the other list.
    streams: Vec<usize>,
    /// How many entries the list has.
    pub entries: usize,
}

fn index_of(kind: CodecKind) -> usize {
    usize::from(kind == CodecKind::Subtitle)
}

/// The clip that carries each stream of one playlist: the one whose STN table lists it, as a PID
/// names a stream only within one clip. A stream of a sub-path clip counts as its play item's.
#[derive(Clone, Debug)]
pub struct StreamClips {
    primary: ClipId,
    added: HashMap<u16, ClipId>,
    // Of the audio and of the subtitles; `None` when they are 1, 2, 3 and so on to the end.
    numbers: [Option<StreamNumbers>; 2],
}

impl StreamClips {
    /// `None` for a playlist with no play item.
    pub fn of(playlist: &Playlist) -> Option<Self> {
        let clip = |item: usize| Some(playlist.play_items.get(item)?.clip_id.as_str());
        let primary = clip(playlist.primary_play_item)?;
        let mut added = HashMap::new();
        for (s, &item) in playlist.streams.iter().zip(&playlist.stream_items) {
            if let Some(clip) = clip(item).filter(|&c| c != primary) {
                added.entry(s.pid).or_insert_with(|| ClipId::from(clip));
            }
        }
        let mut numbers = [StreamNumbers::default(), StreamNumbers::default()];
        for (list, number, s) in numbered(&playlist.streams) {
            numbers[index_of(list)].entries = number;
            if let Some(kind) = crate::stream_kind(s).filter(|_| !s.repeat) {
                let number = if kind == list { number } else { 0 };
                numbers[index_of(kind)].streams.push(number);
            }
        }
        let uneven = |n: &StreamNumbers| !n.streams.iter().copied().eq(1..=n.entries);
        Some(StreamClips {
            primary: primary.into(),
            added,
            numbers: numbers.map(|n| Some(n).filter(uneven)),
        })
    }

    /// Every stream in the one clip `id`.
    pub fn all_in(id: ClipId) -> Self {
        StreamClips {
            primary: id,
            added: HashMap::new(),
            numbers: [None, None],
        }
    }

    /// The clip that carries the stream `pid`.
    pub fn clip(&self, pid: u16) -> &str {
        self.added.get(&pid).unwrap_or(&self.primary)
    }
}

/// The streams of one playlist and the clips they are in.
#[derive(Debug)]
pub struct PlaylistStreams {
    /// `None` for a playlist with no play item.
    pub clips: Option<StreamClips>,
    pub streams: Vec<StreamEntry>,
    /// The playlist's [`duration_ticks`](Playlist::duration_ticks).
    pub ticks: u64,
}

impl From<Playlist> for PlaylistStreams {
    fn from(playlist: Playlist) -> Self {
        PlaylistStreams {
            clips: StreamClips::of(&playlist),
            ticks: playlist.duration_ticks(),
            streams: playlist.streams,
        }
    }
}

// Cap on STN entries `Playlists` holds; past it a playlist has to be read again.
const MAX_KEPT_ENTRIES: usize = 65_536;

// Cap on the PIDs the title records name by another clip than their primary one. A real title
// adds a handful; a crafted one could add 65,535.
const MAX_TITLE_PIDS: usize = 65_536;

/// What a scan keeps of the playlists it read, by file name as the disc lists it: enough to
/// name their streams without another read. The size is bounded, so a playlist can be missing.
#[derive(Debug, Default)]
pub struct Playlists {
    by_name: HashMap<String, PlaylistStreams>,
    entries: usize,
    // The playlists that are titles: the clips carrying their streams.
    titles: HashMap<String, StreamClips>,
    // PIDs those records name besides their primary clip's, and the numbers they hold.
    title_pids: usize,
    // Files whose play item list was cut short.
    cut: HashSet<String>,
    // Files that could not be read or parsed.
    unread: HashSet<String>,
}

impl Playlists {
    /// The streams of the playlist file `name`.
    pub fn streams(&self, name: &str) -> Option<&PlaylistStreams> {
        self.by_name.get(name)
    }

    /// The clips that carry the streams of the title read from the file `name`. Kept for more
    /// playlists than [`streams`](Self::streams) has.
    pub fn title_clips(&self, name: &str) -> Option<&StreamClips> {
        self.titles.get(name)
    }

    /// The numbers of the streams of `kind` in the title read from the file `name`; `None` when
    /// they are 1, 2, 3 and so on to the end of the list, or not known.
    pub fn stream_numbers(&self, name: &str, kind: CodecKind) -> Option<&StreamNumbers> {
        self.titles.get(name)?.numbers[index_of(kind)].as_ref()
    }

    /// The number of each stream of `kind` in the title read from the file `name`. Goes on without
    /// end.
    pub fn numbers(&self, name: &str, kind: CodecKind) -> impl Iterator<Item = usize> {
        let uneven = self.stream_numbers(name, kind);
        let uneven = uneven.map_or(&[][..], |n| &n.streams[..]);
        uneven.iter().copied().chain(uneven.len() + 1..)
    }

    /// Whether the playlist file `name` was cut short ([`Playlist::truncated`]).
    pub fn was_cut(&self, name: &str) -> bool {
        self.cut.contains(name)
    }

    /// Notes that the playlist file `name` could not be read or parsed.
    pub fn note_unread(&mut self, name: &str) {
        self.unread.insert(name.to_string());
    }

    /// Whether the scan tried the playlist file `name` in vain: another read would fail too.
    pub fn is_unread(&self, name: &str) -> bool {
        self.unread.contains(name)
    }

    /// Keeps which clip carries each stream of a title. Past the cap nothing is kept: the clips
    /// of that title's streams are then not known.
    pub fn keep_title(&mut self, name: &str, playlist: &Playlist) {
        if let Some(clips) = StreamClips::of(playlist) {
            let numbers = clips.numbers.iter().flatten().map(|n| n.streams.len());
            let pids = clips.added.len() + numbers.sum::<usize>();
            let pids = self.title_pids.saturating_add(pids);
            if pids <= MAX_TITLE_PIDS {
                self.title_pids = pids;
                self.titles.insert(name.to_string(), clips);
            }
        }
    }

    /// Keeps the streams of a playlist and their clips.
    pub fn keep(&mut self, name: &str, mut playlist: Playlist) {
        if playlist.truncated {
            self.cut.insert(name.to_string());
        }
        let n = playlist.streams.len();
        if self.entries.saturating_add(n) > MAX_KEPT_ENTRIES {
            return;
        }
        self.entries += n;
        // The list may have room for many entries that were dropped.
        playlist.streams.shrink_to_fit();
        self.by_name.insert(name.to_string(), playlist.into());
    }
}

#[cfg(test)]
#[path = "mpls_tests.rs"]
mod tests;
