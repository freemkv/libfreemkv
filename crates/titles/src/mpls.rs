//! Blu-ray MPLS playlists: clips, in/out timestamps and stream tables.
//!
//! The STN table begins at PlayItem offset 32 for single-angle items. Multi-angle
//! items insert a two-byte header and ten bytes per additional angle before STN,
//! so its offset is `32 + 2 + (number_of_angles - 1) * 10`. The primary angle's
//! clip is already present at the start of the PlayItem.

use crate::ClipId;
use crate::bytes::{be16, be16_at, be32};
use crate::error::{Error, Result};
use std::collections::{HashMap, HashSet};

// Cap on the STN entries one playlist holds: a 64 MiB file could name 17 million. 262,144 x 40
// bytes, doubled by `Vec` growth, plus the languages is about 25 MB; a playlist of 1000 items
// reaches it only with 262 streams in every item, where real items list a few dozen.
const MAX_STN_ENTRIES: usize = 262_144;

// The highest PID an elementary stream can have: PIDs are 13 bits and 0x1FFF is the null packet.
// Entries above it are dropped, which bounds the streams of one playlist.
const MAX_STREAM_PID: u16 = 0x1FFE;

// MPLS and CLPI timestamps tick at 45 kHz.
pub const MPLS_TICKS_PER_SEC: f64 = 45000.0;

/// Parsed MPLS playlist.
#[derive(Debug)]
pub struct Playlist {
    /// MPLS version (e.g. "0200" or "0300").
    pub version: String,
    /// Play items in playback order
    pub play_items: Vec<PlayItem>,
    /// Streams from the primary (longest populated) play item's STN table,
    /// unioned with any additional streams present in other play items.
    pub streams: Vec<StreamEntry>,
    /// Index in `play_items` whose STN table supplied the primary stream list.
    pub primary_play_item: usize,
    /// Index in `play_items` whose STN table supplied each entry of `streams`.
    pub stream_items: Vec<usize>,
    /// Leading entries of `streams` that stand in the primary play item's own table; the rest
    /// were added from other items.
    pub primary_len: usize,
    /// Playlist marks (chapter points, etc.)
    pub marks: Vec<PlaylistMark>,
    /// AppInfoPlayList PlayList_playback_type (byte 45): 1 sequential, 2 random,
    /// 3 shuffle. `None` when the header has no AppInfoPlayList before the PlayList.
    pub playback_type: Option<u8>,
    /// A PlayItem or an STN table was dropped or the list was cut short: `play_items` or
    /// `streams` is not the whole playlist, or a play item ends before it starts.
    pub truncated: bool,
}

/// A playlist mark entry from the PlayListMark section.
#[derive(Debug, Clone)]
pub struct PlaylistMark {
    /// PlayListMark mark_type (BD-ROM PlayListMark spec):
    ///   0 = reserved, 1 = entry mark (chapter), 2 = link point.
    /// Chapter filters should test `== 1`, not `<= 1`.
    pub mark_type: u8,
    /// Which play item this mark belongs to. Carries the per-PlayItem
    /// timebase needed to place a mark in a multi-PlayItem playlist; the
    /// chapter builder resolves each mark against that PlayItem.
    pub play_item_ref: u16,
    /// Timestamp in 45kHz PTS ticks
    pub timestamp: u32,
}

impl PlaylistMark {
    // Only mark_type == 1 is a chapter (0 = reserved, 2 = link point).
    // Route all chapter filters through here; a hand-rolled `<= 1` copy
    // once drifted and silently counted reserved marks as chapters.
    pub fn is_chapter_mark(&self) -> bool {
        self.mark_type == 1
    }
}

/// A play item — one clip reference with in/out times.
#[derive(Debug)]
pub struct PlayItem {
    /// Clip filename without extension (e.g. "00001")
    pub clip_id: String,
    /// In-time in 45kHz ticks
    pub in_time: u32,
    /// Out-time in 45kHz ticks
    pub out_time: u32,
    /// Connection condition (1=non-seamless, 5/6=seamless).
    pub connection_condition: u8,
}

/// A stream entry from the STN table.
#[derive(Debug, Clone, Default)]
pub struct StreamEntry {
    /// Stream category: 1=video, 2=audio, 3=PG subtitle, 5=secondary audio,
    /// 6=secondary video, 7=DV EL. IG (4) is consumed during parsing to keep
    /// the STN cursor aligned but is never retained as a StreamEntry.
    pub stream_type: u8,
    /// MPEG-TS PID
    pub pid: u16,
    /// Coding type (0x24=HEVC, 0x1B=H264, 0x83=TrueHD, etc.)
    pub coding_type: u8,
    /// Video format (1=480i, 4=1080i, 5=720p, 6=1080p, 8=2160p)
    pub video_format: u8,
    /// Video frame rate (1=23.976, 2=24, 3=25, 4=29.97, 6=50, 7=59.94)
    pub video_rate: u8,
    /// Audio channel layout (1=mono, 3=stereo, 6=5.1, 12=combo)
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
/// PlayItems list. The PID alone is the key, and one primary video is kept.
pub fn parse(data: &[u8]) -> Result<Playlist> {
    if data.len() < 40 || !data.starts_with(b"MPLS") {
        return Err(Error::Mpls);
    }

    let version = String::from_utf8_lossy(&data[4..8]).to_string();
    let playlist_start = be32(data, 8) as usize;
    let mark_start = be32(data, 12) as usize;

    // PlayList: length(4), reserved(2), number of PlayItems(2), number of SubPaths(2).
    let pl = data.get(playlist_start..).filter(|pl| pl.len() >= 10);
    let pl = pl.ok_or(Error::Mpls)?;
    let num_play_items = be16(pl, 6) as usize;

    // AppInfoPlayList sits at byte 40: length(4), reserved(1), playback type(1).
    let playback_type = (playlist_start >= 46 && be32(data, 40) >= 2).then(|| data[45]);

    // num_play_items is an untrusted u16 (max 65535); cap the pre-allocation
    // so a truncated/fuzz input can't force a large reservation that the
    // bounds-checked loop never fills. 256 covers any realistic playlist.
    let mut play_items = Vec::with_capacity(num_play_items.min(256));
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
    let mut subclip = std::collections::BTreeSet::new();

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

        // As UDF names: no control characters, so the name still finds its file.
        let clip_id: String = String::from_utf8_lossy(&item[0..5])
            .chars()
            .filter(|c| !c.is_control())
            .collect();
        // After clip_id[0..5] and codec_id[5..9], item[9] is fully reserved;
        // item[10] holds is_multi_angle (bit 4) plus connection_condition in its
        // low nibble. stc_id follows at item[11] and in_time at item[12..16].
        let connection_condition = item[10] & 0x0F;
        let in_time = be32(item, 12);
        let out_time = be32(item, 16);
        if out_time < in_time {
            inverted.note(item_idx);
        }

        // STN table offset: base 32, shifted past the multi-angle angle block when
        // present (issue #45 — see the module `//!` header for the layout and why a
        // fixed 32 misparses). is_multi_angle is bit 4 of item[10].
        let is_multi_angle = (item[10] & 0x10) != 0;
        let stn_offset = if is_multi_angle && item.len() > 32 {
            let number_of_angles = item[32] as usize;
            32 + 2 + number_of_angles.saturating_sub(1) * 10
        } else {
            32
        };
        // `<`: the 16-byte STN header spans item[stn_offset..stn_offset+16], so a
        // stream-less STN table ending exactly at the item boundary is still read.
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
            let listed = parsed.len();
            stn_entries += listed;
            parsed.retain(|e| e.pid <= MAX_STREAM_PID);
            impossible_pids += listed - parsed.len();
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
            connection_condition,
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
            "stream entries naming a PID above 0x1FFE are dropped"
        );
    }
    if no_pid > 0 {
        tracing::warn!(
            target: "titles",
            entries = no_pid,
            "stream entries that name no PID (unknown type, too short, or PID 0) are not used"
        );
    }
    let (streams, stream_items, primary_play_item, primary_len) = merge_play_item_stns(item_stns);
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

    // Parse PlayListMark section
    let mut marks = Vec::new();
    // The section needs at least 6 bytes: length(4) + num_marks(2).
    if let Some(num_marks) = mark_start.checked_add(4).and_then(|o| be16_at(data, o))
        && mark_start > 0
    {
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
            // PlayListMark entry: reserved(1) + mark_type(1) +
            // ref_to_PlayItem_id(2) + mark_time_stamp(4) +
            // entry_ES_PID(2) + duration(4). mark_type is at +1, not +0.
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
    } else if mark_start > 0 {
        tracing::warn!(
            target: "titles",
            mark_start,
            "chapter mark table lies outside the playlist file; it has no chapters"
        );
    }

    let damaged = [&short, &cut, &unreadable, &inverted];
    let dropped = stn_full || damaged.iter().any(|d| d.count > 0);
    Ok(Playlist {
        version,
        play_items,
        streams,
        primary_play_item,
        stream_items,
        primary_len,
        marks,
        playback_type,
        truncated: truncated || dropped,
    })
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
    subclip: &mut std::collections::BTreeSet<u16>,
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

fn is_usable_feature_entry(e: &StreamEntry) -> bool {
    e.coding_type != 0
        && e.pid != 0
        && !(e.stream_type == STREAM_CATEGORY_PG_SUBTITLE && e.secondary)
}

// Primary STN comes from the longest PlayItem with usable streams, unioned by PID
// with other PlayItems (never adding a second primary video or duplicate PIDs). Returns the
// streams, the play item each came from, the primary play item and its own table's length.
fn merge_play_item_stns(
    mut item_stns: Vec<(usize, u32, Vec<StreamEntry>)>,
) -> (Vec<StreamEntry>, Vec<usize>, usize, usize) {
    use std::collections::hash_map::Entry;
    if item_stns.is_empty() {
        return (Vec::new(), Vec::new(), 0, 0);
    }
    let best_idx = item_stns
        .iter()
        .enumerate()
        .max_by_key(|(idx, (_, dur, entries))| {
            let usable = entries.iter().any(is_usable_feature_entry);
            (usable, *dur, std::cmp::Reverse(*idx))
        })
        .map_or(0, |(idx, _)| idx);
    let primary_play_item = item_stns[best_idx].0;
    let mut out = std::mem::take(&mut item_stns[best_idx].2);
    let mut items = vec![primary_play_item; out.len()];
    let primary_len = out.len();
    // First position of each PID: the tables are disc-controlled, so no scan of `out` per entry.
    let mut at: HashMap<u16, usize> = HashMap::with_capacity(out.len());
    for (pos, e) in out.iter().enumerate() {
        at.entry(e.pid).or_insert(pos);
    }
    let mut has_video = out
        .iter()
        .any(|e| e.stream_type == STREAM_CATEGORY_VIDEO && e.coding_type != 0 && e.pid != 0);

    for (item, _, entries) in item_stns {
        for entry in entries {
            if entry.coding_type == 0 || entry.pid == 0 {
                continue;
            }
            let is_video = entry.stream_type == STREAM_CATEGORY_VIDEO;
            if is_video && has_video {
                continue;
            }
            match at.entry(entry.pid) {
                Entry::Occupied(known) => {
                    let pos = *known.get();
                    if is_usable_feature_entry(&out[pos]) || !is_usable_feature_entry(&entry) {
                        continue;
                    }
                    out[pos] = entry;
                    items[pos] = item;
                }
                Entry::Vacant(new) => {
                    new.insert(out.len());
                    out.push(entry);
                    items.push(item);
                }
            }
            has_video |= is_video;
        }
    }
    (out, items, primary_play_item, primary_len)
}

impl Playlist {
    /// Clip ID of the play item whose STN table supplied the primary stream list.
    pub fn primary_clip_id(&self) -> Option<&str> {
        self.play_items
            .get(self.primary_play_item)
            .or_else(|| self.play_items.first())
            .map(|pi| pi.clip_id.as_str())
    }

    /// Clip ID of the play item whose STN table supplied `streams[index]`: the clip that
    /// carries that PID. A PID names a stream only within one clip.
    /// A stream of a sub-path clip (entry type 2) is reported under its play item's clip.
    pub fn stream_clip_id(&self, index: usize) -> Option<&str> {
        self.stream_items
            .get(index)
            .and_then(|&item| self.play_items.get(item))
            .map(|pi| pi.clip_id.as_str())
            .or_else(|| self.primary_clip_id())
    }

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
pub(crate) fn decode_bd_lang(raw: &[u8]) -> String {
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

/// The clip that carries each stream of one playlist: the primary PlayItem's
/// ([`Playlist::primary_clip_id`]), except for the PIDs only another PlayItem's STN lists.
#[derive(Clone, Debug)]
pub struct StreamClips {
    primary: ClipId,
    added: HashMap<u16, ClipId>,
}

impl StreamClips {
    /// `None` for a playlist with no play item.
    pub fn of(playlist: &Playlist) -> Option<Self> {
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

    /// Every stream in the one clip `id`.
    pub fn all_in(id: ClipId) -> Self {
        StreamClips {
            primary: id,
            added: HashMap::new(),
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
    // PIDs those records name besides their primary clip's.
    title_pids: usize,
    // Files whose play item list was cut short.
    cut: HashSet<String>,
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

    /// Whether the playlist file `name` was cut short ([`Playlist::truncated`]).
    pub fn was_cut(&self, name: &str) -> bool {
        self.cut.contains(name)
    }

    /// Keeps which clip carries each stream of a title. Past the cap nothing is kept: the clips
    /// of that title's streams are then not known.
    #[doc(hidden)]
    pub fn keep_title(&mut self, name: &str, playlist: &Playlist) {
        if let Some(clips) = StreamClips::of(playlist) {
            let pids = self.title_pids.saturating_add(clips.added.len());
            if pids <= MAX_TITLE_PIDS {
                self.title_pids = pids;
                self.titles.insert(name.to_string(), clips);
            }
        }
    }

    /// Keeps the streams of a playlist and their clips.
    #[doc(hidden)]
    pub fn keep(&mut self, name: &str, playlist: Playlist) {
        if playlist.truncated {
            self.cut.insert(name.to_string());
        }
        let n = playlist.streams.len();
        if self.entries.saturating_add(n) > MAX_KEPT_ENTRIES {
            return;
        }
        self.entries += n;
        let clips = StreamClips::of(&playlist);
        let streams = playlist.streams;
        self.by_name
            .insert(name.to_string(), PlaylistStreams { clips, streams });
    }
}

#[cfg(test)]
#[path = "mpls_tests.rs"]
mod tests;
