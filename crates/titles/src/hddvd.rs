//! HD DVD titles: the clips (`.evo`) in `HVDVD_TS/`, composed by the disc's own playlist.
//!
//! That is the highest-numbered `ADV_OBJ/VPLST<n>.XPL`, an XML file with one `<Title>` per title. It
//! names each clip by its `.MAP` sidecar; the `.EVO` of the same stem is read, and no `.MAP` file.
//! When it gives no title, the clip table in the first `.vti` and the clips' names decide.

use crate::bluray::usable_extents;
use crate::bytes::be32;
use crate::error::Result;
use crate::mpls::MPLS_TICKS_PER_SEC;
use crate::text::display_text;
use crate::{
    Clip, ClipId, ContentFormat, ContentSegment, DiscTitle, Extent, TitleSelectionEvidence,
    dvd::extents_bytes, numbered_chapters, xml_text,
};
use std::cmp::Reverse;
use std::collections::{HashMap, HashSet};
use udf::{SectorRead, UdfFs};

/// Extension of the clips in `HVDVD_TS/`.
pub const HDDVD_CLIP_EXT: &str = ".evo";

// Magic of the Advanced VTS information file (`HVDVD_TS/HVA00001.VTI`).
const HDDVD_VTI_MAGIC: &[u8] = b"ADVANCED-VTS";

// Bytes between the entries of its clip table. Each holds a NUL-terminated `<name>.EVO` at one
// offset, so all names share one residue modulo this stride, which finds the table.
const VTI_CLIP_ENTRY_STRIDE: usize = 0x140;

// Most clip names read from a VTI: a real table holds a few dozen, a crafted file of 64 MiB
// millions.
const MAX_VTI_HITS: usize = 8192;

// The clip names of a VTI in authored order: of the NUL-terminated `*.EVO` names, the largest
// group sharing one residue modulo the stride; of equal groups, the one that starts first.
fn parse_vti_clip_order(vti: &[u8]) -> Vec<String> {
    if !vti.starts_with(HDDVD_VTI_MAGIC) {
        return Vec::new();
    }
    // By residue: the offset of the first name, and the names.
    let mut groups: HashMap<usize, (usize, Vec<String>)> = HashMap::new();
    let mut hits = 0;
    let mut next = 0;
    for word in vti.split_inclusive(|b| !b.is_ascii_graphic()) {
        let start = next;
        next += word.len();
        if let Some((&0, name)) = word.split_last()
            && name.len() >= 5
            && name[name.len() - 4..].eq_ignore_ascii_case(b".EVO")
        {
            let group = groups.entry(start % VTI_CLIP_ENTRY_STRIDE);
            let (_, names) = group.or_insert_with(|| (start, Vec::new()));
            names.push(String::from_utf8_lossy(name).into_owned());
            hits += 1;
            if hits == MAX_VTI_HITS {
                break;
            }
        }
    }
    let largest = groups
        .into_values()
        .max_by_key(|(first, names)| (names.len(), Reverse(*first)));
    largest.map(|(_, names)| names).unwrap_or_default()
}

// Whether a clip is a part of the split feature, in any case: a name beginning `feature`
// (`FEATURE_1`/`_2`, `feature_Divide`) but not `featurette`, or a primary-EVOB part `PEVOB_<n>`.
fn is_feature_clip(name: &str) -> bool {
    let lower = file_stem(name).to_ascii_lowercase();
    if let Some(rest) = lower.strip_prefix("feature") {
        return !rest.starts_with("tte");
    }
    let part = lower.strip_prefix("pevob_");
    part.is_some_and(|n| !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit()))
}

// `name` without its extension.
fn file_stem(name: &str) -> &str {
    name.rsplit_once('.').map_or(name, |(stem, _)| stem)
}

// A clip named by a `<Title>` of the playlist, with its place on the title's timeline.
#[derive(Debug, PartialEq)]
struct XplClip {
    // File name, in lower case.
    evo: String,
    begin_secs: f64,
    end_secs: f64,
    // Where the clip's own media starts (`clipTimeBegin`).
    clip_begin_secs: Option<f64>,
}

// A `<Title>` of the playlist. The clips are in playback order.
#[derive(Debug, PartialEq)]
struct XplTitle {
    number: u16,
    name: String,
    duration_secs: f64,
    clips: Vec<XplClip>,
    // Start times in seconds.
    chapters: Vec<f64>,
    // False once a clip element is cut by the cap, names no `.evo`, or lacks a title time (or
    // ends at or before its begin).
    complete: bool,
}

// The seconds of an `HH:MM:SS:FF` or `MM:SS:FF` timecode, `FF` counting `time_base` frames a
// second. 60 is scaled by 1001/1000: measured on a disc, not from a spec. The other bases are
// taken at face value, unproven.
fn parse_timecode(s: &str, time_base: u32) -> Option<f64> {
    let number = |p: &str| p.trim().parse::<u32>().ok().map(f64::from);
    let fields: Vec<f64> = s.split(':').map(number).collect::<Option<_>>()?;
    let (h, m, s, f) = match fields[..] {
        [h, m, s, f] => (h, m, s, f),
        [m, s, f] => (0.0, m, s, f),
        _ => return None,
    };
    let nominal = h * 3600.0 + m * 60.0 + s + f / f64::from(time_base.max(1));
    Some(if time_base == 60 {
        nominal * 1.001
    } else {
        nominal
    })
}

// `60fps` → 60, which an unreadable rate is taken for too.
fn parse_frame_rate(s: &str) -> u32 {
    let end = s.find(|c: char| !c.is_ascii_digit()).unwrap_or(s.len());
    s[..end].parse().unwrap_or(60)
}

// The clip a `src` means: `file:///.../FEATURE_1.MAP` → `feature_1.evo`.
fn evo_from_src(src: &str) -> Option<String> {
    let stem = file_stem(src.rsplit(['/', '\\']).next()?);
    (!stem.is_empty()).then(|| format!("{}{HDDVD_CLIP_EXT}", stem.to_ascii_lowercase()))
}

// Deepest nesting of XPL elements: a real playlist is about 6 deep.
const MAX_XPL_DEPTH: usize = 32;
// Most attributes on one XPL element, and namespace declarations in the whole file: the parser
// compares each with all before it. A real playlist has about ten and one.
const MAX_XPL_ATTRS_PER_TAG: usize = 256;
const MAX_XPL_NAMESPACES: usize = 256;

// The largest playlist parsed: a real one is some KB, and the parser builds a tree of it all.
const MAX_XPL_BYTES: usize = 1024 * 1024;

/// Most titles one playlist gives: a small crafted file can name many.
pub const MAX_XPL_TITLES: usize = 512;
const MAX_XPL_CLIPS_PER_TITLE: usize = 256;
const MAX_XPL_CHAPTERS_PER_TITLE: usize = 1024;

/// Most `.evo` clips a scan resolves: each costs reads.
pub const MAX_HDDVD_CLIPS: usize = 512;

/// Most extents held over all clips, and again over all titles, of one scan.
pub const MAX_HDDVD_EXTENTS: usize = if cfg!(test) { 1 << 12 } else { 1 << 22 };

// Rejects XML the recursive-descent parser cannot take safely: nesting past MAX_XPL_DEPTH can
// overflow the stack, which no Err or catch_unwind contains, and its attribute and namespace
// checks take quadratic time.
fn xpl_within_limits(text: &str) -> bool {
    let b = text.as_bytes();
    let mut i = 0usize;
    let mut depth = 0usize;
    let mut namespaces = 0usize;
    // Index just past `needle`, or the end of input when unterminated.
    let after = |from: usize, needle: &[u8]| -> usize {
        b[from..]
            .windows(needle.len())
            .position(|w| w == needle)
            .map_or(b.len(), |p| from + p + needle.len())
    };
    while i < b.len() {
        if b[i] != b'<' {
            i += 1;
            continue;
        }
        match b.get(i + 1) {
            Some(b'/') => {
                depth = depth.saturating_sub(1);
                i = after(i, b">");
            }
            Some(b'?') => i = after(i + 2, b"?>"),
            Some(b'!') if b[i..].starts_with(b"<!--") => i = after(i + 4, b"-->"),
            Some(b'!') if b[i..].starts_with(b"<![CDATA[") => i = after(i + 9, b"]]>"),
            // The parser refuses a DOCTYPE, so its inner structure does not matter.
            Some(b'!') => i = after(i, b">"),
            _ => {
                // A start tag, up to its `>`: one in a quoted value is text.
                let mut j = i + 1;
                let mut quote = 0u8;
                let mut attrs = 0usize;
                let mut prev = 0u8;
                while j < b.len() {
                    let c = b[j];
                    if quote != 0 {
                        if c == quote {
                            quote = 0;
                        }
                    } else if c == b'"' || c == b'\'' {
                        quote = c;
                    } else if c == b'>' {
                        break;
                    } else if c == b'=' {
                        attrs += 1;
                    } else if b[j..].starts_with(b"xmlns") {
                        namespaces += 1;
                    }
                    prev = c;
                    j += 1;
                }
                if attrs > MAX_XPL_ATTRS_PER_TAG || namespaces > MAX_XPL_NAMESPACES {
                    return false;
                }
                if prev != b'/' {
                    depth += 1;
                    if depth > MAX_XPL_DEPTH {
                        return false;
                    }
                }
                i = j + 1;
            }
        }
    }
    true
}

// `[HD]` §4.4.2: the 283-byte header of an AACS-encapsulated Advanced Resource File, and its
// FILE_ID. Bytes 7..11 hold the Resource Data size Nfs (Tables 4-12 to 4-14).
const ARF_HEADER_LEN: usize = 283;
const ARF_FILE_ID: &[u8; 4] = b"AACS";

// The Resource Data of an AACS-encapsulated ARF (a genuine disc's playlist), or the bytes
// themselves when bare (a rip strips the wrapper). Hash (`12h`), MAC (`02h`) and Non-Protected
// (`21h`) formats carry it in the clear after the header; `None` for the encrypted ones.
fn arf_resource(bytes: &[u8]) -> Option<&[u8]> {
    if bytes.len() < ARF_HEADER_LEN || !bytes.starts_with(ARF_FILE_ID) {
        return Some(bytes);
    }
    let size = be32(bytes, 7) as usize;
    let end = ARF_HEADER_LEN.saturating_add(size).min(bytes.len());
    matches!(bytes[4], 0x02 | 0x12 | 0x21).then(|| &bytes[ARF_HEADER_LEN..end])
}

// The titles of a playlist. Elements match by local name, in any namespace. None, with a
// warning, when it is encrypted, no XML or over the caps of `xpl_within_limits`.
fn parse_xpl(xpl: &[u8]) -> Option<Vec<XplTitle>> {
    let Some(xpl) = arf_resource(xpl) else {
        tracing::warn!(target: "titles", "playlist is an encrypted AACS ARF: not parsed");
        return None;
    };
    let text = xml_text(xpl);
    if !xpl_within_limits(&text) {
        tracing::warn!(target: "titles", "playlist exceeds the nesting, attribute or namespace cap: not parsed");
        return None;
    }
    let doc = match roxmltree::Document::parse(&text) {
        Ok(doc) => doc,
        Err(e) => {
            tracing::warn!(target: "titles", error = %e,
                "playlist is not valid XML: not parsed");
            return None;
        }
    };
    let local = |n: &roxmltree::Node, name: &str| n.tag_name().name() == name;

    // Timecodes count frames of timeBase; tickBase, the clock of the markup, stands in for it.
    let time_base = doc
        .descendants()
        .find(|n| local(n, "TitleSet"))
        .and_then(|n| n.attribute("timeBase").or_else(|| n.attribute("tickBase")))
        .map_or(60, parse_frame_rate);
    let time = |n: &roxmltree::Node, name: &str| parse_timecode(n.attribute(name)?, time_base);

    let mut titles = Vec::new();
    let nodes = doc.descendants().filter(|n| local(n, "Title"));
    for title in nodes.take(MAX_XPL_TITLES) {
        let number = title
            .attribute("titleNumber")
            .and_then(|s| s.trim().parse::<u16>().ok())
            .unwrap_or(0);
        let name = title
            .attribute("displayName")
            .or_else(|| title.attribute("id"));

        let mut clips = Vec::new();
        let mut complete = true;
        let (mut nameless, mut capped) = (0usize, false);
        // Descendants, as a clip may be wrapped. Titles nested in titles then multiply the clips
        // and chapters, hence the caps.
        for c in title
            .descendants()
            .filter(|n| local(n, "PrimaryAudioVideoClip"))
        {
            if clips.len() >= MAX_XPL_CLIPS_PER_TITLE {
                capped = true;
                break;
            }
            let Some(evo) = c.attribute("src").and_then(evo_from_src) else {
                nameless += 1;
                continue;
            };
            let begin = time(&c, "titleTimeBegin");
            let end = time(&c, "titleTimeEnd");
            // Without both title times, the end after the begin, the clip's length is a guess.
            complete &= matches!((begin, end), (Some(b), Some(e)) if e > b);
            let begin_secs = begin.unwrap_or(0.0);
            clips.push(XplClip {
                evo,
                begin_secs,
                end_secs: end.unwrap_or(begin_secs),
                clip_begin_secs: time(&c, "clipTimeBegin"),
            });
        }
        if nameless > 0 || capped {
            complete = false;
            tracing::warn!(target: "titles", title = number, nameless, capped,
                "playlist title lists clips that are left out");
        }
        if clips.is_empty() {
            continue;
        }
        titles.push(XplTitle {
            number,
            name: display_text(name.unwrap_or("")),
            duration_secs: time(&title, "titleDuration").unwrap_or(0.0),
            clips,
            chapters: title
                .descendants()
                .filter(|n| local(n, "Chapter"))
                .filter_map(|ch| time(&ch, "titleTimeBegin"))
                .take(MAX_XPL_CHAPTERS_PER_TITLE)
                .collect(),
            complete,
        });
    }
    Some(titles)
}

/// The name of the Advanced-Content playlist the titles are composed from: the
/// `ADV_OBJ/VPLST<n>.XPL` of the highest number, the first listed of equals (the startup
/// sequence in US 2007/0098359, Fig. 50 step 3-4; `DISCID.DAT` only adds persistent
/// storage to the search). Its number names its Title Key File too.
pub fn playlist_name(fs: &UdfFs) -> Option<&str> {
    let mut best: Option<(Option<u32>, &str)> = None;
    for e in &fs.find_dir("/ADV_OBJ")?.entries {
        let lower = e.name.to_ascii_lowercase();
        let Some(n) = lower
            .strip_prefix("vplst")
            .and_then(|r| r.strip_suffix(".xpl"))
        else {
            continue;
        };
        // `None < Some(_)`: an unnumbered name is used only when no numbered one exists.
        let n = n.parse::<u32>().ok();
        if !e.is_dir && best.is_none_or(|(b, _)| n > b) {
            best = Some((n, e.name.as_str()));
        }
    }
    best.map(|(_, name)| name)
}

// The bytes of that playlist; `None` when there is none, or it is logged as unreadable or too
// large. `Err` when reading is over.
fn read_adv_obj_xpl(reader: &mut dyn SectorRead, fs: &UdfFs) -> Result<Option<Vec<u8>>> {
    let Some(name) = playlist_name(fs) else {
        return Ok(None);
    };
    match fs.read_file_prefix(reader, &format!("/ADV_OBJ/{name}"), MAX_XPL_BYTES + 1) {
        Ok(bytes) if bytes.len() <= MAX_XPL_BYTES => return Ok(Some(bytes)),
        Ok(_) => tracing::warn!(
            target: "titles",
            xpl = ?name,
            "playlist exceeds the parser cap; falling back to the per-clip heuristic"
        ),
        Err(e) if e.ends(reader) => return Err(e.into()),
        Err(e) => tracing::warn!(
            target: "titles",
            xpl = ?name,
            error = %e,
            "playlist unreadable; falling back to the per-clip heuristic"
        ),
    }
    Ok(None)
}

// The authored clip order, from the VTI called `name`; empty when that is logged as unusable.
// `Err` when reading is over.
fn read_vti_order(reader: &mut dyn SectorRead, fs: &UdfFs, name: &str) -> Result<Vec<String>> {
    match fs.read_file(reader, &format!("/HVDVD_TS/{name}")) {
        Ok(bytes) => {
            let order = parse_vti_clip_order(&bytes);
            if order.is_empty() {
                tracing::warn!(
                    target: "titles",
                    vti = ?name,
                    "no clip table in the VTI; without a playlist each clip is its own title"
                );
            }
            Ok(order)
        }
        Err(e) if e.ends(reader) => Err(e.into()),
        Err(e) => {
            tracing::warn!(
                target: "titles",
                vti = ?name,
                error = %e,
                "authored clip order unreadable; falling back to the per-clip heuristic"
            );
            Ok(Vec::new())
        }
    }
}

// A clip on the disc with its read plan, under the name the disc lists.
struct EvoClip<'a> {
    name: &'a str,
    bytes: u64,
    extents: Vec<Extent>,
}

// The clips by lower-case name; `None` for one without a read plan, which was logged.
type EvoClips<'a> = HashMap<&'a str, Option<EvoClip<'a>>>;

// The readable extents of a file; `None` when it has none, or has data at LBA 0 and would be
// short of that.
fn whole_extents(file_exts: &[(u32, u32)]) -> Option<Vec<Extent>> {
    let extents: Vec<Extent> = usable_extents(file_exts).collect();
    let listed = file_exts.iter().filter(|e| e.1 > 0).count();
    (!extents.is_empty() && extents.len() == listed).then_some(extents)
}

// A clip played from `begin` to `end` seconds.
fn evo_part(clip_id: ClipId, begin: f64, end: f64, duration_secs: f64) -> Clip {
    let ticks = |secs: f64| (secs * MPLS_TICKS_PER_SEC).clamp(0.0, u32::MAX as f64) as u32;
    Clip {
        feed_span: None,
        marks_on_pes_clock: false,
        clip_id,
        in_time: ticks(begin),
        out_time: ticks(end),
        duration_secs,
        source_packets: 0,
    }
}

// The title that plays `clips` in this order, with one `Clip` each and no streams.
// An untimed clip has no exact content segments.
fn joined_title(clips: &[&EvoClip]) -> DiscTitle {
    DiscTitle {
        size_bytes: clips
            .iter()
            .fold(0, |sum: u64, c| sum.saturating_add(c.bytes)),
        clips: clips
            .iter()
            .map(|c| evo_part(file_stem(c.name).into(), 0.0, 0.0, 0.0))
            .collect(),
        extents: clips.iter().flat_map(|c| &c.extents).copied().collect(),
        content_format: ContentFormat::MpegPs,
        ..DiscTitle::empty()
    }
}

// The titles of the playlist whose clips are all readable: composed around a missing one, a
// title would lack its bytes while the durations and chapters still count them.
fn compose_xpl_titles(xpl_titles: &[XplTitle], evos: &EvoClips) -> Vec<DiscTitle> {
    let mut titles = Vec::new();
    let mut room = MAX_HDDVD_EXTENTS;
    for t in xpl_titles {
        let listed = |c: &XplClip| evos.get(c.evo.as_str());
        if t.clips.iter().any(|c| matches!(listed(c), Some(None))) {
            continue;
        }
        if let Some(gone) = t.clips.iter().find(|c| listed(c).is_none()) {
            tracing::warn!(target: "titles", title = t.number, clip = ?gone.evo,
                "playlist title names a clip that is not on the disc; title dropped");
            continue;
        }
        let played: Vec<&EvoClip> = t.clips.iter().filter_map(|c| listed(c)?.as_ref()).collect();
        // A list can name one clip many times: its extents and size count once per title.
        let mut seen = HashSet::new();
        let mut distinct = played.clone();
        distinct.retain(|c| seen.insert(c.name));
        let held: usize = distinct.iter().map(|c| c.extents.len()).sum();
        let Some(left) = room.checked_sub(held) else {
            tracing::warn!(target: "titles", title = t.number,
                "title list too large; title dropped");
            continue;
        };
        room = left;
        let mut duration_secs = t.duration_secs;
        if duration_secs <= 0.0 {
            duration_secs = t.clips.iter().map(|c| c.end_secs).fold(0.0, f64::max);
            tracing::warn!(target: "titles", title = t.number, duration_secs,
                "playlist title has no readable duration; the end of its last clip is taken");
        }
        let clips: Vec<Clip> = t
            .clips
            .iter()
            .zip(&played)
            .map(|(c, evo)| {
                let secs = (c.end_secs - c.begin_secs).max(0.0);
                evo_part(file_stem(evo.name).into(), c.begin_secs, c.end_secs, secs)
            })
            .collect();
        // The segments need each clip's own range, not its place on the title's timeline.
        let own = t.clips.iter().zip(&clips).map(|(c, clip)| {
            let begin = c.clip_begin_secs?;
            let end = begin + clip.duration_secs;
            Some(evo_part(clip.clip_id.clone(), begin, end, 0.0))
        });
        let mut selection_evidence = TitleSelectionEvidence::default();
        if t.complete
            && let Some(own) = own.collect::<Option<Vec<Clip>>>()
        {
            selection_evidence.segments = ContentSegment::from_clips(&own);
        }
        titles.push(DiscTitle {
            selection_evidence,
            // An identifier, not English text: apps localize what they show.
            playlist: if t.name.is_empty() {
                format!("TITLE_{}", t.number)
            } else {
                t.name.clone()
            },
            playlist_id: t.number,
            duration_secs,
            clips,
            chapters: numbered_chapters(t.chapters.iter().copied()),
            ..joined_title(&distinct)
        });
    }
    titles
}

// The read plan of every clip in `listed` (lower-case name, entry). `Err` when reading is over.
fn resolve_clips<'a>(
    reader: &mut dyn SectorRead,
    fs: &UdfFs,
    listed: &'a [(String, &udf::DirEntry)],
) -> Result<EvoClips<'a>> {
    let mut evos = EvoClips::new();
    let mut room = MAX_HDDVD_EXTENTS;
    for (key, entry) in listed {
        let name = entry.name.as_str();
        let plan = match fs.file_extents(reader, &format!("/HVDVD_TS/{name}")) {
            Ok(file_exts) => whole_extents(&file_exts)
                .filter(|extents| extents.len() <= room)
                .ok_or_else(|| "no usable extent".to_string()),
            Err(e) if e.ends(reader) => return Err(e.into()),
            Err(e) => Err(e.to_string()),
        };
        let clip = match plan {
            Ok(extents) => {
                room -= extents.len();
                // A size not read at the mount is what the extents hold.
                let bytes = match entry.size {
                    0 => extents_bytes(&extents),
                    n => n,
                };
                Some(EvoClip {
                    name,
                    bytes,
                    extents,
                })
            }
            Err(cause) => {
                tracing::warn!(
                    target: "titles",
                    clip = ?name,
                    cause,
                    "clip without a read plan; dropping every title that names it"
                );
                None
            }
        };
        evos.insert(key, clip);
    }
    Ok(evos)
}

/// The HD DVD titles of a disc, from its playlist; without a usable one, from the clips: the
/// feature's joined in the VTI's order, each other one a title. `Err` when reading is over.
pub(crate) fn scan_hddvd_titles(reader: &mut dyn SectorRead, fs: &UdfFs) -> Result<Vec<DiscTitle>> {
    let Some(ts_dir) = fs.find_dir("/HVDVD_TS") else {
        return Ok(Vec::new());
    };
    let mut clips: Vec<(String, &udf::DirEntry)> = Vec::new();
    let mut vti_name: Option<&str> = None;
    let mut names = HashSet::new();
    let mut surplus = 0usize;
    for e in ts_dir.entries.iter().filter(|e| !e.is_dir) {
        let lower = e.name.to_ascii_lowercase();
        if lower.ends_with(HDDVD_CLIP_EXT) {
            // A name listed twice is one clip: a lookup by path finds the first.
            if !names.insert(lower.clone()) {
                continue;
            }
            // Counted to the end, as the `.vti` may be listed behind any number of clips.
            if clips.len() < MAX_HDDVD_CLIPS {
                clips.push((lower, e));
            } else {
                surplus += 1;
            }
        } else if lower.ends_with(".vti") {
            vti_name = vti_name.or(Some(e.name.as_str()));
        }
    }
    if surplus > 0 {
        tracing::warn!(
            target: "titles",
            surplus,
            cap = MAX_HDDVD_CLIPS,
            "more clips than a scan lists; the surplus is left out"
        );
    }

    let evos = resolve_clips(reader, fs, &clips)?;
    if let Some(xpl) = read_adv_obj_xpl(reader, fs)? {
        let titles = parse_xpl(&xpl);
        if titles.as_ref().is_some_and(Vec::is_empty) {
            tracing::warn!(target: "titles", "playlist names no title with a clip");
        }
        let composed = compose_xpl_titles(&titles.unwrap_or_default(), &evos);
        if !composed.is_empty() {
            return Ok(composed);
        }
    }
    let order = match vti_name {
        Some(name) => read_vti_order(reader, fs, name)?,
        None => Vec::new(),
    };

    // The authored parts of the feature, each once. With one missing or unreadable there is no
    // feature: it would be short by that part.
    let mut parts: Vec<&EvoClip> = Vec::new();
    let mut in_feature: HashSet<&str> = HashSet::new();
    for name in order.iter().filter(|n| is_feature_clip(n)) {
        let gone = name.to_ascii_lowercase();
        let Some((&key, Some(clip))) = evos.get_key_value(gone.as_str()) else {
            tracing::warn!(target: "titles", clip = ?gone,
                "authored feature part missing or unusable; feature not composed");
            parts.clear();
            in_feature.clear();
            break;
        };
        if in_feature.insert(key) {
            parts.push(clip);
        }
    }

    let mut titles = Vec::new();
    if !parts.is_empty() {
        titles.push(DiscTitle {
            playlist: "FEATURE".to_string(),
            ..joined_title(&parts)
        });
    }
    // Every other clip, as the directory lists them. A title's number is its place in the list.
    for (key, _) in &clips {
        if let Some(Some(clip)) = evos.get(key.as_str())
            && !in_feature.contains(key.as_str())
        {
            titles.push(DiscTitle {
                playlist: clip.name.to_string(),
                playlist_id: titles.len() as u16,
                ..joined_title(&[clip])
            });
        }
    }
    Ok(titles)
}

#[cfg(test)]
#[path = "hddvd_tests.rs"]
mod tests;
