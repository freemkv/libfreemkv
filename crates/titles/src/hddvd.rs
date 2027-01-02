//! HD DVD titles: the clips (`.evo`) in `HVDVD_TS/`, composed by the disc's own playlist.
//!
//! That is the highest-numbered `ADV_OBJ/VPLST<n>.XPL`, an XML file with one `<Title>` per title. It
//! names each clip by its `.MAP` sidecar; the `.EVO` of the same stem is read, and no `.MAP` file.
//! When no playlist parses, the clip table in `HVA*.VTI` and the clips' names decide.

use crate::error::Result;
use crate::mpls::MPLS_TICKS_PER_SEC;
use crate::text::display_text;
use crate::{
    Clip, ClipId, ContentFormat, ContentSegment, DiscTitle, Extent, TitleSelectionEvidence,
    dvd::extents_bytes, numbered_chapters, xml_text,
};
use std::collections::BTreeMap;
use udf::SectorRead;

/// Clip stream-file extension in the HD-DVD `HVDVD_TS/` tree. HD-DVD is a
/// separate tree from BD, so this is a separate constant — deliberately NOT an
/// entry in `bluray`'s `CLIP_STREAM_EXTS`.
pub const HDDVD_CLIP_EXT: &str = ".evo";

/// HD-DVD Advanced VTS information file magic (`HVDVD_TS/HVA00001.VTI`). The VTI
/// is the Advanced Content's DVD-IFO analogue: it holds a fixed-stride clip table
/// naming every `.evo` in authored order.
const HDDVD_VTI_MAGIC: &[u8] = b"ADVANCED-VTS";

/// Byte stride between clip-table entries in the VTI. Each entry holds a
/// NUL-terminated `<name>.EVO` at a constant sub-offset, so every clip name
/// shares one residue modulo this stride — the signal used to isolate the table.
const VTI_CLIP_ENTRY_STRIDE: usize = 0x140;

/// Cap on clip-name hits collected from a VTI. A real clip table holds a few
/// dozen entries; this bounds the scan so a crafted VTI packed with millions of
/// `.EVO` tokens (up to the 64 MiB UDF read cap) can't burn CPU/memory.
const MAX_VTI_HITS: usize = 8192;

// Parses the ADVANCED-VTS VTI clip-name table (authored order): collects every NUL-terminated
// `*.EVO` name and keeps the largest group sharing one residue mod the stride (the clip table).
fn parse_vti_clip_order(vti: &[u8]) -> Vec<String> {
    if !vti.starts_with(HDDVD_VTI_MAGIC) {
        return Vec::new();
    }
    let is_name_byte = |b: u8| b.is_ascii_graphic();
    // Bucket hits by residue-mod-stride in a SINGLE pass — the clip table shares
    // one residue, so the largest bucket is it (avoids an O(stride*hits) rescan).
    let mut buckets: std::collections::HashMap<usize, Vec<(usize, String)>> =
        std::collections::HashMap::new();
    let mut count = 0usize;
    let mut i = 0usize;
    while i < vti.len() && count < MAX_VTI_HITS {
        if !is_name_byte(vti[i]) {
            i += 1;
            continue;
        }
        let start = i;
        while i < vti.len() && is_name_byte(vti[i]) {
            i += 1;
        }
        let name = &vti[start..i];
        let nul_terminated = i < vti.len() && vti[i] == 0;
        if nul_terminated && name.len() >= 5 && name[name.len() - 4..].eq_ignore_ascii_case(b".EVO")
        {
            buckets
                .entry(start % VTI_CLIP_ENTRY_STRIDE)
                .or_default()
                .push((start, String::from_utf8_lossy(name).into_owned()));
            count += 1;
        }
    }
    // Pick the largest residue bucket (the clip table). On a size tie, break by the
    // bucket's smallest offset, since `HashMap` iteration order is randomized and
    // `max_by_key` alone could pick a different bucket run-to-run on identical bytes.
    let Some(mut best) = buckets
        .into_values()
        .max_by_key(|g| (g.len(), std::cmp::Reverse(g.iter().map(|(o, _)| *o).min())))
    else {
        return Vec::new();
    };
    best.sort_by_key(|(o, _)| *o);
    best.into_iter().map(|(_, n)| n).collect()
}

// Whether a clip is a part of the split feature (case-insensitive): a name beginning `feature`
// (`FEATURE_1`/`_2`, `feature_Divide`) but not `featurette`, or a primary-EVOB part `PEVOB_<n>`.
fn is_feature_clip(name: &str) -> bool {
    let base = name.rsplit_once('.').map(|(b, _)| b).unwrap_or(name);
    let lower = base.to_ascii_lowercase();
    lower
        .strip_prefix("feature")
        .is_some_and(|rest| !rest.starts_with("tte"))
        || lower
            .strip_prefix("pevob_")
            .is_some_and(|n| !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit()))
}

// ─── Advanced-Content playlist (XPL) ───
// `ADV_OBJ/VPLST<n>.XPL` (see `playlist_name`) is the real player playlist: `<Title>`s naming clips
// in order with in/out points, duration, name, chapters — parsed as real XML.

/// One clip reference inside an XPL `<Title>`: the resolved `.evo` name (lower
/// case) and the clip's placement on the title timeline, in seconds.
struct XplClip {
    evo: String,
    begin_secs: f64,
    end_secs: f64,
    /// `clipTimeBegin`: where the clip's own media starts, in seconds.
    clip_begin_secs: Option<f64>,
}

/// One `<Title>` from the XPL: number, display name, total duration, its clips
/// in playback order, and chapter start times (seconds).
struct XplTitle {
    number: u16,
    name: String,
    duration_secs: f64,
    clips: Vec<XplClip>,
    chapters: Vec<f64>,
    /// Every clip element was kept whole: none past the per-title cap, naming no `.evo`
    /// or lacking a title time.
    complete: bool,
}

/// Parse an `HH:MM:SS:FF` (or `MM:SS:FF`) title timecode, `FF` in `time_base`
/// frames/sec (the `<TitleSet timeBase>`), into seconds. `None` on a malformed field.
/// A 60fps timeBase is scaled by 1001/1000: measured, not from a spec (a real disc's
/// second feature clip starts at 2951.604 s where 60 exact puts it at 2948.667 s).
/// Other timeBases (24/30/50) are unverified on real media and taken at face value.
fn parse_timecode(s: &str, time_base: u32) -> Option<f64> {
    let n: Vec<u32> = s
        .split(':')
        .map(|p| p.trim().parse::<u32>())
        .collect::<std::result::Result<Vec<u32>, _>>()
        .ok()?;
    let tb = time_base.max(1) as f64;
    let (h, m, sec, f) = match n.as_slice() {
        [h, m, s, f] => (*h, *m, *s, *f),
        [m, s, f] => (0, *m, *s, *f),
        _ => return None,
    };
    let nominal = h as f64 * 3600.0 + m as f64 * 60.0 + sec as f64 + f as f64 / tb;
    Some(if time_base == 60 {
        nominal * 1.001
    } else {
        nominal
    })
}

/// `timeBase="60fps"` → 60. Defaults to 60 when unparseable.
fn parse_frame_rate(s: &str) -> u32 {
    let digits: String = s.chars().take_while(|c| c.is_ascii_digit()).collect();
    digits.parse().unwrap_or(60)
}

/// `<PrimaryAudioVideoClip src="file:///.../FEATURE_1.MAP">` → `feature_1.evo`:
/// take the basename, drop the extension, normalise to a lower-case `.evo` name
/// (the playlist references the `.MAP` sidecar; the A/V is the same-stem `.EVO`).
fn evo_from_src(src: &str) -> Option<String> {
    let base = src.rsplit(['/', '\\']).next().unwrap_or(src);
    let stem = base.rsplit_once('.').map(|(s, _)| s).unwrap_or(base);
    if stem.is_empty() {
        return None;
    }
    Some(format!("{}.evo", stem.to_ascii_lowercase()))
}

// Max XPL element nesting depth. A real playlist is ~6 deep; 32 gives a
// 5x margin for extra wrapper layers while staying trivially stack-safe.
const MAX_XPL_DEPTH: usize = 32;
// Most attributes on one XPL element, and namespace declarations in the whole file: the parser
// compares each with all before it. A real playlist has about ten and one.
const MAX_XPL_ATTRS_PER_TAG: usize = 256;
const MAX_XPL_NAMESPACES: usize = 256;

// Amplification bounds: cap declared titles/clips/chapters against a crafted playlist turning a
// small file into huge probe/memory cost.
pub const MAX_XPL_TITLES: usize = 512;

// Max XPL file size. A real playlist is KBs; 1 MiB bounds the DOM roxmltree builds from
// disc-supplied XML.
const MAX_XPL_BYTES: usize = 1024 * 1024;

// Max `.evo` clips resolved per scan (each costs an ICB read and a probe).
pub const MAX_HDDVD_CLIPS: usize = 512;

const MAX_XPL_CLIPS_PER_TITLE: usize = 256;

const MAX_XPL_CHAPTERS_PER_TITLE: usize = 1024;

// Most extents held over all clips, and again over all titles, of one scan.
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
            // `<!DOCTYPE …>` and friends. An internal subset is not tracked;
            // `allow_dtd` is off by default, so such a document is rejected by
            // the parser anyway.
            Some(b'!') => i = after(i, b">"),
            _ => {
                // Element start tag: walk to its `>`, ignoring `>` inside
                // quoted attribute values, and note whether it self-closes.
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
    match bytes[4] {
        0x02 | 0x12 | 0x21 => {
            let nfs = u32::from_be_bytes([bytes[7], bytes[8], bytes[9], bytes[10]]) as usize;
            let end = ARF_HEADER_LEN.saturating_add(nfs).min(bytes.len());
            Some(&bytes[ARF_HEADER_LEN..end])
        }
        _ => None,
    }
}

// Parses the Advanced-Content playlist into its titles, matching elements by
// LOCAL name (default `HDDVDVideo/Playlist` namespace). Empty for a non-playlist or
// non-XML blob or one over the caps of `xpl_within_limits` (falls back to clip-name).
fn parse_xpl_titles(xpl: &[u8]) -> Vec<XplTitle> {
    let Some(xpl) = arf_resource(xpl) else {
        tracing::warn!(target: "titles", "playlist is an encrypted AACS ARF: not parsed");
        return Vec::new();
    };
    let text = xml_text(xpl);
    if !xpl_within_limits(&text) {
        tracing::warn!(target: "titles", "playlist exceeds the nesting, attribute or namespace cap: not parsed");
        return Vec::new();
    }
    let doc = match roxmltree::Document::parse(&text) {
        Ok(doc) => doc,
        Err(e) => {
            tracing::warn!(target: "titles", error = %e,
                "playlist is not valid XML: not parsed");
            return Vec::new();
        }
    };
    let local = |n: &roxmltree::Node, name: &str| n.tag_name().name() == name;

    // Title timecodes count frames in <TitleSet timeBase>; tickBase is the markup
    // clock and only a fallback when timeBase is absent (default 60fps).
    let title_set = doc.descendants().find(|n| local(n, "TitleSet"));
    let time_base = title_set
        .and_then(|n| n.attribute("timeBase").or_else(|| n.attribute("tickBase")))
        .map(parse_frame_rate)
        .unwrap_or(60);
    let time = |n: &roxmltree::Node, name: &str| {
        n.attribute(name).and_then(|s| parse_timecode(s, time_base))
    };

    let mut titles = Vec::new();
    for tnode in doc
        .descendants()
        .filter(|n| local(n, "Title"))
        .take(MAX_XPL_TITLES)
    {
        let number = tnode
            .attribute("titleNumber")
            .and_then(|s| s.trim().parse::<u16>().ok())
            .unwrap_or(0);
        let name = display_text(
            tnode
                .attribute("displayName")
                .or_else(|| tnode.attribute("id"))
                .unwrap_or(""),
        );
        let duration_secs = time(&tnode, "titleDuration").unwrap_or(0.0);

        let mut clips = Vec::new();
        // False once a clip element is cut by the cap, names no `.evo` or lacks a title time
        // (or ends at or before its begin).
        let mut complete = true;
        let (mut nameless, mut capped) = (0usize, false);
        for c in tnode
            .descendants()
            .filter(|n| local(n, "PrimaryAudioVideoClip"))
        {
            // Bounded by MAX_XPL_CLIPS_PER_TITLE. `descendants()`, not
            // `children()`, is needed to reach wrapped clips, but that also
            // means nested `<Title>`s multiply hits, so `break` bounds the walk.
            if clips.len() >= MAX_XPL_CLIPS_PER_TITLE {
                complete = false;
                capped = true;
                break;
            }
            let Some(evo) = c.attribute("src").and_then(evo_from_src) else {
                complete = false;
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
            tracing::warn!(target: "titles", title = number, nameless, capped,
                "playlist title lists clips that are left out");
        }
        if clips.is_empty() {
            continue;
        }

        // Bounded by MAX_XPL_CHAPTERS_PER_TITLE — the same `descendants()`
        // amplification as the clip loop above, on the same crafted playlist.
        let chapters = tnode
            .descendants()
            .filter(|n| local(n, "Chapter"))
            .filter_map(|ch| time(&ch, "titleTimeBegin"))
            .take(MAX_XPL_CHAPTERS_PER_TITLE)
            .collect();

        titles.push(XplTitle {
            number,
            name,
            duration_secs,
            clips,
            chapters,
            complete,
        });
    }
    titles
}

// Reads `path`; `Ok(None)` when it exceeds MAX_XPL_BYTES (no over-read).
fn read_xpl_capped(
    reader: &mut dyn SectorRead,
    udf_fs: &udf::UdfFs,
    path: &str,
) -> udf::Result<Option<Vec<u8>>> {
    let bytes = udf_fs.read_file_prefix(reader, path, MAX_XPL_BYTES + 1)?;
    Ok((bytes.len() <= MAX_XPL_BYTES).then_some(bytes))
}

/// The name of the Advanced-Content playlist the titles are composed from: the
/// `ADV_OBJ/VPLST<n>.XPL` of the highest number, the first listed of equals (the startup
/// sequence in US 2007/0098359, Fig. 50 step 3-4; `DISCID.DAT` only adds persistent
/// storage to the search). Its number names its Title Key File too.
pub fn playlist_name(fs: &udf::UdfFs) -> Option<&str> {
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

/// Read the Advanced-Content playlist `ADV_OBJ/VPLST*.XPL`, if present. `Err` only
/// when reading is over; an unreadable or oversized playlist is logged and reads as absent.
fn read_adv_obj_xpl(reader: &mut dyn SectorRead, udf_fs: &udf::UdfFs) -> Result<Option<Vec<u8>>> {
    let Some(name) = playlist_name(udf_fs) else {
        return Ok(None);
    };
    // The name came from the directory listing, so a failure is a real error.
    match read_xpl_capped(reader, udf_fs, &format!("/ADV_OBJ/{name}")) {
        Ok(Some(b)) => Ok(Some(b)),
        Ok(None) => {
            tracing::warn!(
                target: "titles",
                xpl = ?name,
                "playlist exceeds the parser cap; falling back to the per-clip heuristic"
            );
            Ok(None)
        }
        Err(e) if e.ends(reader) => Err(e.into()),
        Err(e) => {
            tracing::warn!(
                target: "titles",
                xpl = ?name,
                error = %e,
                "playlist unreadable; falling back to the per-clip heuristic"
            );
            Ok(None)
        }
    }
}

// Filters a file's (lba, sectors) list to readable extents. The flag is set when a non-empty
// extent at lba 0 was dropped, so the plan is short of the declared size.
fn usable_extents(file_exts: &[(u32, u32)]) -> (Vec<Extent>, bool) {
    let (usable, unusable): (Vec<Extent>, Vec<Extent>) = (file_exts.iter())
        .filter(|e| e.1 > 0)
        .map(|&(start_lba, sector_count)| Extent {
            start_lba,
            sector_count,
        })
        .partition(|e| e.start_lba > 0);
    (usable, !unusable.is_empty())
}

// A clip resolved on the disc: its listed name, its bytes and its extents.
type EvoClip = (String, u64, Vec<Extent>);

// The id of a clip listed as `name`.
fn evo_id(name: &str) -> ClipId {
    name.rsplit_once('.').map_or(name, |(base, _)| base).into()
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
        size_bytes: clips.iter().fold(0, |sum: u64, c| sum.saturating_add(c.1)),
        clips: (clips.iter())
            .map(|c| evo_part(evo_id(&c.0), 0.0, 0.0, 0.0))
            .collect(),
        extents: clips.iter().flat_map(|c| &c.2).copied().collect(),
        content_format: ContentFormat::MpegPs,
        ..DiscTitle::empty()
    }
}

// Composes DiscTitles from parsed XPL titles: resolves clips to extents,
// concatenates in playback order, carries title-time in/out points (45 kHz
// ticks) onto each Clip, and attaches duration/name/chapters.
fn compose_xpl_titles(
    xpl_titles: &[XplTitle],
    clip_extents: &BTreeMap<String, EvoClip>,
    unusable: &std::collections::HashSet<String>,
) -> Vec<DiscTitle> {
    let mut titles = Vec::new();
    let mut room = MAX_HDDVD_EXTENTS;
    for t in xpl_titles {
        // A clip with no truthful read plan poisons every title naming it:
        // composing around it emits a title short by that clip's bytes while
        // its durations and chapter offsets still assume them.
        if t.clips.iter().any(|c| unusable.contains(&c.evo)) {
            continue;
        }
        // A clip absent from the disc (or dropped by MAX_HDDVD_CLIPS) is equally
        // unrenderable: drop the title rather than emit it short.
        if let Some(gone) = t.clips.iter().find(|c| !clip_extents.contains_key(&c.evo)) {
            tracing::warn!(target: "titles", title = t.number, clip = ?gone.evo,
                "playlist title names a clip that is not on the disc; title dropped");
            continue;
        }
        if t.clips.is_empty() {
            continue;
        }
        let evo = |c: &XplClip| &clip_extents[&c.evo];
        // A crafted clip list can name the same `.evo` any number of times: each distinct clip's
        // extents and size count once per title, as in bluray.rs.
        let mut seen_evos: std::collections::HashSet<&str> = std::collections::HashSet::new();
        let distinct: Vec<&EvoClip> = (t.clips.iter())
            .filter(|c| seen_evos.insert(c.evo.as_str()))
            .map(evo)
            .collect();
        let held: usize = distinct.iter().map(|c| c.2.len()).sum();
        let Some(left) = room.checked_sub(held) else {
            tracing::warn!(target: "titles", title = t.number,
                "title list too large; title dropped");
            continue;
        };
        room = left;
        let parts: Vec<Clip> = (t.clips.iter())
            .map(|c| {
                let secs = (c.end_secs - c.begin_secs).max(0.0);
                evo_part(evo_id(&evo(c).0), c.begin_secs, c.end_secs, secs)
            })
            .collect();
        // The clip's own range, not the title timeline; None if any clip lacks it or the
        // playlist's clip list for this title was not kept whole.
        let own = t.clips.iter().zip(&parts).map(|(c, part)| {
            let begin = c.clip_begin_secs?;
            let end = begin + part.duration_secs;
            Some(evo_part(part.clip_id.clone(), begin, end, 0.0))
        });
        let own_range: Option<Vec<Clip>> = if t.complete { own.collect() } else { None };
        let mut selection_evidence = TitleSelectionEvidence::default();
        if let Some(own) = &own_range {
            selection_evidence.segments = ContentSegment::from_clips(own);
        }
        titles.push(DiscTitle {
            selection_evidence,
            // Language-neutral identifier (no user-facing English in the library):
            // matches the UDF `TITLE_*` volume-label style. Apps localize display.
            playlist: if t.name.is_empty() {
                format!("TITLE_{}", t.number)
            } else {
                t.name.clone()
            },
            playlist_id: t.number,
            duration_secs: t.duration_secs,
            clips: parts,
            chapters: numbered_chapters(t.chapters.iter().copied()),
            ..joined_title(&distinct)
        });
    }
    titles
}

// HD DVD titles from the ADV_OBJ playlist (XPL); without a usable one, from the HVDVD_TS
// clips, the feature's joined in the VTI's order, else one title per clip. `Err` for a Stop
// or a dead bus, everything else best-effort.
pub(crate) fn scan_hddvd_titles(
    reader: &mut dyn SectorRead,
    udf_fs: &udf::UdfFs,
) -> Result<Vec<DiscTitle>> {
    let Some(ts_dir) = udf_fs.find_dir("/HVDVD_TS") else {
        return Ok(Vec::new());
    };
    // Snapshot the clips (name, size) and the VTI navigation file's name.
    let mut clips: Vec<(String, u64)> = Vec::new();
    let mut vti_name: Option<String> = None;
    let mut listed = std::collections::HashSet::new();
    let mut surplus = 0usize;
    for e in &ts_dir.entries {
        if e.is_dir {
            continue;
        }
        let lower = e.name.to_ascii_lowercase();
        if lower.ends_with(HDDVD_CLIP_EXT) {
            // Entries past MAX_HDDVD_CLIPS are dropped, not `break`ed on, so a wall of
            // `.evo` names (each costs an ICB read + probe) can't hide the `.vti`.
            // A name listed twice is one clip: a lookup by path finds the first.
            let first = listed.insert(lower);
            if first && clips.len() < MAX_HDDVD_CLIPS {
                clips.push((e.name.clone(), e.size));
            } else if first {
                surplus += 1;
            }
        } else if lower.ends_with(".vti") && vti_name.is_none() {
            vti_name = Some(e.name.clone());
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

    // Authored clip order from the VTI clip table (empty if no VTI). The
    // name came from `ts_dir.entries`, so a failed read is a real I/O
    // error, not an absent file — log it rather than silently falling back.
    let order: Vec<String> = match vti_name {
        None => Vec::new(),
        Some(n) => match udf_fs.read_file(reader, &format!("/HVDVD_TS/{n}")) {
            Ok(bytes) => {
                let order = parse_vti_clip_order(&bytes);
                if order.is_empty() {
                    tracing::warn!(
                        target: "titles",
                        vti = ?n,
                        "no clip table in the VTI; without a playlist each clip is its own title"
                    );
                }
                order
            }
            Err(e) if e.ends(reader) => return Err(e.into()),
            Err(e) => {
                tracing::warn!(
                    target: "titles",
                    vti = ?n,
                    error = %e,
                    "authored clip order unreadable; falling back to the per-clip heuristic"
                );
                Vec::new()
            }
        },
    };

    // Resolve each clip's physical extents once, keyed by lower-case name.
    let mut clip_extents: BTreeMap<String, EvoClip> = BTreeMap::new();
    // Clips that EXIST but have no truthful read plan (unrecorded extent,
    // see `UdfFs::file_extents`). Composing around one silently shorts a
    // title's runtime, so any title naming one is dropped instead.
    let mut unusable: std::collections::HashSet<String> = std::collections::HashSet::new();
    let mut room = MAX_HDDVD_EXTENTS;
    for (name, size) in &clips {
        let cause = match udf_fs.file_extents(reader, &format!("/HVDVD_TS/{name}")) {
            // `Ok` with NO usable extent (empty/filtered AD list) is unusable
            // too: else a zero-byte `FEATURE_2.EVO` beside a healthy part one
            // silently composed a whole-runtime title missing half the movie.
            Ok(file_exts) => match usable_extents(&file_exts) {
                (extents, false) if !extents.is_empty() && extents.len() <= room => {
                    room -= extents.len();
                    // A size not read at the mount: what its extents hold, as for Blu-ray
                    // and DVD.
                    let size = match *size {
                        0 => extents_bytes(&extents),
                        n => n,
                    };
                    clip_extents.insert(name.to_ascii_lowercase(), (name.clone(), size, extents));
                    continue;
                }
                // Not an unrecorded extent: that would account a zero-byte file as an
                // authoring hole.
                _ => "no usable extent".to_string(),
            },
            Err(e) if e.ends(reader) => return Err(e.into()),
            // EVERY other failure (unrecorded extent, scratched ICB, dead AD chain,
            // embedded data, ...) means no truthful read plan.
            Err(e) => e.to_string(),
        };
        // Marking unusable drops every title naming this clip; silently composing
        // without it would present half a movie as a whole one.
        tracing::warn!(
            target: "titles",
            clip = ?name,
            cause,
            "clip without a read plan; dropping every title that names it"
        );
        unusable.insert(name.to_ascii_lowercase());
    }

    // Authoritative composition from `ADV_OBJ/VPLST*.XPL`, if present and
    // parseable. The clip-name heuristic below is the fallback when it's
    // absent, unparseable, or resolves to no on-disc clips.
    if let Some(xpl) = read_adv_obj_xpl(reader, udf_fs)? {
        let composed = compose_xpl_titles(&parse_xpl_titles(&xpl), &clip_extents, &unusable);
        if !composed.is_empty() {
            return Ok(composed);
        }
    }

    // The authored feature parts, each once. With any part missing from the disc or
    // unreadable there is no composed feature: it would be short by that part.
    let mut feature_set: std::collections::HashSet<String> = Default::default();
    let mut feature: Vec<String> = order
        .iter()
        .filter(|n| is_feature_clip(n))
        .map(|n| n.to_ascii_lowercase())
        .filter(|n| feature_set.insert(n.clone()))
        .collect();
    if let Some(gone) = feature.iter().find(|n| !clip_extents.contains_key(*n)) {
        tracing::warn!(target: "titles", clip = ?gone,
                "authored feature part missing or unusable; feature not composed");
        feature.clear();
        feature_set.clear();
    }

    let mut titles = Vec::new();
    // The composed feature title: concatenate its parts' extents in authored
    // order. One `Clip` per part records the composition. A title's number is its place in the list.
    let parts: Vec<&EvoClip> = (feature.iter())
        .filter_map(|n| clip_extents.get(n))
        .collect();
    if !parts.is_empty() {
        titles.push(DiscTitle {
            playlist: "FEATURE".to_string(),
            ..joined_title(&parts)
        });
    }

    // Every remaining clip is its own title (unchanged behaviour). Iterated in
    // directory order; when there is no VTI/feature this emits ALL clips.
    for (name, _size) in &clips {
        let key = name.to_ascii_lowercase();
        if feature_set.contains(&key) {
            continue;
        }
        let Some(clip) = clip_extents.get(&key) else {
            continue;
        };
        titles.push(DiscTitle {
            playlist: clip.0.clone(),
            playlist_id: titles.len() as u16,
            ..joined_title(&[clip])
        });
    }
    Ok(titles)
}

#[cfg(test)]
#[path = "hddvd_tests.rs"]
mod tests;
