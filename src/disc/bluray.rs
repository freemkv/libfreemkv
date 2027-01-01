//! Blu-ray title scanning — MPLS playlist parsing, CLPI clip info, BD metadata.

use super::*;
use crate::clpi;
use crate::keys::evidence::fatal_read_of;
use crate::mpls;
use crate::sector::SectorSource;
use crate::udf;

// Stream extensions probed for a BD clip, in priority order: `.m2ts` normally, AACS 2.1 uses
// `.fmts`, 3D uses `.ssif`. HD-DVD's `.evo` is a different tree and does NOT belong here.
const CLIP_STREAM_EXTS: [&str; 3] = ["m2ts", "fmts", "ssif"];

// MPLS and CLPI timestamps tick at 45 kHz.
pub(crate) const MPLS_TICKS_PER_SEC: f64 = 45000.0;
// Playlists shorter than this are menus or stubs.
const MIN_TITLE_SECS: f64 = 30.0;
// How far a play-all piece's out-point may sit from the standalone episode's and still be
// it: one second, about a GOP, where authoring trims an episode at a play-all join.
const PLAY_ALL_END_SLACK_TICKS: u64 = 45_000;

// A clip's `(start, sectors)` extents, shared by every title naming the clip.
type Extents = std::sync::Arc<[(u32, u32)]>;
// A clip's resolution: (extents, from the SSIF, first non-absence failure code).
type Resolved = (Option<Extents>, bool, Option<u16>);

// Reads a failing clip file gets in one scan: a marginal sector often reads on a later try.
const MAX_CLIP_TRIES: u8 = 8;

// Repeats of failed `.clpi` reads in one scan, over all clips: the count is only a size hint.
const MAX_CLPI_REPEATS: u8 = 8;
// Title files tried per folder: one per language.
const MAX_META_FILES: usize = 32;
// Folders of META looked at, and title files read over all of them: room for three full
// folders, so the one with the name is reached in any order.
const MAX_META_FOLDERS: usize = 32;
const MAX_META_TRIES: usize = 3 * MAX_META_FILES;
// Most bytes of a disc-title XML file read, and characters of the title kept: a real file is a
// few KB, and 255 characters bounds a crafted name.
const MAX_META_BYTES: usize = 1024 * 1024;
const MAX_TITLE_CHARS: usize = 255;
// Most memory the clips, chapters, streams and extents of one scan's titles may take. The most a
// disc can author (2000 playlists of 999 items) needs about 300 MB; a crafted one asks for 100x.
const MAX_SCAN_BYTES: usize = if cfg!(test) { 4 << 20 } else { 512 << 20 };
// Most playlist bytes one scan reads: many names can point at one large file. A disc's own
// playlists are a few MB in all.
const MAX_PLAYLIST_BYTES: u64 = if cfg!(test) { 4 << 20 } else { 512 << 20 };

/// Per-scan clip memo: each `.clpi` packet count and each clip's stream extents, keyed by
/// clip_id, plus the STREAM and STREAM/SSIF directories indexed once by name.
pub(super) struct ClipMemo<'a> {
    pkts: std::collections::HashMap<String, u32>,
    // (extents, resolved from the .ssif): only clean resolutions are kept.
    exts: std::collections::HashMap<String, (Extents, bool)>,
    // Failed `.clpi` reads and unclean resolutions: (tries, the last outcome).
    bad_pkts: std::collections::HashMap<String, (u8, u16)>,
    bad_exts: std::collections::HashMap<String, (u8, Resolved)>,
    stream: udf::FileIndex<'a>,
    ssif: udf::FileIndex<'a>,
    // One shared id per clip: every title naming the clip points at the same string.
    ids: std::collections::HashSet<ClipId>,
    // What is left of `MAX_SCAN_BYTES`.
    room: usize,
    // What is left of `MAX_CLPI_REPEATS`.
    clpi_repeats: u8,
}

impl<'a> ClipMemo<'a> {
    pub(super) fn new(udf_fs: &'a udf::UdfFs) -> Self {
        ClipMemo {
            pkts: std::collections::HashMap::new(),
            exts: std::collections::HashMap::new(),
            bad_pkts: std::collections::HashMap::new(),
            bad_exts: std::collections::HashMap::new(),
            stream: udf::FileIndex::of(udf_fs.find_dir("/BDMV/STREAM")),
            ssif: udf::FileIndex::of(udf_fs.find_dir("/BDMV/STREAM/SSIF")),
            ids: std::collections::HashSet::new(),
            room: MAX_SCAN_BYTES,
            clpi_repeats: MAX_CLPI_REPEATS,
        }
    }

    // Takes `n` records of type `T` out of the scan's allowance; false, taking none, when they
    // do not fit.
    fn charge<T>(&mut self, n: usize) -> bool {
        let bytes = n.saturating_mul(std::mem::size_of::<T>());
        match self.room.checked_sub(bytes) {
            Some(left) => {
                self.room = left;
                true
            }
            None => {
                tracing::warn!(target: "freemkv::disc", bytes, "title list too large; title dropped");
                false
            }
        }
    }

    // The scan's one shared `ClipId` for `id`.
    fn clip_id(&mut self, id: &str) -> ClipId {
        if let Some(known) = self.ids.get(id) {
            return known.clone();
        }
        let new = ClipId::from(id);
        self.ids.insert(new.clone());
        new
    }

    // A clip's extents from UDF allocation descriptors (dual-layer discs split files across
    // layers): STREAM/SSIF/<clip>.ssif (3D, both eyes), else STREAM/<clip>.{m2ts,fmts,ssif}.
    // Returns (extents, from the SSIF, first non-absence failure code); `Err`: Stop, dead bus.
    fn resolve_extents(
        &self,
        reader: &mut dyn SectorSource,
        udf_fs: &udf::UdfFs,
        clip_id: &str,
    ) -> Result<Resolved> {
        let candidates = std::iter::once((&self.ssif, "SSIF/", "ssif"))
            .chain(CLIP_STREAM_EXTS.iter().map(|ext| (&self.stream, "", *ext)));
        // ABSENCE is the only benign failure — the fallback exists for it. DiscRead,
        // UdfAdChainTooLong or UdfEmbeddedData mean bytes are unresolved.
        let mut unresolved: Option<u16> = None;
        let mut empty: Option<Extents> = None;
        for (i, (dir, sub, ext)) in candidates.enumerate() {
            let name = format!("{clip_id}.{ext}");
            let Some(entry) = dir.get(&name) else {
                continue;
            };
            let path = format!("/BDMV/STREAM/{sub}{name}");
            match udf_fs.entry_extents(reader, entry, &path) {
                // A file with no data is no candidate while another may have some.
                Ok(exts) if !exts.iter().any(|&(lba, n)| lba > 0 && n > 0) => {
                    empty.get_or_insert(exts.into());
                }
                Ok(exts) => {
                    if empty.is_some() {
                        tracing::warn!(target: "freemkv::disc", clip = ?clip_id, used = %path,
                            "E{}", crate::error::E_UDF_NO_USABLE_EXTENT);
                    }
                    return Ok((Some(exts.into()), i == 0, unresolved));
                }
                // A Stop or a dead bus says nothing about the clip: the scan ends with it.
                Err(e) if fatal_read_of(reader, &e) => return Err(e),
                Err(Error::UdfNotFound { .. }) => {}
                Err(e) => {
                    unresolved.get_or_insert(e.code());
                }
            }
        }
        // Every candidate that resolved is empty: the clip has no data. One that failed may
        // have some.
        Ok((empty.filter(|_| unresolved.is_none()), false, unresolved))
    }
}

impl Disc {
    // Scan Blu-ray titles from MPLS playlists. `halt` is polled between playlists and once more
    // after the loop; a Stop or a dead bus ends the scan instead of shortening the list.
    pub(super) fn scan_bluray_titles(
        reader: &mut dyn SectorSource,
        udf_fs: &udf::UdfFs,
        halt: Option<&crate::halt::Halt>,
    ) -> Result<Vec<DiscTitle>> {
        let mut titles = Vec::new();
        // Packet counts and stream extents per clip, shared across playlists so each .clpi
        // is read and each clip's extents resolved once per scan.
        let mut memo = ClipMemo::new(udf_fs);
        // Cleared when a playlist that should be a title is lost or cut: any roster over
        // the rest is unproven.
        let mut complete = true;
        let mut room = MAX_PLAYLIST_BYTES;
        let mut omitted = 0usize;
        if let Some(playlist_dir) = udf_fs.find_dir("/BDMV/PLAYLIST") {
            // A playlist missing from a damaged list could compete with any roster.
            if udf_fs.cut_short(playlist_dir).is_some() {
                complete = false;
            }
            // The entry a path lookup of each name finds (the first of that name).
            let by_name = udf::FileIndex::of(Some(playlist_dir));
            for entry in &playlist_dir.entries {
                if halt.is_some_and(|h| h.is_cancelled()) {
                    return Err(Error::Halted);
                }
                if !entry.is_dir
                    && entry.name.len() >= 5
                    && entry.name.as_bytes()[entry.name.len() - 5..].eq_ignore_ascii_case(b".mpls")
                {
                    let file = by_name.get(&entry.name).unwrap_or(entry);
                    // At least a sector each: an empty playlist costs a read too. One over
                    // the cap is refused by `read_entry` unread.
                    let sector = crate::consts::SECTOR_BYTES as u64;
                    let cost = if file.size > udf::MAX_FILE_BYTES {
                        sector
                    } else {
                        file.size.max(sector)
                    };
                    let Some(left) = room.checked_sub(cost) else {
                        complete = false;
                        omitted += 1;
                        continue;
                    };
                    room = left;
                    let mpls_data = match udf_fs.read_entry(reader, file) {
                        Ok(data) => data,
                        // Not this playlist's fault: a title dropped for it would leave a
                        // shorter list that looks complete.
                        Err(e) if fatal_read_of(reader, &e) => return Err(e),
                        // Every other read failure keeps the pre-existing
                        // best-effort skip: one unreadable playlist is not a
                        // reason to abandon the disc, but it holds the roster.
                        Err(e) => {
                            complete = false;
                            tracing::warn!(
                                target: "freemkv::disc",
                                playlist = ?entry.name,
                                "E{}", e.code()
                            );
                            continue;
                        }
                    };
                    if let Some(title) = Self::parse_playlist_memo(
                        reader,
                        udf_fs,
                        &entry.name,
                        &mpls_data,
                        &mut memo,
                        &mut complete,
                    )? {
                        titles.push(title);
                    }
                }
            }
        }
        if omitted > 0 {
            tracing::warn!(
                target: "freemkv::disc",
                omitted,
                "playlists exceed what one scan reads; the rest are not listed"
            );
        }
        // Polled again AFTER the loop: a cancel raised during the final
        // iteration's reads has nothing left to poll, so without this the
        // last playlist could still slip a truncated list through as success.
        if halt.is_some_and(|h| h.is_cancelled()) {
            return Err(Error::Halted);
        }
        // A playlist's duration and clips are all it plays: no `Reach` bounds are needed.
        super::selection_partition::annotate(
            &mut titles,
            "bd-playall-partition-v1",
            complete,
            &[],
            PLAY_ALL_END_SLACK_TICKS,
        );
        Ok(titles)
    }

    // `parse_playlist_memo` with a fresh memo, its completeness discarded.
    #[cfg(test)]
    pub(super) fn parse_playlist(
        reader: &mut dyn SectorSource,
        udf_fs: &udf::UdfFs,
        filename: &str,
        data: &[u8],
    ) -> Result<Option<DiscTitle>> {
        let mut memo = ClipMemo::new(udf_fs);
        Self::parse_playlist_memo(reader, udf_fs, filename, data, &mut memo, &mut true)
    }

    // Parse one MPLS playlist into a DiscTitle. `Ok(None)`: under 30 s, or lost, which clears
    // `complete` (as truncation and a dropped clip do). `Err`: a Stop, a gone source or a dead
    // bus. A failed clip read is tried `MAX_CLIP_TRIES` times a scan, then replayed; `.clpi`
    // repeats also share `MAX_CLPI_REPEATS`.
    pub(super) fn parse_playlist_memo(
        reader: &mut dyn SectorSource,
        udf_fs: &udf::UdfFs,
        filename: &str,
        data: &[u8],
        memo: &mut ClipMemo<'_>,
        complete: &mut bool,
    ) -> Result<Option<DiscTitle>> {
        let parsed = match mpls::parse(data) {
            Ok(p) => p,
            Err(e) => {
                // Real code, matching the CLPI path: a malformed playlist is
                // dropped, but never silently.
                tracing::warn!(target: "freemkv::disc", playlist = ?filename, "E{}", e.code());
                *complete = false;
                return Ok(None);
            }
        };
        if parsed.truncated {
            *complete = false;
        }
        let title = Self::describe_playlist(reader, udf_fs, filename, &parsed, memo)?;
        // Below 30 s is filtered on purpose; any other miss lost a title.
        if title.is_none() && parsed.duration_ticks() as f64 / MPLS_TICKS_PER_SEC >= MIN_TITLE_SECS
        {
            *complete = false;
        }
        // A clip without a byte span leaves the title short: no roster over it is proven.
        if title
            .as_ref()
            .is_some_and(|t| t.clips.iter().any(|c| c.feed_span.is_none()))
        {
            *complete = false;
        }
        // The labels pass binds by the clip carrying each stream, and reuses these STN tables
        // instead of reading the playlist again.
        if title.is_some() {
            crate::labels::stash_title_clips(filename, &parsed);
        }
        crate::labels::stash_playlist(filename, parsed);
        Ok(title)
    }

    fn describe_playlist(
        reader: &mut dyn SectorSource,
        udf_fs: &udf::UdfFs,
        filename: &str,
        parsed: &mpls::Playlist,
        memo: &mut ClipMemo<'_>,
    ) -> Result<Option<DiscTitle>> {
        let duration_ticks = parsed.duration_ticks();
        let duration_secs = duration_ticks as f64 / MPLS_TICKS_PER_SEC;

        // Skip very short playlists
        if duration_secs < MIN_TITLE_SECS {
            return Ok(None);
        }

        // A title holds one clip and one content segment per play item.
        let items = parsed.play_items.len();
        if !(memo.charge::<Clip>(items)
            && memo.charge::<ContentSegment>(items)
            && memo.charge::<Chapter>(parsed.marks.len())
            && memo.charge::<Stream>(parsed.streams.len()))
        {
            return Ok(None);
        }

        // Parse each clip for size, duration, and sector extents
        let mut extents = Vec::new();
        let mut total_size: u64 = 0;
        // Set when any clip resolves to a STREAM/SSIF/<clip>.ssif — a Blu-ray 3D
        // interleaved stream carrying both base and MVC dependent views. Drives
        // reading the SSIF for both eyes and adding the dependent-view below.
        let mut is_3d = false;
        let mut clips = Vec::with_capacity(parsed.play_items.len());
        // BD playlists legally reference the same .m2ts clip_id from multiple PlayItems;
        // extents and packet count are counted ONCE per unique clip (mux reads in order), or
        // a duplicate muxes the A/V twice, inflating size.
        let mut seen_clips: std::collections::HashSet<&str> = std::collections::HashSet::new();
        // Byte offset of the next extent within the TITLE'S FEED (the concatenation
        // of `extents` in read order). Each clip's span is recorded so a frame's
        // source offset identifies its clip by lookup, not by ambiguous timestamps.
        let mut feed_pos: u64 = 0;
        let mut spans: std::collections::HashMap<&str, (u64, u64)> =
            std::collections::HashMap::new();
        // `memo.pkts` memoizes the packet count per clip_id: neither a repeated PlayItem nor
        // another playlist may re-read/re-parse a .clpi (hostile MPLS floods would never finish).

        for play_item in &parsed.play_items {
            let clip_dur =
                play_item.out_time.saturating_sub(play_item.in_time) as f64 / MPLS_TICKS_PER_SEC;

            let pkt_count: u32 = if let Some(&n) = memo.pkts.get(&play_item.clip_id) {
                n
            } else if seen_clips.contains(play_item.clip_id.as_str()) {
                0 // its `.clpi` failed at the clip's first play item here
            } else {
                let clpi_path = format!("/BDMV/CLIPINF/{}.clpi", play_item.clip_id);
                // Only the header is read (the packet count). Without it the clip is sized by its
                // stream file's extents; a clip the disc lists no `.clpi` for gives no title.
                let known = memo.bad_pkts.get(&play_item.clip_id).copied();
                let read = match known {
                    Some((tries, code)) if tries >= MAX_CLIP_TRIES || memo.clpi_repeats == 0 => {
                        Err(code)
                    }
                    _ => match udf_fs
                        .read_file_prefix(reader, &clpi_path, clpi::HEADER_BYTES)
                        .and_then(|head| clpi::packet_count(&head))
                    {
                        Ok(n) => Ok(n),
                        // A Stop or a dead bus, not a disc defect: classifying it as an
                        // unresolvable clip would truncate the title list at success.
                        Err(e) if fatal_read_of(reader, &e) => return Err(e),
                        Err(e) => {
                            // An absent file costs no read.
                            if known.is_some() && e.code() != crate::error::E_UDF_NOT_FOUND {
                                memo.clpi_repeats = memo.clpi_repeats.saturating_sub(1);
                            }
                            let tries = known.map_or(0, |k| k.0) + 1;
                            let failed = (tries, e.code());
                            memo.bad_pkts.insert(play_item.clip_id.clone(), failed);
                            Err(e.code())
                        }
                    },
                };
                match read {
                    Ok(n) => {
                        memo.pkts.insert(play_item.clip_id.clone(), n);
                        n
                    }
                    Err(code) => {
                        // The REAL code, not a fixed one: DiscRead, UdfNotFound and
                        // ClpiParse are different populations, and flattening them
                        // would send anyone triaging the first after the third.
                        // Once per clip: later playlists only replay it.
                        if known.is_none() {
                            tracing::warn!(
                                target: "freemkv::disc",
                                playlist = ?filename,
                                clip = ?play_item.clip_id,
                                "E{}", code
                            );
                        } else {
                            tracing::debug!(
                                target: "freemkv::disc",
                                playlist = ?filename,
                                clip = ?play_item.clip_id,
                                "E{}", code
                            );
                        }
                        if code == crate::error::E_UDF_NOT_FOUND {
                            let cut = udf_fs
                                .find_dir("/BDMV/CLIPINF")
                                .or_else(|| udf_fs.find_dir("/BDMV"))
                                .is_some_and(|d| udf_fs.cut_short(d).is_some());
                            if !cut {
                                return Ok(None);
                            }
                        }
                        0
                    }
                }
            };

            // Marked seen only now: a clip seen and not in `memo.pkts` is one whose `.clpi` failed.
            let first_ref = seen_clips.insert(play_item.clip_id.as_str());

            // Only fetch/push the physical extents and add to the
            // total size the first time this clip_id is seen.
            if first_ref {
                // WHOLE-clip size/extents on purpose (no EP-map seek): out-of-mark
                // bytes are dropped downstream by PTS at the SeamPlan — see
                // `SeamPlan::place` (src/mux/timeline.rs) `raw_ns >= in_ns && <= out_ns`.
                let clpi_bytes = pkt_count as u64 * crate::consts::BD_SOURCE_PACKET_BYTES as u64;
                // A clean resolution is memoized; a failed or fell-back one is tried up to
                // `MAX_CLIP_TRIES` times a scan, then replayed (and logged).
                let (file_exts, from_ssif, unresolved) =
                    match memo.exts.get(play_item.clip_id.as_str()) {
                        Some((exts, ssif)) => (Some(std::sync::Arc::clone(exts)), *ssif, None),
                        None => match memo.bad_exts.get(play_item.clip_id.as_str()) {
                            Some((tries, r)) if *tries >= MAX_CLIP_TRIES => r.clone(),
                            known => {
                                let tries = known.map_or(0, |k| k.0) + 1;
                                let r = memo.resolve_extents(reader, udf_fs, &play_item.clip_id)?;
                                // Either memo keeps the list: pay for it once.
                                let clean = r.2.is_none();
                                if let Some(exts) = &r.0
                                    && (clean || tries == 1)
                                    && !memo.charge::<Extent>(exts.len())
                                {
                                    return Ok(None);
                                }
                                if let (Some(exts), None) = (&r.0, r.2) {
                                    let hit = (std::sync::Arc::clone(exts), r.1);
                                    memo.exts.insert(play_item.clip_id.clone(), hit);
                                } else {
                                    let failed = (tries, r.clone());
                                    memo.bad_exts.insert(play_item.clip_id.clone(), failed);
                                }
                                r
                            }
                        },
                    };
                // The .ssif interleaves the dependent view, so the CLPI count (base
                // view only) under-sizes what the extents deliver.
                is_3d |= from_ssif;
                // Nothing resolved AND a hole was the reason: drop the whole
                // title, or the clip contributes no extents while durations/size
                // still count it — data loss wearing the shape of a normal rip.
                match (&file_exts, unresolved) {
                    (None, Some(code)) => {
                        // The REAL code, not a fixed one: e.g. E6000 vs E6016
                        // logged as E6017 would hide the population that exists.
                        tracing::warn!(
                            target: "freemkv::disc",
                            playlist = ?filename,
                            clip = ?play_item.clip_id,
                            "E{}", code
                        );
                        return Ok(None);
                    }
                    // A non-absence failure the FALLBACK papered over: `.ssif` failed
                    // non-benignly but `.m2ts` resolved. LOGGED, not refused — the
                    // fallback IS a truthful 2D read plan; dropping trades it for none.
                    (Some(_), Some(code)) => {
                        tracing::warn!(
                            target: "freemkv::disc",
                            playlist = ?filename,
                            clip = ?play_item.clip_id,
                            fell_back = true,
                            code = code,
                            "E{}", code
                        );
                    }
                    // Every candidate was merely absent: the clip's bytes are gone, same
                    // as a missing .clpi, so refuse the title rather than ship it short.
                    (None, None) => {
                        tracing::warn!(
                            target: "freemkv::disc",
                            playlist = ?filename,
                            clip = ?play_item.clip_id,
                            "E{}", crate::error::E_UDF_NOT_FOUND
                        );
                        return Ok(None);
                    }
                    (Some(_), None) => {}
                }
                if let Some(file_exts) = file_exts {
                    if !memo.charge::<Extent>(file_exts.len()) {
                        return Ok(None);
                    }
                    let span_start = feed_pos;
                    push_extents(&file_exts, &mut extents, &mut feed_pos);
                    if feed_pos > span_start {
                        spans.insert(play_item.clip_id.as_str(), (span_start, feed_pos));
                    } else {
                        // The title stays: its other clips are a truthful read plan.
                        tracing::warn!(
                            target: "freemkv::disc",
                            playlist = ?filename,
                            clip = ?play_item.clip_id,
                            "E{}", crate::error::E_UDF_NO_USABLE_EXTENT
                        );
                    }
                    // A damaged CLPI reports no packet count, and an empty stream file delivers
                    // none of them: size the clip by its extents.
                    total_size += if pkt_count == 0 || from_ssif || feed_pos == span_start {
                        feed_pos - span_start
                    } else {
                        clpi_bytes
                    };
                }
            }

            clips.push(Clip {
                feed_span: spans.get(play_item.clip_id.as_str()).copied(),
                marks_on_pes_clock: true,
                clip_id: memo.clip_id(&play_item.clip_id),
                in_time: play_item.in_time,
                out_time: play_item.out_time,
                duration_secs: clip_dur,
                source_packets: pkt_count,
            });
        }

        // Build streams from STN table
        let mut streams: Vec<Stream> = parsed
            .streams
            .iter()
            .filter_map(|s| {
                // Skip empty/padding entries (coding_type 0x00) and unassigned PID 0.
                if s.coding_type == 0 || s.pid == 0 {
                    return None;
                }
                let codec = Codec::from_coding_type(s.coding_type);
                match s.stream_type {
                    mpls::STREAM_CATEGORY_VIDEO
                    | mpls::STREAM_CATEGORY_SECONDARY_VIDEO
                    | mpls::STREAM_CATEGORY_DV_EL => Some(Stream::Video(VideoStream {
                        pid: s.pid,
                        codec,
                        resolution: Resolution::from_video_format(s.video_format),
                        frame_rate: FrameRate::from_video_rate(s.video_rate),
                        // Dolby Vision is its own (EL) entry; HDR10+ rides the HDR10 base.
                        hdr: match s.dynamic_range {
                            1 if s.hdr_plus => HdrFormat::Hdr10Plus,
                            1 => HdrFormat::Hdr10,
                            2 => HdrFormat::DolbyVision,
                            _ => HdrFormat::Sdr,
                        },
                        color_space: match s.color_space {
                            1 => ColorSpace::Bt709,
                            2 => ColorSpace::Bt2020,
                            _ => ColorSpace::Unknown,
                        },
                        // HD and UHD are square-pixel. SD's aspect is not read here: `None`
                        // is then "unknown", reported below.
                        display_aspect: None,
                        secondary: s.secondary,
                        // No user-facing English (numeric-code rule): Dolby Vision
                        // is signalled structurally (secondary + DolbyVision hdr);
                        // `label` stays empty for disc video streams.
                        label: Default::default(),
                        // TODO(spec): surface measured field order instead of the TFF
                        // fallback (needs a parser→title channel, see dvd.rs); prefer
                        // measured VUI CICP over this MPLS nibble guess once surfaced.
                        measured_cicp: None,
                    })),
                    mpls::STREAM_CATEGORY_AUDIO | mpls::STREAM_CATEGORY_SECONDARY_AUDIO => {
                        // Guard: misaligned PG (0x90) is a subtitle; misaligned IG (0x91) is skipped.
                        if s.coding_type == crate::consts::coding_type::IG {
                            None
                        } else if matches!(codec, Codec::Pgs) {
                            Some(Stream::Subtitle(SubtitleStream {
                                pid: s.pid,
                                codec,
                                language: s.language.as_str().into(),
                                forced: false,
                                qualifier: crate::disc::LabelQualifier::None,
                                codec_data: None,
                            }))
                        } else {
                            Some(Stream::Audio(AudioStream {
                                pid: s.pid,
                                codec,
                                channels: playlist_channels(s.audio_format, codec),
                                language: s.language.as_str().into(),
                                sample_rate: SampleRate::from_audio_rate(s.audio_rate),
                                secondary: s.stream_type == mpls::STREAM_CATEGORY_SECONDARY_AUDIO,
                                purpose: crate::disc::LabelPurpose::Normal,
                                label: Default::default(),
                            }))
                        }
                    }
                    // PiP PG belongs to the secondary-video overlay, not the feature.
                    mpls::STREAM_CATEGORY_PG_SUBTITLE if s.secondary => None,
                    mpls::STREAM_CATEGORY_PG_SUBTITLE => Some(Stream::Subtitle(SubtitleStream {
                        pid: s.pid,
                        codec,
                        language: s.language.as_str().into(),
                        forced: false,
                        qualifier: crate::disc::LabelQualifier::None,
                        codec_data: None,
                    })),
                    // Stream type 4 = IG, unknown types -- skip.
                    other => {
                        tracing::warn!(
                            target: "freemkv::disc",
                            "dropping STN stream entry: unhandled stream_type {} (PID {:#06x}, coding_type {:#04x})",
                            other,
                            s.pid,
                            s.coding_type,
                        );
                        None
                    }
                }
            })
            .collect();

        let sd = streams.iter().filter_map(|s| match s {
            Stream::Video(v)
                if matches!(
                    v.resolution,
                    Resolution::R480i | Resolution::R480p | Resolution::R576i | Resolution::R576p
                ) =>
            {
                Some(v)
            }
            _ => None,
        });
        for v in sd {
            tracing::warn!(
                target: "freemkv::disc",
                playlist = ?filename,
                pid = v.pid,
                secondary = v.secondary,
                "SD video: display aspect unknown, the coded size will be used"
            );
        }

        // 3D: add the MVC dependent (right-eye) stream, PID = base PID + 1 (base
        // STN omits it; lives in MPLS STN_table_SS). `is_3d` latches per
        // PLAYLIST, so a mixed 3D/2D playlist over-claims 3D for 2D frames.
        if is_3d
            && let Some(base) = streams.iter().find_map(|s| match s {
                Stream::Video(v) => Some(v.clone()),
                _ => None,
            })
        {
            let dep_pid = base.pid.wrapping_add(1);
            let have_dep = streams
                .iter()
                .any(|s| matches!(s, Stream::Video(v) if v.pid == dep_pid));
            if !have_dep {
                streams.push(Stream::Video(VideoStream {
                    pid: dep_pid,
                    secondary: true,
                    label: std::borrow::Cow::Borrowed(crate::disc::MVC_DEPENDENT_LABEL),
                    ..base
                }));
            }
        }

        // Convert marks to chapters: mark_type 1 is an entry-mark; 2/0 aren't. Each mark's
        // timestamp is in its own PlayItem's timebase: position = preceding durations (prefix
        // sums, same order and empty-sum start as a per-mark sum) + offset.
        let mut item_starts = Vec::with_capacity(parsed.play_items.len() + 1);
        let mut acc: f64 = std::iter::empty::<f64>().sum();
        item_starts.push(acc);
        for p in &parsed.play_items {
            acc += p.out_time.saturating_sub(p.in_time) as f64 / MPLS_TICKS_PER_SEC;
            item_starts.push(acc);
        }
        let chapters: Vec<Chapter> = parsed
            .marks
            .iter()
            .filter(|m| m.is_chapter_mark())
            .filter_map(|m| {
                let pi_idx = m.play_item_ref as usize;
                let pi = parsed.play_items.get(pi_idx)?;
                let preceding = item_starts[pi_idx];
                let within = (m.timestamp as f64 - pi.in_time as f64) / MPLS_TICKS_PER_SEC;
                let time_secs = preceding + within;
                Some(Chapter {
                    time_secs: if time_secs < 0.0 { 0.0 } else { time_secs },
                    name: String::new(), // filled with the ordinal below
                })
            })
            .enumerate()
            .map(|(i, mut ch)| {
                ch.name = super::chapter_name(i);
                ch
            })
            .collect();

        // Strip the .mpls suffix case-insensitively before parsing the
        // numeric playlist id (the dir scan accepts any-case .mpls).
        let playlist_num = filename
            .get(..filename.len().saturating_sub(5))
            .filter(|_| {
                filename.len() >= 5 && filename[filename.len() - 5..].eq_ignore_ascii_case(".mpls")
            })
            .unwrap_or(filename);
        let playlist_id = playlist_num.parse::<u16>().unwrap_or(0);

        Ok(Some(DiscTitle {
            selection_evidence: TitleSelectionEvidence {
                // Random, shuffle and cut playlists do not play exactly these items in order.
                segments: match parsed.plays_in_order() {
                    true => ContentSegment::from_clips(&clips),
                    false => Vec::new(),
                },
                ..Default::default()
            },
            playlist: filename.to_string(),
            playlist_id,
            duration_secs,
            size_bytes: total_size,
            clips,
            streams,
            chapters,
            extents,
            content_format: ContentFormat::BdTs,
            codec_privates: Vec::new(),
        }))
    }

    /// The disc title from the XML files of every folder under `BDMV/META`: a `bdmt_*.xml`
    /// (Blu-ray Disc Meta Table) title, or a literal `<di:name>` in any other. In a folder
    /// English goes first, then the listed order. `None` when no file states a usable title.
    pub(super) fn read_meta_title(
        reader: &mut dyn SectorSource,
        udf_fs: &udf::UdfFs,
    ) -> Option<String> {
        let meta_dir = udf_fs.find_dir("/BDMV/META")?;
        let mut tries = MAX_META_TRIES;
        let folders = meta_dir.entries.iter().filter(|e| e.is_dir);
        for sub in folders.take(MAX_META_FOLDERS) {
            let dl_path = format!("/BDMV/META/{}", sub.name);
            if let Some(dl_dir) = udf_fs.find_dir(&dl_path) {
                let mut xml_files: Vec<_> = dl_dir
                    .entries
                    .iter()
                    .filter(|e| {
                        !e.is_dir
                            && e.name.len() >= 4
                            && e.name.as_bytes()[e.name.len() - 4..].eq_ignore_ascii_case(b".xml")
                    })
                    .collect();

                // English first, then the listed order.
                xml_files.sort_by_key(|e| !e.name.to_lowercase().contains("eng"));
                for entry in xml_files.into_iter().take(MAX_META_FILES.min(tries)) {
                    tries -= 1;
                    let path = format!("{}/{}", dl_path, entry.name);
                    let data = match udf_fs.read_file_prefix(reader, &path, MAX_META_BYTES) {
                        Ok(data) => data,
                        // The scan's reads keep a Stop or a dead bus and end with it.
                        Err(e) if fatal_read_of(reader, &e) => return None,
                        Err(e) => {
                            // Only this file's name is lost; the volume id can stand in.
                            tracing::warn!(
                                target: "freemkv::scan",
                                phase = "meta_title",
                                error_code = e.code(),
                                "disc title file unreadable"
                            );
                            continue;
                        }
                    };
                    let xml = xml_text(&data);
                    // Other metadata may name a chapter or a scene: there only a literal `di:name`
                    // counts.
                    let stated = if crate::labels::is_bdmt_filename(&entry.name) {
                        Some(&*xml)
                    } else {
                        xml.find("<di:name>").and_then(|at| {
                            let len = xml[at..].find("</di:name>")? + "</di:name>".len();
                            Some(&xml[at..at + len])
                        })
                    };
                    // Control characters are dropped there: this text reaches terminals and
                    // file names.
                    if let Some(title) = stated.and_then(crate::labels::title_element) {
                        return Some(title.chars().take(MAX_TITLE_CHARS).collect());
                    }
                }
            }
        }
        None
    }
}

/// Append each usable `(lba, sectors)` to `extents`, advancing `feed_pos` by its bytes. An extent
/// with no sectors or at LBA 0 occupies no readable bytes and is skipped without moving `feed_pos`.
fn push_extents(file_exts: &[(u32, u32)], extents: &mut Vec<Extent>, feed_pos: &mut u64) {
    for &(lba, sectors) in file_exts {
        if sectors > 0 && lba > 0 {
            extents.push(Extent {
                start_lba: lba,
                sector_count: sectors,
            });
            *feed_pos =
                feed_pos.saturating_add(sectors as u64 * crate::consts::SECTOR_BYTES as u64);
        }
    }
}

// Playlist audio_format 6 is "multi-channel" with no count. DTS-HD and DD+ reach 7.1 and
// nothing here re-reads their layout, so 6 stays Unknown rather than a claimed 5.1; AC-3 and
// DTS core top out at 5.1, and TrueHD and LPCM are completed from the stream later.
fn playlist_channels(audio_format: u8, codec: Codec) -> AudioChannels {
    match (audio_format, codec) {
        (6, Codec::DtsHdMa | Codec::DtsHdHr | Codec::Ac3Plus) => AudioChannels::Unknown,
        _ => AudioChannels::from_audio_format(audio_format),
    }
}

#[cfg(test)]
#[path = "bluray_tests.rs"]
mod tests;
