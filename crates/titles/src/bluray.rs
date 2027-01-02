//! Blu-ray titles: the playlists, with the clips they play.

use crate::error::{Error, Result};
use crate::mpls::{self, MPLS_TICKS_PER_SEC, Playlists};
use crate::{
    AudioChannels, AudioStream, Chapter, Clip, ClipId, Codec, ColorSpace, ContentFormat,
    ContentSegment, DiscTitle, Extent, FrameRate, HdrFormat, LabelPurpose, LabelQualifier,
    MVC_DEPENDENT_LABEL, Resolution, SampleRate, Stream, SubtitleStream, TitleSelectionEvidence,
    VideoStream, clpi, numbered_chapters,
};
use std::fmt;
use udf::SectorRead;

// Stream extensions probed for a BD clip, in priority order: `.m2ts` normally, AACS 2.1 uses
// `.fmts`, 3D uses `.ssif`. HD-DVD's `.evo` is a different tree and does NOT belong here.
const CLIP_STREAM_EXTS: [&str; 3] = ["m2ts", "fmts", "ssif"];

// A source packet: a transport packet of 188 bytes behind a timestamp of 4.
const BD_SOURCE_PACKET_BYTES: u64 = 192;

// Playlists shorter than this are menus or stubs.
const MIN_TITLE_SECS: f64 = 30.0;
// How far a play-all piece's out-point may sit from the standalone episode's and still be
// it: one second, about a GOP, where authoring trims an episode at a play-all join.
const PLAY_ALL_END_SLACK_TICKS: u64 = 45_000;

// A clip's `(start, sectors)` extents, shared by every title naming the clip.
type Extents = std::sync::Arc<[(u32, u32)]>;
// A clip's resolution: (extents, from the SSIF, first failure other than absence).
type Resolved = (Option<Extents>, bool, Option<Loss>);

// Why a clip lacks (some of) its data, kept for the next title that names it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Loss {
    Absent,
    Empty,
    Unrecorded,
    Unread,
    Damaged,
    ClipInfo,
}

impl From<&Error> for Loss {
    fn from(e: &Error) -> Self {
        match e {
            Error::Udf(udf::Error::NotFound { .. }) => Loss::Absent,
            Error::Udf(udf::Error::Unrecorded { .. }) => Loss::Unrecorded,
            Error::Udf(udf::Error::Read(_)) => Loss::Unread,
            Error::Clpi => Loss::ClipInfo,
            _ => Loss::Damaged,
        }
    }
}

impl fmt::Display for Loss {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Loss::Absent => "no such file",
            Loss::Empty => "no sectors",
            Loss::Unrecorded => "a part was never recorded",
            Loss::Unread => "read failed",
            Loss::Damaged => "damaged file system entry",
            Loss::ClipInfo => "damaged clip information file",
        })
    }
}

// Reads a failing clip file gets in one scan: a marginal sector often reads on a later try.
const MAX_CLIP_TRIES: u8 = 8;

// Repeats of failed `.clpi` reads in one scan, over all clips: the count is only a size hint.
const MAX_CLPI_REPEATS: u8 = 8;
// Most memory the clips, chapters, streams and extents of one scan's titles may take. The most a
// disc can author (2000 playlists of 999 items) needs about 300 MB; a crafted one asks for 100x.
const MAX_SCAN_BYTES: usize = if cfg!(test) { 4 << 20 } else { 512 << 20 };
// Most playlist bytes one scan reads: many names can point at one large file. A disc's own
// playlists are a few MB in all.
const MAX_PLAYLIST_BYTES: u64 = if cfg!(test) { 4 << 20 } else { 512 << 20 };

/// Per-scan clip memo: each `.clpi` packet count and each clip's stream extents, keyed by
/// clip_id, plus the STREAM and STREAM/SSIF directories indexed once by name.
pub(super) struct ClipMemo<'a> {
    // The count, or a failed read: (tries, the last reason).
    pkts: std::collections::HashMap<String, std::result::Result<u32, (u8, Loss)>>,
    // (tries, the last outcome).
    exts: std::collections::HashMap<String, (u8, Resolved)>,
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
    pub(crate) fn new(udf_fs: &'a udf::UdfFs) -> Self {
        ClipMemo {
            pkts: std::collections::HashMap::new(),
            exts: std::collections::HashMap::new(),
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
                tracing::warn!(target: "titles", bytes, "title list too large; title dropped");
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
    // Returns a `Resolved`; `Err` when reading is over.
    fn resolve_extents(
        &self,
        reader: &mut dyn SectorRead,
        udf_fs: &udf::UdfFs,
        clip_id: &str,
    ) -> Result<Resolved> {
        let candidates = std::iter::once((&self.ssif, "SSIF/", "ssif"))
            .chain(CLIP_STREAM_EXTS.iter().map(|ext| (&self.stream, "", *ext)));
        // ABSENCE is the only benign failure — the fallback exists for it. Any other means bytes
        // are unresolved.
        let mut unresolved: Option<Loss> = None;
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
                        tracing::warn!(target: "titles", clip = ?clip_id, used = %path,
                            "a stream file holds no data; using another of the clip");
                    }
                    return Ok((Some(exts.into()), i == 0, unresolved));
                }
                // A Stop or a dead bus says nothing about the clip: the scan ends with it.
                Err(e) if e.ends(reader) => return Err(e.into()),
                Err(udf::Error::NotFound { .. }) => {}
                Err(e) => {
                    unresolved.get_or_insert(Loss::from(&e.into()));
                }
            }
        }
        // Every candidate that resolved is empty: the clip has no data. One that failed may
        // have some.
        Ok((empty.filter(|_| unresolved.is_none()), false, unresolved))
    }
}

// `name` without its extension `ext`, written in any case; `None` when it has another.
fn stem<'a>(name: &'a str, ext: &str) -> Option<&'a str> {
    let (stem, tail) = name.split_at_checked(name.len().checked_sub(ext.len())?)?;
    tail.eq_ignore_ascii_case(ext).then_some(stem)
}

// Scan Blu-ray titles from MPLS playlists, which go to `playlists` too. A Stop or a dead bus
// ends the scan instead of shortening the list.
pub(crate) fn scan_bluray_titles(
    reader: &mut dyn SectorRead,
    udf_fs: &udf::UdfFs,
    playlists: &mut Playlists,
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
            if !entry.is_dir && stem(&entry.name, ".mpls").is_some() {
                let file = by_name.get(&entry.name).unwrap_or(entry);
                // At least a sector each: an empty playlist costs a read too. One over
                // the cap is refused by `read_entry` unread.
                let sector = udf::SECTOR_BYTES as u64;
                let cost = if file.size > udf::image::MAX_FILE_BYTES {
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
                    Err(e) if e.ends(reader) => return Err(e.into()),
                    // Every other read failure keeps the pre-existing
                    // best-effort skip: one unreadable playlist is not a
                    // reason to abandon the disc, but it holds the roster.
                    Err(e) => {
                        complete = false;
                        tracing::warn!(
                            target: "titles",
                            playlist = ?entry.name,
                            error = %e,
                            "playlist unreadable; its title is not listed"
                        );
                        continue;
                    }
                };
                if let Some(title) = parse_playlist_memo(
                    reader,
                    udf_fs,
                    &entry.name,
                    &mpls_data,
                    &mut memo,
                    playlists,
                    &mut complete,
                )? {
                    titles.push(title);
                }
            }
        }
    }
    if omitted > 0 {
        tracing::warn!(
            target: "titles",
            omitted,
            "playlists exceed what one scan reads; the rest are not listed"
        );
    }
    // A playlist's duration and clips are all it plays: no `Reach` bounds are needed.
    crate::selection_partition::annotate(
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
fn parse_playlist(
    reader: &mut dyn SectorRead,
    udf_fs: &udf::UdfFs,
    filename: &str,
    data: &[u8],
) -> Result<Option<DiscTitle>> {
    let mut memo = ClipMemo::new(udf_fs);
    parse_playlist_memo(
        reader,
        udf_fs,
        filename,
        data,
        &mut memo,
        &mut Playlists::default(),
        &mut true,
    )
}

// One MPLS playlist as a DiscTitle. `Ok(None)`: under 30 s, or lost, which clears `complete`
// (as truncation and a dropped clip do). `Err`: a Stop, a gone source or a dead bus. A failed
// clip read is tried `MAX_CLIP_TRIES` times a scan (`.clpi`: `MAX_CLPI_REPEATS` too).
fn parse_playlist_memo(
    reader: &mut dyn SectorRead,
    udf_fs: &udf::UdfFs,
    filename: &str,
    data: &[u8],
    memo: &mut ClipMemo<'_>,
    playlists: &mut Playlists,
    complete: &mut bool,
) -> Result<Option<DiscTitle>> {
    let parsed = match mpls::parse(data) {
        Ok(p) => p,
        Err(e) => {
            // A malformed playlist is dropped, but never silently.
            tracing::warn!(target: "titles", playlist = ?filename, error = %e, "playlist unusable; its title is not listed");
            *complete = false;
            return Ok(None);
        }
    };
    if parsed.truncated {
        *complete = false;
    }
    let title = describe_playlist(reader, udf_fs, filename, &parsed, memo)?;
    // Below 30 s is filtered on purpose; any other miss lost a title.
    if title.is_none() && parsed.duration_ticks() as f64 / MPLS_TICKS_PER_SEC >= MIN_TITLE_SECS {
        *complete = false;
    }
    // A clip without a byte span leaves the title short: no roster over it is proven.
    if title
        .as_ref()
        .is_some_and(|t| t.clips.iter().any(|c| c.feed_span.is_none()))
    {
        *complete = false;
    }
    // Names for the streams are bound by the clip carrying each, and come from these STN
    // tables without another read.
    if title.is_some() {
        playlists.keep_title(filename, &parsed);
    }
    playlists.keep(filename, parsed);
    Ok(title)
}

fn describe_playlist(
    reader: &mut dyn SectorRead,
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
    let mut spans: std::collections::HashMap<&str, (u64, u64)> = std::collections::HashMap::new();
    // A clip without (all) its data, with the reason: an absent, an unread and a damaged file
    // are different populations to triage.
    let lost = |clip: &str, cause: Loss| {
        tracing::warn!(target: "titles", playlist = ?filename, clip = ?clip, %cause, "a clip of this playlist lacks data");
    };
    // `memo.pkts` memoizes the packet count per clip_id: neither a repeated PlayItem nor
    // another playlist may re-read/re-parse a .clpi (hostile MPLS floods would never finish).

    for play_item in &parsed.play_items {
        let id = play_item.clip_id.as_str();
        let clip_dur =
            play_item.out_time.saturating_sub(play_item.in_time) as f64 / MPLS_TICKS_PER_SEC;

        let known = memo.pkts.get(id).copied();
        let pkt_count: u32 = if let Some(Ok(n)) = known {
            n
        } else if seen_clips.contains(id) {
            0 // its `.clpi` failed at the clip's first play item here
        } else {
            // Only the header is read (the packet count). Without it the clip is sized by its
            // stream file's extents; a clip the disc lists no `.clpi` for gives no title.
            let failed = known.and_then(|k| k.err());
            let read = match failed {
                Some((tries, cause)) if tries >= MAX_CLIP_TRIES || memo.clpi_repeats == 0 => {
                    Err(cause)
                }
                _ => match udf_fs
                    .read_file_prefix(
                        reader,
                        &format!("/BDMV/CLIPINF/{id}.clpi"),
                        clpi::HEADER_BYTES,
                    )
                    .map_err(Error::from)
                    .and_then(|head| clpi::packet_count(&head))
                {
                    Ok(n) => {
                        memo.pkts.insert(id.to_string(), Ok(n));
                        Ok(n)
                    }
                    // A Stop or a dead bus, not a disc defect: classifying it as an
                    // unresolvable clip would truncate the title list at success.
                    Err(e) if e.ends(reader) => return Err(e),
                    Err(e) => {
                        let cause = Loss::from(&e);
                        // An absent file costs no read.
                        if failed.is_some() && cause != Loss::Absent {
                            memo.clpi_repeats = memo.clpi_repeats.saturating_sub(1);
                        }
                        let tries = failed.map_or(0, |k| k.0) + 1;
                        memo.pkts.insert(id.to_string(), Err((tries, cause)));
                        Err(cause)
                    }
                },
            };
            if let Err(cause) = read {
                let dropped = cause == Loss::Absent
                    && udf_fs
                        .find_dir("/BDMV/CLIPINF")
                        .or_else(|| udf_fs.find_dir("/BDMV"))
                        .is_none_or(|d| udf_fs.cut_short(d).is_none());
                // Once per clip, and for every playlist dropped for it: later ones only
                // replay the reason.
                if failed.is_none() || dropped {
                    lost(id, cause);
                } else {
                    tracing::debug!(target: "titles", playlist = ?filename, clip = ?id, %cause, "a clip of this playlist lacks data");
                }
                if dropped {
                    return Ok(None);
                }
            }
            read.unwrap_or(0)
        };

        // Marked seen only now: a clip seen and not in `memo.pkts` is one whose `.clpi` failed.
        let first_ref = seen_clips.insert(id);

        // Only fetch/push the physical extents and add to the
        // total size the first time this clip_id is seen.
        if first_ref {
            // WHOLE-clip size/extents on purpose (no EP-map seek): out-of-mark
            // bytes are dropped downstream by PTS at the SeamPlan — see
            // `SeamPlan::place` of the muxer, `raw_ns >= in_ns && <= out_ns`.
            let clpi_bytes = pkt_count as u64 * BD_SOURCE_PACKET_BYTES;
            // A clean resolution is memoized; a failed or fell-back one is tried up to
            // `MAX_CLIP_TRIES` times a scan, then replayed (and logged).
            let (file_exts, from_ssif, unresolved) = match memo.exts.get(id) {
                Some((tries, r)) if *tries >= MAX_CLIP_TRIES || matches!(r, (Some(_), _, None)) => {
                    r.clone()
                }
                known => {
                    let tries = known.map_or(0, |k| k.0) + 1;
                    let r = memo.resolve_extents(reader, udf_fs, id)?;
                    // The memo keeps the list: pay for it once.
                    if let Some(exts) = &r.0
                        && (r.2.is_none() || tries == 1)
                        && !memo.charge::<Extent>(exts.len())
                    {
                        return Ok(None);
                    }
                    memo.exts.insert(id.to_string(), (tries, r.clone()));
                    r
                }
            };
            // The .ssif interleaves the dependent view, so the CLPI count (base
            // view only) under-sizes what the extents deliver.
            is_3d |= from_ssif;
            // Nothing resolved: a hole was the reason, or every candidate was merely absent and
            // the clip's bytes are gone. Drop the whole title, or the clip contributes no extents
            // while durations/size still count it — data loss in the shape of a normal rip.
            let Some(file_exts) = file_exts else {
                lost(id, unresolved.unwrap_or(Loss::Absent));
                return Ok(None);
            };
            // A non-absence failure the FALLBACK papered over: `.ssif` failed
            // non-benignly but `.m2ts` resolved. LOGGED, not refused — the
            // fallback IS a truthful 2D read plan; dropping trades it for none.
            if let Some(cause) = unresolved {
                tracing::warn!(target: "titles", playlist = ?filename, clip = ?id, fell_back = true, %cause, "a stream file of this clip lacks data; using another");
            }
            if !memo.charge::<Extent>(file_exts.len()) {
                return Ok(None);
            }
            let span_start = feed_pos;
            push_extents(&file_exts, &mut extents, &mut feed_pos);
            if feed_pos > span_start {
                spans.insert(id, (span_start, feed_pos));
            } else {
                // The title stays: its other clips are a truthful read plan.
                lost(id, Loss::Empty);
            }
            // A damaged CLPI reports no packet count, and an empty stream file delivers
            // none of them: size the clip by its extents.
            total_size += if pkt_count == 0 || from_ssif || feed_pos == span_start {
                feed_pos - span_start
            } else {
                clpi_bytes
            };
        }

        clips.push(Clip {
            feed_span: spans.get(id).copied(),
            marks_on_pes_clock: true,
            clip_id: memo.clip_id(id),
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
                let subtitle = || {
                    Some(Stream::Subtitle(SubtitleStream {
                        pid: s.pid,
                        codec,
                        language: s.language.as_str().into(),
                        forced: false,
                        qualifier: LabelQualifier::None,
                        codec_data: None,
                    }))
                };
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
                        if s.coding_type == crate::coding_type::IG {
                            None
                        } else if matches!(codec, Codec::Pgs) {
                            subtitle()
                        } else {
                            Some(Stream::Audio(AudioStream {
                                pid: s.pid,
                                codec,
                                channels: playlist_channels(s.audio_format, codec),
                                language: s.language.as_str().into(),
                                sample_rate: SampleRate::from_audio_rate(s.audio_rate),
                                secondary: s.stream_type == mpls::STREAM_CATEGORY_SECONDARY_AUDIO,
                                purpose: LabelPurpose::Normal,
                                label: Default::default(),
                            }))
                        }
                    }
                    // PiP PG belongs to the secondary-video overlay, not the feature.
                    mpls::STREAM_CATEGORY_PG_SUBTITLE if s.secondary => None,
                    mpls::STREAM_CATEGORY_PG_SUBTITLE => subtitle(),
                    // Stream type 4 = IG, unknown types -- skip.
                    other => {
                        tracing::warn!(
                            target: "titles",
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
        Stream::Video(v) if v.resolution.is_sd() => Some(v),
        _ => None,
    });
    for v in sd {
        tracing::warn!(
            target: "titles",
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
                label: std::borrow::Cow::Borrowed(MVC_DEPENDENT_LABEL),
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
    let marks = parsed.marks.iter().filter(|m| m.is_chapter_mark());
    let chapters = numbered_chapters(marks.filter_map(|m| {
        let pi_idx = m.play_item_ref as usize;
        let pi = parsed.play_items.get(pi_idx)?;
        let within = (m.timestamp as f64 - pi.in_time as f64) / MPLS_TICKS_PER_SEC;
        Some(item_starts[pi_idx] + within)
    }));

    let playlist_num = stem(filename, ".mpls").unwrap_or(filename);
    let playlist_id = playlist_num.parse::<u16>().unwrap_or(0);

    let mut selection_evidence = TitleSelectionEvidence::default();
    // Random, shuffle and cut playlists do not play exactly these items in order.
    if parsed.plays_in_order() {
        selection_evidence.segments = ContentSegment::from_clips(&clips);
    }
    Ok(Some(DiscTitle {
        selection_evidence,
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

/// Append each usable `(lba, sectors)` to `extents`, advancing `feed_pos` by its bytes. An extent
/// with no sectors or at LBA 0 occupies no readable bytes and is skipped without moving `feed_pos`.
fn push_extents(file_exts: &[(u32, u32)], extents: &mut Vec<Extent>, feed_pos: &mut u64) {
    for &(lba, sectors) in file_exts {
        if sectors > 0 && lba > 0 {
            extents.push(Extent {
                start_lba: lba,
                sector_count: sectors,
            });
            *feed_pos = feed_pos.saturating_add(sectors as u64 * udf::SECTOR_BYTES as u64);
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

#[cfg(test)]
#[path = "bluray_tests.rs"]
mod tests;
