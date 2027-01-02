//! Blu-ray titles: the playlists, with the clips they play.

use crate::error::{Error, Result};
use crate::mpls::{self, MPLS_TICKS_PER_SEC, Playlist, Playlists};
use crate::{
    AudioChannels, AudioStream, Chapter, Clip, ClipId, Codec, CodecKind, ColorSpace, ContentFormat,
    ContentSegment, DiscTitle, Extent, FrameRate, HdrFormat, LabelPurpose, LabelQualifier,
    MVC_DEPENDENT_LABEL, Resolution, SampleRate, Stream, SubtitleStream, TitleSelectionEvidence,
    VideoStream, clpi, dvd::extents_bytes, numbered_chapters,
};
use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::fmt;
use udf::{FileIndex, SectorRead, UdfFs};

// The stream files of a clip, in priority order: `.m2ts` normally, `.fmts` with AACS 2.1, `.ssif`
// for 3D.
const CLIP_STREAM_EXTS: [&str; 3] = ["m2ts", "fmts", "ssif"];

// A source packet: a transport packet of 188 bytes behind a timestamp of 4.
const BD_SOURCE_PACKET_BYTES: u64 = 192;

// Playlists shorter than this are menus or stubs.
const MIN_TITLE_SECS: f64 = 30.0;
// How far a play-all piece's out-point may sit from the standalone episode's and still be
// it: one second, about a GOP, where authoring trims an episode at a play-all join.
const PLAY_ALL_END_SLACK_TICKS: u64 = 45_000;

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

// A clip's `(start, sectors)` extents, shared by every title naming the clip.
type Extents = std::sync::Arc<[(u32, u32)]>;
// The bytes of a clip in its title's feed; `None` for one without data.
type FeedSpan = Option<(u64, u64)>;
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

// Says why a clip lacks (some of) its data: an absent, an unread and a damaged file are
// different populations to triage.
fn lost(playlist: &str, clip: &str, cause: Loss) {
    tracing::warn!(target: "titles", ?playlist, ?clip, %cause, "a clip of this playlist lacks data");
}

// One scan: the clips it has met, so that each `.clpi` is read and each clip's extents are
// resolved once, and what it may still spend.
struct BdScan<'a> {
    fs: &'a UdfFs,
    // Packet counts by clip, or a failed read: (tries, the last reason).
    pkts: HashMap<String, std::result::Result<u32, (u8, Loss)>>,
    // Stream extents by clip: (tries, the last outcome).
    exts: HashMap<String, (u8, Resolved)>,
    stream: FileIndex<'a>,
    ssif: FileIndex<'a>,
    // One shared id per clip: every title naming the clip points at the same string.
    ids: HashSet<ClipId>,
    // What is left of `MAX_SCAN_BYTES`.
    room: usize,
    // What is left of `MAX_CLPI_REPEATS`.
    clpi_repeats: u8,
    playlists: Playlists,
    // False once a playlist that should be a title is lost or cut: a roster over the rest is
    // unproven.
    complete: bool,
}

impl<'a> BdScan<'a> {
    fn new(fs: &'a UdfFs) -> Self {
        BdScan {
            fs,
            pkts: HashMap::new(),
            exts: HashMap::new(),
            stream: FileIndex::of(fs.find_dir("/BDMV/STREAM")),
            ssif: FileIndex::of(fs.find_dir("/BDMV/STREAM/SSIF")),
            ids: HashSet::new(),
            room: MAX_SCAN_BYTES,
            clpi_repeats: MAX_CLPI_REPEATS,
            playlists: Playlists::default(),
            complete: true,
        }
    }

    // Takes `n` records of type `T` out of the scan's allowance; false, taking none, when they
    // do not fit.
    fn charge<T>(&mut self, n: usize) -> bool {
        let bytes = n.saturating_mul(std::mem::size_of::<T>());
        let left = self.room.checked_sub(bytes);
        if left.is_none() {
            tracing::warn!(target: "titles", bytes, "title list too large; title dropped");
        }
        self.room = left.unwrap_or(self.room);
        left.is_some()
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

    // The packet count of clip `id`, from the head of its `.clpi`; 0 when that cannot be read.
    // `None`, and no title, when the disc lists no such file.
    fn packets(
        &mut self,
        reader: &mut dyn SectorRead,
        playlist: &str,
        id: &str,
    ) -> Result<Option<u32>> {
        let failed = match self.pkts.get(id) {
            Some(Ok(n)) => return Ok(Some(*n)),
            Some(Err(failed)) => Some(*failed),
            None => None,
        };
        let cause = match failed {
            Some((tries, cause)) if tries >= MAX_CLIP_TRIES || self.clpi_repeats == 0 => cause,
            _ => {
                let path = format!("/BDMV/CLIPINF/{id}.clpi");
                let head = self.fs.read_file_prefix(reader, &path, clpi::HEADER_BYTES);
                match head
                    .map_err(Error::from)
                    .and_then(|h| clpi::packet_count(&h))
                {
                    Ok(n) => {
                        self.pkts.insert(id.to_string(), Ok(n));
                        return Ok(Some(n));
                    }
                    // No disc defect: taken for one, it would cut the title list short at success.
                    Err(e) if e.ends(reader) => return Err(e),
                    Err(e) => {
                        let cause = Loss::from(&e);
                        // An absent file costs no read.
                        if failed.is_some() && cause != Loss::Absent {
                            self.clpi_repeats -= 1;
                        }
                        let tries = failed.map_or(0, |f| f.0) + 1;
                        self.pkts.insert(id.to_string(), Err((tries, cause)));
                        cause
                    }
                }
            }
        };
        // In a folder whose list is cut short the file may only be unlisted.
        let dropped = cause == Loss::Absent
            && self
                .fs
                .find_dir("/BDMV/CLIPINF")
                .or_else(|| self.fs.find_dir("/BDMV"))
                .is_none_or(|d| self.fs.cut_short(d).is_none());
        // Once per clip, and for every playlist dropped for it.
        if failed.is_none() || dropped {
            lost(playlist, id, cause);
        } else {
            tracing::debug!(target: "titles", ?playlist, clip = ?id, %cause, "a clip of this playlist lacks data");
        }
        Ok((!dropped).then_some(0))
    }

    // The extents of clip `id`, and whether they are its 3D file's. `None`, and no title, when
    // no stream file of the clip has a read plan, or the list takes too much memory.
    fn extents(
        &mut self,
        reader: &mut dyn SectorRead,
        playlist: &str,
        id: &str,
    ) -> Result<Option<(Extents, bool)>> {
        let (exts, from_ssif, unresolved) = match self.exts.get(id) {
            Some((tries, r)) if *tries >= MAX_CLIP_TRIES || matches!(r, (Some(_), _, None)) => {
                r.clone()
            }
            known => {
                let tries = known.map_or(0, |k| k.0) + 1;
                let r = self.resolve_extents(reader, id)?;
                // The list is kept here: pay for it once.
                if let Some(exts) = &r.0
                    && (r.2.is_none() || tries == 1)
                    && !self.charge::<Extent>(exts.len())
                {
                    return Ok(None);
                }
                self.exts.insert(id.to_string(), (tries, r.clone()));
                r
            }
        };
        // Kept, the title would count the clip's time with none of its bytes: data loss in the
        // shape of a normal rip.
        let Some(exts) = exts else {
            lost(playlist, id, unresolved.unwrap_or(Loss::Absent));
            return Ok(None);
        };
        // Another file of the clip stands in for the lost one. The title stays: that file is a
        // truthful read plan, in 2D where the `.ssif` is lost.
        if let Some(cause) = unresolved {
            tracing::warn!(target: "titles", ?playlist, clip = ?id, fell_back = true, %cause, "a stream file of this clip lacks data; using another");
        }
        let paid = self.charge::<Extent>(exts.len());
        Ok(paid.then_some((exts, from_ssif)))
    }

    // A clip's extents from UDF allocation descriptors (dual-layer discs split files across
    // layers): STREAM/SSIF/<clip>.ssif (3D, both eyes), else STREAM/<clip>.{m2ts,fmts,ssif}.
    // `Err` when reading is over.
    fn resolve_extents(&self, reader: &mut dyn SectorRead, id: &str) -> Result<Resolved> {
        let candidates = std::iter::once((&self.ssif, "SSIF/", "ssif"))
            .chain(CLIP_STREAM_EXTS.iter().map(|ext| (&self.stream, "", *ext)));
        // ABSENCE is the only benign failure: the fallback exists for it.
        let mut unresolved: Option<Loss> = None;
        let mut empty: Option<Extents> = None;
        for (i, (dir, sub, ext)) in candidates.enumerate() {
            let name = format!("{id}.{ext}");
            let Some(entry) = dir.get(&name) else {
                continue;
            };
            let path = format!("/BDMV/STREAM/{sub}{name}");
            match self.fs.entry_extents(reader, entry, &path) {
                // A file with no data is no candidate while another may have some.
                Ok(exts) if usable_extents(&exts).next().is_none() => {
                    empty.get_or_insert(exts.into());
                }
                Ok(exts) => {
                    if empty.is_some() {
                        tracing::warn!(target: "titles", clip = ?id, used = %path,
                            "a stream file holds no data; using another of the clip");
                    }
                    return Ok((Some(exts.into()), i == 0, unresolved));
                }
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

    // One MPLS playlist as a title. `None`: under 30 s, or lost, which clears `complete` (as a
    // cut playlist and a clip without bytes do). `Err` when reading is over.
    fn title_of(
        &mut self,
        reader: &mut dyn SectorRead,
        name: &str,
        data: &[u8],
    ) -> Result<Option<DiscTitle>> {
        let parsed = match mpls::parse(data) {
            Ok(p) => p,
            Err(e) => {
                tracing::warn!(target: "titles", playlist = ?name, error = %e, "playlist unusable; its title is not listed");
                self.complete = false;
                self.playlists.note_unread(name);
                return Ok(None);
            }
        };
        self.complete &= !parsed.truncated;
        let secs = parsed.duration_ticks() as f64 / MPLS_TICKS_PER_SEC;
        let mut title = None;
        if secs >= MIN_TITLE_SECS {
            title = self.describe(reader, name, &parsed, secs)?;
            // A clip without a byte span leaves the title short.
            let whole = |t: &DiscTitle| t.clips.iter().all(|c| c.feed_span.is_some());
            self.complete &= title.as_ref().is_some_and(whole);
        }
        // The labels name the streams from these tables, without another read.
        if title.is_some() {
            self.playlists.keep_title(name, &parsed);
        }
        self.playlists.keep(name, parsed);
        Ok(title)
    }

    fn describe(
        &mut self,
        reader: &mut dyn SectorRead,
        playlist: &str,
        parsed: &Playlist,
        duration_secs: f64,
    ) -> Result<Option<DiscTitle>> {
        // A title holds one clip and one content segment per play item.
        let items = parsed.play_items.len();
        if !(self.charge::<Clip>(items)
            && self.charge::<ContentSegment>(items)
            && self.charge::<Chapter>(parsed.marks.len())
            && self.charge::<Stream>(parsed.streams.len()))
        {
            return Ok(None);
        }

        let mut clips = Vec::with_capacity(items);
        let mut extents = Vec::new();
        let mut size_bytes: u64 = 0;
        // Whether a clip is read from its 3D file, which holds the views of both eyes.
        let mut is_3d = false;
        // Packet count and feed span of the clips met. Play items may name one clip many times:
        // its extents and size count once, or the mux would repeat its data.
        let mut seen: HashMap<&str, (u32, FeedSpan)> = HashMap::new();
        // Where the next extent starts in the title's feed (`extents` in read order). A frame's
        // offset in it names its clip, which a timestamp alone does not.
        let mut feed_pos: u64 = 0;
        for item in &parsed.play_items {
            let id = item.clip_id.as_str();
            let (source_packets, feed_span) = match seen.get(id) {
                Some(known) => *known,
                None => {
                    let Some(packets) = self.packets(reader, playlist, id)? else {
                        return Ok(None);
                    };
                    let Some((file_exts, from_ssif)) = self.extents(reader, playlist, id)? else {
                        return Ok(None);
                    };
                    is_3d |= from_ssif;
                    // The whole clip on purpose, with no seek to the in-point: the mux drops what
                    // lies outside the marks by its timestamps.
                    let (first, start) = (extents.len(), feed_pos);
                    extents.extend(usable_extents(&file_exts));
                    feed_pos = start.saturating_add(extents_bytes(&extents[first..]));
                    let span = (feed_pos > start).then_some((start, feed_pos));
                    if span.is_none() {
                        // The title stays: its other clips are a truthful read plan.
                        lost(playlist, id, Loss::Empty);
                    }
                    // The packet count may be unknown, false, or the base view's alone in a 3D
                    // file: then the extents give the size. It is never more than they hold.
                    let held = feed_pos - start;
                    size_bytes += match u64::from(packets) * BD_SOURCE_PACKET_BYTES {
                        stated if stated > 0 && !from_ssif => stated.min(held),
                        _ => held,
                    };
                    seen.insert(id, (packets, span));
                    (packets, span)
                }
            };
            clips.push(Clip {
                feed_span,
                marks_on_pes_clock: true,
                clip_id: self.clip_id(id),
                in_time: item.in_time,
                out_time: item.out_time,
                duration_secs: item.secs(),
                source_packets,
            });
        }

        let mut streams: Vec<Stream> = parsed.streams.iter().filter_map(title_stream).collect();
        for s in &streams {
            if let Stream::Video(v) = s
                && v.resolution.is_sd()
            {
                tracing::warn!(target: "titles", ?playlist, pid = v.pid, secondary = v.secondary,
                    "SD video: display aspect unknown, the coded size will be used");
            }
        }
        if is_3d {
            add_dependent_view(&mut streams);
        }

        let mut selection_evidence = TitleSelectionEvidence::default();
        // Random, shuffle and cut playlists do not play exactly these items in order.
        if parsed.plays_in_order() {
            selection_evidence.segments = ContentSegment::from_clips(&clips);
        }
        let number = stem(playlist, ".mpls").and_then(|n| n.parse().ok());
        Ok(Some(DiscTitle {
            selection_evidence,
            playlist: playlist.to_string(),
            playlist_id: number.unwrap_or(0),
            duration_secs,
            size_bytes,
            clips,
            streams,
            chapters: chapters(parsed),
            extents,
            content_format: ContentFormat::BdTs,
            codec_privates: Vec::new(),
        }))
    }
}

// `name` without its extension `ext`, written in any case; `None` when it has another.
fn stem<'a>(name: &'a str, ext: &str) -> Option<&'a str> {
    let (stem, tail) = name.split_at_checked(name.len().checked_sub(ext.len())?)?;
    tail.eq_ignore_ascii_case(ext).then_some(stem)
}

/// The Blu-ray titles of a disc, and what is kept of the playlists read. `Err` when reading is
/// over, instead of a shorter list.
pub(crate) fn scan_bluray_titles(
    reader: &mut dyn SectorRead,
    fs: &UdfFs,
) -> Result<(Vec<DiscTitle>, Playlists)> {
    let Some(dir) = fs.find_dir("/BDMV/PLAYLIST") else {
        return Ok(Default::default());
    };
    let mut scan = BdScan::new(fs);
    // A playlist missing from a damaged list could compete with any roster.
    scan.complete = fs.cut_short(dir).is_none();
    // The entry a path lookup of each name finds: of a name listed twice only the first counts.
    let by_name = FileIndex::of(Some(dir));
    let mut titles = Vec::new();
    let mut room = MAX_PLAYLIST_BYTES;
    let mut omitted = 0usize;
    for entry in &dir.entries {
        let name = &entry.name;
        let found = by_name.get(name).is_some_and(|f| std::ptr::eq(f, entry));
        if !found || stem(name, ".mpls").is_none() {
            continue;
        }
        // One over the cap is refused unread. At least a sector each: an empty one costs a read.
        let refused = entry.size > udf::image::MAX_FILE_BYTES;
        let read = if refused { 0 } else { entry.size };
        let Some(left) = room.checked_sub(read.max(udf::SECTOR_BYTES as u64)) else {
            omitted += 1;
            continue;
        };
        room = left;
        match fs.read_entry(reader, entry) {
            Ok(data) => titles.extend(scan.title_of(reader, name, &data)?),
            Err(e) if e.ends(reader) => return Err(e.into()),
            // One unreadable playlist is no reason to abandon the disc.
            Err(e) => {
                scan.complete = false;
                scan.playlists.note_unread(name);
                tracing::warn!(target: "titles", playlist = ?name, error = %e,
                    "playlist unreadable; its title is not listed");
            }
        }
    }
    if omitted > 0 {
        scan.complete = false;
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
        scan.complete,
        &[],
        PLAY_ALL_END_SLACK_TICKS,
    );
    Ok((titles, scan.playlists))
}

/// The extents of a file that can be read: those with sectors, and not at LBA 0.
pub(crate) fn usable_extents(file_exts: &[(u32, u32)]) -> impl Iterator<Item = Extent> {
    file_exts
        .iter()
        .filter(|&&(lba, sectors)| lba > 0 && sectors > 0)
        .map(|&(start_lba, sector_count)| Extent {
            start_lba,
            sector_count,
        })
}

// The stream of a title that an STN entry is; `None` for a repeat and by the rule of `stream_kind`.
fn title_stream(s: &mpls::StreamEntry) -> Option<Stream> {
    let codec = Codec::from_coding_type(s.coding_type);
    match stream_kind(s).filter(|_| !s.repeat)? {
        CodecKind::Video => Some(Stream::Video(VideoStream {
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
            // HD and UHD are square-pixel. An SD stream's aspect is not read here.
            display_aspect: None,
            secondary: s.secondary,
            // Dolby Vision is said by `secondary` and `hdr`, not in English.
            label: Default::default(),
            // TODO(spec): the measured field order and VUI CICP, once the parsers hand them
            // to the title.
            measured_cicp: None,
        })),
        CodecKind::Audio => Some(Stream::Audio(AudioStream {
            pid: s.pid,
            codec,
            channels: playlist_channels(s.audio_format, codec),
            language: s.language.as_str().into(),
            sample_rate: SampleRate::from_audio_rate(s.audio_rate),
            secondary: s.stream_type == mpls::STREAM_CATEGORY_SECONDARY_AUDIO,
            purpose: LabelPurpose::Normal,
            label: Default::default(),
        })),
        CodecKind::Subtitle => Some(Stream::Subtitle(SubtitleStream {
            pid: s.pid,
            codec,
            language: s.language.as_str().into(),
            forced: false,
            qualifier: LabelQualifier::None,
            codec_data: None,
        })),
        CodecKind::Unknown => None,
    }
}

// Adds the MVC dependent (right-eye) view of a 3D title, at the PID after the base view's: the
// base STN table leaves it out. A title mixing 3D and 2D clips claims 3D for all of them.
fn add_dependent_view(streams: &mut Vec<Stream>) {
    let base = streams.iter().find_map(|s| match s {
        Stream::Video(v) => Some(v.clone()),
        _ => None,
    });
    let Some(base) = base else { return };
    let pid = base.pid.wrapping_add(1);
    let listed = |s: &Stream| matches!(s, Stream::Video(v) if v.pid == pid);
    if !streams.iter().any(listed) {
        streams.push(Stream::Video(VideoStream {
            pid,
            secondary: true,
            label: Cow::Borrowed(MVC_DEPENDENT_LABEL),
            ..base
        }));
    }
}

// The chapters. A mark's time runs on the clock of its own play item, which starts where the
// items before it end.
fn chapters(parsed: &Playlist) -> Vec<Chapter> {
    let mut end = 0.0;
    let starts: Vec<f64> = parsed
        .play_items
        .iter()
        .map(|item| {
            let start = end;
            end += item.secs();
            start
        })
        .collect();
    let marks = parsed.marks.iter().filter(|m| m.is_chapter_mark());
    numbered_chapters(marks.filter_map(|m| {
        let at = usize::from(m.play_item_ref);
        let in_time = parsed.play_items.get(at)?.in_time;
        Some(starts[at] + (f64::from(m.timestamp) - f64::from(in_time)) / MPLS_TICKS_PER_SEC)
    }))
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
pub fn title_clips<'a>(
    title: &DiscTitle,
    playlists: &'a Playlists,
) -> Option<Cow<'a, mpls::StreamClips>> {
    if let Some(recorded) = playlists.title_clips(&title.playlist) {
        return Some(Cow::Borrowed(recorded));
    }
    let first = &title.clips.first()?.clip_id;
    let one_clip = title.clips.iter().all(|c| c.clip_id == *first);
    one_clip.then(|| Cow::Owned(mpls::StreamClips::all_in(first.clone())))
}

/// What `entry` of an STN table is in its title: video, audio or subtitle; `None` when it is no
/// stream of the title. Labels count the entries by this rule too.
pub fn stream_kind(entry: &mpls::StreamEntry) -> Option<CodecKind> {
    use crate::coding_type as c;
    if !entry.is_assigned() {
        return None;
    }
    match entry.stream_type {
        mpls::STREAM_CATEGORY_VIDEO
        | mpls::STREAM_CATEGORY_SECONDARY_VIDEO
        | mpls::STREAM_CATEGORY_DV_EL => Some(CodecKind::Video),
        // A subtitle or a menu listed among the audio.
        mpls::STREAM_CATEGORY_AUDIO | mpls::STREAM_CATEGORY_SECONDARY_AUDIO => {
            match entry.coding_type {
                c::IG => None,
                c::PG => Some(CodecKind::Subtitle),
                _ => Some(CodecKind::Audio),
            }
        }
        // PiP PG belongs to the secondary-video overlay, not the feature.
        mpls::STREAM_CATEGORY_PG_SUBTITLE if entry.secondary => None,
        mpls::STREAM_CATEGORY_PG_SUBTITLE => Some(CodecKind::Subtitle),
        _ => None,
    }
}

#[cfg(test)]
#[path = "bluray_tests.rs"]
mod tests;
