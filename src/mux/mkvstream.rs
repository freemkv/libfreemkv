//! MkvStream — Matroska container stream.
//!
//! Read: MKV container → demux EBML → PES frames out.
//! Write: PES frames in → MKV mux → Matroska container.

use super::mkv::{MkvMuxer, MkvTrack};
use super::mpg::{MAX_RUN, outlier_run};
use super::{WriteSeek, ebml};
use crate::disc::*;
use std::borrow::Cow;
use std::io::{self, Read, Seek as _};

// Parsed Info + Tracks. `ts_scale_ns` feeds the frame read path; `tracks` maps Matroska
// TrackNumbers onto `DiscTitle::streams` indices; `probe` is the public header view.
struct MkvHeader {
    title: crate::disc::DiscTitle,
    codec_privates: Vec<(u16, Vec<u8>)>,
    ts_scale_ns: i64,
    tracks: TrackTable,
    probe: MkvProbe,
    /// Bytes read so far.
    pos: u64,
    /// Furthest end a sized Segment or Cluster declares, in bytes from the start; `None` when
    /// unknown.
    declared_end: Option<u64>,
    /// End of the sized Segment, and of the sized Cluster being read, in bytes from the start.
    segment_end: Option<u64>,
    cluster_end: Option<u64>,
}

// A reader that counts the bytes it has passed.
struct Counted<R> {
    inner: R,
    pos: u64,
    /// A read found the end of the input.
    ended: bool,
}

impl<R: Read> Read for Counted<R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let n = self.inner.read(buf)?;
        self.pos = self.pos.saturating_add(n as u64);
        self.ended |= n == 0 && !buf.is_empty();
        Ok(n)
    }
}

/// What a Matroska file declares about itself, read by [`probe_mkv`] from the
/// Info and Tracks elements alone (no cluster is read).
///
/// `muxing_app` / `writing_app` name the program that wrote the file; for
/// freemkv output they carry its version (see [`parse_freemkv_version`]).
/// `duration_secs` is the Segment's declared Duration (absent when the file
/// has none). `last_cue_secs` is only filled by [`probe_mkv_with_cues`].
#[derive(Debug, Clone, Default, PartialEq)]
pub struct MkvProbe {
    pub muxing_app: Option<String>,
    pub writing_app: Option<String>,
    pub duration_secs: Option<f64>,
    pub title: Option<String>,
    pub tracks: Vec<MkvProbeTrack>,
    /// TimestampScale in nanoseconds per tick (Matroska default 1 000 000).
    pub timestamp_scale: u64,
    /// Timestamp of the last Cues entry, i.e. the start of the last indexed
    /// cluster — a lower bound on the muxed runtime.
    pub last_cue_secs: Option<f64>,
}

/// One TrackEntry as declared in the Tracks element.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MkvProbeTrack {
    pub number: u16,
    pub kind: MkvTrackKind,
    pub codec_id: String,
    pub language: String,
}

/// Matroska TrackType.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MkvTrackKind {
    Video,
    Audio,
    Subtitle,
    Other(u64),
}

impl MkvTrackKind {
    fn from_track_type(t: u64) -> Self {
        match t {
            ebml::TRACK_TYPE_VIDEO => Self::Video,
            ebml::TRACK_TYPE_AUDIO => Self::Audio,
            ebml::TRACK_TYPE_SUBTITLE => Self::Subtitle,
            n => Self::Other(n),
        }
    }
}

/// Read the EBML header, Segment Info and Tracks of a Matroska file and stop:
/// no cluster, Chapters, Attachments or Tags is touched, so this is cheap
/// enough to run over a whole library.
pub fn probe_mkv(mut r: impl Read) -> io::Result<MkvProbe> {
    Ok(parse_mkv_header(&mut r, false).map_err(cut_short)?.probe)
}

/// [`probe_mkv`] plus `last_cue_secs`: follows the SeekHead to the Cues element
/// (seeking over clusters, never reading one). `last_cue_secs` stays `None`
/// when the file announces no Cues. A file that announces Cues it does not hold
/// (unfinished, or cut short) is `MkvSourceInvalid`; [`probe_mkv`] still reads its header.
pub fn probe_mkv_with_cues(r: impl Read + io::Seek) -> io::Result<MkvProbe> {
    let mut r = io::BufReader::new(r);
    r.seek(io::SeekFrom::Start(0))?;
    let mut probe = parse_mkv_header(&mut r, false).map_err(cut_short)?.probe;
    r.seek(io::SeekFrom::Start(0))?;
    let last_cue_ticks = last_cue_ticks(&mut r).map_err(cut_short)?;
    probe.last_cue_secs =
        last_cue_ticks.map(|t| t as f64 * probe.timestamp_scale as f64 / 1_000_000_000.0);
    Ok(probe)
}

/// The `(major, minor, patch)` of a freemkv muxing-app string such as
/// `"freemkv 1.7.7 (gc8e67f1)"`. `None` for other writers and for the bare
/// `"freemkv"` older builds wrote. A pre-release suffix on the patch
/// (`"1.8.0-rc.1"`) is ignored.
pub fn parse_freemkv_version(app: &str) -> Option<(u32, u32, u32)> {
    let ver = app
        .trim()
        .strip_prefix("freemkv ")?
        .split_whitespace()
        .next()?;
    let mut parts = ver.splitn(3, '.');
    let major = parts.next()?.parse().ok()?;
    let minor = parts.next()?.parse().ok()?;
    let patch = parts.next()?;
    let digits = patch
        .find(|c: char| !c.is_ascii_digit())
        .unwrap_or(patch.len());
    Some((major, minor, patch[..digits].parse().ok()?))
}

// Most top-level elements walked before the first Cluster; each costs a seek.
const MAX_PROBE_ELEMENTS: usize = 1024;

// Walk the Segment's top-level elements (seeking, never reading a cluster) to the
// Cues — directly or via a SeekHead entry — and return the largest CueTime.
fn last_cue_ticks(r: &mut (impl Read + io::Seek)) -> io::Result<Option<u64>> {
    let (id, size, _) = ebml::read_element_header(r)?;
    if id != ebml::EBML || size == u64::MAX {
        return Err(crate::error::Error::MkvSourceInvalid.into());
    }
    skip_bytes(r, size)?;
    let seg_size = segment_size(r)?;
    let seg_start = r.stream_position()?;
    let seg_end = seg_start.saturating_add(seg_size);
    let mut cues_pos: Option<u64> = None;
    let mut pos = seg_start;
    let mut walked = 0;
    while pos < seg_end && walked < MAX_PROBE_ELEMENTS {
        walked += 1;
        let (id, size, hlen) = match ebml::read_element_header(r) {
            Ok(h) => h,
            Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => break,
            Err(e) => return Err(e),
        };
        if size == u64::MAX {
            break;
        }
        match id {
            ebml::CUES => return read_last_cue(r, size).map(Some),
            ebml::SEEK_HEAD if cues_pos.is_none() => {
                cues_pos = seekhead_target(r, size, ebml::CUES)?;
            }
            ebml::CLUSTER => break,
            _ => {}
        }
        pos = pos.saturating_add(hlen as u64).saturating_add(size);
        if i64::try_from(pos).is_err() {
            return Err(crate::error::Error::MkvSourceInvalid.into());
        }
        r.seek(io::SeekFrom::Start(pos))?;
    }
    let Some(rel) = cues_pos else {
        return Ok(None);
    };
    let at = seg_start.saturating_add(rel);
    if i64::try_from(at).is_err() {
        return Err(crate::error::Error::MkvSourceInvalid.into());
    }
    r.seek(io::SeekFrom::Start(at))?;
    let (id, size, _) = ebml::read_element_header(r)?;
    if id != ebml::CUES || size == u64::MAX {
        return Err(crate::error::Error::MkvSourceInvalid.into());
    }
    read_last_cue(r, size).map(Some)
}

// SeekPosition (relative to the Segment body) of `target` in a SeekHead body.
fn seekhead_target(r: &mut impl Read, size: u64, target: u32) -> io::Result<Option<u64>> {
    let mut found = None;
    for_each_child(r, size, |r, cid, cs| {
        if cid != ebml::SEEK {
            return skip_bytes(r, cs);
        }
        let (mut id, mut at) = (None, None);
        for_each_child(r, cs, |r, sid, ss| match sid {
            ebml::SEEK_ID => {
                let b = ebml::read_binary_val(r, checked_size(ss, 4)?)?;
                id = Some(b.iter().fold(0u32, |acc, &x| (acc << 8) | x as u32));
                Ok(())
            }
            ebml::SEEK_POSITION => {
                at = Some(read_uint_bounded(r, ss)?);
                Ok(())
            }
            _ => skip_bytes(r, ss),
        })?;
        if id == Some(target) && found.is_none() {
            found = at;
        }
        Ok(())
    })?;
    Ok(found)
}

// Largest CueTime (in TimestampScale ticks) over the CuePoints of a Cues body.
fn read_last_cue(r: &mut impl Read, size: u64) -> io::Result<u64> {
    let mut last = 0u64;
    for_each_child(r, size, |r, cid, cs| {
        if cid != ebml::CUE_POINT {
            return skip_bytes(r, cs);
        }
        for_each_child(r, cs, |r, pid, ps| {
            if pid == ebml::CUE_TIME {
                last = last.max(read_uint_bounded(r, ps)?);
                Ok(())
            } else {
                skip_bytes(r, ps)
            }
        })
    })?;
    Ok(last)
}

// Visit each child of a sized master body, rejecting unknown-size or overrunning children.
fn for_each_child<R: Read>(
    r: &mut R,
    size: u64,
    mut f: impl FnMut(&mut R, u32, u64) -> io::Result<()>,
) -> io::Result<()> {
    let mut remaining = size;
    while remaining > 0 {
        let (cid, cs, hlen) = ebml::read_element_header(r)?;
        let consumed = (hlen as u64).saturating_add(cs);
        if cs == u64::MAX || consumed > remaining {
            return Err(crate::error::Error::MkvSourceInvalid.into());
        }
        remaining -= consumed;
        f(r, cid, cs)?;
    }
    Ok(())
}

// A file that ends inside an element: a fault of the file, not of the storage.
fn cut_short(e: io::Error) -> io::Error {
    match e.kind() {
        io::ErrorKind::UnexpectedEof => crate::error::Error::MkvSourceInvalid.into(),
        _ => e,
    }
}

// Reads on to the Segment header and returns its size. Void elements may come before it.
fn segment_size(r: &mut impl Read) -> io::Result<u64> {
    loop {
        match ebml::read_element_header(r)? {
            (ebml::SEGMENT, size, _) => return Ok(size),
            (ebml::VOID, size, _) if size != u64::MAX => skip_bytes(r, size)?,
            _ => return Err(crate::error::Error::MkvSourceInvalid.into()),
        }
    }
}

// Skip `n` bytes on a forward-only reader (no Seek required). A short skip is a TRUNCATED
// element, reported as `MkvSourceInvalid` (not a silent `Ok`).
fn skip_bytes(r: &mut impl Read, n: u64) -> io::Result<()> {
    let skipped = io::copy(&mut r.take(n), &mut io::sink())?;
    if skipped != n {
        return Err(crate::error::Error::MkvSourceInvalid.into());
    }
    Ok(())
}

// ── Sanity caps for untrusted EBML element sizes: cast to `usize` for alloc/read, so every
// size is checked against a cap first (OOM/panic guard).

const MAX_BLOCK_SIZE: u64 = 64 * 1024 * 1024; // largest accepted SIMPLE_BLOCK payload
// Bytes one file may inflate and then throw away, output no block bytes paid for included.
const MAX_REFUSED_INFLATE: usize = if cfg!(test) { 128 << 20 } else { 1 << 30 };
// The most zlib can expand its input (zlib technical notes: 1032:1).
const MAX_DEFLATE_RATIO: usize = 1032;
/// Largest accepted CODEC_PRIVATE payload. hvcC/avcC/setup blobs are a
/// few KB in practice; 16 MiB is far above any legitimate value.
const MAX_CODEC_PRIVATE: u64 = 16 * 1024 * 1024;
/// Largest total of decoded CODEC_PRIVATE retained across all TrackEntries.
const MAX_CODEC_PRIVATE_TOTAL: usize = 2 * MAX_CODEC_PRIVATE as usize;
/// Largest accepted string element (TITLE/CODEC_ID/LANGUAGE/TRACK_NAME).
const MAX_STRING_LEN: u64 = 64 * 1024;
/// EBML unsigned-int elements are at most 8 bytes wide.
const MAX_UINT_LEN: u64 = 8;
/// EBML float elements are 4 or 8 bytes wide.
const MAX_FLOAT_LEN: u64 = 8;

/// Reject an untrusted element size that exceeds `cap` before it is used
/// to allocate or read. Returns the size as `usize` when within bounds.
fn checked_size(size: u64, cap: u64) -> io::Result<usize> {
    if size > cap {
        return Err(crate::error::Error::MkvSourceInvalid.into());
    }
    Ok(size as usize)
}

/// Read a bounded unsigned int. Guards against `size > 8` (which would
/// otherwise index out of the fixed 8-byte buffer in `read_uint_val`)
/// before delegating.
fn read_uint_bounded(r: &mut impl Read, size: u64) -> io::Result<u64> {
    ebml::read_uint_val(r, checked_size(size, MAX_UINT_LEN)?)
}

// As `read_uint_bounded`; an empty element takes its declared default (RFC 8794 6.1).
fn read_uint_or(r: &mut impl Read, size: u64, default: u64) -> io::Result<u64> {
    if size == 0 {
        Ok(default)
    } else {
        read_uint_bounded(r, size)
    }
}

/// Read a bounded UTF-8 string element.
fn read_string_bounded(r: &mut impl Read, size: u64) -> io::Result<String> {
    ebml::read_string_val(r, checked_size(size, MAX_STRING_LEN)?)
}

// Text for people: control characters are escaped, and text that is not UTF-8 is `None`. Only a
// size over the cap or a cut file is an error.
fn read_text(r: &mut impl Read, size: u64) -> io::Result<Option<String>> {
    let buf = ebml::read_binary_val(r, checked_size(size, MAX_STRING_LEN)?)?;
    // The value ends at the first NUL (RFC 8794 13).
    let text = buf.split(|&b| b == 0).next().unwrap_or_default();
    let text = std::str::from_utf8(text).ok();
    Ok(text.map(|s| super::demux_sink::escape_controls(s, &[])))
}

// `read_text` for a header element; text left out is logged.
fn read_header_text(r: &mut impl Read, size: u64) -> io::Result<Option<String>> {
    let text = read_text(r, size)?;
    if text.is_none() {
        tracing::warn!(
            target: "mux",
            code = crate::error::E_MKV_SOURCE_INVALID,
            "an MKV header text is not UTF-8; left out"
        );
    }
    Ok(text)
}

/// Read a bounded EBML float element (4- or 8-byte), reusing the same
/// `checked_size` cap as the uint/string readers instead of a raw `as usize`
/// truncation of an untrusted element size.
fn read_float_bounded(r: &mut impl Read, size: u64) -> io::Result<f64> {
    ebml::read_float_val(r, checked_size(size, MAX_FLOAT_LEN)?)
}

struct ReadState {
    reader: Counted<Box<dyn Read + Send>>,
    /// Furthest end a sized Segment or Cluster declares, in bytes from the start; `None` when
    /// unknown.
    declared_end: Option<u64>,
    /// End of the sized Segment, and of the sized Cluster being read, in bytes from the start.
    segment_end: Option<u64>,
    cluster_end: Option<u64>,
    /// The sized Segment was read to its end; what follows is not Matroska.
    past_segment: bool,
    /// A whole element after the Segment was skipped.
    skipped_past_end: bool,
    /// The sized element being read.
    element: Option<Element>,
    /// A frame that can start an output was parsed: a main video keyframe, or any frame when
    /// there is no main video. A source cut before it is invalid, not short.
    delivered: bool,
    /// Current cluster timestamp in TimestampScale *ticks* (not ms). Combined
    /// with each block's relative tick offset and scaled to nanoseconds via
    /// `ts_scale_ns`. `None` until this Cluster states it.
    cluster_ts_ticks: Option<i64>,
    /// A Cluster has stated its time.
    timed: bool,
    /// Blocks ahead of their Cluster's Timestamp, each with its size.
    untimed: Vec<(u64, Vec<crate::pes::PesFrame>)>,
    /// Frames and payload bytes in `untimed`.
    untimed_load: (usize, usize),
    /// TimestampScale in nanoseconds per tick (Matroska INFO/TimestampScale,
    /// default 1_000_000 = 1 ms). Foreign MKVs may use a different scale; the
    /// frame PTS must honour it, not assume milliseconds.
    ts_scale_ns: i64,
    /// Codec private data per track (track_number, hvcC/avcC bytes).
    codec_privates: Vec<(u16, Vec<u8>)>,
    /// TrackNumber → stream-index map (and per-track DefaultDuration). MKV
    /// TrackNumbers are not required to be `1..=N` in TrackEntry order, so this
    /// is the only permitted translation between the two spaces.
    tracks: TrackTable,
    /// Frames decoded from a LACED Block that have not been handed out yet. One
    /// Block can carry many frames (RFC 9559 §10.3) while `PesSource::read` yields
    /// one at a time, so the surplus waits here.
    pending: std::collections::VecDeque<crate::pes::PesFrame>,
    /// Units dropped on read-back: `BlockAdditions` of a track with a known codec (a 3D rip's
    /// dependent view, which `PesFrame` cannot carry), BlockGroups without a Block, malformed or
    /// unusable blocks, frames that do not inflate, and a missing end of file. See `errors()`.
    lost_units: u64,
    /// Bytes of the units in `lost_units`. Reported by `lost_bytes()`.
    lost_unit_bytes: u64,
    /// Read-back losses already logged.
    warned: WarnedOnce,
    /// A frame was parsed.
    parsed: bool,
    /// The input was cut, or a damaged block was dropped. With no frame at all, a read says so.
    damaged: bool,
    /// A damaged block was dropped and no good one was read since: its size may be wrong too.
    recheck: bool,
    /// Bytes this file may still inflate and then throw away.
    refused_left: usize,
    // A read-ahead at open met this: `read` returns it after the frames ahead of it.
    held_fault: Option<io::Error>,
    /// PTS rebuild for VC-1 VfW-compatibility tracks, whose block timestamps are
    /// decode-order (see `vfw_pts`); `None` when the file has none, or was written by a
    /// freemkv that stamped VC-1 blocks with PTS.
    vfw_pts: Option<super::vfw_pts::VfwPts>,
}

// The sized element being read: where its header and its body begin, and where it ends.
#[derive(Clone, Copy)]
struct Element {
    start: u64,
    body: u64,
    end: u64,
    /// Its ID is one a Segment or Cluster holds. Any other may be payload read as a header.
    known: bool,
}

// RFC 9559 Appendix A: a deprecated Cluster child.
const SILENT_TRACKS: u32 = 0x5854;

// An element a Segment or a Cluster holds, `Cluster` itself aside.
fn is_segment_or_cluster_child(id: u32) -> bool {
    matches!(
        id,
        ebml::SIMPLE_BLOCK
            | ebml::BLOCK_GROUP
            | ebml::CLUSTER_TIMESTAMP
            | ebml::POSITION
            | ebml::PREV_SIZE
            | ebml::CRC_32
            | ebml::VOID
            | ebml::CUES
            | ebml::TAGS
            | ebml::CHAPTERS
            | ebml::SEEK_HEAD
            | ebml::INFO
            | ebml::TRACKS
            | ebml::ATTACHMENTS
    )
}

// Read-back losses already logged: each kind is warned about once.
#[derive(Default)]
struct WarnedOnce {
    additions: bool,
    blockless: bool,
    inflate: bool,
    unusable: bool,
    unknown_additions: bool,
    inflate_budget: bool,
    laced: bool,
    untimed: bool,
    unknown_element: bool,
}

// True the first time only.
fn first_time(flag: &mut bool) -> bool {
    !std::mem::replace(flag, true)
}

// The last freemkv release that stamped VC-1 (`V_MS/VFW/FOURCC`) blocks with PTS; later
// releases stamp DTS, as every other VfW writer does.
const LAST_PTS_STAMPED_VFW: (u32, u32, u32) = (1, 8, 11);

// The PTS rebuild for `title`'s VC-1 VfW tracks, unless the file is a freemkv one whose
// VC-1 blocks already carry PTS (a release up to `LAST_PTS_STAMPED_VFW`, or the bare
// `"freemkv"` app string of older builds).
fn vfw_pts_for(
    title: &DiscTitle,
    codec_privates: &[(u16, Vec<u8>)],
    tracks: &TrackTable,
    probe: &MkvProbe,
) -> Option<super::vfw_pts::VfwPts> {
    let apps = [probe.muxing_app.as_deref(), probe.writing_app.as_deref()];
    let pts_stamped = apps.into_iter().flatten().any(|app| {
        is_own_app(app) && parse_freemkv_version(app).is_none_or(|v| v <= LAST_PTS_STAMPED_VFW)
    });
    if pts_stamped {
        return None;
    }
    let vc1 = title
        .streams
        .iter()
        .enumerate()
        .filter(|(_, s)| {
            matches!(s, crate::disc::Stream::Video(v) if v.codec == crate::disc::Codec::Vc1)
        })
        .map(|(idx, _)| {
            let num = tracks.num_of(idx);
            let cp = codec_privates
                .iter()
                .find(|(n, _)| Some(*n) == num)
                .map(|(_, cp)| cp.clone());
            (idx, cp)
        });
    super::vfw_pts::VfwPts::new(vc1)
}

impl ReadState {
    // Count a block that is malformed, or of a track that is undeclared or was dropped.
    fn count_unusable(&mut self, bytes: u64) {
        if first_time(&mut self.warned.unusable) {
            tracing::warn!(
                target: "mux",
                code = crate::error::E_MKV_SOURCE_INVALID,
                bytes,
                "mkv read-back: a block is malformed, or its track is undeclared or was \
                 dropped; counted in lost_bytes/errors"
            );
        }
        self.count_lost(bytes);
    }

    // At end of input: whether it came before the end the file declares, or inside an element
    // header begun at `header_start`. Counted once, as one loss of the bytes known missing.
    fn count_truncation(&mut self, header_start: u64) -> bool {
        let pos = self.reader.pos;
        let partial = (pos != header_start).then(|| pos.saturating_add(1));
        let end = self.declared_end.take().max(partial);
        let Some(missing) = end.and_then(|e| e.checked_sub(pos)).filter(|&n| n > 0) else {
            return false;
        };
        self.count_missing(missing);
        true
    }

    // The input ended inside an element. False when its size or its ID is corrupt: the file
    // need not be cut.
    fn count_cut_element(&mut self) -> bool {
        let Some(el) = self.element.take() else {
            return false;
        };
        let in_cluster = self.cluster_end.is_some_and(|end| el.start < end);
        let bounded = self.segment_end.is_some() || in_cluster;
        if self.overruns_parent(&el) || !(bounded || el.known) {
            return false;
        }
        let end = self.declared_end.take().map_or(el.end, |d| d.max(el.end));
        self.count_missing(end.saturating_sub(el.body));
        true
    }

    // Whether `el` runs past the sized Segment or Cluster that holds it: its size is corrupt.
    fn overruns_parent(&self, el: &Element) -> bool {
        let past = |end: Option<u64>| end.is_some_and(|end| el.end > end);
        let in_cluster = self.cluster_end.is_some_and(|end| el.start < end);
        past(self.segment_end) || (in_cluster && past(self.cluster_end))
    }

    // The title ends with its Segment; whatever follows is left unread.
    fn end_at_segment(&mut self) {
        self.past_segment = true;
        tracing::warn!(
            target: "mux",
            "the MKV source holds bytes after its Segment that are not part of it; not read"
        );
    }

    // Count the part of the title a cut source does not hold.
    fn count_missing(&mut self, missing: u64) {
        tracing::warn!(
            target: "mux",
            code = crate::error::E_MKV_SOURCE_INVALID,
            missing,
            "the MKV source ends before its declared end; the rest of the title is missing. \
             Counted in lost_bytes/errors"
        );
        self.count_lost(missing);
    }

    // Queue a block's frames, or hold them until their Cluster states its time.
    fn deliver(&mut self, bytes: u64, frames: Vec<crate::pes::PesFrame>) {
        if frames.is_empty() {
            return;
        }
        self.recheck = false;
        // Before any Cluster stated a time there is none to inherit: count from 0.
        if self.cluster_ts_ticks.is_some() || !self.timed {
            self.pending.extend(frames);
            return;
        }
        self.untimed_load.0 += frames.len();
        self.untimed_load.1 += frames.iter().map(|f| f.data.len()).sum::<usize>();
        self.untimed.push((bytes, frames));
        if self.untimed_load.0 > MAX_PENDING_FRAMES || self.untimed_load.1 > MAX_PENDING_BYTES {
            self.lose_untimed();
        }
    }

    // The Cluster's time will not come: its blocks have no known time and are lost.
    fn lose_untimed(&mut self) {
        let held = std::mem::take(&mut self.untimed);
        self.untimed_load = (0, 0);
        if held.is_empty() {
            return;
        }
        if first_time(&mut self.warned.untimed) {
            tracing::warn!(
                target: "mux",
                code = crate::error::E_MKV_SOURCE_INVALID,
                blocks = held.len(),
                "mkv read-back: a Cluster states no time; its blocks are left out. Counted in \
                 lost_bytes/errors"
            );
        }
        for (bytes, _) in held {
            self.count_lost(bytes);
        }
        self.damaged = true;
    }

    // Count one lost unit in errors()/lost_bytes().
    fn count_lost(&mut self, bytes: u64) {
        self.lost_units = self.lost_units.saturating_add(1);
        self.lost_unit_bytes = self.lost_unit_bytes.saturating_add(bytes);
    }

    // Count frames whose ContentEncoding could not be undone (see `parse_block_counted`).
    fn count_undecoded(&mut self, lost: &[u64]) {
        if self.refused_left == 0 && first_time(&mut self.warned.inflate_budget) {
            tracing::warn!(
                target: "mux",
                code = crate::error::E_MKV_SOURCE_INVALID,
                "mkv read-back: too much compressed data was inflated for nothing; further \
                 compressed frames are not inflated. Counted in lost_bytes/errors"
            );
        }
        if !lost.is_empty() && first_time(&mut self.warned.inflate) {
            tracing::warn!(
                target: "mux",
                code = crate::error::E_MKV_SOURCE_INVALID,
                "mkv read-back: a compressed frame could not be inflated; dropped and \
                 counted in lost_bytes/errors"
            );
        }
        for &bytes in lost {
            self.count_lost(bytes);
        }
    }
}

// Most frames buffered before the first video frame builds the muxer: over 20 s of a UHD
// title's sound (TrueHD is 1200 frames a second). Past it the header is built with a warning,
// and with nothing measured from the video.
const MAX_PENDING_FRAMES: usize = 65_536;
// Companion byte cap: a frame count alone does not bound memory.
const MAX_PENDING_BYTES: usize = 64 << 20;
// open() read-ahead cap while inferring PCM depths (plus at most one block).
const PCM_PROBE_BYTES: usize = 64 << 20;
// open() read-ahead cap while looking for each DTS track's first frame (plus one block).
const DTS_PROBE_BYTES: usize = 16 << 20;

enum Mode {
    Write(WriteMode),
    Read(Box<ReadState>),
}

// MKV write state with DEFERRED muxer construction: the track header
// (carrying `FieldOrder`) is written only once the first coded picture is
// in hand, so field order is the parser's MEASURED value, never a guess.
enum WriteMode {
    /// Header not written yet: buffering frames until the first video frame.
    Pending(Box<PendingMux>),
    /// Header written; muxing live. Boxed (MkvMuxer is large) to keep the enum
    /// small (clippy::large_enum_variant).
    Active(Box<MkvMuxer<Box<dyn WriteSeek + Send>>>),
    /// Sentinel held while the muxer is being built (across the Pending → Active
    /// swap); also the terminal state after a successful `finish()`.
    Building,
    /// Header write or finalize failed: the file is truncated, so every later
    /// `write()` / `finish()` errors instead of reporting success.
    Failed,
}

// Error for writing into a muxer that is finished or whose output already failed.
fn muxer_unusable() -> io::Error {
    crate::error::Error::StreamClosed.into()
}

/// Everything needed to build the muxer, held until the first coded picture
/// lets the primary video track's field order be set from the source.
struct PendingMux {
    writer: Box<dyn WriteSeek + Send>,
    tracks: Vec<MkvTrack>,
    timings: Vec<crate::pes::TrackTiming>,
    /// Index of the primary (first) video track, if any — the track whose
    /// `FieldOrder` is set from the first coded picture's measured coding.
    video_track: Option<usize>,
    /// `--log-level 3` opening-capture side-file path (if any).
    opening_capture_path: Option<std::path::PathBuf>,
    /// Frames received before activation, replayed in order once built. Each
    /// carries an optional MVC dependent-view `BlockAdditional` (present only
    /// for a 3D base-view frame that was already paired before activation).
    buffered: Vec<(crate::pes::PesFrame, Option<Vec<u8>>)>,
    /// Running payload total of `buffered`, so the cap can bound bytes and not
    /// only frame count. Maintained on push; `buffered` is drained exactly once,
    /// at activation, after which neither field is consulted again.
    buffered_bytes: usize,
    /// How far before the first IDR the timeline origin (the earliest sample) sits.
    origin_lead_ns: i64,
    /// Frames dropped for lying before the Blu-ray clip IN.
    dropped_pre_origin: u64,
    /// Passed on to the muxer once it is built.
    flush: Option<crate::io::FlushProgress>,
}

// 64 kbit/s: less than any real gap of the clock takes in the file.
const MIN_TRACK_BYTES_PER_SEC: u64 = 8_000;

impl PendingMux {
    // Leave out a first run of sound that one missing or damaged timestamp put far ahead of all
    // else. Only when its track goes on with the others and the bytes between hold no real gap.
    fn drop_stray_run(&mut self, idr_pts: i64) {
        use super::codec::ns_to_ticks;
        let mut ends: Vec<(i64, usize)> = (self.buffered.iter())
            .map(|(f, _)| (ns_to_ticks(f.pts), f.track))
            .chain(std::iter::once((ns_to_ticks(idr_pts), usize::MAX)))
            .collect();
        ends.sort_unstable();
        ends.truncate(MAX_RUN + 1);
        let Some(n) = outlier_run(&ends) else {
            return;
        };
        let ((last, track), (next, _)) = (ends[n - 1], ends[n]);
        let sound = |t: &MkvTrack| t.track_type == ebml::TRACK_TYPE_AUDIO;
        if !self.tracks.get(track).is_some_and(sound) {
            return;
        }
        let is_stray = |f: &crate::pes::PesFrame| f.track == track && ns_to_ticks(f.pts) <= last;
        let Some(at) = self.buffered.iter().rposition(|(f, _)| is_stray(f)) else {
            return;
        };
        let on = (self.buffered[at + 1..].iter())
            .find(|(f, _)| f.track == track && ns_to_ticks(f.pts) > last);
        let (Some(stray), Some(on)) = (self.buffered[at].0.source, on.and_then(|(f, _)| f.source))
        else {
            return;
        };
        let gap_secs = ((next - last) / 90_000) as u64;
        if on.byte < stray.byte || on.byte - stray.byte >= gap_secs * MIN_TRACK_BYTES_PER_SEC {
            return;
        }
        let before = self.buffered.len();
        self.buffered.retain(|(f, _)| !is_stray(f));
        let frames = (before - self.buffered.len()) as u64;
        tracing::warn!(
            target: "mux",
            track,
            frames,
            "MKV: sound with a missing or damaged first timestamp was left out"
        );
        if let Some(f) = &self.flush {
            f.add_lost(frames);
        }
    }

    // Origin = earliest buffered frame of any selected track (and the IDR). Only for
    // Blu-ray, frames before the clip IN (`in_ns`) are outside the play item: they
    // are dropped (counted) and do not seed the origin.
    fn set_origin(&mut self, idr_pts: i64, in_ns: Option<i64>) {
        if in_ns.is_none() {
            self.drop_stray_run(idr_pts);
        }
        let origin = self
            .buffered
            .iter()
            .map(|(f, _)| f.pts)
            .filter(|&pts| in_ns.is_none_or(|i| pts >= i))
            .fold(idr_pts, i64::min);
        self.origin_lead_ns = idr_pts.saturating_sub(origin);
        let before = self.buffered.len();
        self.buffered.retain(|(f, _)| f.pts >= origin);
        self.dropped_pre_origin = (before - self.buffered.len()) as u64;
    }
}

/// Matroska container stream.
pub struct MkvStream {
    disc_title: DiscTitle,
    mode: Mode,
    /// Blu-ray 3D (MVC) merge state — present iff the title carries an MVC
    /// dependent (right-eye) view. Folds the dependent stream's frames into the
    /// base video track as per-frame `BlockAdditional`, paired by PTS, so the
    /// output is a single MVC track instead of two independent H.264 tracks.
    mvc: Option<MvcMerge>,
    /// `title.streams` index → muxer track index when a track is left out without an MVC fold
    /// (`None` = not written); `None` when every stream maps to its own index.
    remap: Option<Vec<Option<usize>>>,
    /// DVD MPEG-2 multichannel extension tracks Matroska cannot store (no registered codec or
    /// BlockAddIDType carries 13818-3 `ext_frame`s); reported once their packets arrive.
    excluded: super::ps::UnstoredExtensions,
    /// Per muxer track: a frame for it arrived to be written.
    arrived: Vec<bool>,
    /// `title.streams` indices of the tracks whose every frame was left out.
    emptied: Vec<usize>,
}

// Base frames held awaiting their PTS-matching dependent AU before the oldest flushes
// unpaired. SSIF pairing is normally 1-2 frames deep; this, with `MAX_PENDING_BYTES`,
// only bounds memory if pairing drifts.
const MVC_PAIR_WINDOW: usize = 32;

/// A base-view frame (track already remapped to the muxer's base track index)
/// awaiting — or already carrying — its dependent-view `BlockAdditional`.
struct PendingBase {
    frame: crate::pes::PesFrame,
    additional: Option<Vec<u8>>,
}

/// State for folding the MVC dependent (right-eye) view into the base track.
struct MvcMerge {
    /// `title.streams` index of the base (left-eye) video stream.
    base_stream_idx: usize,
    /// `title.streams` index of the dependent (right-eye) video stream.
    dep_stream_idx: usize,
    /// Muxer track index of the base view — where the dependent AU is attached
    /// as a `BlockAdditional` and where `mvc_params` (the `mvcC` mapping) lives.
    base_track_idx: usize,
    /// `title.streams` index → muxer track index. The dependent maps to `None`
    /// (it becomes a BlockAdditional, not a track); every other stream shifts
    /// down by one if it followed the dependent in stream order.
    stream_to_track: Vec<Option<usize>>,
    /// Base frames (decode order) awaiting their dependent or a window flush.
    pending_base: std::collections::VecDeque<PendingBase>,
    /// Dependent AU data keyed by PTS, waiting for the matching base.
    dep_by_pts: std::collections::HashMap<i64, Vec<u8>>,
    /// `(subset_sps, pps)` from the first dependent AU — builds the `mvcC`
    /// MVCDecoderConfigurationRecord for the base track's BlockAdditionMapping.
    captured_params: Option<(Vec<u8>, Vec<u8>)>,
    /// Count of dependent AUs dropped with no matching base (diagnostic).
    orphan_deps: u64,
    /// Dependent-view units received.
    deps_seen: u64,
    /// Base frames emitted with their dependent unit.
    paired: u64,
    /// Base frames emitted without one.
    unpaired: u64,
    /// Whether the written header maps the dependent view; `None` before it is written.
    mapped: Option<bool>,
}

impl MvcMerge {
    // Muxer track of a frame that is neither the base nor the dependent view
    // (`Some(None)` = unmapped, dropped); `None` when the frame needs `ingest`.
    fn passthrough_track(&self, track: usize) -> Option<Option<usize>> {
        if track == self.base_stream_idx || track == self.dep_stream_idx {
            return None;
        }
        Some(self.stream_to_track.get(track).copied().flatten())
    }

    fn dep_bytes(&self) -> usize {
        self.dep_by_pts.values().map(Vec::len).sum()
    }

    fn base_bytes(&self) -> usize {
        let unit =
            |pb: &PendingBase| pb.frame.data.len() + pb.additional.as_ref().map_or(0, Vec::len);
        self.pending_base.iter().map(unit).sum()
    }

    // Ingest one frame; returns `(frame, additional)` pairs ready for the muxer,
    // in emit order. Base frames buffer to pair with their dependent by PTS; the
    // dependent produces no frame of its own (folds into `BlockAdditional`).
    fn ingest(
        &mut self,
        mut frame: crate::pes::PesFrame,
    ) -> Vec<(crate::pes::PesFrame, Option<Vec<u8>>)> {
        let mut out = Vec::new();
        if frame.track == self.dep_stream_idx {
            self.deps_seen += 1;
            if self.captured_params.is_none() {
                self.captured_params = extract_mvc_params(&frame.data);
            }
            // Attach to a waiting base of the same PTS, else stash by PTS.
            if let Some(pb) = self
                .pending_base
                .iter_mut()
                .find(|pb| pb.frame.pts == frame.pts && pb.additional.is_none())
            {
                pb.additional = Some(frame.data);
            } else {
                // Bound the orphan map BEFORE inserting: drop a badly-drifted buffer
                // but keep THIS just-arrived dependent, whose base frame commonly
                // arrives next — clearing after insert would discard it too.
                if self.dep_by_pts.len() >= MVC_PAIR_WINDOW * 4
                    || self.dep_bytes().saturating_add(frame.data.len()) > MAX_PENDING_BYTES
                {
                    self.orphan_deps += self.dep_by_pts.len() as u64;
                    self.dep_by_pts.clear();
                }
                // A duplicate-PTS dependent (e.g. a stale repeat after a stream
                // discontinuity) displaces the prior one — count it as an orphan
                // rather than losing it silently.
                if self.dep_by_pts.insert(frame.pts, frame.data).is_some() {
                    self.orphan_deps += 1;
                }
            }
        } else {
            // The base view: `write_frame` sends every other track through `passthrough_track`.
            let additional = self.dep_by_pts.remove(&frame.pts);
            frame.track = self.base_track_idx;
            self.pending_base
                .push_back(PendingBase { frame, additional });
        }
        self.drain_ready(&mut out);
        out
    }

    /// Emit base frames from the FIFO front once each has its dependent attached,
    /// or flush the oldest unpaired base as a plain Block when the window is full.
    fn drain_ready(&mut self, out: &mut Vec<(crate::pes::PesFrame, Option<Vec<u8>>)>) {
        loop {
            let front_ready = self
                .pending_base
                .front()
                .map(|pb| pb.additional.is_some())
                .unwrap_or(false);
            let full = self.pending_base.len() > MVC_PAIR_WINDOW
                || (self.pending_base.len() > 1 && self.base_bytes() > MAX_PENDING_BYTES);
            if (front_ready || full)
                && let Some(pb) = self.pending_base.pop_front()
            {
                if pb.additional.is_some() {
                    self.paired += 1;
                } else {
                    self.unpaired += 1;
                }
                out.push((pb.frame, pb.additional));
                continue;
            }
            break;
        }
    }

    /// Flush every remaining buffered base frame (unpaired → plain Block) at EOF.
    fn flush(&mut self) -> Vec<(crate::pes::PesFrame, Option<Vec<u8>>)> {
        let mut out = Vec::new();
        for pb in self.pending_base.drain(..) {
            if pb.additional.is_some() {
                self.paired += 1;
            } else {
                self.unpaired += 1;
            }
            out.push((pb.frame, pb.additional));
        }
        self.orphan_deps += self.dep_by_pts.len() as u64;
        self.dep_by_pts.clear();
        out
    }
}

/// Hand a frame to the muxer, attaching the MVC dependent view as a
/// `BlockAdditional` when `additional` is `Some` (a 3D base frame), else a
/// plain block.
fn emit_to_muxer(
    m: &mut MkvMuxer<Box<dyn WriteSeek + Send>>,
    track: usize,
    frame: &crate::pes::PesFrame,
    additional: Option<&[u8]>,
) -> io::Result<()> {
    m.write_frame_at_with_padding(
        track,
        frame.pts,
        frame.keyframe,
        &frame.data,
        frame.duration_ns,
        additional,
        // Provenance: which clip this frame came from is a lookup, not a guess.
        frame.source.map(|s| s.byte),
        // This picture's measured coding: its scan type and what the seam plan may trim.
        frame.coding,
        frame.discard_padding_ns,
    )
}

// Scan a length-prefixed H.264 NAL stream for the first subset SPS (type 15)
// and PPS (type 8) that populate the `mvcC` record. `Some` only when both are
// found; `None` otherwise (serializer then emits no mvcC mapping and logs it).
fn extract_mvc_params(data: &[u8]) -> Option<(Vec<u8>, Vec<u8>)> {
    let mut subset_sps: Option<Vec<u8>> = None;
    let mut pps: Option<Vec<u8>> = None;
    let mut i = 0usize;
    while i + 4 <= data.len() {
        let len = u32::from_be_bytes([data[i], data[i + 1], data[i + 2], data[i + 3]]) as usize;
        i += 4;
        // A zero-length NAL (a stray length prefix) is skipped, not fatal — the
        // subset SPS / PPS may still follow. A length that runs past the buffer
        // end IS unrecoverable (the NAL can't be read), so stop there.
        if len == 0 {
            continue;
        }
        let Some(end) = i.checked_add(len).filter(|&e| e <= data.len()) else {
            break;
        };
        let nal = &data[i..end];
        i = end;
        match nal[0] & 0x1F {
            15 if subset_sps.is_none() => subset_sps = Some(nal.to_vec()),
            8 if pps.is_none() => pps = Some(nal.to_vec()),
            _ => {}
        }
        if subset_sps.is_some() && pps.is_some() {
            break;
        }
    }
    Some((subset_sps?, pps?))
}

// Normalize ISO 639-1 / 639-2/B / 639-2/T / BCP-47 tags to lowercase ISO 639-2/T
// so `"de"`, `"de-DE"`, `"ger"`, and `"deu"` all match identically. A code more specific
// than its general language (`"yue"`) stays itself.
fn canonical_audio_lang(raw: &str) -> String {
    let trimmed = raw
        .trim()
        .split(['-', '_'])
        .next()
        .unwrap_or("")
        .to_ascii_lowercase();
    if trimmed.is_empty() || trimmed == "und" {
        return String::new();
    }
    let iso = crate::labels::vocab::iso639_1_to_iso639_2(&trimmed).unwrap_or(&trimmed);
    if crate::labels::is_specific_language(iso) {
        return iso.to_string();
    }
    // The table label matching uses, so both agree on what is one language.
    crate::labels::iso639_b_to_t(iso).unwrap_or(iso).to_string()
}

impl MkvStream {
    /// Create for writing PES frames → MKV container. Codec privates come from
    /// `title.codec_privates` (populated by the input stream).
    ///
    /// `output_path` (when known) enables the `--log-level 3` opening-frame
    /// capture to `<output>.opening.bin`; `None` (e.g. an in-memory / stdio sink)
    /// silently skips the side-file capture — the per-track TrackEntry dump still
    /// fires either way.
    pub fn create(
        writer: Box<dyn WriteSeek + Send>,
        title: &DiscTitle,
        output_path: Option<&std::path::Path>,
    ) -> io::Result<Self> {
        Self::create_with_default_audio(writer, title, output_path, None)
    }

    /// Like [`Self::create`], with `FlagDefault=1` on the first primary audio track in
    /// `default_audio_language`. When absent or unmatched, the first audio track the source
    /// container flags as default has it; for a disc, the first primary track, unless that
    /// is a commentary, descriptive or other track beside the main programme: then the
    /// first normal primary track, if the title has one.
    pub(crate) fn create_with_default_audio(
        writer: Box<dyn WriteSeek + Send>,
        title: &DiscTitle,
        output_path: Option<&std::path::Path>,
        default_audio_language: Option<&str>,
    ) -> io::Result<Self> {
        // Blu-ray 3D (MVC): a dependent (right-eye) view is NOT its own track — it's
        // folded into the base track as per-frame BlockAdditional. Detect it here so
        // we skip building a track for it and set up the merge.
        let dep_stream_idx = title
            .streams
            .iter()
            .position(|s| matches!(s, crate::disc::Stream::Video(v) if v.is_mvc_dependent()));
        // Base is the first NON-dependent video; excluding the dependent means a
        // malformed title whose only video IS the dependent yields `None` (muxed
        // as an ordinary track) instead of `base == dep` and a panic on the skipped slot.
        let base_stream_idx = title
            .streams
            .iter()
            .position(|s| matches!(s, crate::disc::Stream::Video(v) if !v.is_mvc_dependent()));
        // The merge is only active when BOTH a dependent and a distinct base exist;
        // only then is the dependent's track skipped/folded.
        let mvc_active = dep_stream_idx.is_some() && base_stream_idx.is_some();
        let skip_stream_idx = if mvc_active { dep_stream_idx } else { None };

        let mut tracks = Vec::new();
        let mut track_primary_normal = Vec::new();
        let mut has_default_video = false;
        let mut has_default_audio = false;
        // `title.streams` index → muxer track index (`None` = the dependent view,
        // which has no track). Streams after the dependent shift down by one.
        let mut stream_to_track: Vec<Option<usize>> = Vec::with_capacity(title.streams.len());
        let excluded = super::ps::UnstoredExtensions::new(title, "Matroska");
        let mut unmapped = false;
        let declared = |s: &Stream| {
            let pid = super::m2ts::stream_pid(s);
            title
                .selection_evidence
                .declared
                .iter()
                .find(|d| d.pid == pid)
        };
        for (idx, s) in title.streams.iter().enumerate() {
            if Some(idx) == skip_stream_idx {
                stream_to_track.push(None);
                continue;
            }
            if excluded.contains(idx) {
                stream_to_track.push(None);
                continue;
            }
            // No Matroska CodecID: left out (fit_report plans it out), never mislabelled.
            let Some(mut track) = MkvTrack::from_stream(s) else {
                tracing::warn!(target: "mux", stream = idx, "codec has no Matroska mapping; left out");
                unmapped = true;
                stream_to_track.push(None);
                continue;
            };
            if let Some(d) = declared(s) {
                apply_declared(&mut track, s, d);
            }
            // Only first video and first audio are default
            if track.is_default {
                match track.track_type {
                    ebml::TRACK_TYPE_VIDEO if !has_default_video => has_default_video = true,
                    ebml::TRACK_TYPE_AUDIO if !has_default_audio => has_default_audio = true,
                    _ => track.is_default = false,
                }
            }
            if let Some(cp) = title.codec_privates.get(idx).and_then(|c| c.as_ref()) {
                track.codec_private = Some(cp.clone());
            }
            if let Stream::Video(v) = s
                && let Some(cp) = title.codec_privates.get(idx).and_then(|c| c.as_deref())
            {
                apply_coded_size(&mut track, title, s, v, cp);
            }
            if matches!(s, crate::disc::Stream::Audio(a) if a.codec == Codec::Lpcm) {
                let cp = title.codec_privates.get(idx).and_then(|c| c.as_deref());
                track.bit_depth = super::codec::lpcm::output_depth(cp);
            }
            let is_primary_normal = matches!(
                s,
                crate::disc::Stream::Audio(a)
                    if !a.secondary && a.purpose == crate::disc::LabelPurpose::Normal
            );
            stream_to_track.push(Some(tracks.len()));
            tracks.push(track);
            track_primary_normal.push(is_primary_normal);
        }

        // Prefer a normal main audio track over commentary/descriptive when choosing the
        // default audio track, and apply any caller-requested language override on top.
        let mut chosen_audio = default_audio_language
            .map(canonical_audio_lang)
            .filter(|s| !s.is_empty())
            .and_then(|pref| {
                let first = |matches: &dyn Fn(&str) -> bool| {
                    tracks.iter().enumerate().position(|(i, t)| {
                        t.track_type == ebml::TRACK_TYPE_AUDIO
                            && track_primary_normal[i]
                            && matches(&canonical_audio_lang(&t.language))
                    })
                };
                // The code asked for wins; else its general language, or a member of it.
                first(&|lang| lang == pref)
                    .or_else(|| first(&|lang| crate::labels::same_language(lang, &pref)))
            })
            // Else the first audio track the source container itself flags as default.
            .or_else(|| {
                title
                    .streams
                    .iter()
                    .zip(&stream_to_track)
                    .find_map(|(s, t)| {
                        let flagged =
                            matches!(s, Stream::Audio(_)) && declared(s).is_some_and(|d| d.default);
                        t.filter(|_| flagged)
                    })
            });
        if chosen_audio.is_none()
            && let Some(cur) = tracks
                .iter()
                .position(|t| t.track_type == ebml::TRACK_TYPE_AUDIO && t.is_default)
            && !track_primary_normal[cur]
        {
            chosen_audio = tracks.iter().enumerate().position(|(i, t)| {
                t.track_type == ebml::TRACK_TYPE_AUDIO && track_primary_normal[i]
            });
        }
        if let Some(chosen) = chosen_audio {
            for (i, t) in tracks.iter_mut().enumerate() {
                if t.track_type == ebml::TRACK_TYPE_AUDIO {
                    t.is_default = i == chosen;
                }
            }
        }

        // The MVC merge needs a dependent, a distinct base and a built base track (an unmapped
        // base yields no merge). An unmapped stream forces the remap even under MVC.
        let remap =
            (unmapped || (!mvc_active && !excluded.is_empty())).then(|| stream_to_track.clone());
        let mvc = match (mvc_active, dep_stream_idx, base_stream_idx) {
            (true, Some(dep_stream_idx), Some(base_stream_idx)) => stream_to_track
                .get(base_stream_idx)
                .copied()
                .flatten()
                .map(|base_track_idx| MvcMerge {
                    base_stream_idx,
                    dep_stream_idx,
                    base_track_idx,
                    stream_to_track,
                    pending_base: std::collections::VecDeque::new(),
                    dep_by_pts: std::collections::HashMap::new(),
                    captured_params: None,
                    orphan_deps: 0,
                    deps_seen: 0,
                    paired: 0,
                    unpaired: 0,
                    mapped: None,
                }),
            _ => None,
        };

        // Defer muxer construction until the first coded picture arrives, so the
        // primary video track's FieldOrder is set from the parser's MEASURED value
        // before the header is written — never a guess.
        let video_track = tracks
            .iter()
            .position(|t| t.track_type == ebml::TRACK_TYPE_VIDEO);

        Ok(Self {
            disc_title: title.clone(),
            mvc,
            remap,
            excluded,
            arrived: vec![false; title.streams.len()],
            emptied: Vec::new(),
            mode: Mode::Write(WriteMode::Pending(Box::new(PendingMux {
                timings: vec![crate::pes::TrackTiming::default(); tracks.len()],
                writer,
                tracks,
                video_track,
                opening_capture_path: output_path.map(|p| p.to_path_buf()),
                buffered: Vec::new(),
                buffered_bytes: 0,
                origin_lead_ns: 0,
                dropped_pre_origin: 0,
                flush: None,
            }))),
        })
    }

    // The run's counters, for the losses the muxer reports at finish.
    pub(crate) fn set_flush(&mut self, flush: crate::io::FlushProgress) {
        if let Mode::Write(WriteMode::Pending(p)) = &mut self.mode {
            p.flush = Some(flush);
        }
    }

    // Build the muxer from the pending state, setting the primary video track's
    // `FieldOrder` from the MEASURED `coding` of the first coded picture, then
    // write the header and replay buffered frames. No-op if not pending.
    fn activate(
        &mut self,
        coding: Option<crate::mux::codec::PictureInfo>,
        video_picture_seen: bool,
    ) -> io::Result<()> {
        let result = self.build_muxer(coding, video_picture_seen);
        if result.is_err() {
            self.mode = Mode::Write(WriteMode::Failed);
        }
        result
    }

    fn build_muxer(
        &mut self,
        coding: Option<crate::mux::codec::PictureInfo>,
        video_picture_seen: bool,
    ) -> io::Result<()> {
        let mut pending = match std::mem::replace(&mut self.mode, Mode::Write(WriteMode::Building))
        {
            Mode::Write(WriteMode::Pending(p)) => p,
            // Not pending (already active / read): restore and bail.
            other => {
                self.mode = other;
                return Ok(());
            }
        };
        if let Some(vt) = pending.video_track {
            apply_coding_to_track(&mut pending.tracks[vt], coding, video_picture_seen);
        }
        // Blu-ray 3D: set base track's `mvc_params` from the dependent view's captured
        // subset-SPS/PPS BEFORE the header is written (so TrackEntry carries `mvcC`);
        // captured from the first dependent AU, which arrives right after the base AU.
        if let Some(mvc) = &self.mvc {
            if let Some(params) = &mvc.captured_params {
                if let Some(t) = pending.tracks.get_mut(mvc.base_track_idx) {
                    t.mvc_params = Some(params.clone());
                }
            } else {
                tracing::warn!(
                    target: "mux",
                    "MVC: no dependent-view subset-SPS/PPS captured before activation; \
                     the base track will carry no mvcC mapping (3D not signalled)."
                );
            }
        }
        // --log-level 3: dump the FINAL TrackEntry metadata (field order set).
        for (i, track) in pending.tracks.iter().enumerate() {
            crate::diag::dump_mkv_track((i + 1) as u64, track);
        }
        let mut muxer = MkvMuxer::new_with_timing(
            pending.writer,
            &pending.tracks,
            &pending.timings,
            Some(&self.disc_title.playlist),
            self.disc_title.duration_secs,
            &self.disc_title.chapters,
        )?;
        if let Some(mvc) = self.mvc.as_mut() {
            mvc.mapped = Some(muxer.has_mvc_mapping(mvc.base_track_idx));
        }
        // Seam correction from the playlist's marks where the title has them.
        muxer.set_clips(&self.disc_title.clips);
        if let Some(flush) = pending.flush.take() {
            muxer.set_flush(flush);
        }
        muxer.set_origin_lead_ns(pending.origin_lead_ns, pending.dropped_pre_origin);
        if let Some(path) = &pending.opening_capture_path {
            muxer.set_opening_capture(crate::diag::OpeningCapture::new(path, pending.tracks.len()));
        }
        for (f, additional) in pending.buffered.drain(..) {
            let replayed = emit_to_muxer(&mut muxer, f.track, &f, additional.as_deref());
            // A track-range reject writes nothing and is not fatal (see
            // `fail_on_write_error`): drop that buffered frame, keep the file.
            match replayed {
                Err(e) if crate::error::error_code(&e) == Some(crate::error::E_MUX_TRACK_RANGE) => {
                    tracing::warn!(
                        target: "mux",
                        track = f.track,
                        "buffered frame for a track outside the muxer dropped"
                    );
                }
                other => other?,
            }
        }
        self.mode = Mode::Write(WriteMode::Active(Box::new(muxer)));
        Ok(())
    }

    // Name the sound and video tracks of `empty` (muxer tracks without a block) whose frames
    // came and were all left out. One that never had a frame is only a declaration.
    fn note_emptied(&mut self, empty: &[usize]) {
        let map = (self.mvc.as_ref().map(|m| &m.stream_to_track)).or(self.remap.as_ref());
        for (i, s) in self.disc_title.streams.iter().enumerate() {
            let track = match map {
                Some(m) => m.get(i).copied().flatten(),
                None => Some(i),
            };
            let Some(track) = track.filter(|t| empty.contains(t)) else {
                continue;
            };
            if matches!(s, Stream::Subtitle(_)) {
                continue;
            }
            if self.arrived.get(track) == Some(&true) {
                tracing::warn!(
                    target: "mux",
                    stream = i,
                    "mkv: every frame of this track was left out (outside the clip marks, or \
                     before the first keyframe); the track is empty"
                );
                self.emptied.push(i);
            } else {
                tracing::info!(target: "mux", stream = i, "mkv: no frame came for this track; it is empty");
            }
        }
    }

    // `PesSink::write` / `write_owned`: an owned frame is moved through the MVC merge and
    // the pre-activation buffer; a borrowed one is cloned only where it must be kept.
    fn write_frame(&mut self, frame: Cow<'_, crate::pes::PesFrame>) -> io::Result<()> {
        if matches!(self.mode, Mode::Read(_)) {
            return Err(crate::error::Error::StreamReadOnly.into());
        }
        if self.excluded.drop_frame(frame.track) {
            return Ok(());
        }
        // Non-3D fast path: emit the frame directly, no clone, no buffering.
        let Some(mvc) = self.mvc.as_mut() else {
            return match self.remap.as_ref().map(|r| r.get(frame.track).copied()) {
                // Left out at create (already warned): nothing to write.
                Some(Some(None)) => Ok(()),
                Some(Some(Some(t))) => self.emit(t, frame, None),
                _ => self.emit(frame.track, frame, None),
            };
        };
        // 3D, but not a base/dependent video frame: remap and emit without a clone.
        if let Some(mapped) = mvc.passthrough_track(frame.track) {
            return match mapped {
                Some(t) => self.emit(t, frame, None),
                None => Ok(()),
            };
        }
        // Blu-ray 3D: fold the dependent view into the base as BlockAdditional (paired
        // by PTS) and yield 0+ owned frames, so the `self.mvc` borrow ends before `emit`.
        let emits = mvc.ingest(frame.into_owned());
        for (f, additional) in emits {
            self.emit(f.track, Cow::Owned(f), additional.map(Cow::Owned))?;
        }
        Ok(())
    }

    // A frame write that failed mid-cluster leaves the file torn: later writes and
    // finish() must error. A track-range reject writes nothing, so it is not fatal.
    fn fail_on_write_error(&mut self, r: io::Result<()>) -> io::Result<()> {
        if let Err(e) = &r
            && crate::error::error_code(e) != Some(crate::error::E_MUX_TRACK_RANGE)
        {
            self.mode = Mode::Write(WriteMode::Failed);
        }
        r
    }

    // Emit one frame on muxer track `track` (overrides `frame.track`) with an optional MVC
    // `BlockAdditional`: the first video frame builds the muxer (its coding sets FieldOrder);
    // earlier frames buffer, an owned frame moved in rather than cloned.
    fn emit(
        &mut self,
        track: usize,
        frame: Cow<'_, crate::pes::PesFrame>,
        additional: Option<Cow<'_, [u8]>>,
    ) -> io::Result<()> {
        if let Some(arrived) = self.arrived.get_mut(track) {
            *arrived = true;
        }
        match &mut self.mode {
            Mode::Read(_) => return Err(crate::error::Error::StreamReadOnly.into()),
            Mode::Write(WriteMode::Active(m)) => {
                let r = emit_to_muxer(m, track, &frame, additional.as_deref());
                return self.fail_on_write_error(r);
            }
            Mode::Write(WriteMode::Building | WriteMode::Failed) => return Err(muxer_unusable()),
            Mode::Write(WriteMode::Pending(_)) => {}
        }
        // Pending: the first video frame (or the safety cap) triggers muxer
        // construction; that frame's coding sets the field order. Other frames
        // buffer until then.
        let (activate_now, use_coding) = match &self.mode {
            Mode::Write(WriteMode::Pending(p)) => {
                let is_video = match p.video_track {
                    Some(vt) => track == vt,
                    // No video track: nothing to wait for — build on frame one.
                    None => true,
                };
                let capped =
                    p.buffered.len() >= MAX_PENDING_FRAMES || p.buffered_bytes >= MAX_PENDING_BYTES;
                (is_video || capped, is_video)
            }
            _ => unreachable!("guarded above"),
        };
        if activate_now {
            if !use_coding {
                tracing::warn!(
                    target: "mux",
                    "no video frame among the first buffered frames; the MKV header is written \
                     without what the video would have measured"
                );
            }
            // The first video keyframe must open a cluster BEFORE replaying
            // audio already buffered while its parser assembled the opening GOP.
            // Replaying the audio first made the muxer drop that entire prefix.
            if use_coding && frame.keyframe {
                // Only marks on the PES clock place the origin (see `TimelineContinuity::with_clips`).
                let in_ns = (self.disc_title.clips.first())
                    .filter(|c| c.marks_on_pes_clock)
                    .map(|c| super::timeline::mpls_ticks_to_ns(c.in_time));
                let coding = frame.coding;
                if let Mode::Write(WriteMode::Pending(p)) = &mut self.mode {
                    p.set_origin(frame.pts, in_ns);
                    let mut f = frame.into_owned();
                    f.track = track;
                    p.buffered.insert(0, (f, additional.map(Cow::into_owned)));
                }
                return self.activate(coding, true);
            }
            // Pass the trigger frame's coding only when it IS the video frame; a
            // cap-triggered build never saw the video frame, so nothing measured
            // is passed (apply_coding_to_track then logs + leaves UNDETERMINED).
            self.activate(if use_coding { frame.coding } else { None }, use_coding)?;
            if let Mode::Write(WriteMode::Active(m)) = &mut self.mode {
                let r = emit_to_muxer(m, track, &frame, additional.as_deref());
                return self.fail_on_write_error(r);
            }
            Ok(())
        } else {
            if let Mode::Write(WriteMode::Pending(p)) = &mut self.mode {
                let add = additional.map(Cow::into_owned);
                p.buffered_bytes = p
                    .buffered_bytes
                    .saturating_add(frame.data.len() + add.as_ref().map_or(0, |a| a.len()));
                let mut f = frame.into_owned();
                f.track = track;
                p.buffered.push((f, add));
            }
            Ok(())
        }
    }

    /// Open an MKV file for reading → PES frames.
    pub fn open(mut reader: impl Read + Send + 'static) -> io::Result<Self> {
        let MkvHeader {
            title: disc_title,
            codec_privates,
            ts_scale_ns,
            tracks,
            probe,
            pos,
            declared_end,
            segment_end,
            cluster_end,
        } = parse_mkv_header(&mut reader, true).map_err(cut_short)?;
        let vfw_pts = vfw_pts_for(&disc_title, &codec_privates, &tracks, &probe);
        let mut stream = Self {
            disc_title,
            mvc: None,
            remap: None,
            excluded: Default::default(),
            arrived: Vec::new(),
            emptied: Vec::new(),
            mode: Mode::Read(Box::new(ReadState {
                reader: Counted {
                    inner: Box::new(reader) as Box<dyn Read + Send>,
                    pos,
                    ended: false,
                },
                declared_end,
                // A Segment size too small to hold the header is ignored.
                segment_end: segment_end.filter(|&e| pos <= e),
                cluster_end,
                past_segment: false,
                skipped_past_end: false,
                element: None,
                delivered: false,
                cluster_ts_ticks: None,
                timed: false,
                untimed: Vec::new(),
                untimed_load: (0, 0),
                ts_scale_ns,
                codec_privates,
                tracks,
                pending: std::collections::VecDeque::new(),
                lost_units: 0,
                lost_unit_bytes: 0,
                warned: WarnedOnce::default(),
                parsed: false,
                damaged: false,
                recheck: false,
                refused_left: MAX_REFUSED_INFLATE,
                held_fault: None,
                vfw_pts,
            })),
        };
        stream.resolve_pcm_depths()?;
        stream.resolve_dts_variants()?;
        Ok(stream)
    }

    // `A_DTS` does not say which DTS it is: take it from each such track's first frame.
    fn resolve_dts_variants(&mut self) -> io::Result<()> {
        if !matches!(self.mode, Mode::Read(_)) {
            return Ok(());
        }
        let mut open: Vec<bool> = (self.disc_title.streams.iter())
            .map(|s| matches!(s, crate::disc::Stream::Audio(a) if a.codec == Codec::Dts))
            .collect();
        let mut buffered: Vec<crate::pes::PesFrame> = Vec::new();
        let mut bytes = 0usize;
        while open.contains(&true) && bytes < DTS_PROBE_BYTES && buffered.len() < PROBE_MAX_FRAMES {
            let Some(f) = self.read_ahead()? else { break };
            bytes = bytes.saturating_add(f.data.len());
            if !f.data.is_empty()
                && let Some(slot) = open.get_mut(f.track)
                && std::mem::replace(slot, false)
                && let Some(codec) = super::mp4::dts_hd_codec(&f.data)
                && let Some(crate::disc::Stream::Audio(a)) =
                    self.disc_title.streams.get_mut(f.track)
            {
                a.codec = codec;
            }
            buffered.push(f);
        }
        if let Mode::Read(rs) = &mut self.mode {
            for f in buffered.into_iter().rev() {
                rs.pending.push_front(f);
            }
        }
        Ok(())
    }

    // Decide the depth of each PCM track without BitDepth from its first blocks. Read-ahead
    // stops at PCM_PROBE_BYTES, PROBE_MAX_FRAMES in all, or PCM_PROBE_FRAMES of the track.
    fn resolve_pcm_depths(&mut self) -> io::Result<()> {
        let mut buffered: Vec<crate::pes::PesFrame> = Vec::new();
        // Indices into `buffered` per track, so a probe step never rescans every frame.
        let mut by_track: Vec<Vec<usize>> = Vec::new();
        // Track of the last frame read; `None` = consider every track.
        let mut focus: Option<usize> = None;
        let mut bytes = 0usize;
        loop {
            let (open, lace) = match &self.mode {
                Mode::Read(rs) => (
                    rs.tracks.pcm_infer.iter().any(Option::is_some),
                    rs.pending.iter().map(|f| f.data.len()).sum::<usize>(),
                ),
                Mode::Write(_) => (false, 0),
            };
            if !open {
                break;
            }
            let end = if bytes.saturating_add(lace) >= PCM_PROBE_BYTES
                || buffered.len() >= PROBE_MAX_FRAMES
            {
                ProbeEnd::Capped
            } else {
                ProbeEnd::Reading
            };
            let only = focus.filter(|_| end == ProbeEnd::Reading);
            let decided = self.try_infer_pcm(&buffered, &by_track, end, only);
            if !decided.is_empty() {
                self.apply_pcm_decisions(&decided, &mut buffered);
                continue;
            }
            match self.read_ahead()? {
                Some(f) => {
                    bytes = bytes.saturating_add(f.data.len());
                    if by_track.len() <= f.track {
                        by_track.resize_with(f.track + 1, Vec::new);
                    }
                    by_track[f.track].push(buffered.len());
                    focus = Some(f.track);
                    buffered.push(f);
                }
                None => {
                    let decided = self.try_infer_pcm(&buffered, &by_track, ProbeEnd::Eof, None);
                    self.apply_pcm_decisions(&decided, &mut buffered);
                }
            }
        }
        if let Mode::Read(rs) = &mut self.mode {
            for f in buffered.into_iter().rev() {
                rs.pending.push_front(f);
            }
        }
        Ok(())
    }

    // `(track, Some(depth) | None=undecidable)` for tracks decidable from `frames` (only
    // track `only` when set). Past the budget, an ambiguous span takes the common 16-bit default.
    fn try_infer_pcm(
        &self,
        frames: &[crate::pes::PesFrame],
        by_track: &[Vec<usize>],
        end: ProbeEnd,
        only: Option<usize>,
    ) -> Vec<(usize, Option<u64>)> {
        let Mode::Read(rs) = &self.mode else {
            return Vec::new();
        };
        let mut out = Vec::new();
        for (idx, info) in rs.tracks.pcm_infer.iter().enumerate() {
            let Some(info) = info else { continue };
            if only.is_some_and(|t| t != idx) {
                continue;
            }
            let mine: Vec<_> = by_track
                .get(idx)
                .map_or(&[][..], Vec::as_slice)
                .iter()
                .filter_map(|&i| frames.get(i))
                .collect();
            let depth = match pcm_depth_fit(&mine, *info, rs.ts_scale_ns) {
                PcmFit::One(w) => Some(w * 8),
                PcmFit::Both | PcmFit::Unmeasured | PcmFit::Neither
                    if end == ProbeEnd::Reading && mine.len() < PCM_PROBE_FRAMES =>
                {
                    continue;
                }
                PcmFit::Unmeasured | PcmFit::Neither => None,
                PcmFit::Both => {
                    tracing::warn!(
                        target: "mux",
                        code = crate::error::E_MKV_SOURCE_INVALID,
                        track = idx,
                        "mkv read-back: PCM depth ambiguous, assuming 16-bit"
                    );
                    Some(16)
                }
            };
            out.push((idx, depth));
        }
        out
    }

    // Record inferred depths, convert already-read frames, or demote the track.
    fn apply_pcm_decisions(
        &mut self,
        decided: &[(usize, Option<u64>)],
        buffered: &mut [crate::pes::PesFrame],
    ) {
        let Mode::Read(rs) = &mut self.mode else {
            return;
        };
        for &(idx, depth) in decided {
            let Some(Some(info)) = rs.tracks.pcm_infer.get_mut(idx).map(Option::take) else {
                continue;
            };
            match depth.map(|d| PcmIn::for_track(info.le, d)) {
                Some(Ok(layout)) => {
                    if let Some(slot) = rs.tracks.pcm.get_mut(idx) {
                        *slot = layout;
                    }
                    if let Some(layout) = layout {
                        let pending = rs.pending.iter_mut();
                        for f in buffered
                            .iter_mut()
                            .chain(pending)
                            .filter(|f| f.track == idx)
                        {
                            f.data = layout.to_be24(&f.data);
                        }
                    }
                }
                _ => {
                    tracing::warn!(
                        target: "mux",
                        code = crate::error::E_MKV_SOURCE_INVALID,
                        track = idx,
                        "mkv read-back: PCM track has no BitDepth and none can be inferred"
                    );
                    if let Some(crate::disc::Stream::Audio(a)) =
                        self.disc_title.streams.get_mut(idx)
                    {
                        a.codec = Codec::Unknown(0);
                    }
                }
            }
        }
    }
}

// Set a video track's `FieldOrder` from the MEASURED coding of the first coded picture — the
// parser's value, never a guess.
fn apply_coding_to_track(
    track: &mut MkvTrack,
    coding: Option<crate::mux::codec::PictureInfo>,
    video_picture_seen: bool,
) {
    // HDR10 static metadata measured from the bitstream (HEVC SEI), applied for any
    // track type once the mastering-display SEI was seen. `None` (SDR/no-SEI) leaves
    // the track's `hdr10` untouched -> omitted.
    if let Some(h) = coding.and_then(|c| c.hdr10()) {
        track.hdr10 = Some(h);
    }
    if !track.interlaced {
        return;
    }
    use crate::mux::codec::FieldOrder;
    match coding.and_then(|c| c.field_order()) {
        Some(FieldOrder::Tff) => track.field_order = ebml::FIELD_ORDER_TFF,
        Some(FieldOrder::Bff) => track.field_order = ebml::FIELD_ORDER_BFF,
        // Measured progressive: no field order (UNDETERMINED, not a guess), and
        // the track is not interlaced — the DECLARED 480i/576i from the IFO is
        // superseded by the coded picture, exactly as TFF/BFF override it above.
        Some(FieldOrder::Progressive) => {
            track.field_order = ebml::FIELD_ORDER_UNDETERMINED;
            tracing::debug!(
                target: "mux",
                "video track declared interlaced by the source scan but the first \
                 coded picture measures PROGRESSIVE; writing FlagInterlaced=progressive"
            );
            track.interlaced = false;
        }
        // Not measured, but declared by the source container: that stands.
        None if track.field_order != ebml::FIELD_ORDER_UNDETERMINED => {}
        None if video_picture_seen => {
            tracing::warn!(
                target: "mux",
                "interlaced video track had a video picture but NO usable field order \
                 (coding_present={}); writing FieldOrder=UNDETERMINED — NOT a guess. \
                 Debug why the source/parser did not set top_field_first.",
                coding.is_some(),
            );
            track.field_order = ebml::FIELD_ORDER_UNDETERMINED;
        }
        None => {
            // No video picture was ever measured (empty title finalized with no
            // frames, or a cap-triggered build before the first video frame).
            // Coding is legitimately absent, not a parser defect — log quietly.
            tracing::debug!(
                target: "mux",
                "interlaced video track activated with no video picture \
                 (empty/buffered-only title); writing FieldOrder=UNDETERMINED.",
            );
            track.field_order = ebml::FIELD_ORDER_UNDETERMINED;
        }
    }
}

// A picture of `w`x`h` shown in the shape `an:ad`.
fn set_picture(track: &mut MkvTrack, (w, h): (u32, u32), (an, ad): (u32, u32)) {
    let dw = (u64::from(h) * u64::from(an) + u64::from(ad) / 2) / u64::from(ad);
    (track.pixel_width, track.pixel_height) = (w, h);
    (track.display_width, track.display_height) = (u32::try_from(dw).unwrap_or(w).max(1), h);
}

// The size and shape the codec data gives, where the source container declares no coded size.
fn apply_coded_size(
    track: &mut MkvTrack,
    title: &DiscTitle,
    s: &Stream,
    v: &VideoStream,
    codec_private: &[u8],
) {
    let pid = super::m2ts::stream_pid(s);
    let declared = &title.selection_evidence.declared;
    if declared
        .iter()
        .find(|d| d.pid == pid)
        .is_some_and(|d| d.pixels.is_some())
    {
        return;
    }
    let Some((size, shape)) = super::decode_ts::settled_picture(v, codec_private) else {
        return;
    };
    set_picture(track, size, shape);
}

// Carry on what the source container declares and the stream's own fields cannot hold: a
// video track's coded size and field order, an audio track's unusual rate and channel count.
fn apply_declared(track: &mut MkvTrack, s: &Stream, d: &DeclaredTrack) {
    if matches!(s, Stream::Audio(_)) {
        if track.sample_rate <= 0.0
            && let Some(hz) = d.sample_rate_hz
        {
            track.sample_rate = f64::from(hz);
        }
        if track.channels == 0
            && let Some(n) = d.channels
        {
            track.channels = n;
        }
        return;
    }
    let Stream::Video(v) = s else { return };
    if let (Some((w, h)), Some(bucket)) = (d.pixels, v.resolution.pixels()) {
        // No display aspect means the bucket's own shape (see `VideoMeta::display_aspect`).
        let (an, ad) = v
            .display_aspect
            .filter(|&(n, d)| n > 0 && d > 0)
            .unwrap_or(bucket);
        set_picture(track, (w, h), (an, ad));
    }
    if let Some(order) = d.field_order {
        track.field_order = order;
    }
}

impl MkvStream {
    // `read_parsed` for a read-ahead at open: a fault is held for `read`, a Stop is not.
    fn read_ahead(&mut self) -> io::Result<Option<crate::pes::PesFrame>> {
        match self.read_parsed() {
            Err(e) if !crate::error::is_halt(&e) => {
                tracing::warn!(
                    target: "mux",
                    error = %e,
                    "mkv read-back: a read at open failed; it is reported after the frames ahead \
                     of it"
                );
                if let Mode::Read(rs) = &mut self.mode {
                    rs.held_fault = Some(e);
                }
                Ok(None)
            }
            read => read,
        }
    }

    // One parsed frame. A source cut short inside an element ends here, counted.
    fn read_parsed(&mut self) -> io::Result<Option<crate::pes::PesFrame>> {
        if let Mode::Read(rs) = &mut self.mode
            && rs.pending.is_empty()
            && let Some(e) = rs.held_fault.take()
        {
            return Err(e);
        }
        let read = self.read_next();
        if let Mode::Read(rs) = &mut self.mode {
            // The end or a fault: no Timestamp comes for what still waits.
            if !matches!(read, Ok(Some(_))) && !read.as_ref().is_err_and(crate::error::is_halt) {
                rs.lose_untimed();
            }
            rs.parsed |= matches!(read, Ok(Some(_)));
            match &read {
                Ok(Some(f)) if !rs.delivered => {
                    let streams = &self.disc_title.streams;
                    let video = |s: &Stream| matches!(s, Stream::Video(v) if !v.secondary);
                    rs.delivered = !streams.iter().any(video)
                        || (f.keyframe && streams.get(f.track).is_some_and(video));
                }
                Err(e)
                    if is_truncation(e)
                        && rs.reader.ended
                        && rs.delivered
                        && rs.count_cut_element() =>
                {
                    return Ok(None);
                }
                _ => {}
            }
        }
        read.map_err(cut_short)
    }

    // The next frame of the input (PCM samples already converted where the layout is known).
    fn read_next(&mut self) -> io::Result<Option<crate::pes::PesFrame>> {
        let rs = match self.mode {
            Mode::Read(ref mut rs) => rs,
            Mode::Write(_) => return Err(crate::error::Error::StreamWriteOnly.into()),
        };

        // Frames still owed from the last LACED Block come out before any new
        // element is read, so a lace is never truncated by the next Block.
        if let Some(frame) = rs.pending.pop_front() {
            return Ok(Some(frame));
        }

        loop {
            if rs.past_segment {
                return Ok(None);
            }
            let header_start = rs.reader.pos;
            // At or past every end the file declares.
            let past_end =
                rs.segment_end.is_some() && rs.declared_end.is_some_and(|e| header_start >= e);
            let (id, size, _) = match ebml::read_element_header(&mut rs.reader) {
                Ok(h) => h,
                // Bytes after the Segment that are no element: the title is complete.
                Err(e) if past_end && is_truncation(&e) => {
                    // A clean end of input has read nothing.
                    if rs.reader.pos != header_start || rs.skipped_past_end {
                        rs.end_at_segment();
                    }
                    return Ok(None);
                }
                // Only a genuine premature/clean EOF ends the stream; any other error
                // must propagate, or a mid-mux I/O failure (disc/sector/network)
                // would silently truncate the output with no error signal.
                Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => {
                    rs.damaged |= rs.count_truncation(header_start);
                    return Ok(None);
                }
                Err(e) => return Err(e),
            };
            if past_end {
                if id == ebml::CLUSTER
                    || (is_segment_or_cluster_child(id) && !matches!(id, ebml::VOID | ebml::CRC_32))
                {
                    // More of the title: the Segment's size was too small.
                    rs.segment_end = None;
                    rs.skipped_past_end = false;
                } else {
                    // More of the title may follow an element this reader does not know.
                    let skipped = if size == u64::MAX {
                        Err(crate::error::Error::MkvSourceInvalid.into())
                    } else {
                        skip_bytes(&mut rs.reader, size)
                    };
                    match skipped {
                        Ok(()) => {
                            rs.skipped_past_end |= !matches!(id, ebml::VOID | ebml::CRC_32);
                            continue;
                        }
                        Err(e) if is_truncation(&e) => {
                            rs.end_at_segment();
                            return Ok(None);
                        }
                        Err(e) => return Err(e),
                    }
                }
            }

            let body = rs.reader.pos;
            rs.element = (id != ebml::CLUSTER && size != u64::MAX).then(|| Element {
                start: header_start,
                body,
                end: body.saturating_add(size),
                known: is_segment_or_cluster_child(id),
            });

            // After a damaged block the reader may stand inside its payload: only an element
            // that belongs here and fits its parent proves it does not.
            let fits = (id == ebml::CLUSTER || is_segment_or_cluster_child(id))
                && rs.element.is_none_or(|el| !rs.overruns_parent(&el));
            if rs.recheck && !fits {
                return Err(crate::error::Error::MkvSourceInvalid.into());
            }

            match id {
                ebml::CLUSTER => {
                    rs.recheck = false;
                    rs.lose_untimed();
                    rs.cluster_ts_ticks = None;
                    rs.cluster_end = (size != u64::MAX).then(|| rs.reader.pos.saturating_add(size));
                    rs.declared_end = rs.declared_end.max(rs.cluster_end);
                    continue;
                }
                ebml::CLUSTER_TIMESTAMP => {
                    let raw = read_uint_bounded(&mut rs.reader, size)?;
                    // Untrusted u64: a value above i64::MAX would cast to a large
                    // negative i64 and poison every block PTS in the cluster; reject
                    // it, mirroring the EBML-size guard in parse_mkv_header.
                    if raw > i64::MAX as u64 {
                        return Err(crate::error::Error::MkvSourceInvalid.into());
                    }
                    let ticks = raw as i64;
                    (rs.cluster_ts_ticks, rs.timed) = (Some(ticks), true);
                    let base = ticks.saturating_mul(rs.ts_scale_ns);
                    rs.untimed_load = (0, 0);
                    for (_, frames) in std::mem::take(&mut rs.untimed) {
                        rs.pending.extend(frames.into_iter().map(|mut f| {
                            f.pts = f.pts.saturating_add(base);
                            f
                        }));
                    }
                    if let Some(frame) = rs.pending.pop_front() {
                        return Ok(Some(frame));
                    }
                    continue;
                }
                ebml::SIMPLE_BLOCK => {
                    let block =
                        ebml::read_binary_val(&mut rs.reader, checked_size(size, MAX_BLOCK_SIZE)?)?;
                    if rs.tracks.is_lost(&block) || block_is_malformed(&block) {
                        rs.count_unusable(size);
                        continue;
                    }
                    let parsed = parse_block_counted(
                        block,
                        rs.cluster_ts_ticks.unwrap_or(0),
                        rs.ts_scale_ns,
                        &rs.tracks,
                        None,
                        &mut rs.refused_left,
                        &mut rs.warned.laced,
                    );
                    if parsed.as_ref().is_err_and(is_bad_lace)
                        && rs.element.is_none_or(|el| !rs.overruns_parent(&el))
                    {
                        rs.count_unusable(size);
                        rs.damaged = true;
                        rs.recheck = true;
                        continue;
                    }
                    let (frames, lost) = parsed?;
                    rs.count_undecoded(&lost);
                    rs.deliver(size, frames);
                    if let Some(frame) = rs.pending.pop_front() {
                        return Ok(Some(frame));
                    }
                    continue;
                }
                ebml::BLOCK_GROUP => {
                    // MkvMuxer emits a BlockGroup (BLOCK + BLOCK_DURATION) for every
                    // frame with a duration (AC3 audio, PGS subtitles); descend and
                    // read both children so a round-trip doesn't silently drop them.
                    if size == u64::MAX {
                        return Err(crate::error::Error::MkvSourceInvalid.into());
                    }
                    // Read through a limit, so a bad child can never reach past the group.
                    let mut body = (&mut rs.reader).take(size);
                    let read = read_block_group(&mut body, size);
                    let left = body.limit();
                    let group = match read {
                        Ok(g) => g,
                        Err(e)
                            if size <= MAX_BLOCK_SIZE
                                && is_bad_data(&e)
                                && !rs.reader.ended
                                && rs.element.is_none_or(|el| !rs.overruns_parent(&el)) =>
                        {
                            skip_bytes(&mut rs.reader, left)?;
                            rs.count_unusable(size);
                            rs.damaged = true;
                            rs.recheck = true;
                            continue;
                        }
                        Err(e) => return Err(e),
                    };
                    let Group {
                        block,
                        duration_ticks,
                        has_reference,
                        discard_padding_ns,
                        additions,
                    } = group;
                    let Some(block) = block else {
                        // Block is mandatory (RFC 9559); count the unit as lost, never silent.
                        if first_time(&mut rs.warned.blockless) {
                            tracing::warn!(
                                target: "mux",
                                bytes = size,
                                "mkv read-back: dropping a BlockGroup with no Block; \
                                 counted in lost_bytes/errors."
                            );
                        }
                        rs.count_lost(size);
                        continue;
                    };
                    if rs.tracks.is_lost(&block) || block_is_malformed(&block) {
                        rs.count_unusable(size);
                        continue;
                    }
                    // Most outputs leave out a track of unknown codec, so what it loses is
                    // logged, not counted.
                    let stream = rs
                        .tracks
                        .index_of(block_vint(&block).0)
                        .and_then(|i| self.disc_title.streams.get(i));
                    let counted = stream.is_some_and(super::mkv::is_mappable);
                    // BLOCK_DURATION is TimestampScale ticks, not ms — scale by
                    // ts_scale_ns (1_000_000 for our own 1ms scale, non-default
                    // in foreign MKVs), same scaling PTS uses.
                    let dur_ns =
                        duration_ticks.map(|ticks| ticks.saturating_mul(rs.ts_scale_ns as u64));
                    let parsed = parse_block_counted(
                        block,
                        rs.cluster_ts_ticks.unwrap_or(0),
                        rs.ts_scale_ns,
                        &rs.tracks,
                        dur_ns,
                        &mut rs.refused_left,
                        &mut rs.warned.laced,
                    );
                    if parsed.as_ref().is_err_and(is_bad_lace)
                        && rs.element.is_none_or(|el| !rs.overruns_parent(&el))
                    {
                        rs.count_unusable(size);
                        rs.damaged = true;
                        rs.recheck = true;
                        continue;
                    }
                    let (frames, lost) = parsed?;
                    if additions.0 > 0
                        && stream.is_some()
                        && !counted
                        && first_time(&mut rs.warned.unknown_additions)
                    {
                        tracing::warn!(
                            target: "mux",
                            bytes = additions.1,
                            "mkv read-back: BlockAdditions of a track with an unknown codec are \
                             not carried to any output; not counted as a loss"
                        );
                    }
                    if counted && additions.0 > 0 {
                        // Carries the MVC dependent-view AU for 3D titles; `PesFrame` has no
                        // side-payload field, so a 3D re-mux becomes 2D. Never silent: counted.
                        if first_time(&mut rs.warned.additions) {
                            tracing::warn!(
                                target: "mux",
                                bytes = additions.1,
                                "mkv read-back: dropping a BlockAdditions payload this \
                                 reader cannot carry (a Blu-ray 3D MVC dependent view is \
                                 the expected case); the output will be base-view only. \
                                 Counted in lost_bytes/errors."
                            );
                        }
                        rs.lost_units = rs.lost_units.saturating_add(additions.0);
                        rs.lost_unit_bytes = rs.lost_unit_bytes.saturating_add(additions.1);
                    }
                    rs.count_undecoded(&lost);
                    // Override the flag-bit guess from `parse_block_raw`
                    // (meaningful for SimpleBlock only) with the
                    // BlockGroup's authoritative signal.
                    let last = frames.len().saturating_sub(1);
                    let frames = frames.into_iter().enumerate().map(|(i, mut f)| {
                        if (discard_padding_ns > 0 && i == last)
                            || (discard_padding_ns < 0 && i == 0)
                        {
                            f.discard_padding_ns = discard_padding_ns;
                        }
                        f.keyframe = !has_reference;
                        f
                    });
                    rs.deliver(size, frames.collect());
                    if let Some(frame) = rs.pending.pop_front() {
                        return Ok(Some(frame));
                    }
                    continue;
                }
                _ => {
                    // An unknown-size element here would drain the whole stream
                    // (take(u64::MAX)) and silently drop all later frames;
                    // reject it like the rest of the parser.
                    if size == u64::MAX {
                        return Err(crate::error::Error::MkvSourceInvalid.into());
                    }
                    skip_bytes(&mut rs.reader, size)?;
                    // Legal to skip, so not counted; but a block with a damaged ID looks the same.
                    if !is_segment_or_cluster_child(id)
                        && id != SILENT_TRACKS
                        && first_time(&mut rs.warned.unknown_element)
                    {
                        tracing::warn!(
                            target: "mux",
                            id = format_args!("{id:#x}"),
                            bytes = size,
                            "mkv read-back: an element of unknown ID was skipped; if it was a \
                             damaged block, its frame is missing. Not counted as a loss"
                        );
                    }
                    continue;
                }
            }
        }
    }
}

impl MkvStream {
    /// The title being read or written (both directions open this type).
    pub fn info(&self) -> &crate::disc::DiscTitle {
        &self.disc_title
    }
}

impl MkvStream {
    fn vfw_pts(&mut self) -> Option<&mut super::vfw_pts::VfwPts> {
        match &mut self.mode {
            Mode::Read(rs) => rs.vfw_pts.as_mut(),
            Mode::Write(_) => None,
        }
    }
}

impl MkvStream {
    // The next frame, in PTS order where the source's blocks are not.
    fn read_ordered(&mut self) -> io::Result<Option<crate::pes::PesFrame>> {
        if self.vfw_pts().is_none() {
            return self.read_parsed();
        }
        // A VC-1 VfW track's blocks are decode-ordered: frames leave once their PTS is
        // rebuilt, every track in read order.
        loop {
            if let Some(frame) = self.vfw_pts().and_then(super::vfw_pts::VfwPts::pop) {
                return Ok(Some(frame));
            }
            let next = match self.read_parsed() {
                Ok(next) => next,
                // The frames read ahead of a fault go out first; a Stop ends at once.
                Err(e) if !crate::error::is_halt(&e) => {
                    let waiting = self.vfw_pts().and_then(|v| {
                        v.finish();
                        v.pop()
                    });
                    let Some(frame) = waiting else {
                        return Err(e);
                    };
                    if let Mode::Read(rs) = &mut self.mode {
                        rs.held_fault = Some(e);
                    }
                    return Ok(Some(frame));
                }
                Err(e) => return Err(e),
            };
            let Some(v) = self.vfw_pts() else {
                return Ok(next);
            };
            match next {
                Some(frame) => v.push(frame),
                None => {
                    v.finish();
                    return Ok(v.pop());
                }
            }
        }
    }
}

impl crate::pes::PesSource for MkvStream {
    fn read(&mut self) -> io::Result<Option<crate::pes::PesFrame>> {
        let read = self.read_ordered()?;
        // A damaged file that gave no frame must not pass for an empty title.
        if read.is_none()
            && let Mode::Read(rs) = &mut self.mode
            && !rs.parsed
            && std::mem::take(&mut rs.damaged)
        {
            return Err(crate::error::Error::MkvSourceInvalid.into());
        }
        Ok(read)
    }

    fn info(&self) -> &crate::disc::DiscTitle {
        &self.disc_title
    }

    fn track_timing(&self, track: usize) -> crate::pes::TrackTiming {
        match &self.mode {
            Mode::Read(rs) => rs.tracks.timings.get(track).copied().unwrap_or_default(),
            _ => Default::default(),
        }
    }

    fn codec_private(&self, track: usize) -> Option<Vec<u8>> {
        if let Mode::Read(ref rs) = self.mode {
            // `track` is a stream index but `codec_privates` is keyed by Matroska
            // TrackNumber (RFC 9559 §5.1.4.1.1 requires only non-zero) — translate
            // through the real map instead of assuming `track + 1`.
            let track_num = rs.tracks.num_of(track)?;
            rs.codec_privates
                .iter()
                .find(|(tn, _)| *tn == track_num)
                .map(|(_, data)| data.clone())
        } else {
            None
        }
    }

    fn headers_ready(&self) -> bool {
        true // MKV has all headers upfront in the EBML header
    }

    // Units dropped on read-back: `BlockAdditions` of a known codec (e.g. a 3D dependent view),
    // Block-less BlockGroups, malformed, undeclared, undecodable or untimed blocks, frames that do
    // not inflate, a missing end of file. `0` for the write side / sources with none.
    fn errors(&self) -> u64 {
        match self.mode {
            Mode::Read(ref rs) => rs.lost_units,
            _ => 0,
        }
    }

    // Cumulative bytes of the units counted by `errors()`; counts the whole
    // skipped subtree (payload + EBML framing), an upper bound on the payload.
    fn lost_bytes(&self) -> u64 {
        match self.mode {
            Mode::Read(ref rs) => rs.lost_unit_bytes,
            _ => 0,
        }
    }
}

impl crate::pes::PesSink for MkvStream {
    fn write(&mut self, frame: &crate::pes::PesFrame) -> io::Result<()> {
        self.write_frame(Cow::Borrowed(frame))
    }

    fn write_owned(&mut self, frame: crate::pes::PesFrame) -> io::Result<()> {
        self.write_frame(Cow::Owned(frame))
    }

    fn finish(&mut self) -> io::Result<()> {
        // Blu-ray 3D: flush any base frames still awaiting a dependent (emitted
        // unpaired as plain Blocks) before finalizing.
        if let Some(mvc) = self.mvc.as_mut() {
            let tail = mvc.flush();
            let orphans = mvc.orphan_deps;
            if orphans > 0 || (mvc.unpaired > 0 && mvc.deps_seen > 0) {
                tracing::warn!(
                    target: "mux",
                    orphans,
                    unpaired = mvc.unpaired,
                    paired = mvc.paired,
                    "3D: some access units of the two views did not pair; dependent-view units without a base frame are dropped, and base frames without one are 2D"
                );
            }
            for (f, additional) in tail {
                self.emit(f.track, Cow::Owned(f), additional.map(Cow::Owned))?;
            }
        }
        // A title that produced no frames (or only buffered ones) is still
        // finalized into a valid MKV: activate now with no measured coding.
        if matches!(self.mode, Mode::Write(WriteMode::Pending(_))) {
            // No video picture was ever measured for this title (it produced no
            // frames, or only buffered non-video ones): coding is legitimately
            // absent, not a parser defect — `video_picture_seen=false`.
            self.activate(None, false)?;
        }
        match std::mem::replace(&mut self.mode, Mode::Write(WriteMode::Building)) {
            Mode::Write(WriteMode::Active(m)) => match m.finish() {
                Ok(empty) => {
                    self.note_emptied(&empty);
                    Ok(())
                }
                Err(e) => {
                    self.mode = Mode::Write(WriteMode::Failed);
                    Err(e)
                }
            },
            Mode::Write(WriteMode::Failed) => {
                self.mode = Mode::Write(WriteMode::Failed);
                Err(muxer_unusable())
            }
            other => {
                self.mode = other;
                Ok(())
            }
        }
    }

    fn info(&self) -> &crate::disc::DiscTitle {
        &self.disc_title
    }

    fn undelivered_streams(&self) -> Vec<usize> {
        // Tracks Matroska has no mapping for, once their packets arrived; a 3D dependent view of
        // which nothing was written; and sound or video tracks whose every frame was left out.
        let mut out = self.excluded.seen();
        if let Some(m) = &self.mvc
            && m.deps_seen > 0
            && (m.mapped == Some(false) || m.paired == 0)
        {
            out.push(m.dep_stream_idx);
        }
        out.extend(&self.emptied);
        out.sort_unstable();
        out.dedup();
        out
    }

    fn set_track_timing(
        &mut self,
        track: usize,
        timing: crate::pes::TrackTiming,
    ) -> io::Result<()> {
        let p = match &mut self.mode {
            Mode::Write(WriteMode::Pending(p)) => p,
            Mode::Read(_) => return Err(crate::error::Error::StreamReadOnly.into()),
            // The TrackEntry is already written: the timing can no longer be encoded.
            Mode::Write(_) => return Err(crate::error::Error::StreamHeaderWritten.into()),
        };
        let range = || -> io::Error {
            crate::error::Error::MuxTrackRange {
                track,
                tracks: self.disc_title.streams.len(),
            }
            .into()
        };
        let map = self
            .mvc
            .as_ref()
            .map(|m| &m.stream_to_track)
            .or(self.remap.as_ref());
        let mapped = match map {
            Some(m) => match m.get(track) {
                // Folded into the base (MVC) or left out: nothing to set.
                Some(None) => return Ok(()),
                Some(Some(t)) => *t,
                None => return Err(range()),
            },
            None => track,
        };
        *p.timings.get_mut(mapped).ok_or_else(range)? = timing;
        Ok(())
    }

    fn set_codec_private(&mut self, track: usize, data: &[u8]) -> io::Result<bool> {
        // The caller's stream index; `track` becomes the muxer's below.
        let stream = track;
        let map = self
            .mvc
            .as_ref()
            .map(|m| &m.stream_to_track)
            .or(self.remap.as_ref());
        let track = match map {
            Some(m) => match m.get(track).copied().flatten() {
                Some(t) => t,
                None => return Ok(false),
            },
            None => track,
        };
        match &mut self.mode {
            Mode::Write(WriteMode::Pending(p)) => match p.tracks.get_mut(track) {
                Some(t) if t.codec_private.is_none() => {
                    t.codec_private = Some(data.to_vec());
                    if let Some(s @ Stream::Video(v)) = self.disc_title.streams.get(stream) {
                        apply_coded_size(t, &self.disc_title, s, v, data);
                    }
                    Ok(true)
                }
                _ => Ok(false),
            },
            Mode::Write(WriteMode::Active(m)) => {
                let r = m.set_codec_private(track, data);
                // The writer may be left inside the header: nothing more may be written.
                if r.is_err() {
                    self.mode = Mode::Write(WriteMode::Failed);
                }
                r
            }
            _ => Ok(false),
        }
    }
}

// ── MKV header parsing (read side) ────────────────────────────

// Reads the EBML header, then the Segment's Info + Tracks. With `want_chapters` it runs on to
// the first Cluster to find Chapters (best effort); without, it stops once Info + Tracks are read.
fn parse_mkv_header(r: &mut impl Read, want_chapters: bool) -> io::Result<MkvHeader> {
    let mut title = String::new();
    // EBML `DURATION` is a float expressed in TimestampScale ticks, not
    // milliseconds (Matroska spec). Converted to seconds as ticks * ts_scale_ns / 1e9.
    let mut duration_ticks: Option<f64> = None;
    let (mut muxing_app, mut writing_app, mut title_seen) = (None, None, false);
    let mut probe_tracks: Vec<MkvProbeTrack> = Vec::new();
    let mut ts_scale: u64 = 1_000_000;
    let mut streams: Vec<crate::disc::Stream> = Vec::new();
    let mut codec_privates: Vec<(u16, Vec<u8>)> = Vec::new();
    let mut codec_private_bytes = 0usize;
    let mut inflate_left = MAX_CODEC_PRIVATE_TOTAL;
    let mut tracks = TrackTable::default();
    let mut declared: Vec<DeclaredTrack> = Vec::new();
    let r = &mut Counted {
        inner: r,
        pos: 0,
        ended: false,
    };

    let (id, size, _) = ebml::read_element_header(r)?;
    if id != ebml::EBML {
        return Err(crate::error::Error::MkvSourceInvalid.into());
    }
    if size > i64::MAX as u64 {
        return Err(crate::error::Error::MkvSourceInvalid.into());
    }
    skip_bytes(r, size)?;

    let seg_size = segment_size(r)?;
    let segment_end = (seg_size != u64::MAX).then(|| r.pos.saturating_add(seg_size));
    let mut declared_end = segment_end;
    let mut cluster_end = None;

    let mut chapters: Vec<Chapter> = Vec::new();
    let (mut got_info, mut got_tracks) = (false, false);

    loop {
        if !want_chapters && got_info && got_tracks {
            break;
        }
        let before = r.pos;
        let (id, size, _) = match ebml::read_element_header(r) {
            Ok(h) => h,
            Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => {
                // Cut inside an element header: at least one byte more was meant to follow.
                if r.pos != before {
                    declared_end = declared_end.max(Some(r.pos.saturating_add(1)));
                }
                break;
            }
            Err(e) => return Err(e),
        };
        let body_end = (size != u64::MAX).then(|| r.pos.saturating_add(size));

        match id {
            ebml::INFO => {
                // An unknown-size (u64::MAX) parent would drain children until
                // an EOF read error instead of a clean MkvSourceInvalid; reject it for
                // parity with the segment loop guard below.
                if size == u64::MAX {
                    return Err(crate::error::Error::MkvSourceInvalid.into());
                }
                let mut remaining = size;
                while remaining > 0 {
                    let (cid, cs, hlen) = ebml::read_element_header(r)?;
                    // An inner child declaring EBML unknown size (cs == u64::MAX)
                    // would overflow `hlen + cs` (debug panic) and is meaningless
                    // for a sized parent — reject it.
                    if cs == u64::MAX {
                        return Err(crate::error::Error::MkvSourceInvalid.into());
                    }
                    // A child whose header+body exceeds bytes left in the parent is
                    // malformed — reject rather than saturating `remaining` to 0
                    // (mirrors the BLOCK_GROUP child-loop guard).
                    let consumed = (hlen as u64).saturating_add(cs);
                    if consumed > remaining {
                        return Err(crate::error::Error::MkvSourceInvalid.into());
                    }
                    remaining -= consumed;
                    match cid {
                        ebml::TIMESTAMP_SCALE => ts_scale = read_uint_or(r, cs, 1_000_000)?,
                        ebml::DURATION => duration_ticks = Some(read_float_bounded(r, cs)?),
                        ebml::TITLE => {
                            if let Some(t) = read_header_text(r, cs)? {
                                title = t;
                                title_seen = true;
                            }
                        }
                        ebml::MUXING_APP => muxing_app = read_header_text(r, cs)?,
                        ebml::WRITING_APP => writing_app = read_header_text(r, cs)?,
                        _ => {
                            skip_bytes(r, cs)?;
                        }
                    }
                }
                got_info = true;
            }
            ebml::TRACKS => {
                if size == u64::MAX {
                    return Err(crate::error::Error::MkvSourceInvalid.into());
                }
                let earlier = probe_tracks.len();
                let mut remaining = size;
                while remaining > 0 {
                    let (cid, cs, hlen) = ebml::read_element_header(r)?;
                    if cs == u64::MAX {
                        return Err(crate::error::Error::MkvSourceInvalid.into());
                    }
                    // Reject a child that overruns the TRACKS body rather than
                    // saturating `remaining` to 0 (same guard as BLOCK_GROUP).
                    let consumed = (hlen as u64).saturating_add(cs);
                    if consumed > remaining {
                        return Err(crate::error::Error::MkvSourceInvalid.into());
                    }
                    remaining -= consumed;
                    if cid == ebml::TRACK_ENTRY {
                        let mut t = parse_track(r, cs, &mut inflate_left)?;
                        // This crate's writer leaves out a count it does not know, so the
                        // default of 1 is not meant. Info precedes Tracks in its files.
                        if t.channels_unstated
                            && muxing_app.as_deref().is_some_and(is_own_app)
                            && let Some(crate::disc::Stream::Audio(a)) = &mut t.stream
                            && a.codec != Codec::Lpcm
                        {
                            a.channels = AudioChannels::Unknown;
                        }
                        // Tracks may recur; its first copy is the one used (RFC 8794 11.1.17).
                        if probe_tracks[..earlier].iter().any(|p| p.number == t.number) {
                            continue;
                        }
                        // TrackNumber is unique (RFC 9559 5.1.4.1.1); the count bounds allocation.
                        if probe_tracks.len() >= MAX_TRACK_ENTRIES
                            || probe_tracks.iter().any(|p| p.number == t.number)
                        {
                            return Err(crate::error::Error::MkvSourceInvalid.into());
                        }
                        probe_tracks.push(t.probe);
                        // A track of a type not carried is remembered; its blocks are no loss.
                        if let Some(s) = t.stream {
                            // Record the TrackNumber alongside the stream it maps
                            // to, in the SAME order, so block routing never has to
                            // guess that TrackNumbers are 1..=N.
                            streams.push(s);
                            declared.push(t.declared);
                            tracks.push(
                                t.number,
                                t.default_duration_ns,
                                t.timing,
                                t.pcm,
                                t.pcm_infer,
                                t.decode,
                            );
                        } else if !t.undecodable {
                            tracks.ignored.push(t.number);
                        }
                        if let Some(cp) = t.codec_private {
                            codec_private_bytes = codec_private_bytes.saturating_add(cp.len());
                            if codec_private_bytes > MAX_CODEC_PRIVATE_TOTAL {
                                return Err(crate::error::Error::MkvSourceInvalid.into());
                            }
                            codec_privates.push((t.number, cp));
                        }
                    } else {
                        skip_bytes(r, cs)?;
                    }
                }
                got_tracks = true;
            }
            ebml::CHAPTERS if want_chapters && size != u64::MAX => {
                // Chapters are optional metadata: a bad or truncated element is dropped.
                match read_chapters_buf(r, size) {
                    Ok(buf) => match parse_chapters(&buf) {
                        Ok(c) => chapters = c,
                        Err(e) => {
                            tracing::warn!(target: "mux", error = %e, "ignoring malformed MKV Chapters element")
                        }
                    },
                    Err(e) if is_truncation(&e) => {
                        declared_end = declared_end.max(body_end);
                        break;
                    }
                    Err(e) => return Err(e),
                }
            }
            ebml::CLUSTER => {
                declared_end = declared_end.max(body_end);
                cluster_end = body_end;
                break;
            }
            _ if size != u64::MAX => match skip_bytes(r, size) {
                Ok(()) => {}
                // Truncated Attachments/Tags before the first Cluster: stop scanning.
                Err(e) if want_chapters && is_truncation(&e) => {
                    declared_end = declared_end.max(body_end);
                    break;
                }
                Err(e) => return Err(e),
            },
            _ => break,
        }
    }

    if !got_tracks {
        tracing::warn!(
            target: "mux",
            code = crate::error::E_MKV_SOURCE_INVALID,
            "the MKV source ends or starts its clusters before any Tracks element; it has no streams"
        );
    }
    assign_free_pids(&mut streams);
    for (d, s) in declared.iter_mut().zip(&streams) {
        d.pid = super::m2ts::stream_pid(s);
    }

    // Clamp the (untrusted) scale to a positive i64 for the tick→ns multiply on
    // the read path; default to 1 ms if absent or absurd. Duration and the probe use the
    // same clamped scale as the frames; a non-finite or negative Duration is absent.
    let ts_scale_ns = if ts_scale == 0 || ts_scale > i64::MAX as u64 {
        1_000_000
    } else {
        ts_scale as i64
    };
    let duration_secs = duration_ticks
        .map(|t| t * (ts_scale_ns as f64) / 1_000_000_000.0)
        .filter(|s| s.is_finite() && *s >= 0.0);
    let probe = MkvProbe {
        muxing_app,
        writing_app,
        duration_secs,
        title: title_seen.then(|| title.clone()),
        tracks: probe_tracks,
        timestamp_scale: ts_scale_ns as u64,
        last_cue_secs: None,
    };
    let disc_title = DiscTitle {
        selection_evidence: TitleSelectionEvidence {
            declared,
            ..Default::default()
        },
        playlist: title,
        duration_secs: duration_secs.unwrap_or(0.0),
        streams,
        chapters,
        ..DiscTitle::empty()
    };
    Ok(MkvHeader {
        title: disc_title,
        codec_privates,
        ts_scale_ns,
        tracks,
        probe,
        pos: r.pos,
        declared_end,
        segment_end,
        cluster_end,
    })
}

/// Most chapter marks kept from an untrusted Chapters element.
const MAX_CHAPTERS: usize = 4096;
/// Largest Chapters body that is parsed; a bigger one is skipped.
const MAX_CHAPTERS_BYTES: u64 = 4 * 1024 * 1024;

// A short read / bad element: the data is truncated or malformed, not an I/O failure.
fn is_truncation(e: &io::Error) -> bool {
    matches!(
        e.kind(),
        io::ErrorKind::UnexpectedEof | io::ErrorKind::InvalidData
    )
}

// The file's own fault: this reader's verdict, or a value cut off by its parent's end. An
// error of the storage carries another code.
fn is_bad_data(e: &io::Error) -> bool {
    match crate::error::error_code(e) {
        Some(code) => code == crate::error::E_MKV_SOURCE_INVALID,
        None => e.kind() == io::ErrorKind::UnexpectedEof,
    }
}

// A lace whose sizes do not fit its block: the block is lost, the file goes on.
fn is_bad_lace(e: &io::Error) -> bool {
    crate::error::error_code(e) == Some(crate::error::E_MKV_LACING_INVALID)
}

// A BlockGroup's children.
#[derive(Default)]
struct Group {
    block: Option<Vec<u8>>,
    duration_ticks: Option<u64>,
    // Keyframe-ness of a BlockGroup is carried ONLY by ReferenceBlock's
    // presence — SimpleBlock's 0x80 bit is reserved (always 0) here,
    // so reading it broke every MPEG-2 frame (always this path).
    has_reference: bool,
    discard_padding_ns: i64,
    // BlockAdditions (count, bytes), tallied only if the Block itself is kept.
    additions: (u64, u64),
}

// Read the `size`-byte body of a BlockGroup.
fn read_block_group(r: &mut impl Read, size: u64) -> io::Result<Group> {
    let mut g = Group::default();
    for_each_child(r, size, |r, cid, cs| {
        match cid {
            ebml::BLOCK => {
                let len = checked_size(cs, MAX_BLOCK_SIZE)?;
                g.block = Some(ebml::read_binary_val(r, len)?);
            }
            ebml::DISCARD_PADDING => {
                // Zero length is a valid EBML signed integer of value 0.
                if cs > 8 {
                    return Err(crate::error::Error::MkvSourceInvalid.into());
                }
                if cs > 0 {
                    let raw = read_uint_bounded(r, cs)?;
                    let shift = 64 - cs * 8;
                    g.discard_padding_ns = ((raw << shift) as i64) >> shift;
                }
            }
            ebml::BLOCK_DURATION => g.duration_ticks = Some(read_uint_bounded(r, cs)?),
            ebml::REFERENCE_BLOCK => {
                // Presence alone is the signal — this Block
                // references another, so it is not a keyframe.
                // The offset value itself is not needed here.
                g.has_reference = true;
                skip_bytes(r, cs)?;
            }
            ebml::BLOCK_ADDITIONS => {
                g.additions.0 += 1;
                g.additions.1 = g.additions.1.saturating_add(cs);
                skip_bytes(r, cs)?;
            }
            _ => skip_bytes(r, cs)?,
        }
        Ok(())
    })?;
    Ok(g)
}

// Read a Chapters body of `size` bytes into memory; over the cap it is skipped (empty).
fn read_chapters_buf(r: &mut impl Read, size: u64) -> io::Result<Vec<u8>> {
    if size > MAX_CHAPTERS_BYTES {
        tracing::warn!(
            target: "mux",
            size,
            cap = MAX_CHAPTERS_BYTES,
            "the MKV Chapters element is too large to read; the title has no chapters"
        );
        skip_bytes(r, size)?;
        return Ok(Vec::new());
    }
    let mut buf = Vec::new();
    r.take(size).read_to_end(&mut buf)?;
    if buf.len() as u64 != size {
        return Err(crate::error::Error::MkvSourceInvalid.into());
    }
    Ok(buf)
}

/// Read the default EditionEntry's (else the first) top-level ChapterAtoms
/// (start time + first ChapString, else a 1-based index) from a Chapters
/// body, skipping hidden and disabled atoms.
fn parse_chapters(body: &[u8]) -> io::Result<Vec<Chapter>> {
    // Only the edition to be read is held.
    let mut best: Option<(bool, Vec<Chapter>, u64)> = None;
    let mut unnamed = 0u64;
    for_each_child(&mut &body[..], body.len() as u64, |r, cid, cs| {
        if cid != ebml::EDITION_ENTRY {
            return skip_bytes(r, cs);
        }
        let (mut is_default, mut out, mut over) = (false, Vec::<Chapter>::new(), 0u64);
        for_each_child(r, cs, |r, cid, cs| match cid {
            ebml::EDITION_FLAG_DEFAULT => {
                is_default = read_uint_bounded(r, cs)? != 0;
                Ok(())
            }
            ebml::CHAPTER_ATOM if out.len() < MAX_CHAPTERS => {
                let (mut start_ns, mut name) = (0u64, None);
                let (mut hidden, mut enabled) = (false, true);
                for_each_child(r, cs, |r, cid, cs| match cid {
                    ebml::CHAPTER_TIME_START => {
                        start_ns = read_uint_bounded(r, cs)?;
                        Ok(())
                    }
                    ebml::CHAPTER_FLAG_HIDDEN => {
                        hidden = read_uint_bounded(r, cs)? != 0;
                        Ok(())
                    }
                    ebml::CHAPTER_FLAG_ENABLED => {
                        enabled = read_uint_or(r, cs, 1)? != 0;
                        Ok(())
                    }
                    ebml::CHAPTER_DISPLAY => for_each_child(r, cs, |r, cid, cs| {
                        if cid == ebml::CHAP_STRING && name.is_none() {
                            name = read_text(r, cs)?;
                            unnamed += u64::from(name.is_none());
                            Ok(())
                        } else {
                            skip_bytes(r, cs)
                        }
                    }),
                    _ => skip_bytes(r, cs),
                })?;
                if !hidden && enabled {
                    out.push(Chapter {
                        time_secs: start_ns as f64 / 1_000_000_000.0,
                        name: name.unwrap_or_else(|| (out.len() + 1).to_string()),
                    });
                }
                Ok(())
            }
            ebml::CHAPTER_ATOM => {
                over += 1;
                skip_bytes(r, cs)
            }
            _ => skip_bytes(r, cs),
        })?;
        // The first default edition, else the first.
        if best.as_ref().is_none_or(|b| is_default && !b.0) {
            best = Some((is_default, out, over));
        }
        Ok(())
    })?;
    if unnamed > 0 {
        tracing::warn!(
            target: "mux",
            unnamed,
            "MKV chapter names that are not UTF-8 are left out"
        );
    }
    let Some((_, chapters, over)) = best else {
        return Ok(Vec::new());
    };
    if over > 0 {
        tracing::warn!(
            target: "mux",
            over,
            cap = MAX_CHAPTERS,
            "MKV chapters past the limit are left out"
        );
    }
    Ok(chapters)
}

/// Largest valid 13-bit MPEG-TS PID.
const MAX_TS_PID: u32 = 0x1FFF;

// Most TrackEntry elements accepted from one (untrusted) file, all its Tracks elements together.
const MAX_TRACK_ENTRIES: usize = 512;

// TrackEntry LanguageBCP47 (RFC 9559 5.1.4.1.20); when present, Language is ignored.
const LANGUAGE_BCP47: u32 = 0x22_B59D;

// A stream whose TrackNumber has no PID of its own; `assign_free_pids` gives it one.
const UNASSIGNED_PID: u16 = 0;

// Map an MKV track number to a synthetic BD-TS PID: track 1 -> video PID (0x1011); others ->
// 0x1100+(tnum-2). A number past the 13-bit space gets `UNASSIGNED_PID`; 0 is rejected.
fn ts_pid_for_track(tnum: u16) -> io::Result<u16> {
    // MKV track numbers are 1-based; 0 is invalid (and would underflow the
    // `tnum - 2` below).
    if tnum == 0 {
        return Err(crate::error::Error::MkvSourceInvalid.into());
    }
    let pid: u32 = if tnum == 1 {
        0x1011
    } else {
        0x1100u32 + (tnum as u32 - 2)
    };
    Ok(if pid > MAX_TS_PID {
        UNASSIGNED_PID
    } else {
        pid as u16
    })
}

// Give every stream without a PID the lowest free one of the audio/subtitle range.
fn assign_free_pids(streams: &mut [crate::disc::Stream]) {
    use crate::disc::Stream;
    fn pid(s: &mut Stream) -> &mut u16 {
        match s {
            Stream::Video(v) => &mut v.pid,
            Stream::Audio(a) => &mut a.pid,
            Stream::Subtitle(t) => &mut t.pid,
        }
    }
    let mut used: Vec<u16> = streams.iter_mut().map(|s| *pid(s)).collect();
    for s in streams {
        let p = pid(s);
        if *p == UNASSIGNED_PID
            && let Some(free) = (0x1100..0x1FFFu16).find(|c| !used.contains(c))
        {
            *p = free;
            used.push(free);
        }
    }
}

// One decoded TrackEntry. `stream` is `None` for a TrackType this crate does not carry, in
// which case the TrackNumber gets no stream index at all.
struct ParsedTrack {
    stream: Option<crate::disc::Stream>,
    number: u16,
    codec_private: Option<Vec<u8>>,
    default_duration_ns: Option<u64>,
    timing: crate::pes::TrackTiming,
    pcm: Option<PcmIn>,
    pcm_infer: Option<PcmInfer>,
    probe: MkvProbeTrack,
    // What a remux carries on beside the stream itself.
    declared: DeclaredTrack,
    // A TrackEntry with no Channels element.
    channels_unstated: bool,
    // ContentEncodings to undo on each frame.
    decode: Vec<Decode>,
    // Encrypted / unsupported compression: carried as no stream, its blocks counted.
    undecodable: bool,
}

// A PCM track that declares no BitDepth: the depth is inferred from the first
// blocks' byte counts over their duration (see `MkvStream::resolve_pcm_depths`).
#[derive(Clone, Copy, Debug)]
struct PcmInfer {
    le: bool,
    rate: f64,
    channels: u8,
}

// Frames of one PCM track a depth probe may buffer before settling on a default.
const PCM_PROBE_FRAMES: usize = 512;
// Frames of all tracks a read-ahead at open (PCM depth, DTS variant) may buffer; empty
// blocks cost no payload bytes.
const PROBE_MAX_FRAMES: usize = 1 << 16;

#[derive(Clone, Copy, PartialEq, Eq)]
enum ProbeEnd {
    Reading,
    Capped,
    Eof,
}

#[derive(Debug, PartialEq, Eq)]
enum PcmFit {
    One(u64),
    Both,
    // Both fit only because no span could be measured: no evidence.
    Unmeasured,
    Neither,
}

// Which of 2/3 bytes per sample fits every block's size and the bytes over the
// measured span, allowing two timestamp ticks of quantisation error.
fn pcm_depth_fit(frames: &[&crate::pes::PesFrame], info: PcmInfer, tick_ns: i64) -> PcmFit {
    let ch = u64::from(info.channels.max(1));
    let mut fits = [2u64, 3].map(|w| {
        frames
            .iter()
            .all(|f| (f.data.len() as u64).is_multiple_of(ch * w))
    });
    let err = tick_ns.max(1).saturating_mul(2);
    let per_ns = info.rate * ch as f64 / 1e9;
    let span = pcm_span(frames, per_ns * 2.0, err);
    if let Some((bytes, span_ns)) = span {
        for (fit, w) in fits.iter_mut().zip([2.0f64, 3.0]) {
            let lo = span_ns.saturating_sub(err).max(0) as f64 * per_ns * w * 0.99;
            let hi = span_ns.saturating_add(err) as f64 * per_ns * w * 1.01;
            *fit &= (lo..=hi).contains(&(bytes as f64));
        }
    }
    match fits {
        [true, false] => PcmFit::One(2),
        [false, true] => PcmFit::One(3),
        [true, true] if span.is_some_and(|(_, ns)| ns > err) => PcmFit::Both,
        [true, true] => PcmFit::Unmeasured,
        [false, false] => PcmFit::Neither,
    }
}

// `(bytes, ns)` of the longest run without a gap whose end time is known: a later frame's
// timestamp, or the last frame's plus its duration. A step longer than the frames before it
// last at 16 bits (`slowest` bytes per ns, `err` ns of rounding) is a gap.
fn pcm_span(frames: &[&crate::pes::PesFrame], slowest: f64, err: i64) -> Option<(u64, i64)> {
    let mut start = frames.first()?.pts;
    let mut prev = start;
    // Bytes of the run, and of its frames since the last timestamp step.
    let (mut bytes, mut step) = (0u64, 0u64);
    let mut best: Option<(u64, i64)> = None;
    let longer = |best: Option<(u64, i64)>, ns: i64| ns > best.map_or(0, |(_, b)| b);
    for f in frames {
        if f.pts != prev {
            let delta = f.pts.saturating_sub(prev);
            if delta < 0 || delta as f64 > step as f64 / slowest * 1.01 + err as f64 {
                (start, bytes) = (f.pts, 0);
            } else if longer(best, f.pts.saturating_sub(start)) {
                best = Some((bytes, f.pts.saturating_sub(start)));
            }
            (prev, step) = (f.pts, 0);
        }
        let len = f.data.len() as u64;
        (bytes, step) = (bytes.saturating_add(len), step.saturating_add(len));
    }
    let last = frames.last()?;
    if let Some(d) = last.duration_ns.and_then(|d| i64::try_from(d).ok()) {
        let ns = last.pts.saturating_add(d).saturating_sub(start);
        if longer(best, ns) {
            best = Some((bytes, ns));
        }
    }
    best
}

// Source layout of a PCM track whose samples are rewritten to the 24-bit
// big-endian form every LPCM consumer expects. `None` = already 24-bit BE.
#[derive(Clone, Copy, Debug, PartialEq)]
enum PcmIn {
    Be16,
    Le16,
    Le24,
}

impl PcmIn {
    // Layout for a PCM codec ID + BitDepth: `Ok(None)` = already 24-bit BE,
    // `Err(())` = not representable as LPCM.
    fn for_track(le: bool, bit_depth: u64) -> Result<Option<Self>, ()> {
        match (le, bit_depth) {
            (false, 16) => Ok(Some(PcmIn::Be16)),
            (false, 24) => Ok(None),
            (true, 16) => Ok(Some(PcmIn::Le16)),
            (true, 24) => Ok(Some(PcmIn::Le24)),
            _ => Err(()),
        }
    }

    // Rewrite samples to 24-bit big-endian; a trailing partial sample is dropped.
    fn to_be24(self, data: &[u8]) -> Vec<u8> {
        let width = if self == PcmIn::Le24 { 3 } else { 2 };
        let mut out = Vec::with_capacity(data.len() / width * 3);
        for s in data.chunks_exact(width) {
            match self {
                PcmIn::Be16 => out.extend_from_slice(&[s[0], s[1], 0]),
                PcmIn::Le16 => out.extend_from_slice(&[s[1], s[0], 0]),
                PcmIn::Le24 => out.extend_from_slice(&[s[2], s[1], s[0]]),
            }
        }
        out
    }
}

// Matroska Video>DisplayUnit (RFC 9559 5.1.4.1.28.14); 3 = aspect ratio, 4 = unknown.
const DISPLAY_UNIT: u32 = 0x54B2;
const DISPLAY_UNIT_UNKNOWN: u64 = 4;
// Video>PixelCrop{Bottom,Top,Left,Right} (RFC 9559 5.1.4.1.28.8-11).
const PIXEL_CROP_BOTTOM: u32 = 0x54AA;
const PIXEL_CROP_TOP: u32 = 0x54BB;
const PIXEL_CROP_LEFT: u32 = 0x54CC;
const PIXEL_CROP_RIGHT: u32 = 0x54DD;

// The Video children a remux carries on: pixel and display size, and Colour.
#[derive(Default)]
struct VideoMeta {
    pixel_width: u32,
    pixel_height: u32,
    display_width: Option<u64>,
    display_height: Option<u64>,
    display_unit: u64,
    // PixelCrop (bottom, top, left, right).
    crop: [u64; 4],
    // (matrix, transfer, primaries, range) as declared; `None` = no Colour element.
    colour: Option<[Option<u64>; 4]>,
    interlaced: bool,
    // FieldOrder as stored, when it names one.
    field_order: Option<u8>,
    // Colour carries MasteringMetadata, MaxCLL or MaxFALL, which a remux does not carry on.
    static_hdr: bool,
}

impl VideoMeta {
    // The resolution bucket of the coded size and scan type. 1088 is 1080 lines in whole
    // macroblocks.
    fn resolution(&self) -> Resolution {
        let res = match self.pixel_height {
            1081..=1088 => Resolution::R1080p,
            h => Resolution::from_height(h),
        };
        match res {
            Resolution::R480p if self.interlaced => Resolution::R480i,
            Resolution::R576p if self.interlaced => Resolution::R576i,
            Resolution::R1080p if self.interlaced => Resolution::R1080i,
            res => res,
        }
    }

    // The coded size, when `res` cannot stand for it; a side past 16 bits is damage.
    fn off_bucket_size(&self, res: Resolution) -> Option<(u32, u32)> {
        let (w, h) = (self.pixel_width, self.pixel_height);
        let sane = (1..=0xFFFF).contains(&w) && (1..=0xFFFF).contains(&h);
        (sane && res.pixels() != Some((w, h))).then_some((w, h))
    }

    // Display shape as a reduced `(w, h)` when it differs from the writer's pixel grid for `res`.
    fn display_aspect(&self, res: Resolution) -> Option<(u32, u32)> {
        // RFC 9559: the Display size defaults to the pixel size minus the PixelCrop edges.
        let [cb, ct, cl, cr] = self.crop;
        let pw = u64::from(self.pixel_width).saturating_sub(cl.saturating_add(cr));
        let ph = u64::from(self.pixel_height).saturating_sub(ct.saturating_add(cb));
        let (dw, dh) = if self.display_unit == DISPLAY_UNIT_UNKNOWN {
            (pw, ph)
        } else {
            (
                self.display_width.unwrap_or(pw),
                self.display_height.unwrap_or(ph),
            )
        };
        // Nothing here crops, so the shape is scaled back to the whole coded picture.
        let w = u128::from(dw) * u128::from(self.pixel_width) * u128::from(ph);
        let h = u128::from(dh) * u128::from(self.pixel_height) * u128::from(pw);
        if w == 0 || h == 0 {
            return None;
        }
        let (mut a, mut b) = (w, h);
        while b != 0 {
            (a, b) = (b, a % b);
        }
        let (w, h) = (u32::try_from(w / a).ok()?, u32::try_from(h / a).ok()?);
        let (bw, bh) = res.pixels()?;
        if u64::from(w) * u64::from(bh) == u64::from(bw) * u64::from(h) {
            return None;
        }
        Some((w, h))
    }

    // Declared CICP; absent members take their Matroska defaults (2 = unspecified, range 0).
    fn cicp(&self) -> Option<MeasuredCicp> {
        let [m, t, p, r] = self.colour?;
        let code =
            |v: Option<u64>, default: u8| v.map_or(default, |v| u8::try_from(v).unwrap_or(default));
        Some(MeasuredCicp {
            matrix: code(m, 2),
            transfer: code(t, 2),
            primaries: code(p, 2),
            range: code(r, 0),
        })
    }
}

// Parse a TrackEntry's Video body.
fn parse_video(r: &mut impl Read, size: u64) -> io::Result<VideoMeta> {
    let mut v = VideoMeta::default();
    // Untrusted u64: saturate rather than wrap onto a real size.
    let dim = |x: u64| u32::try_from(x).unwrap_or(u32::MAX);
    for_each_child(r, size, |r, id, cs| {
        match id {
            ebml::PIXEL_WIDTH => v.pixel_width = dim(read_uint_bounded(r, cs)?),
            ebml::PIXEL_HEIGHT => v.pixel_height = dim(read_uint_bounded(r, cs)?),
            ebml::DISPLAY_WIDTH => {
                v.display_width = (cs > 0).then(|| read_uint_bounded(r, cs)).transpose()?;
            }
            ebml::DISPLAY_HEIGHT => {
                v.display_height = (cs > 0).then(|| read_uint_bounded(r, cs)).transpose()?;
            }
            DISPLAY_UNIT => v.display_unit = read_uint_bounded(r, cs)?,
            PIXEL_CROP_BOTTOM => v.crop[0] = read_uint_bounded(r, cs)?,
            PIXEL_CROP_TOP => v.crop[1] = read_uint_bounded(r, cs)?,
            PIXEL_CROP_LEFT => v.crop[2] = read_uint_bounded(r, cs)?,
            PIXEL_CROP_RIGHT => v.crop[3] = read_uint_bounded(r, cs)?,
            ebml::FLAG_INTERLACED => {
                v.interlaced = read_uint_bounded(r, cs)? == ebml::INTERLACED_INTERLACED;
            }
            // 1/9 top field first, 6/14 bottom field first (RFC 9559 FieldOrder); the other
            // values name no order.
            ebml::FIELD_ORDER => {
                v.field_order = u8::try_from(read_uint_bounded(r, cs)?)
                    .ok()
                    .filter(|o| matches!(o, 1 | 6 | 9 | 14));
            }
            ebml::COLOUR => {
                let mut c = [None; 4];
                let mut static_hdr = false;
                for_each_child(r, cs, |r, cid, ccs| {
                    let slot = match cid {
                        ebml::MATRIX_COEFFICIENTS => 0,
                        ebml::TRANSFER_CHARACTERISTICS => 1,
                        ebml::PRIMARIES => 2,
                        ebml::RANGE => 3,
                        ebml::MASTERING_METADATA | ebml::MAX_CLL | ebml::MAX_FALL => {
                            static_hdr = true;
                            return skip_bytes(r, ccs);
                        }
                        _ => return skip_bytes(r, ccs),
                    };
                    // An empty code is the default, as an absent one is.
                    if ccs == 0 {
                        return Ok(());
                    }
                    c[slot] = Some(read_uint_bounded(r, ccs)?);
                    Ok(())
                })?;
                v.colour = Some(c);
                v.static_hdr |= static_hdr;
            }
            _ => skip_bytes(r, cs)?,
        }
        Ok(())
    })?;
    Ok(v)
}

// The BlockAddIDType of a BlockAdditionMapping.
fn mapping_kind(mapping: &[u8]) -> Option<u64> {
    let mut kind = None;
    let mut body = mapping;
    for_each_child(&mut body, mapping.len() as u64, |r, id, cs| {
        match id {
            ebml::BLOCK_ADD_ID_TYPE => kind = Some(read_uint_bounded(r, cs)?),
            _ => skip_bytes(r, cs)?,
        }
        Ok(())
    })
    .ok()?;
    kind
}

// Whether a BlockAdditionMapping is a Dolby Vision record and, if so, whether the track holds
// the base layer (bl_present_flag, the last bit of the record's fourth byte).
fn dolby_vision_bl(mapping: &[u8]) -> Option<bool> {
    let (mut kind, mut record) = (0u64, Vec::new());
    let mut body = mapping;
    for_each_child(&mut body, mapping.len() as u64, |r, id, cs| {
        match id {
            ebml::BLOCK_ADD_ID_TYPE => kind = read_uint_bounded(r, cs)?,
            ebml::BLOCK_ADD_ID_EXTRA_DATA => {
                record = ebml::read_binary_val(r, checked_size(cs, MAX_STRING_LEN)?)?;
            }
            _ => skip_bytes(r, cs)?,
        }
        Ok(())
    })
    .ok()?;
    use super::mkv::{BLOCK_ADD_ID_TYPE_DVCC, BLOCK_ADD_ID_TYPE_DVVC};
    if kind != BLOCK_ADD_ID_TYPE_DVCC && kind != BLOCK_ADD_ID_TYPE_DVVC {
        return None;
    }
    record.get(3).map(|b| b & 1 == 1)
}

// `A_DTS` is the whole DTS family; this crate names a DTS-HD track by its generated brand, any
// other name reads as DTS until `resolve_dts_variants` sees a frame. A regional variant in
// brackets may come first. The flag marks the secondary track, DTS Express.
fn dts_codec_from_name(name: &str) -> (Codec, bool) {
    let name = name
        .strip_prefix('(')
        .and_then(|r| r.split_once(") "))
        .map_or(name, |(_, rest)| rest);
    [
        (Codec::DtsHdMa, false),
        (Codec::DtsHdHr, false),
        (Codec::DtsHdHr, true),
    ]
    .into_iter()
    .find(|(c, secondary)| {
        let brand = crate::labels::generate_audio_label(c, &AudioChannels::Unknown, *secondary);
        name.strip_prefix(&*brand)
            .is_some_and(|rest| rest.is_empty() || rest.starts_with(' '))
    })
    .unwrap_or((Codec::Dts, false))
}

// H.273 transfer 16 = PQ (HDR10), 18 = HLG. Dolby Vision is told by its BlockAdditionMapping;
// HDR10+ is not told apart.
pub(super) fn hdr_from_transfer(transfer: u8) -> HdrFormat {
    match transfer {
        16 => HdrFormat::Hdr10,
        18 => HdrFormat::Hlg,
        _ => HdrFormat::Sdr,
    }
}

pub(super) fn color_space_from_primaries(primaries: u8) -> ColorSpace {
    match primaries {
        1 => ColorSpace::Bt709,
        5 => ColorSpace::Bt470bg,
        6 => ColorSpace::Smpte170m,
        9 => ColorSpace::Bt2020,
        _ => ColorSpace::Unknown,
    }
}

// Standard rate whose frame period is within 0.01% of DefaultDuration `ns`.
fn frame_rate_from_ns(ns: u64) -> FrameRate {
    use FrameRate::*;
    [F23_976, F24, F25, F29_97, F30, F50, F59_94, F60]
        .into_iter()
        .find(|r| {
            let (num, den) = r.as_fraction();
            let exact = 1e9 * f64::from(den) / f64::from(num);
            (ns as f64 - exact).abs() <= exact * 1e-4
        })
        .unwrap_or(Unknown)
}

// Matroska ContentEncodings (RFC 9559 5.1.4.1.31).
const CONTENT_ENCODINGS: u32 = 0x6D80;
const CONTENT_ENCODING: u32 = 0x6240;
const CONTENT_ENCODING_ORDER: u32 = 0x5031;
const CONTENT_ENCODING_SCOPE: u32 = 0x5032;
const CONTENT_ENCODING_TYPE: u32 = 0x5033;
const CONTENT_COMPRESSION: u32 = 0x5034;
const CONTENT_COMP_ALGO: u32 = 0x4254;
const CONTENT_COMP_SETTINGS: u32 = 0x4255;
const CONTENT_ENCRYPTION: u32 = 0x5035;
// Most ContentEncoding entries accepted on one track.
const MAX_CONTENT_ENCODINGS: usize = 8;

// One reversible content encoding.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Decode {
    // ContentCompAlgo 3 (header stripping): the bytes to put back in front.
    Prefix(Vec<u8>),
    // ContentCompAlgo 0.
    Zlib,
}

// A track's ContentEncodings, each list in decode order (highest ContentEncodingOrder first).
#[derive(Default)]
struct Encodings {
    frames: Vec<Decode>,
    private: Vec<Decode>,
    // Encrypted, or compressed with an algorithm this reader lacks (bzlib, lzo).
    undecodable: bool,
}

fn parse_content_encodings(r: &mut impl Read, size: u64) -> io::Result<Encodings> {
    // (order, scope, step); `None` = undecodable.
    let mut list: Vec<(u64, u64, Option<Decode>)> = Vec::new();
    for_each_child(r, size, |r, id, cs| {
        if id != CONTENT_ENCODING {
            return skip_bytes(r, cs);
        }
        if list.len() >= MAX_CONTENT_ENCODINGS {
            return Err(crate::error::Error::MkvSourceInvalid.into());
        }
        // RFC defaults: order 0, scope 1 (frames), type 0 (compression), algo 0 (zlib).
        let (mut order, mut scope, mut etype, mut algo) = (0, 1, 0, 0);
        let (mut settings, mut encrypted) = (Vec::new(), false);
        for_each_child(r, cs, |r, cid, ccs| {
            match cid {
                CONTENT_ENCODING_ORDER => order = read_uint_bounded(r, ccs)?,
                CONTENT_ENCODING_SCOPE => scope = read_uint_or(r, ccs, 1)?,
                CONTENT_ENCODING_TYPE => etype = read_uint_bounded(r, ccs)?,
                CONTENT_COMPRESSION => for_each_child(r, ccs, |r, k, ks| {
                    match k {
                        CONTENT_COMP_ALGO => algo = read_uint_bounded(r, ks)?,
                        CONTENT_COMP_SETTINGS => {
                            settings = ebml::read_binary_val(r, checked_size(ks, MAX_STRING_LEN)?)?
                        }
                        _ => skip_bytes(r, ks)?,
                    }
                    Ok(())
                })?,
                CONTENT_ENCRYPTION => {
                    encrypted = true;
                    skip_bytes(r, ccs)?
                }
                _ => skip_bytes(r, ccs)?,
            }
            Ok(())
        })?;
        let step = match (etype, algo) {
            (0, 0) if !encrypted => Some(Decode::Zlib),
            (0, 3) if !encrypted => Some(Decode::Prefix(std::mem::take(&mut settings))),
            _ => None,
        };
        list.push((order, scope, step));
        Ok(())
    })?;
    list.sort_by_key(|a| std::cmp::Reverse(a.0));
    let mut enc = Encodings::default();
    for (_, scope, step) in list {
        let Some(step) = step else {
            enc.undecodable = true;
            continue;
        };
        if scope & 2 != 0 {
            enc.private.push(step.clone());
        }
        if scope & 1 != 0 {
            enc.frames.push(step);
        }
    }
    Ok(enc)
}

// `V_MS/VFW/FOURCC` carries any VFW codec; a BITMAPINFOHEADER whose `biCompression`
// names a non-VC-1 FourCC (DivX, XviD, ...) is not ours. A short or absent blob stays VC-1.
fn vfw_fourcc_is_foreign(codec_private: Option<&[u8]>) -> bool {
    match codec_private.and_then(|cp| cp.get(16..20)) {
        Some(fcc) => !matches!(
            fcc.to_ascii_uppercase().as_slice(),
            b"WVC1" | b"WMVA" | b"WMV3"
        ),
        None => false,
    }
}

// WMV3 is VC-1 Simple/Main profile: no start codes and no sequence header (SMPTE 421M), so only
// a container that carries the BITMAPINFOHEADER can hold it. A private with a header is not it.
pub(super) fn vfw_is_wmv3(codec_private: Option<&[u8]>) -> bool {
    codec_private.is_some_and(|cp| {
        cp.get(16..20)
            .is_some_and(|f| f.eq_ignore_ascii_case(b"WMV3"))
            && super::codec::vc1::seq_header_in(cp).is_none()
    })
}

// Undo `steps` on one payload; no step's result may exceed `cap` bytes (zlib bomb guard).
// Either outcome carries the bytes inflated on the way: the work it cost.
fn decode_content(
    steps: &[Decode],
    mut data: Vec<u8>,
    cap: usize,
) -> Result<(Vec<u8>, usize), usize> {
    let mut work = 0usize;
    for step in steps {
        data = match step {
            Decode::Prefix(p) => {
                if p.len().saturating_add(data.len()) > cap {
                    return Err(work);
                }
                [p.as_slice(), &data].concat()
            }
            Decode::Zlib => match inflate_capped(&data, cap) {
                Ok(d) => {
                    work = work.saturating_add(d.len());
                    d
                }
                Err(n) => return Err(work.saturating_add(n)),
            },
        };
    }
    Ok((data, work))
}

#[cfg(test)]
thread_local! {
    static INFLATED_BYTES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

// Inflate a zlib stream, refusing (not truncating) output past `cap` bytes. `Err` is the
// number of bytes inflated before it was refused or found corrupt.
fn inflate_capped(data: &[u8], cap: usize) -> Result<Vec<u8>, usize> {
    let mut out = Vec::new();
    let limit = u64::try_from(cap).unwrap_or(u64::MAX).saturating_add(1);
    let read = flate2::read::ZlibDecoder::new(data)
        .take(limit)
        .read_to_end(&mut out);
    #[cfg(test)]
    INFLATED_BYTES.with(|c| c.set(c.get() + out.len()));
    match read {
        Ok(_) if out.len() <= cap => Ok(out),
        _ => Err(out.len()),
    }
}

// ISO 639-2 code for a BCP 47 tag's primary language subtag ("und" when unmappable).
fn iso639_2_from_bcp47(tag: &str) -> String {
    let primary = tag.split('-').next().unwrap_or_default();
    match primary.len() {
        2 => crate::labels::vocab::iso639_1_to_iso639_2(primary).map(str::to_string),
        3 if primary.bytes().all(|b| b.is_ascii_alphabetic()) => Some(primary.to_ascii_lowercase()),
        _ => None,
    }
    .unwrap_or_else(|| "und".into())
}

// Whether a MuxingApp names this crate's writer, in any release.
fn is_own_app(app: &str) -> bool {
    app.trim() == "freemkv" || parse_freemkv_version(app).is_some()
}

// The avcC of a 3D track without the `mvcC` block behind it: a dependent view in BlockAdditions
// is not read.
fn base_view_private(mut cp: Vec<u8>) -> Vec<u8> {
    let at = memchr::memmem::find_iter(&cp, b"mvcC").find_map(|m| {
        let at = m.checked_sub(4).filter(|&at| at >= 7)?;
        let size = cp[at..m]
            .iter()
            .fold(0usize, |n, &b| (n << 8) | usize::from(b));
        (size == cp.len() - m).then_some(at)
    });
    if let Some(at) = at {
        cp.truncate(at);
    }
    cp
}

// Decode one TrackEntry body. `inflate_left` is what the file's tracks may still inflate.
fn parse_track(r: &mut impl Read, size: u64, inflate_left: &mut usize) -> io::Result<ParsedTrack> {
    let (mut ttype, mut tnum) = (0u64, 0u16);
    /// RFC 9559 §5.1.4.1.13 gives DefaultDuration as nanoseconds per frame with
    /// "range: not 0". A value this large is nonsense for a frame period and
    /// would only skew laced-frame spacing, so treat it as absent.
    const MAX_DEFAULT_DURATION_NS: u64 = 60 * 1_000_000_000;
    let mut default_dur: Option<u64> = None;
    let mut timing = crate::pes::TrackTiming::default();
    // RFC 9559 5.1.4.1.19: Language defaults to "eng".
    let (mut codec_id, mut lang, mut name) = (String::new(), String::from("eng"), String::new());
    let mut bcp47: Option<Option<String>> = None;
    let mut stated = false;
    let mut video = VideoMeta::default();
    let mut sr: Option<f64> = None;
    // RFC 9559 5.1.4.1.29.3: Channels defaults to 1.
    let (mut ch, mut forced) = (1u8, false);
    let mut channels_unstated = true;
    let mut bit_depth = 0u64;
    let mut flag_default = true; // RFC 9559: FlagDefault defaults to 1.
    let mut codec_priv: Option<Vec<u8>> = None;
    let mut enc = Encodings::default();
    let mut dv_bl: Option<bool> = None;
    let mut mvc_mapped = false;

    let mut remaining = size;
    while remaining > 0 {
        let (cid, cs, hlen) = ebml::read_element_header(r)?;
        if cs == u64::MAX {
            return Err(crate::error::Error::MkvSourceInvalid.into());
        }
        // Reject a child that overruns the TrackEntry body rather than
        // saturating `remaining` to 0 (same guard as BLOCK_GROUP).
        let consumed = (hlen as u64).saturating_add(cs);
        if consumed > remaining {
            return Err(crate::error::Error::MkvSourceInvalid.into());
        }
        remaining -= consumed;
        match cid {
            ebml::TRACK_NUMBER => {
                // Reject a TRACK_NUMBER above u16::MAX rather than truncating
                // with `as u16` (which would alias 65536→0, 65537→1, … onto
                // existing small track numbers and corrupt PID/codec lookup).
                let n = read_uint_bounded(r, cs)?;
                if n > u16::MAX as u64 {
                    return Err(crate::error::Error::MkvSourceInvalid.into());
                }
                tnum = n as u16;
            }
            ebml::TRACK_TYPE => ttype = read_uint_bounded(r, cs)?,
            ebml::DEFAULT_DURATION => {
                let ns = read_uint_bounded(r, cs)?;
                default_dur = (ns > 0 && ns <= MAX_DEFAULT_DURATION_NS).then_some(ns);
            }
            ebml::CODEC_DELAY => timing.codec_delay_ns = read_uint_bounded(r, cs)?,
            ebml::SEEK_PRE_ROLL => timing.seek_preroll_ns = read_uint_bounded(r, cs)?,
            ebml::CODEC_ID => codec_id = read_string_bounded(r, cs)?,
            ebml::CODEC_PRIVATE => {
                codec_priv = Some(ebml::read_binary_val(
                    r,
                    checked_size(cs, MAX_CODEC_PRIVATE)?,
                )?)
            }
            // An empty one keeps the default.
            ebml::LANGUAGE if cs > 0 => {
                let text = read_header_text(r, cs)?.unwrap_or_else(|| "und".into());
                // RFC 9559 12: an ISO 639-2 code may carry a country, as in "fre-ca".
                lang = match text.split_once('-') {
                    Some((code, _))
                        if code.len() == 3 && code.bytes().all(|b| b.is_ascii_alphabetic()) =>
                    {
                        code.to_string()
                    }
                    _ => text,
                };
                stated = true;
            }
            LANGUAGE_BCP47 => bcp47 = Some(read_header_text(r, cs)?),
            ebml::TRACK_NAME => name = read_header_text(r, cs)?.unwrap_or_default(),
            ebml::FLAG_FORCED => forced = read_uint_bounded(r, cs)? != 0,
            ebml::FLAG_DEFAULT => flag_default = read_uint_or(r, cs, 1)? != 0,
            ebml::VIDEO => video = parse_video(r, cs)?,
            // Optional metadata: a mapping that does not parse is ignored, not fatal.
            ebml::BLOCK_ADDITION_MAPPING if cs <= MAX_STRING_LEN => {
                let body = ebml::read_binary_val(r, checked_size(cs, MAX_STRING_LEN)?)?;
                dv_bl = dv_bl.or(dolby_vision_bl(&body));
                mvc_mapped |= mapping_kind(&body) == Some(super::mkv::BLOCK_ADD_ID_TYPE_MVCC);
            }
            CONTENT_ENCODINGS => enc = parse_content_encodings(r, cs)?,
            ebml::AUDIO => {
                let mut arem = cs;
                while arem > 0 {
                    let (aid, as_, ahlen) = ebml::read_element_header(r)?;
                    if as_ == u64::MAX {
                        return Err(crate::error::Error::MkvSourceInvalid.into());
                    }
                    // Reject a child overrunning the Audio body (same guard as
                    // BLOCK_GROUP) rather than saturating `arem` to 0.
                    let consumed = (ahlen as u64).saturating_add(as_);
                    if consumed > arem {
                        return Err(crate::error::Error::MkvSourceInvalid.into());
                    }
                    arem -= consumed;
                    match aid {
                        ebml::SAMPLING_FREQUENCY => {
                            sr = (as_ > 0).then(|| read_float_bounded(r, as_)).transpose()?;
                        }
                        // Clamp instead of `as u8`: a CHANNELS value that's a multiple of
                        // 256 would truncate to 0 (invalid) on a bare cast; saturate to
                        // u8::MAX so an absurd count degrades to "many", never to 0.
                        ebml::CHANNELS => {
                            channels_unstated = false;
                            ch = read_uint_or(r, as_, 1)?.min(u8::MAX as u64) as u8;
                        }
                        ebml::BIT_DEPTH => bit_depth = read_uint_bounded(r, as_)?,
                        _ => {
                            skip_bytes(r, as_)?;
                        }
                    }
                }
            }
            _ => {
                skip_bytes(r, cs)?;
            }
        }
    }

    match bcp47 {
        Some(Some(tag)) => lang = iso639_2_from_bcp47(&tag),
        // A tag was given but cannot be read: not the "eng" of a track without one.
        Some(None) if !stated => lang = "und".into(),
        _ => {}
    }
    if enc.undecodable {
        tracing::warn!(
            target: "mux",
            code = crate::error::E_MKV_SOURCE_INVALID,
            track_number = tnum,
            "mkv read-back: track is encrypted or uses an unsupported compression; \
             dropped, its blocks counted in lost_bytes/errors"
        );
        codec_priv = None;
    }
    // A CodecPrivate that cannot be undone makes the track undecodable, not the file.
    let cap = (MAX_CODEC_PRIVATE as usize).min(*inflate_left);
    let codec_priv = match codec_priv.map(|cp| decode_content(&enc.private, cp, cap)) {
        Some(Ok((cp, work))) => {
            *inflate_left = inflate_left.saturating_sub(work);
            Some(cp)
        }
        Some(Err(work)) => {
            *inflate_left = inflate_left.saturating_sub(work);
            tracing::warn!(
                target: "mux",
                code = crate::error::E_MKV_SOURCE_INVALID,
                track_number = tnum,
                "mkv read-back: compressed CodecPrivate could not be inflated; track dropped"
            );
            enc.undecodable = true;
            None
        }
        None => None,
    };
    // The PCM arms bind layout state, so the ladder is chained `if`s; the CodecIDs
    // stay the `ebml::CODEC_*` consts shared with the muxer. Keep each ID in one arm.
    let cid = codec_id.as_str();
    // Both views in one Block are handed on whole, and so is their record.
    let codec_priv = if cid == ebml::CODEC_H264 && mvc_mapped {
        codec_priv.map(base_view_private)
    } else {
        codec_priv
    };
    let (mut pcm, mut infer) = (None, None);
    let is_pcm = cid == ebml::CODEC_PCM_BE || cid == ebml::CODEC_PCM_LE;
    // An absent rate is 8000 Hz. Only PCM depends on it: other codecs state theirs in the
    // bitstream, and this crate's writer leaves out a rate it does not know.
    let sr = sr.unwrap_or(if is_pcm { 8000.0 } else { 0.0 });
    let mut secondary = false;
    let codec = if is_pcm && bit_depth == 0 {
        infer = Some(PcmInfer {
            le: cid == ebml::CODEC_PCM_LE,
            rate: sr,
            channels: ch,
        });
        Codec::Lpcm
    } else if is_pcm {
        match PcmIn::for_track(cid == ebml::CODEC_PCM_LE, bit_depth) {
            Ok(layout) => {
                pcm = layout;
                Codec::Lpcm
            }
            Err(()) => Codec::Unknown(0),
        }
    } else if cid == ebml::CODEC_HEVC {
        Codec::Hevc
    } else if cid == ebml::CODEC_H264 {
        Codec::H264
    } else if cid == ebml::CODEC_VC1 && !vfw_fourcc_is_foreign(codec_priv.as_deref()) {
        Codec::Vc1
    } else if cid == ebml::CODEC_MPEG2 {
        Codec::Mpeg2
    } else if cid == ebml::CODEC_MPEG1 {
        Codec::Mpeg1
    } else if cid == ebml::CODEC_AV1 {
        Codec::Av1
    } else if cid == ebml::CODEC_AC3 {
        Codec::Ac3
    } else if cid == ebml::CODEC_EAC3 {
        Codec::Ac3Plus
    } else if cid == ebml::CODEC_TRUEHD {
        Codec::TrueHd
    } else if cid == ebml::CODEC_DTS {
        let (codec, express) = dts_codec_from_name(&name);
        secondary = express;
        codec
    } else if cid == ebml::CODEC_AAC {
        Codec::Aac
    } else if cid == ebml::CODEC_MP2 {
        Codec::Mp2
    } else if cid == ebml::CODEC_MP3 {
        Codec::Mp3
    } else if cid == ebml::CODEC_FLAC {
        Codec::Flac
    } else if cid == ebml::CODEC_OPUS {
        Codec::Opus
    } else if cid == ebml::CODEC_PGS {
        Codec::Pgs
    } else if cid == ebml::CODEC_VOBSUB {
        Codec::DvdSub
    } else {
        Codec::Unknown(0)
    };
    let res = video.resolution();
    let pixels = if ttype == ebml::TRACK_TYPE_VIDEO {
        video.off_bucket_size(res)
    } else {
        None
    };
    let field_order = video
        .field_order
        .filter(|_| ttype == ebml::TRACK_TYPE_VIDEO && res.is_interlaced());
    let chs = AudioChannels::from_count(ch);
    // The standard rate within 0.1% of SamplingFrequency; any other rate is Unknown, never a
    // neighbouring bucket.
    let srs = [44100u32, 48000, 88200, 96000, 176400, 192000]
        .into_iter()
        .find(|&hz| (sr - f64::from(hz)).abs() <= f64::from(hz) * 1e-3)
        .map_or(SampleRate::Unknown, SampleRate::from_hz);
    let audio = ttype == ebml::TRACK_TYPE_AUDIO;
    let sample_rate_hz =
        (audio && srs == SampleRate::Unknown && (1.0..=f64::from(u32::MAX)).contains(&sr))
            .then(|| sr.round() as u32);
    // 255 stands for "255 or more".
    let channels =
        (audio && chs == AudioChannels::Unknown && (1..u8::MAX).contains(&ch)).then_some(ch);

    // Map MKV track numbers to BD-TS PIDs, computed in u32 so `0x1100 + (tnum - 2)`
    // can't wrap u16 (a 13-bit PID tops out at 0x1FFF). Only carried track types need one:
    // a dropped type never fails the file.
    let ts_pid = match ttype {
        ebml::TRACK_TYPE_VIDEO | ebml::TRACK_TYPE_AUDIO | ebml::TRACK_TYPE_SUBTITLE => {
            ts_pid_for_track(tnum)?
        }
        _ => 0,
    };

    let probe = MkvProbeTrack {
        number: tnum,
        kind: MkvTrackKind::from_track_type(ttype),
        codec_id: super::demux_sink::escape_controls(&codec_id, &[]),
        language: lang.clone(),
    };
    let cicp = video.cicp();
    let stream = match ttype {
        ebml::TRACK_TYPE_VIDEO => {
            if video.pixel_height == 0 {
                tracing::warn!(
                    target: "mux",
                    track_number = tnum,
                    "the MKV video track declares no PixelHeight; it is read as 480 lines"
                );
            }
            if video.static_hdr {
                tracing::debug!(
                    target: "mux",
                    track_number = tnum,
                    "mkv read-back: the container's HDR10 mastering and light-level values are not carried to the output; the copy in the video stream is kept"
                );
            }
            let is_secondary =
                name.contains("Dolby Vision EL") || name.contains("DV EL") || dv_bl == Some(false);
            Some(crate::disc::Stream::Video(VideoStream {
                pid: ts_pid,
                codec,
                resolution: res,
                frame_rate: default_dur.map_or(FrameRate::Unknown, frame_rate_from_ns),
                hdr: if dv_bl.is_some() {
                    HdrFormat::DolbyVision
                } else {
                    cicp.map_or(HdrFormat::Sdr, |c| hdr_from_transfer(c.transfer))
                },
                color_space: cicp.map_or(ColorSpace::Unknown, |c| {
                    color_space_from_primaries(c.primaries)
                }),
                // The shape travels as a ratio; the coded size, where the bucket is not it, as
                // `DeclaredTrack::pixels`.
                display_aspect: video.display_aspect(res),
                secondary: is_secondary,
                label: name.into(),
                measured_cicp: cicp,
            }))
        }
        ebml::TRACK_TYPE_AUDIO => Some(crate::disc::Stream::Audio(AudioStream {
            pid: ts_pid,
            codec,
            channels: chs,
            language: lang.as_str().into(),
            sample_rate: srs,
            secondary,
            purpose: crate::disc::LabelPurpose::Normal,
            label: name.into(),
        })),
        ebml::TRACK_TYPE_SUBTITLE => Some(crate::disc::Stream::Subtitle(SubtitleStream {
            pid: ts_pid,
            codec,
            language: lang.as_str().into(),
            forced,
            qualifier: crate::disc::LabelQualifier::None,
            // The VobSub `.idx` header, palette included: `mpg://` reads it from here.
            codec_data: codec_priv
                .as_deref()
                .filter(|_| codec == Codec::DvdSub)
                .map(Into::into),
        })),
        _ => None,
    };
    let stream = stream.filter(|_| !enc.undecodable);
    Ok(ParsedTrack {
        stream,
        number: tnum,
        codec_private: codec_priv,
        default_duration_ns: default_dur,
        timing,
        pcm,
        pcm_infer: infer,
        probe,
        channels_unstated,
        declared: DeclaredTrack {
            pid: ts_pid,
            default: flag_default,
            pixels,
            field_order,
            sample_rate_hz,
            channels,
            unread: false,
        },
        decode: enc.frames,
        undecodable: enc.undecodable,
    })
}

// Read-side map from Matroska TrackNumber to the index of the corresponding entry in
// `DiscTitle::streams` (TrackNumber is NOT guaranteed `1..=N`).
#[derive(Default)]
struct TrackTable {
    /// Matroska TrackNumber of `DiscTitle::streams[i]`, indexed by `i`.
    nums: Vec<u16>,
    /// TrackEntry `DefaultDuration` (RFC 9559 §5.1.4.1.13 — nanoseconds per
    /// frame, already in Matroska Ticks = ns), per stream index, when declared.
    /// Used to space the frames of a LACED Block, whose second and later frames
    /// carry an "underdetermined" timestamp per RFC 9559 §10.3.5.
    default_durations: Vec<Option<u64>>,
    timings: Vec<crate::pes::TrackTiming>,
    /// PCM tracks whose samples are rewritten to 24-bit big-endian on read.
    pcm: Vec<Option<PcmIn>>,
    /// PCM tracks whose depth is still to be inferred from their blocks.
    pcm_infer: Vec<Option<PcmInfer>>,
    /// ContentEncodings undone on each frame, per stream index.
    decode: Vec<Vec<Decode>>,
    /// Declared TrackNumbers of a type this reader does not carry; their blocks are skipped.
    ignored: Vec<u16>,
}

impl TrackTable {
    fn push(
        &mut self,
        num: u16,
        default_duration_ns: Option<u64>,
        timing: crate::pes::TrackTiming,
        pcm: Option<PcmIn>,
        infer: Option<PcmInfer>,
        decode: Vec<Decode>,
    ) {
        self.decode.push(decode);
        self.nums.push(num);
        self.timings.push(timing);
        self.default_durations.push(default_duration_ns);
        self.pcm.push(pcm);
        self.pcm_infer.push(infer);
    }

    /// Stream index carrying blocks with this TrackNumber, or `None` when the
    /// file has no such (retained) track.
    fn index_of(&self, num: u64) -> Option<usize> {
        if num == 0 || num > u16::MAX as u64 {
            return None;
        }
        let num = num as u16;
        self.nums.iter().position(|&n| n == num)
    }

    /// Whether a (Simple)Block is content this reader loses: its track was dropped as
    /// undecodable, or its number is one no TrackEntry declares.
    fn is_lost(&self, block: &[u8]) -> bool {
        let (num, _) = block_vint(block);
        let ignored = u16::try_from(num).is_ok_and(|n| self.ignored.contains(&n));
        num != 0 && self.index_of(num).is_none() && !ignored
    }

    /// TrackNumber of a stream index (the inverse of `index_of`).
    fn num_of(&self, idx: usize) -> Option<u16> {
        self.nums.get(idx).copied()
    }

    /// TrackNumbers `1..=n` in stream order — the layout this crate's own writer
    /// emits, and the shape the unit tests exercise.
    #[cfg(test)]
    fn contiguous(n: usize) -> Self {
        Self {
            nums: (1..=n as u16).collect(),
            default_durations: vec![None; n],
            timings: vec![Default::default(); n],
            pcm: vec![None; n],
            pcm_infer: vec![None; n],
            decode: vec![Vec::new(); n],
            ignored: Vec::new(),
        }
    }
}

/// Lacing mode from the 2-bit LACING field of a (Simple)Block flags byte
/// (RFC 9559 §10.1/§10.2: `KEY | Rsvrd | INV | LACING(2) | DIS`, bit 0 = MSB,
/// so the field is `flags & 0x06` shifted right by 1).
const LACING_MASK: u8 = 0x06;
const LACING_NONE: u8 = 0b00;
const LACING_XIPH: u8 = 0b01;
const LACING_FIXED: u8 = 0b10;
const LACING_EBML: u8 = 0b11;

// Read one unsigned EBML VINT (RFC 8794 §4.4) from `d`'s head, returning
// `(value, octet width)`. `None` on truncation or width > 8 octets. Lacing sizes and
// `block_vint`'s track numbers both use it.
fn lace_vint(d: &[u8]) -> Option<(u64, usize)> {
    let first = *d.first()?;
    if first == 0 {
        return None; // width > 8 octets — not representable here
    }
    let width = first.leading_zeros() as usize + 1; // 1..=8
    if d.len() < width {
        return None;
    }
    // Strip the VINT_MARKER bit, then fold in the remaining octets big-endian.
    let mut v = (first as u64) & (0xFFu64 >> width);
    for &b in &d[1..width] {
        v = (v << 8) | b as u64;
    }
    Some((v, width))
}

/// Read one SIGNED EBML lacing VINT. Per RFC 9559 §10.3.3 the signed value is
/// the unsigned VINT value minus `2^((7*n)-1) - 1`, where `n` is the octet width.
fn lace_svint(d: &[u8]) -> Option<(i64, usize)> {
    let (v, width) = lace_vint(d)?;
    // width <= 8 → 7*8-1 = 55, so both the bias and `v` (at most 2^56-1) are
    // exactly representable in i64; no overflow is possible here.
    let bias = (1i64 << (7 * width as u32 - 1)) - 1;
    Some(((v as i64) - bias, width))
}

// Split a LACED (Simple)Block's body into frame payloads per RFC 9559 §10.3. `None` on a
// malformed lacing header — caller MUST reject the block, not treat it as one frame.
pub(crate) fn split_lacing(lacing: u8, body: &[u8]) -> Option<Vec<&[u8]>> {
    let (&count_minus_one, rest) = body.split_first()?;
    let n = count_minus_one as usize + 1;

    // Sizes of the first n-1 frames; the last frame's size is deduced from what
    // remains in the Block (RFC 9559 §10.3.2/§10.3.3).
    let mut sizes: Vec<usize> = Vec::with_capacity(n);
    let mut pos = 0usize;
    match lacing {
        LACING_FIXED => {
            // §10.3.4: no sizes are stored; every frame MUST have the same size,
            // deduced from the Block's total size. A body that does not divide
            // evenly is malformed.
            if rest.len() % n != 0 {
                return None;
            }
            let each = rest.len() / n;
            // `each == 0` is malformed, not "n empty frames" — 0 % n == 0 passes the
            // divisibility check above, and `chunks` on an empty slice yields nothing,
            // so unrejected this silently dropped the whole lace with no error.
            if each == 0 {
                return None;
            }
            return Some(rest.chunks(each).take(n).collect());
        }
        LACING_XIPH => {
            // §10.3.2: each size is a run of 0xFF octets (255 each) terminated
            // by an octet below 255 (which may itself be 0).
            for _ in 0..n - 1 {
                let mut sz = 0usize;
                loop {
                    let b = *rest.get(pos)?;
                    pos += 1;
                    sz = sz.checked_add(b as usize)?;
                    if b != 0xFF {
                        break;
                    }
                }
                sizes.push(sz);
            }
        }
        LACING_EBML => {
            // §10.3.3: the first size is an unsigned VINT; each later size is a
            // SIGNED VINT holding the difference from the previous size.
            if n >= 2 {
                let (first, w) = lace_vint(rest.get(pos..)?)?;
                pos += w;
                let mut prev = i64::try_from(first).ok()?;
                sizes.push(usize::try_from(prev).ok()?);
                for _ in 0..n - 2 {
                    let (delta, w) = lace_svint(rest.get(pos..)?)?;
                    pos += w;
                    prev = prev.checked_add(delta)?;
                    sizes.push(usize::try_from(prev).ok()?);
                }
            }
        }
        _ => return None,
    }

    // Carve the frames out of the bytes after the size table. The declared sizes
    // must fit inside what remains, with the remainder going to the last frame.
    let payload = rest.get(pos..)?;
    let declared: usize = sizes.iter().try_fold(0usize, |a, &s| a.checked_add(s))?;
    let last = payload.len().checked_sub(declared)?;
    sizes.push(last);

    let mut out = Vec::with_capacity(n);
    let mut at = 0usize;
    for sz in sizes {
        let end = at.checked_add(sz)?;
        out.push(payload.get(at..end)?);
        at = end;
    }
    Some(out)
}

// `parse_block_counted` on a borrowed block, without the loss list.
#[cfg(test)]
fn parse_block(
    block: &[u8],
    cluster_ts_ticks: i64,
    ts_scale_ns: i64,
    tracks: &TrackTable,
    duration_ns: Option<u64>,
) -> io::Result<Vec<crate::pes::PesFrame>> {
    let mut refused_left = MAX_REFUSED_INFLATE;
    parse_block_counted(
        block.to_vec(),
        cluster_ts_ticks,
        ts_scale_ns,
        tracks,
        duration_ns,
        &mut refused_left,
        &mut false,
    )
    .map(|(f, _)| f)
}

// `parse_block_raw` plus the encoded sizes of frames whose ContentEncoding could not be undone
// (corrupt zlib, past the size cap): those frames are dropped, never passed on raw.
fn parse_block_counted(
    block: Vec<u8>,
    cluster_ts_ticks: i64,
    ts_scale_ns: i64,
    tracks: &TrackTable,
    duration_ns: Option<u64>,
    refused_left: &mut usize,
    warned: &mut bool,
) -> io::Result<(Vec<crate::pes::PesFrame>, Vec<u64>)> {
    let frames = parse_block_raw(
        block,
        cluster_ts_ticks,
        ts_scale_ns,
        tracks,
        duration_ns,
        warned,
    )?;
    let mut kept = Vec::with_capacity(frames.len());
    let mut lost = Vec::new();
    // One decoded-size budget for the whole block: a laced block's frames share it, so
    // 256 frames each inflating to the cap cannot hold 256x the cap at once.
    let mut budget = MAX_BLOCK_SIZE as usize;
    for mut f in frames {
        if let Some(steps) = tracks.decode.get(f.track).filter(|s| !s.is_empty()) {
            let len = f.data.len() as u64;
            let paid = (len as usize).saturating_mul(MAX_DEFLATE_RATIO);
            let put_back: usize = (steps.iter())
                .map(|s| match s {
                    Decode::Prefix(p) => p.len(),
                    Decode::Zlib => 0,
                })
                .sum();
            // Stripped headers far larger than the frame they belong to are charged like a zlib bomb.
            let padded = put_back.saturating_sub(paid);
            // Plain header stripping goes on after the budget is used.
            if *refused_left == 0 && (padded > 0 || steps.iter().any(|s| matches!(s, Decode::Zlib)))
            {
                lost.push(len);
                continue;
            }
            match decode_content(steps, std::mem::take(&mut f.data), budget) {
                Ok((d, work)) => {
                    budget = budget.saturating_sub(work.max(d.len()));
                    // What the steps inflated beyond the frame they gave was thrown away.
                    let kept = d.len().saturating_mul(steps.len());
                    // Charged: what was inflated beyond the frame, or beyond what the block's
                    // own bytes can give.
                    let unpaid = work.saturating_sub(kept).max(work.saturating_sub(paid));
                    *refused_left = refused_left.saturating_sub(unpaid.saturating_add(padded));
                    f.data = d;
                }
                Err(work) => {
                    budget = budget.saturating_sub(work);
                    *refused_left = refused_left.saturating_sub(work.saturating_add(padded));
                    lost.push(len);
                    continue;
                }
            }
        }
        if let Some(Some(layout)) = tracks.pcm.get(f.track) {
            f.data = layout.to_be24(&f.data);
        }
        kept.push(f);
    }
    Ok((kept, lost))
}

// Parse a (Simple)Block payload into zero or more PesFrames: zero means SKIPPED (too
// short/track 0/undeclared TrackNumber), >1 means LACED, `Err` means a malformed lacing header.
fn parse_block_raw(
    block: Vec<u8>,
    cluster_ts_ticks: i64,
    ts_scale_ns: i64,
    tracks: &TrackTable,
    duration_ns: Option<u64>,
    warned: &mut bool,
) -> io::Result<Vec<crate::pes::PesFrame>> {
    if block.len() < 4 {
        return Ok(Vec::new());
    }
    let (track, vl) = block_vint(&block);
    if vl + 3 > block.len() {
        return Ok(Vec::new());
    }
    // Track 0 is invalid (RFC 9559 §5.1.4.1.1: "range: not 0"). block_vint also
    // returns 0 for an undecodable VINT, so a corrupt/zero-track block
    // must be skipped rather than attributed to the first stream.
    if track == 0 {
        return Ok(Vec::new());
    }

    let rel_ts = i16::from_be_bytes([block[vl], block[vl + 1]]);
    let flags = block[vl + 2];
    let keyframe = flags & 0x80 != 0;
    // saturating_add: a hostile CLUSTER_TIMESTAMP near i64::MAX plus a positive
    // rel_ts would overflow (panic in debug, wrap in release) — done before the
    // saturating_mul below so the sum is fully bounded on adversarial input.
    let pts_ticks = cluster_ts_ticks.saturating_add(rel_ts as i64);
    // saturating_mul: a hostile CLUSTER_TIMESTAMP could push pts_ticks near
    // i64::MAX, where ticks→ns would overflow and panic in debug builds.
    let base_pts = pts_ticks.saturating_mul(ts_scale_ns);

    // Blocks for tracks this file does not declare (or whose TrackType this
    // reader dropped) are skipped. Resolved through the real TrackNumber→index
    // map, NOT `TrackNumber - 1`.
    let Some(track_idx) = tracks.index_of(track) else {
        return Ok(Vec::new());
    };

    let lacing = (flags & LACING_MASK) >> 1;
    if lacing == LACING_NONE {
        // The block's own buffer becomes the frame: only its header is taken off.
        let mut data = block;
        data.drain(..vl + 3);
        return Ok(vec![crate::pes::PesFrame {
            discard_padding_ns: 0,
            coding: None,
            source: None,
            track: track_idx,
            pts: base_pts,
            keyframe,
            data,
            duration_ns,
        }]);
    }
    let body = &block[vl + 3..];

    let Some(laced) = split_lacing(lacing, body) else {
        tracing::debug!(
            target: "mux",
            track_number = track,
            lacing,
            body_len = body.len(),
            "mkv read-back: malformed lacing header in a (Simple)Block; the frame \
             boundaries are unknowable, so the block is rejected rather than passed \
             downstream as one mangled frame"
        );
        // Its own code: the reader drops the block and goes on.
        return Err(crate::error::Error::MkvLacingInvalid.into());
    };

    // RFC 9559 §10.3.5: a Block's timestamp applies to the FIRST laced frame only;
    // later frames are "underdetermined" but contiguous. Recover spacing from the
    // track's DefaultDuration when declared, else BlockDuration divided across the lace.
    let count = laced.len().max(1) as u64;
    let per_frame_ns = tracks
        .default_durations
        .get(track_idx)
        .copied()
        .flatten()
        .or_else(|| duration_ns.map(|d| d / count));
    if per_frame_ns.is_none() && laced.len() > 1 && first_time(warned) {
        tracing::warn!(
            target: "mux",
            track_number = track,
            frames = laced.len(),
            "mkv read-back: laced Block on a track with neither DefaultDuration nor \
             BlockDuration; the laced frames share one timestamp because the source \
             declares nothing to derive their spacing from (RFC 9559 §10.3.5)"
        );
    }

    let mut out = Vec::with_capacity(laced.len());
    for (i, data) in laced.into_iter().enumerate() {
        let step = per_frame_ns
            .unwrap_or(0)
            .saturating_mul(i as u64)
            .min(i64::MAX as u64) as i64;
        out.push(crate::pes::PesFrame {
            discard_padding_ns: 0,
            coding: None,
            source: None,
            track: track_idx,
            pts: base_pts.saturating_add(step),
            keyframe,
            data: data.to_vec(),
            // A laced Block's BlockDuration covers the WHOLE lace, so the
            // per-frame duration is the derived spacing, not the block's.
            duration_ns: per_frame_ns,
        });
    }
    Ok(out)
}

// Block TrackNumber VINT (1..=8 octets); `(0, 1)` for an undecodable one, `(0, 0)` when empty.
fn block_vint(d: &[u8]) -> (u64, usize) {
    if d.is_empty() {
        return (0, 0);
    }
    lace_vint(d).unwrap_or((0, 1))
}

// A (Simple)Block too short for its header or naming TrackNumber 0: never a frame.
fn block_is_malformed(block: &[u8]) -> bool {
    let (track, vl) = block_vint(block);
    block.len() < 4 || track == 0 || vl + 3 > block.len()
}

#[cfg(test)]
#[path = "mkvstream_tests.rs"]
mod tests;

// Read-back of TrackEntry metadata that a remux must carry to its output.
#[cfg(test)]
#[path = "mkvstream_readback_tests.rs"]
mod readback_tests;
