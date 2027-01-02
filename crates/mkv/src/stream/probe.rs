//! The public header probe: what a Matroska file declares, without reading a cluster.

use super::ebml_read::{
    checked_size, cut_short, for_each_child, read_uint_bounded, segment_size, skip_bytes,
};
use super::header::parse_mkv_header;
use crate::ebml;
use std::io::{self, Read, Seek as _};

/// What a Matroska file declares about itself, read by [`probe_mkv`] from the
/// Info and Tracks elements alone (no cluster is read).
///
/// `muxing_app` / `writing_app` name the program that wrote the file; for
/// freemkv output they carry its version (see [`parse_freemkv_version`]).
/// What the file does not state is `None`.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct MkvProbe {
    /// The library that wrote the file.
    pub muxing_app: Option<String>,
    /// The program that wrote the file.
    pub writing_app: Option<String>,
    /// The length the file states, in seconds.
    pub duration_secs: Option<f64>,
    /// The title of the film.
    pub title: Option<String>,
    /// The tracks, in the order of the file.
    pub tracks: Vec<MkvProbeTrack>,
    /// TimestampScale in nanoseconds per tick (Matroska default 1 000 000).
    pub timestamp_scale: u64,
    /// The latest time that the seek index names: the film is at least that long. Only
    /// [`probe_mkv_with_cues`] looks for it.
    pub last_cue_secs: Option<f64>,
}

/// One TrackEntry as declared in the Tracks element.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MkvProbeTrack {
    /// TrackNumber, by which the blocks name it.
    pub number: u16,
    /// Video, audio, subtitle or another type.
    pub kind: MkvTrackKind,
    /// CodecID, such as `V_MPEGH/ISO/HEVC`.
    pub codec_id: String,
    /// The language code; `eng` where the file states none, as Matroska has it.
    pub language: String,
}

/// Matroska TrackType.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MkvTrackKind {
    /// Pictures.
    Video,
    /// Sound.
    Audio,
    /// Subtitles, as text or as pictures.
    Subtitle,
    /// Any other TrackType, by its number.
    Other(u64),
}

impl MkvTrackKind {
    pub(super) fn from_track_type(t: u64) -> Self {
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
/// (unfinished, or cut short) is `Error::Invalid`; [`probe_mkv`] still reads its header.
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
        return Err(crate::Error::Invalid.into());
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
            return Err(crate::Error::Invalid.into());
        }
        r.seek(io::SeekFrom::Start(pos))?;
    }
    let Some(rel) = cues_pos else {
        return Ok(None);
    };
    let at = seg_start.saturating_add(rel);
    if i64::try_from(at).is_err() {
        return Err(crate::Error::Invalid.into());
    }
    r.seek(io::SeekFrom::Start(at))?;
    let (id, size, _) = ebml::read_element_header(r)?;
    if id != ebml::CUES || size == u64::MAX {
        return Err(crate::Error::Invalid.into());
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
