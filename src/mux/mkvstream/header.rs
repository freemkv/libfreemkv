//! Read side: parse the EBML header, Info, Tracks and Chapters.

use super::ebml_read::{
    Counted, MAX_CODEC_PRIVATE_TOTAL, for_each_child, is_truncation, read_float_bounded,
    read_header_text, read_text, read_uint_bounded, read_uint_or, segment_size, skip_bytes,
};
use super::probe::{MkvProbe, MkvProbeTrack};
use super::track::{MAX_TRACK_ENTRIES, TrackTable, assign_free_pids, is_own_app, parse_track};
use crate::disc::*;
use crate::mux::ebml;
use std::io::{self, Read};

// Parsed Info + Tracks. `ts_scale_ns` feeds the frame read path; `tracks` maps Matroska
// TrackNumbers onto `DiscTitle::streams` indices; `probe` is the public header view.
pub(super) struct MkvHeader {
    pub(super) title: crate::disc::DiscTitle,
    pub(super) codec_privates: Vec<(u16, Vec<u8>)>,
    pub(super) ts_scale_ns: i64,
    pub(super) tracks: TrackTable,
    pub(super) probe: MkvProbe,
    /// Bytes read so far.
    pub(super) pos: u64,
    /// Furthest end a sized Segment or Cluster declares, in bytes from the start; `None` when
    /// unknown.
    pub(super) declared_end: Option<u64>,
    /// End of the sized Segment, and of the sized Cluster being read, in bytes from the start.
    pub(super) segment_end: Option<u64>,
    pub(super) cluster_end: Option<u64>,
}

// ── MKV header parsing (read side) ────────────────────────────

// Reads the EBML header, then the Segment's Info + Tracks. With `want_chapters` it runs on to
// the first Cluster to find Chapters (best effort); without, it stops once Info + Tracks are read.
pub(super) fn parse_mkv_header(r: &mut impl Read, want_chapters: bool) -> io::Result<MkvHeader> {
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
        d.pid = super::super::m2ts::stream_pid(s);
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
pub(super) const MAX_CHAPTERS: usize = 4096;
/// Largest Chapters body that is parsed; a bigger one is skipped.
pub(super) const MAX_CHAPTERS_BYTES: u64 = 4 * 1024 * 1024;

// Read a Chapters body of `size` bytes into memory; over the cap it is skipped (empty).
pub(super) fn read_chapters_buf(r: &mut impl Read, size: u64) -> io::Result<Vec<u8>> {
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
pub(super) fn parse_chapters(body: &[u8]) -> io::Result<Vec<Chapter>> {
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
