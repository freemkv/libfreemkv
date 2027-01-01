//! Read side: walk the Clusters into frames, in PTS order.

use super::block::{Group, block_is_malformed, block_vint, parse_block_counted, read_block_group};
use super::ebml_read::{
    MAX_BLOCK_SIZE, checked_size, cut_short, is_bad_data, is_bad_lace, is_truncation,
    read_uint_bounded, skip_bytes,
};
use super::read_state::{Element, SILENT_TRACKS, first_time, is_segment_or_cluster_child};
use super::{MkvStream, Mode};
use crate::disc::Stream;
use crate::mux::ebml;
use std::io::{self, Read};

impl MkvStream {
    // `read_parsed` for a read-ahead at open: a fault is held for `read`, a Stop is not.
    pub(super) fn read_ahead(&mut self) -> io::Result<Option<crate::pes::PesFrame>> {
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
                    let counted = stream.is_some_and(super::super::mkv::is_mappable);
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
    fn vfw_pts(&mut self) -> Option<&mut super::super::vfw_pts::VfwPts> {
        match &mut self.mode {
            Mode::Read(rs) => rs.vfw_pts.as_mut(),
            Mode::Write(_) => None,
        }
    }
}

impl MkvStream {
    // The next frame, in PTS order where the source's blocks are not.
    pub(super) fn read_ordered(&mut self) -> io::Result<Option<crate::pes::PesFrame>> {
        if self.vfw_pts().is_none() {
            return self.read_parsed();
        }
        // A VC-1 VfW track's blocks are decode-ordered: frames leave once their PTS is
        // rebuilt, every track in read order.
        loop {
            if let Some(frame) = self.vfw_pts().and_then(super::super::vfw_pts::VfwPts::pop) {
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
