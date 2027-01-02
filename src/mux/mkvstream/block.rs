//! (Simple)Block and BlockGroup parsing, lacing included.

use super::content_encoding::{Decode, decode_content};
#[cfg(test)]
use super::ebml_read::MAX_REFUSED_INFLATE;
use super::ebml_read::{
    MAX_BLOCK_SIZE, MAX_DEFLATE_RATIO, checked_size, for_each_child, read_uint_bounded, skip_bytes,
};
use super::read_state::first_time;
use super::track::TrackTable;
use crate::mux::ebml;
use std::io::{self, Read};

// A BlockGroup's children.
#[derive(Default)]
pub(super) struct Group {
    pub(super) block: Option<Vec<u8>>,
    pub(super) duration_ticks: Option<u64>,
    // Keyframe-ness of a BlockGroup is carried ONLY by ReferenceBlock's
    // presence — SimpleBlock's 0x80 bit is reserved (always 0) here,
    // so reading it broke every MPEG-2 frame (always this path).
    pub(super) has_reference: bool,
    pub(super) discard_padding_ns: i64,
    // BlockAdditions (count, bytes), tallied only if the Block itself is kept.
    pub(super) additions: (u64, u64),
}

// Read the `size`-byte body of a BlockGroup.
pub(super) fn read_block_group(r: &mut impl Read, size: u64) -> io::Result<Group> {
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

/// Lacing mode from the 2-bit LACING field of a (Simple)Block flags byte
/// (RFC 9559 §10.1/§10.2: `KEY | Rsvrd | INV | LACING(2) | DIS`, bit 0 = MSB,
/// so the field is `flags & 0x06` shifted right by 1).
const LACING_MASK: u8 = 0x06;
const LACING_NONE: u8 = 0b00;
const LACING_XIPH: u8 = 0b01;
pub(super) const LACING_FIXED: u8 = 0b10;
pub(super) const LACING_EBML: u8 = 0b11;

// Read one unsigned EBML VINT (RFC 8794 §4.4) from `d`'s head, returning
// `(value, octet width)`. `None` on truncation or width > 8 octets. Lacing sizes and
// `block_vint`'s track numbers both use it.
pub(super) fn lace_vint(d: &[u8]) -> Option<(u64, usize)> {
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
pub(super) fn lace_svint(d: &[u8]) -> Option<(i64, usize)> {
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
pub(super) fn parse_block(
    block: &[u8],
    cluster_ts_ticks: i64,
    ts_scale_ns: i64,
    tracks: &TrackTable,
    duration_ns: Option<u64>,
) -> io::Result<Vec<crate::packetizer::Frame>> {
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

// A block's frames, and the sizes of those that could not be undone.
pub(super) type Undone = (Vec<crate::packetizer::Frame>, Vec<u64>);

// `parse_block_raw` plus the encoded sizes of frames whose ContentEncoding could not be undone
// (corrupt zlib, past the size cap): those frames are dropped, never passed on raw.
pub(super) fn parse_block_counted(
    block: Vec<u8>,
    cluster_ts_ticks: i64,
    ts_scale_ns: i64,
    tracks: &TrackTable,
    duration_ns: Option<u64>,
    refused_left: &mut usize,
    warned: &mut bool,
) -> io::Result<Undone> {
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
        let row = tracks.rows.get(f.track);
        if let Some(steps) = row.map(|t| &t.decode).filter(|s| !s.is_empty()) {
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
        if let Some(layout) = row.and_then(|t| t.pcm) {
            f.data = layout.to_be24(&f.data);
        }
        kept.push(f);
    }
    Ok((kept, lost))
}

// Parse a (Simple)Block payload into zero or more Frames: zero means SKIPPED (too
// short/track 0/undeclared TrackNumber), >1 means LACED, `Err` means a malformed lacing header.
fn parse_block_raw(
    block: Vec<u8>,
    cluster_ts_ticks: i64,
    ts_scale_ns: i64,
    tracks: &TrackTable,
    duration_ns: Option<u64>,
    warned: &mut bool,
) -> io::Result<Vec<crate::packetizer::Frame>> {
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
        return Ok(vec![crate::packetizer::Frame {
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
        .rows
        .get(track_idx)
        .and_then(|t| t.default_duration_ns)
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
        out.push(crate::packetizer::Frame {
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
pub(super) fn block_vint(d: &[u8]) -> (u64, usize) {
    if d.is_empty() {
        return (0, 0);
    }
    lace_vint(d).unwrap_or((0, 1))
}

// A (Simple)Block too short for its header or naming TrackNumber 0: never a frame.
pub(super) fn block_is_malformed(block: &[u8]) -> bool {
    let (track, vl) = block_vint(block);
    block.len() < 4 || track == 0 || vl + 3 > block.len()
}
