//! Holding, timing and writing blocks and clusters.

use super::state::{CuePoint, Tally};
use super::{BLOCK_ADD_ID_VALUE_MVC, DtsDeriver, MkvMuxer, TIMESTAMP_SCALE_NS, ebml};
use std::io::{self, Seek, Write};

// Most size and duration patches held for `finish()`. A full list is written out at once;
// a film has at most some tens of thousands.
const MAX_HELD_PATCHES: usize = 1 << 16;
// Most cues held: 145 hours at the closest spacing of 2 s. Past it every second one is dropped.
const MAX_CUES: usize = 1 << 18;

// A subtitle block whose end is unknown ends at the next block on its track (written by
// `finish`), or after this cap: a PGS display set, and a VobSub SPU with no stop command.
// Both values keep the field 3 bytes wide.
pub(super) const PGS_OPEN_END_TICKS: u64 = 300_000;
pub(super) const VOBSUB_OPEN_END_TICKS: u64 = 100_000;

// VobSub SP_DCSQ delays count 1024 ticks of the 90 kHz clock.
pub(super) const SPU_DELAY_NS: u64 = 1024 * 1_000_000_000 / 90_000;

// Display time of a VobSub SPU: the delay of its first STP_DSP (0x02) command,
// walking the SP_DCSQ chain. `None` when the SPU has no stop or is malformed.
pub(super) fn vobsub_display_ns(spu: &[u8]) -> Option<u64> {
    let be16 = |at| {
        Some(usize::from(u16::from_be_bytes(
            *spu.get(at..)?.first_chunk()?,
        )))
    };
    let mut dcsq = be16(2)?;
    // Forward only, and a DCSQ ends where the next one starts: each byte is looked at once.
    loop {
        let delay = be16(dcsq)? as u64;
        let next = be16(dcsq + 2)?;
        let end = if next > dcsq { next } else { spu.len() };
        let mut at = dcsq + 4;
        while at < end {
            let args = match *spu.get(at)? {
                0x02 => return Some(delay * SPU_DELAY_NS),
                0x00 | 0x01 => 0,
                0x03 | 0x04 => 2,
                0x05 => 6,
                0x06 => 4,
                0x07 => be16(at + 1)?,
                _ => break,
            };
            at += 1 + args;
        }
        // The last DCSQ points at itself; one that points back is malformed.
        if next <= dcsq {
            return None;
        }
        dcsq = next;
    }
}

// Nominal new-cluster interval (2 s) in TimestampScale ticks; a keyframe only opens a new
// cluster once this much has elapsed.
const CLUSTER_DURATION_TICKS: i64 = 2_000 * 1_000_000 / TIMESTAMP_SCALE_NS;

// Maximum block-relative timestamp in the signed 16-bit SimpleBlock/Block field; a frame
// outside this forces a new cluster so `as i16` never wraps.
pub(super) const MAX_BLOCK_REL: i64 = i16::MAX as i64;
// Minimum block-relative timestamp expressible in the signed 16-bit field.
const MIN_BLOCK_REL: i64 = i16::MIN as i64;

// Offset added to every 90 kHz PTS handed to a VfW deriver: the continuous timeline can
// start near 0, where the deriver's below-zero clamp would bend the first DTS. One PTS
// wrap keeps every value positive; it is removed again from the DTS returned.
pub(super) const VFW_DTS_BIAS_90K: i64 = 1 << 33;

// Start-up hold caps, as the M2TS and mpg sinks use (design §2.3 "1 s of IR timeline or
// 64 MiB"): past them a VfW window resolves over what it holds. The byte and frame caps
// also bound the blocks held ahead of the first keyframe.
const DTS_HOLD_CAP_NS: i64 = 1_000_000_000;
const DTS_HOLD_CAP_BYTES: usize = 64 * 1024 * 1024;
// Frames, too: each costs more memory than its payload, and a flood of tiny ones can share
// one timestamp.
const DTS_HOLD_CAP_FRAMES: usize = 65_536;

// Without video: how long other tracks wait for the sound driver before they open the output.
const SOUND_WAIT_NS: i64 = 1_000_000_000;

// How far ahead a timestamp must jump to be suspected of damage: in a VfW track's pictures, and
// in the blocks of every track except a PTS-stamped primary video (so a second video track too).
// A corrupt one is off by minutes, sparse WVC1 by seconds.
const TS_JUMP_SECS: i64 = packetizer::timeline::FORWARD_JUMP_NS / NS_PER_SEC;
pub(super) const NS_PER_SEC: i64 = 1_000_000_000;

// A seam-planned title whose first sample lies further than this after its IN lost its opening.
const LOST_OPENING_TICKS: i64 =
    packetizer::timeline::DISCONTINUITY_BACKSTEP_NS / TIMESTAMP_SCALE_NS;

// Blocks after which a jump that has not come back is a real gap; damage runs are short.
const TS_JUMP_BLOCKS: u32 = packetizer::timeline::JUMP_PICTURES;

/// Finds a damaged timestamp far ahead in one track's decode-order timestamps: they jump
/// forward by more than [`TS_JUMP_SECS`], then come back to within a second of where the
/// jump began. Anything else in between is more damage, or a real gap.
#[derive(Clone, Default)]
pub(super) struct ForwardJump {
    /// Largest timestamp taken as good so far.
    max: Option<i64>,
    /// An open jump: the largest timestamp before it, and the blocks seen since.
    jump: Option<(i64, u32)>,
}

impl ForwardJump {
    /// Takes the next timestamp, in units of which `second` make a second. `Some(limit)`
    /// when it shows that the ones above `limit` were damaged.
    pub(super) fn push(&mut self, ts: i64, second: i64) -> Option<i64> {
        let max = *self.max.get_or_insert(ts);
        self.max = Some(max.max(ts));
        if let Some((before, seen)) = self.jump {
            if ts.saturating_sub(before).saturating_abs()
                <= second * packetizer::timeline::JUMP_RETURN_NS / NS_PER_SEC
            {
                self.jump = None;
                self.max = Some(before.max(ts));
                return Some(before);
            }
            self.jump = (seen < TS_JUMP_BLOCKS).then_some((before, seen + 1));
        } else if ts > max.saturating_add(TS_JUMP_SECS * second) {
            self.jump = Some((max, 0));
        }
        None
    }
}

/// Borrowed frame payload passed to `MkvMuxer::write_block`.
#[derive(Clone, Copy)]
pub(super) struct BlockRef<'a> {
    pub(super) track_idx: usize,
    pub(super) pts_ns: i64,
    pub(super) keyframe: bool,
    pub(super) data: &'a [u8],
    pub(super) duration_ns: Option<u64>,
    pub(super) block_additional: Option<&'a [u8]>,
    pub(super) discard_padding_ns: i64,
}

/// A kept frame held back: while a VfW deriver's start-up window is open, or ahead of the first
/// keyframe.
pub(super) struct HeldBlock {
    pub(super) track_idx: usize,
    /// PTS on the continuous timeline (ns).
    pub(super) pts_ns: i64,
    pub(super) keyframe: bool,
    pub(super) data: Vec<u8>,
    pub(super) duration_ns: Option<u64>,
    pub(super) block_additional: Option<Vec<u8>>,
    pub(super) discard_padding_ns: i64,
}

impl BlockRef<'_> {
    pub(super) fn held(&self) -> HeldBlock {
        HeldBlock {
            track_idx: self.track_idx,
            pts_ns: self.pts_ns,
            keyframe: self.keyframe,
            data: self.data.to_vec(),
            duration_ns: self.duration_ns,
            block_additional: self.block_additional.map(<[u8]>::to_vec),
            discard_padding_ns: self.discard_padding_ns,
        }
    }
}

impl HeldBlock {
    // What it holds in memory.
    pub(super) fn bytes(&self) -> usize {
        self.data.len() + self.block_additional.as_ref().map_or(0, Vec::len)
    }

    fn block(&self) -> BlockRef<'_> {
        BlockRef {
            track_idx: self.track_idx,
            pts_ns: self.pts_ns,
            keyframe: self.keyframe,
            data: &self.data,
            duration_ns: self.duration_ns,
            block_additional: self.block_additional.as_deref(),
            discard_padding_ns: self.discard_padding_ns,
        }
    }
}

/// Nanoseconds to timestamp ticks, at least 1 so a duration never truncates to 0.
fn duration_ticks_of(ns: u64) -> u64 {
    (ns as i64 / TIMESTAMP_SCALE_NS).max(1) as u64
}

// Force a per-track block timestamp to be strictly later than `prev` (the track's last
// timestamp, `None` for the first frame); never moves it earlier.
pub(super) fn monotonic_ts(prev: Option<i64>, pts_ticks: i64) -> i64 {
    match prev {
        Some(p) => pts_ticks.max(p.saturating_add(1)),
        None => pts_ticks,
    }
}

// Per-track block timestamp: a track in presentation order (`reordered`: video stamped with
// PTS) is UNCHANGED, as B-frame PTS legitimately steps back. Audio, subtitles and a VfW
// track's DTS get the monotonic nudge.
pub(super) fn block_ts(reordered: bool, prev: Option<i64>, pts_ticks: i64) -> i64 {
    if reordered {
        pts_ticks
    } else {
        monotonic_ts(prev, pts_ticks)
    }
}

// A track number as an EBML VINT of 1 to 3 bytes, without an allocation.
pub(super) fn track_vint(track_num: usize) -> ([u8; 3], usize) {
    let [.., high, mid, low] = track_num.to_be_bytes();
    if track_num < 0x80 {
        ([0x80 | low, 0, 0], 1)
    } else if track_num < 0x4000 {
        ([0x40 | mid, low, 0], 2)
    } else {
        debug_assert!(
            track_num < 0x20_0000,
            "track number {track_num} exceeds the 21-bit 3-byte EBML VINT range"
        );
        ([0x20 | high, mid, low], 3)
    }
}

// The head of a SimpleBlock or Block (`id`) whose `data_len` bytes of frame follow.
fn block_head(
    w: &mut impl Write,
    id: u32,
    track_num: usize,
    relative_ts: i16,
    flags: u8,
    data_len: usize,
) -> io::Result<()> {
    let (number, number_len) = track_vint(track_num);
    ebml::write_id(w, id)?;
    ebml::write_size(w, (number_len + 2 + 1 + data_len) as u64)?;
    w.write_all(&number[..number_len])?;
    w.write_all(&relative_ts.to_be_bytes())?;
    w.write_all(&[flags])
}

impl<W: Write + Seek> MkvMuxer<W> {
    // The frame path's writer: counts what it writes into `pos`.
    fn out(&mut self) -> Tally<'_, W> {
        Tally {
            w: &mut self.writer,
            pos: &mut self.pos,
        }
    }

    // Whether a VfW track's deriver still waits for the unit that resolves its window.
    pub(super) fn vfw_dts_pending(&self) -> bool {
        self.vfw_dts.iter().flatten().any(DtsDeriver::pending)
    }

    pub(super) fn hold_block(&mut self, held: HeldBlock) {
        self.dts_hold_bytes += held.bytes();
        let (lo, hi) = self.dts_hold_span.unwrap_or((held.pts_ns, held.pts_ns));
        self.dts_hold_span = Some((lo.min(held.pts_ns), hi.max(held.pts_ns)));
        self.dts_hold.push_back(held);
    }

    pub(super) fn dts_hold_over_cap(&self) -> bool {
        let span = (self.dts_hold_span).map_or(0, |(lo, hi)| hi.saturating_sub(lo));
        span > DTS_HOLD_CAP_NS
            || self.dts_hold_bytes > DTS_HOLD_CAP_BYTES
            || self.dts_hold.len() > DTS_HOLD_CAP_FRAMES
    }

    // Replay the held frames through the block writer, in arrival order.
    pub(super) fn drain_dts_hold(&mut self) -> io::Result<()> {
        self.dts_hold_bytes = 0;
        self.dts_hold_span = None;
        while let Some(h) = self.dts_hold.pop_front() {
            self.write_block(&h.block())?;
        }
        Ok(())
    }

    // The block timestamp (ns) of `track_idx`'s next frame at `pts_ns`: its DTS on a VfW
    // track (the deriver's decision for the oldest frame not yet written), else its PTS.
    // A frame whose DTS equals its PTS (`Some(None)`) keeps its exact PTS.
    fn block_time_ns(&mut self, track_idx: usize, pts_ns: i64) -> i64 {
        let Some(d) = self.vfw_dts.get_mut(track_idx).and_then(Option::as_mut) else {
            return pts_ns;
        };
        let resolved = d.pop();
        debug_assert!(
            resolved.is_some(),
            "a VfW frame is written only once its DTS is resolved"
        );
        match resolved.flatten() {
            Some(dts) => packetizer::codec::pts_to_ns(dts - VFW_DTS_BIAS_90K),
            None => pts_ns,
        }
    }

    // Timestamps of `track_idx` above `limit` proved damaged: drop their cues. The damage is at
    // most some tens of blocks old, so only the newest cues are looked at.
    pub(super) fn drop_damaged_cues(&mut self, track_idx: usize, limit: i64) {
        const NEWEST: usize = 1024;
        let track = track_idx + 1;
        let from = self.cues.len().saturating_sub(NEWEST);
        let newest = self.cues.split_off(from);
        self.cues.extend(
            newest
                .into_iter()
                .filter(|c| c.track != track || c.timestamp_ticks <= limit),
        );
        if track_idx == self.cluster_driver() {
            self.last_key_cue_ticks = self.cues[from..]
                .iter()
                .rev()
                .find(|c| c.track == track)
                .map(|c| c.timestamp_ticks);
        }
    }

    // The muxed runtime: the latest block end of any track.
    pub(super) fn runtime_ticks(&self) -> i64 {
        self.max_block_ticks.iter().copied().max().unwrap_or(0)
    }

    // The track whose keyframes open clusters.
    pub(super) fn cluster_driver(&self) -> usize {
        self.primary_video_track.unwrap_or(self.sound_driver)
    }

    // The opening of the title is missing: time 0 stays the clip's IN.
    fn lost_opening(&self, first: i64) -> bool {
        first > LOST_OPENING_TICKS && self.continuity.seams.is_some()
    }

    // Without video: open on the earliest held keyframe; the rest follows in arrival order.
    pub(super) fn open_from_held(&mut self) -> io::Result<()> {
        let first = (self.pre_key.iter().enumerate())
            .filter(|(_, h)| h.keyframe)
            .min_by_key(|(_, h)| h.pts_ns)
            .map(|(i, _)| i);
        let Some(h) = first.and_then(|i| self.pre_key.remove(i)) else {
            return Ok(());
        };
        let before = self.pre_key.len();
        self.pre_key.retain(|o| o.pts_ns >= h.pts_ns);
        self.dropped_pre_cluster += (before - self.pre_key.len()) as u64;
        // Set first, so the nested call does not hold the opener again.
        let first = h.pts_ns / TIMESTAMP_SCALE_NS - self.origin_lead_ticks;
        self.base_pts_ticks = Some(if self.lost_opening(first) { 0 } else { first });
        let driver = std::mem::replace(&mut self.sound_driver, h.track_idx);
        let written = self.write_block(&h.block());
        self.sound_driver = driver;
        written
    }

    // Holds a block that precedes the first keyframe; past the cap the oldest are dropped.
    fn hold_before_key(&mut self, held: HeldBlock) {
        self.pre_key_bytes += held.bytes();
        self.pre_key.push_back(held);
        while self.pre_key_bytes > DTS_HOLD_CAP_BYTES || self.pre_key.len() > DTS_HOLD_CAP_FRAMES {
            let Some(old) = self.pre_key.pop_front() else {
                break;
            };
            self.pre_key_bytes -= old.bytes();
            self.dropped_pre_cluster += 1;
        }
    }

    // Write one kept frame's block. On a VfW track the block carries the frame's DTS.
    pub(super) fn write_block(&mut self, block: &BlockRef<'_>) -> io::Result<()> {
        let BlockRef {
            track_idx,
            pts_ns,
            keyframe,
            data,
            duration_ns,
            block_additional,
            discard_padding_ns,
        } = *block;
        let pts_ns = self.block_time_ns(track_idx, pts_ns);
        let traits = self.traits[track_idx];
        let is_video = traits.is_video;
        let raw_ticks = pts_ns / TIMESTAMP_SCALE_NS;

        // Without video, hold until the sound track speaks or has kept others waiting.
        if self.base_pts_ticks.is_none() && self.primary_video_track.is_none() {
            // Nothing held can open the output yet: a frame that cannot either is not kept.
            if !keyframe && self.pre_key.is_empty() {
                self.dropped_pre_cluster += 1;
                return Ok(());
            }
            self.hold_before_key(block.held());
            let sound_key = keyframe && track_idx == self.sound_driver;
            let all = self.traits.iter().all(|t| t.is_subtitle);
            if keyframe && self.waits_since_ns.is_none() && (all || !traits.is_subtitle) {
                self.waits_since_ns = Some(pts_ns);
            }
            let waited =
                (self.waits_since_ns).is_some_and(|t| pts_ns.saturating_sub(t) >= SOUND_WAIT_NS);
            // Half the cap: open rather than lose the oldest.
            let full = self.pre_key_bytes > DTS_HOLD_CAP_BYTES / 2
                || self.pre_key.len() > DTS_HOLD_CAP_FRAMES / 2;
            return if sound_key || full || waited {
                self.open_from_held()
            } else {
                Ok(())
            };
        }

        // Clusters normally open on a video keyframe so Cues resolve to a seekable
        // IDR. For an audio/subtitle-only title the sound driver's keyframes do.
        let is_video_key = keyframe && track_idx == self.cluster_driver();

        // The first kept keyframe, not the first frame seen: B-frames may come before it.
        let base = match self.base_pts_ticks {
            Some(b) => b,
            None => {
                // The marks trimmed pictures ahead of the first usable keyframe: time 0 is
                // the clip's IN, not that keyframe. The same holds when the opening is missing.
                let cut = self
                    .primary_video_track
                    .is_some_and(|t| self.continuity.dropped_for(&[t]) > 0);
                if !is_video_key {
                    if cut && !is_video {
                        self.hold_before_key(block.held());
                    } else {
                        // No cluster can open yet: that takes a keyframe of the primary video.
                        // Drop and count, so an all-dropped run is an error at finish().
                        self.dropped_pre_cluster += 1;
                    }
                    return Ok(());
                }
                let first = raw_ticks - self.origin_lead_ticks;
                let lost_opening = self.lost_opening(first);
                // A VC-1 DTS may lie below 0.
                let base = if cut || lost_opening {
                    first.min(0)
                } else {
                    first
                };
                self.base_pts_ticks = Some(base);
                base
            }
        };
        // A frame ahead of the base (early sound, a jump back) goes to 0: times are unsigned.
        let pts_ticks = (raw_ticks - base).max(0);

        // Nudge a truncated/backward tick to prev+1, from the last GOOD one. PTS-stamped video
        // is EXEMPT (B-frames step back). A second video track keeps its timestamps, but its
        // damage must not set the runtime.
        let is_vfw = matches!(self.vfw_dts.get(track_idx), Some(Some(_)));
        let reordered = is_video && !is_vfw;
        let mut prev = self.last_pts_ticks.get(track_idx).copied();
        let primary = Some(track_idx) == self.primary_video_track;
        if !(reordered && primary)
            && let Some((_, blocks)) = self.jumps.get_mut(track_idx)
        {
            let second = NS_PER_SEC / TIMESTAMP_SCALE_NS;
            let good = blocks.push(pts_ticks, second);
            // Without a clear return the block still never waits for one far ahead.
            let near = |p: &i64| p.saturating_sub(pts_ticks) <= TS_JUMP_SECS * second;
            prev = good.or(prev.filter(near));
            if let Some(limit) = good {
                if let Some(end) = self.max_block_ticks.get_mut(track_idx) {
                    *end = (*end).min(limit.max(0));
                }
                self.drop_damaged_cues(track_idx, limit.max(0));
            }
        }
        let pts_ticks = block_ts(reordered, prev, pts_ticks);

        let needs_new_cluster = !self.cluster_open
            || (is_video_key && (pts_ticks - self.cluster_ts_ticks) >= CLUSTER_DURATION_TICKS);

        let mut cued = false;
        if needs_new_cluster {
            if !is_video_key {
                // No cluster is open and this frame cannot open one: drop and count.
                self.dropped_pre_cluster += 1;
                return Ok(());
            }
            // The first keyframe sits `origin_lead_ticks` after the earliest sample: open
            // its cluster as early as a block offset allows, so the earlier samples
            // replayed after it land in the same cluster and clusters stay ascending.
            let open_ts = if self.last_pts_ticks.is_empty() {
                (pts_ticks - MAX_BLOCK_REL).clamp(0, pts_ticks)
            } else {
                pts_ticks
            };
            self.start_cluster(open_ts)?;
            self.push_cue(track_idx, pts_ticks);
            cued = true;
        } else {
            let rel = pts_ticks - self.cluster_ts_ticks;
            if !(MIN_BLOCK_REL..=MAX_BLOCK_REL).contains(&rel) {
                // Out of the 16-bit field's reach (3.27 s): a long GOP, or a jump.
                self.start_cluster(pts_ticks)?;
                if keyframe {
                    self.push_cue(track_idx, pts_ticks);
                    cued = true;
                }
            }
        }

        if is_video_key {
            // A keyframe inside a cluster that a long GOP forced open is a seek point too.
            let due = (self.last_key_cue_ticks)
                .is_none_or(|last| pts_ticks.saturating_sub(last) >= CLUSTER_DURATION_TICKS);
            if !cued && due {
                self.push_cue(track_idx, pts_ticks);
                cued = true;
            }
            if cued {
                self.last_key_cue_ticks = Some(pts_ticks);
            }
        }

        self.last_pts_ticks.insert(track_idx, pts_ticks);
        // One past the signed range is damaged: it counts as not known.
        let duration_ticks = duration_ns
            .filter(|&ns| i64::try_from(ns).is_ok())
            .map(duration_ticks_of);
        // The end, not the start: the runtime covers the last frame's display.
        if let Some(end) = self.max_block_ticks.get_mut(track_idx) {
            *end = (*end).max(pts_ticks + duration_ticks.unwrap_or(0) as i64);
        }

        let relative_ts = (pts_ticks - self.cluster_ts_ticks) as i16;
        // A subtitle block always states a duration (issue #52, see `TrackTraits`). An unknown
        // end gets a cap; the next block shows the end, for `finish`.
        let (is_subtitle, is_vobsub) = (traits.is_subtitle, traits.is_vobsub);
        let open_end_ticks = if is_vobsub {
            VOBSUB_OPEN_END_TICKS
        } else {
            PGS_OPEN_END_TICKS
        };
        if is_subtitle && let Some((pos, start)) = self.subtitle_open_end.remove(track_idx) {
            let ticks = (pts_ticks - start).max(1) as u64;
            // The block already carries the cap.
            if ticks < open_end_ticks {
                self.subtitle_ends.push((pos, ticks));
                if self.subtitle_ends.len() >= MAX_HELD_PATCHES {
                    self.patch_subtitle_ends()?;
                }
            }
        }
        let spu_ticks = || {
            let ns = is_vobsub.then(|| vobsub_display_ns(data)).flatten();
            ns.filter(|&ns| ns > 0).map(duration_ticks_of)
        };
        let duration_ticks = duration_ticks.or_else(spu_ticks);
        let open_end = is_subtitle && duration_ticks.is_none();
        let duration_ticks = duration_ticks.or(open_end.then_some(open_end_ticks));
        // A dependent view needs the track's mvcC mapping: without it, a plain block.
        self.additionals_dropped +=
            u64::from(block_additional.is_some() && !traits.has_mvc_mapping);
        let block_additional = block_additional.filter(|_| traits.has_mvc_mapping);
        // RFC 9559 5.1.3.5.3: a BlockGroup states its duration where the track has a default one.
        let grouped = discard_padding_ns != 0 || block_additional.is_some();
        let default_ns = traits.default_duration_ns;
        let duration_ticks = duration_ticks
            .or_else(|| (grouped && default_ns > 0).then(|| duration_ticks_of(default_ns)));
        // A BlockGroup has no keyframe bit: a ReferenceBlock says the frame needs another one.
        // Video names its keyframe; sound (TrueHD between major syncs) says 0, "not known"
        // (RFC 9559 5.1.3.5.5). Subtitles never need one.
        let reference = if keyframe || is_subtitle {
            None
        } else {
            // `None` for sound, which has no slot filled.
            let key = self.last_video_keyframe_ticks.get(track_idx).copied();
            Some(key.flatten().map_or(0, |key| key - pts_ticks))
        };
        // All but a plain frame needs a BlockGroup.
        if grouped || duration_ticks.is_some() {
            let extras = BlockExtras {
                reference,
                duration_ticks,
                discard_padding_ns,
            };
            self.write_block_group(track_idx + 1, relative_ts, data, extras, block_additional)?;
        } else {
            self.write_simple_block(track_idx + 1, relative_ts, keyframe, data)?;
        }
        // BlockDuration is the group's last element: its 3 value bytes end the write.
        if open_end {
            self.subtitle_open_end
                .insert(track_idx, (self.pos - 3, pts_ticks));
        }
        if keyframe
            && is_video
            && let Some(slot) = self.last_video_keyframe_ticks.get_mut(track_idx)
        {
            *slot = Some(pts_ticks);
        }
        self.frame_count += 1;
        if let Some(b) = self.track_bytes.get_mut(track_idx) {
            *b += data.len() as u64;
        }
        self.observe_channels(track_idx, data)?;
        if let Some(fixup) = self.pgs_forced_fixups.get_mut(track_idx) {
            fixup.tracker.observe(data);
        }

        // The first keyframe is out: what waited for it follows (the list is empty in the
        // nested calls).
        if !self.pre_key.is_empty() {
            self.pre_key_bytes = 0;
            for h in std::mem::take(&mut self.pre_key) {
                self.write_block(&h.block())?;
            }
        }
        Ok(())
    }

    // A seek point for `track_idx` at `ticks`, in the open cluster.
    fn push_cue(&mut self, track_idx: usize, ticks: i64) {
        if self.cues.len() >= MAX_CUES {
            if !std::mem::replace(&mut self.cues_thinned, true) {
                tracing::warn!(
                    target: "mkv",
                    cues = self.cues.len(),
                    "too many seek points; every second one is dropped"
                );
            }
            let mut keep = false;
            self.cues.retain(|_| {
                keep = !keep;
                keep
            });
        }
        self.cues.push(CuePoint {
            timestamp_ticks: ticks,
            track: track_idx + 1,
            cluster_pos: self.cluster_pos - self.segment_start,
        });
    }

    fn start_cluster(&mut self, ts_ticks: i64) -> io::Result<()> {
        self.end_cluster()?;
        self.cluster_pos = self.pos;
        ebml::write_id(&mut self.out(), ebml::CLUSTER)?;
        self.cluster_size_pos = self.pos;
        ebml::write_unknown_size(&mut self.out())?;
        ebml::write_uint(&mut self.out(), ebml::CLUSTER_TIMESTAMP, ts_ticks as u64)?;
        self.cluster_ts_ticks = ts_ticks;
        self.cluster_open = true;
        Ok(())
    }

    // Record the closed Cluster's size for `finish()`; no seek back now.
    pub(super) fn end_cluster(&mut self) -> io::Result<()> {
        if self.cluster_open {
            let size = self.pos - self.cluster_size_pos - 8;
            if size >= 0x0100_0000_0000_0000 {
                return Err(crate::Error::Unencodable.into());
            }
            self.cluster_sizes.push((self.cluster_size_pos, size));
            self.cluster_open = false;
            if self.cluster_sizes.len() >= MAX_HELD_PATCHES {
                self.patch_cluster_sizes()?;
            }
        }
        Ok(())
    }

    fn write_simple_block(
        &mut self,
        track_num: usize,
        relative_ts: i16,
        keyframe: bool,
        data: &[u8],
    ) -> io::Result<()> {
        // The head (at most 1 + 8 + 3 + 2 + 1 bytes) goes out in one write, not five.
        let mut head = io::Cursor::new([0u8; 16]);
        let flags = if keyframe { 0x80 } else { 0 };
        let id = ebml::SIMPLE_BLOCK;
        block_head(&mut head, id, track_num, relative_ts, flags, data.len())?;
        let head_len = head.position() as usize;
        let mut out = self.out();
        out.write_all(&head.get_ref()[..head_len])?;
        out.write_all(data)
    }

    // Write a BlockGroup with no seek and no payload copy: its small head and trailer are built
    // on the stack, the frame and MVC dependent AU are written straight from their slices in
    // between: the same bytes as one contiguous write.
    fn write_block_group(
        &mut self,
        track_num: usize,
        relative_ts: i16,
        data: &[u8],
        extras: BlockExtras,
        additional: Option<&[u8]>,
    ) -> io::Result<()> {
        let mut buf = io::Cursor::new([0u8; GROUP_BYTES]);
        let outside = additional.map(<[u8]>::len);
        let head = Self::build_block_group(
            &mut buf,
            track_num,
            relative_ts,
            data.len(),
            extras,
            outside,
        )?;
        let end = buf.position() as usize;
        let mut out = self.out();
        out.write_all(&buf.get_ref()[..head])?;
        out.write_all(data)?;
        out.write_all(&buf.get_ref()[head..end])?;
        match additional {
            Some(a) => out.write_all(a),
            None => Ok(()),
        }
    }

    // Assemble a BlockGroup into `buf` minus its two payloads: the frame (`data_len`
    // bytes) goes at the returned split, the MVC dependent AU (`additional_len`, as
    // BlockAdditions > BlockMore { BlockAddID=2, BlockAdditional }) after the buffer.
    pub(super) fn build_block_group(
        buf: &mut io::Cursor<[u8; GROUP_BYTES]>,
        track_num: usize,
        relative_ts: i16,
        data_len: usize,
        extras: BlockExtras,
        additional_len: Option<usize>,
    ) -> io::Result<usize> {
        let end = |buf: &mut io::Cursor<[u8; GROUP_BYTES]>, at: u64, outside| {
            let written = buf.position() as usize;
            ebml::end_master_buf_with(&mut buf.get_mut()[..written], at as usize, outside)
        };
        let bg_pos = ebml::start_master(buf, ebml::BLOCK_GROUP)?;
        // No keyframe flag: here it is reserved, and a ReferenceBlock says it.
        block_head(buf, ebml::BLOCK, track_num, relative_ts, 0, data_len)?;
        let head = buf.position() as usize;
        if extras.discard_padding_ns != 0 {
            ebml::write_int(buf, ebml::DISCARD_PADDING, extras.discard_padding_ns)?;
        }
        if let Some(ticks) = extras.duration_ticks {
            ebml::write_uint(buf, ebml::BLOCK_DURATION, ticks)?;
        }
        if let Some(offset) = extras.reference {
            ebml::write_int(buf, ebml::REFERENCE_BLOCK, offset)?;
        }
        let outside = additional_len.unwrap_or(0) as u64;
        if let Some(len) = additional_len {
            let adds_pos = ebml::start_master(buf, ebml::BLOCK_ADDITIONS)?;
            let more_pos = ebml::start_master(buf, ebml::BLOCK_MORE)?;
            ebml::write_uint(buf, ebml::BLOCK_ADD_ID, BLOCK_ADD_ID_VALUE_MVC)?;
            ebml::write_id(buf, ebml::BLOCK_ADDITIONAL)?;
            ebml::write_size(buf, len as u64)?;
            end(buf, more_pos, outside)?;
            end(buf, adds_pos, outside)?;
        }
        end(buf, bg_pos, data_len as u64 + outside)?;
        Ok(head)
    }
}

// The most a BlockGroup takes beside its payloads is 86 bytes: every size and value in 8.
pub(super) const GROUP_BYTES: usize = 96;

// The BlockGroup elements beside the Block: ReferenceBlock, BlockDuration, DiscardPadding.
#[derive(Clone, Copy)]
pub(super) struct BlockExtras {
    pub(super) reference: Option<i64>,
    pub(super) duration_ticks: Option<u64>,
    pub(super) discard_padding_ns: i64,
}
