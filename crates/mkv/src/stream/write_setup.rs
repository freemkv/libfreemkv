//! What the write side holds before the header: pending frames, the MVC merge, track setup.

use super::{MAX_PENDING_BYTES, MAX_PENDING_FRAMES};
use crate::muxer::{MkvMuxer, MkvTrack};
use crate::{WriteSeek, ebml};
use packetizer::timeline::{MAX_RUN, outlier_run};
use std::collections::{BTreeMap, HashMap};
use std::io;
use titles::*;

/// Everything needed to build the muxer, held until the first coded picture
/// lets the primary video track's field order be set from the source.
pub(super) struct PendingMux {
    pub(super) writer: Box<dyn WriteSeek + Send>,
    /// Name of the writing program.
    pub(super) app: String,
    pub(super) tracks: Vec<MkvTrack>,
    pub(super) timings: Vec<packetizer::TrackTiming>,
    /// Index of the primary (first) video track, if any — the track whose
    /// `FieldOrder` is set from the first coded picture's measured coding.
    pub(super) video_track: Option<usize>,
    /// `--log-level 3` opening-capture side-file path (if any).
    pub(super) opening_capture_path: Option<std::path::PathBuf>,
    /// Frames received before activation, replayed in order once built. Each
    /// carries an optional MVC dependent-view `BlockAdditional` (present only
    /// for a 3D base-view frame that was already paired before activation).
    pub(super) buffered: Vec<(packetizer::Frame, Option<Vec<u8>>)>,
    /// Running payload total of `buffered`, so the cap can bound bytes and not
    /// only frame count. Maintained on push; `buffered` is drained exactly once,
    /// at activation, after which neither field is consulted again.
    pub(super) buffered_bytes: usize,
    /// How far before the first IDR the timeline origin (the earliest sample) sits.
    pub(super) origin_lead_ns: i64,
    /// Frames dropped for lying before the Blu-ray clip IN.
    pub(super) dropped_pre_origin: u64,
    /// Passed on to the muxer once it is built.
    pub(super) lost: Option<packetizer::LostUnits>,
}

// 64 kbit/s: less than any real gap of the clock takes in the file.
const MIN_TRACK_BYTES_PER_SEC: u64 = 8_000;

impl PendingMux {
    // Leave out a first run of sound that one missing or damaged timestamp put far ahead of all
    // else. Only when its track goes on with the others and the bytes between hold no real gap.
    fn drop_stray_run(&mut self, idr_pts: i64) {
        use packetizer::codec::ns_to_ticks;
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
        let is_stray = |f: &packetizer::Frame| f.track == track && ns_to_ticks(f.pts) <= last;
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
            target: "mkv",
            track,
            frames,
            "MKV: sound with a missing or damaged first timestamp was left out"
        );
        if let Some(lost) = &self.lost {
            lost.add(frames);
        }
    }

    // Origin = earliest buffered frame of any selected track (and the IDR). Only for
    // Blu-ray, frames before the clip IN (`in_ns`) are outside the play item: they
    // are dropped (counted) and do not seed the origin.
    pub(super) fn set_origin(&mut self, idr_pts: i64, in_ns: Option<i64>) {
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

// Base frames held awaiting their PTS-matching dependent AU before the oldest flushes
// unpaired. A disc stores the dependent units first, so a base frame normally finds its own there;
// this, with `MAX_PENDING_BYTES`, bounds memory where they do not pair.
pub(super) const MVC_PAIR_WINDOW: usize = 32;

/// A base-view frame (track already remapped to the muxer's base track index)
/// awaiting — or already carrying — its dependent-view `BlockAdditional`.
pub(super) struct PendingBase {
    pub(super) frame: packetizer::Frame,
    pub(super) additional: Option<Vec<u8>>,
}

// Most dependent units held. `MAX_PENDING_BYTES` is the limit that counts: the disc's runs are
// sized in bytes. This one bounds what a flood of tiny units costs beside their bytes.
pub(super) const MAX_WAITING_DEPS: usize = MAX_PENDING_FRAMES;

/// Dependent units waiting for their base frame: a disc stores them in runs ahead of it.
#[derive(Default)]
pub(super) struct WaitingDeps {
    /// By PTS: the unit and its arrival number.
    by_pts: HashMap<i64, (u64, Vec<u8>)>,
    /// Arrival number to PTS. PTS order is not age: a clip can start at an earlier time.
    arrival: BTreeMap<u64, i64>,
    next: u64,
    bytes: usize,
}

impl WaitingDeps {
    pub(super) fn take(&mut self, pts: i64) -> Option<Vec<u8>> {
        let (n, data) = self.by_pts.remove(&pts)?;
        self.arrival.remove(&n);
        self.bytes -= data.len();
        Some(data)
    }

    /// Holds a unit; returns how many it displaced: one of the same PTS, and past the limits
    /// those that waited longest.
    pub(super) fn hold(&mut self, pts: i64, data: Vec<u8>) -> u64 {
        let mut lost = u64::from(self.take(pts).is_some());
        while self.by_pts.len() >= MAX_WAITING_DEPS
            || self.bytes.saturating_add(data.len()) > MAX_PENDING_BYTES
        {
            let Some((_, oldest)) = self.arrival.first_key_value() else {
                break;
            };
            let oldest = *oldest;
            self.take(oldest);
            lost += 1;
        }
        self.bytes += data.len();
        self.arrival.insert(self.next, pts);
        self.by_pts.insert(pts, (self.next, data));
        self.next += 1;
        lost
    }

    pub(super) fn len(&self) -> usize {
        self.by_pts.len()
    }
}

/// State for folding the MVC dependent (right-eye) view into the base track.
pub(super) struct MvcMerge {
    /// `title.streams` index of the base (left-eye) video stream.
    pub(super) base_stream_idx: usize,
    /// `title.streams` index of the dependent (right-eye) video stream.
    pub(super) dep_stream_idx: usize,
    /// Muxer track index of the base view — where the dependent AU is attached
    /// as a `BlockAdditional` and where `mvc_params` (the `mvcC` mapping) lives.
    pub(super) base_track_idx: usize,
    /// `title.streams` index → muxer track index. The dependent maps to `None`
    /// (it becomes a BlockAdditional, not a track); every other stream shifts
    /// down by one if it followed the dependent in stream order.
    pub(super) stream_to_track: Vec<Option<usize>>,
    /// Base frames (decode order) awaiting their dependent or a window flush.
    pub(super) pending_base: std::collections::VecDeque<PendingBase>,
    /// Dependent units waiting for the matching base.
    pub(super) waiting: WaitingDeps,
    /// `(subset_sps, pps)` from the first dependent AU — builds the `mvcC`
    /// MVCDecoderConfigurationRecord for the base track's BlockAdditionMapping.
    pub(super) captured_params: Option<(Vec<u8>, Vec<u8>)>,
    /// Count of dependent AUs dropped with no matching base (diagnostic).
    pub(super) orphan_deps: u64,
    /// Dependent-view units received.
    pub(super) deps_seen: u64,
    /// Base frames emitted with their dependent unit.
    pub(super) paired: u64,
    /// Base frames emitted without one.
    pub(super) unpaired: u64,
    /// Whether the written header maps the dependent view; `None` before it is written.
    pub(super) mapped: Option<bool>,
}

impl MvcMerge {
    // Muxer track of a frame that is neither the base nor the dependent view
    // (`Some(None)` = unmapped, dropped); `None` when the frame needs `ingest`.
    pub(super) fn passthrough_track(&self, track: usize) -> Option<Option<usize>> {
        if track == self.base_stream_idx || track == self.dep_stream_idx {
            return None;
        }
        Some(self.stream_to_track.get(track).copied().flatten())
    }

    fn base_bytes(&self) -> usize {
        let unit =
            |pb: &PendingBase| pb.frame.data.len() + pb.additional.as_ref().map_or(0, Vec::len);
        self.pending_base.iter().map(unit).sum()
    }

    // Ingest one frame; returns `(frame, additional)` pairs ready for the muxer,
    // in emit order. Base frames buffer to pair with their dependent by PTS; the
    // dependent produces no frame of its own (folds into `BlockAdditional`).
    pub(super) fn ingest(
        &mut self,
        mut frame: packetizer::Frame,
    ) -> Vec<(packetizer::Frame, Option<Vec<u8>>)> {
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
                self.orphan_deps += self.waiting.hold(frame.pts, frame.data);
            }
        } else {
            // The base view: `write_frame` sends every other track through `passthrough_track`.
            let additional = self.waiting.take(frame.pts);
            frame.track = self.base_track_idx;
            self.pending_base
                .push_back(PendingBase { frame, additional });
        }
        self.drain_ready(&mut out);
        out
    }

    /// Emit base frames from the FIFO front once each has its dependent attached,
    /// or flush the oldest unpaired base as a plain Block when the window is full.
    fn drain_ready(&mut self, out: &mut Vec<(packetizer::Frame, Option<Vec<u8>>)>) {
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
    pub(super) fn flush(&mut self) -> Vec<(packetizer::Frame, Option<Vec<u8>>)> {
        let mut out = Vec::new();
        for pb in self.pending_base.drain(..) {
            if pb.additional.is_some() {
                self.paired += 1;
            } else {
                self.unpaired += 1;
            }
            out.push((pb.frame, pb.additional));
        }
        self.orphan_deps += std::mem::take(&mut self.waiting).len() as u64;
        out
    }
}

/// Hand a frame to the muxer, attaching the MVC dependent view as a
/// `BlockAdditional` when `additional` is `Some` (a 3D base frame), else a
/// plain block.
pub(super) fn emit_to_muxer(
    m: &mut MkvMuxer<Box<dyn WriteSeek + Send>>,
    track: usize,
    frame: &packetizer::Frame,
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
pub(super) fn extract_mvc_params(data: &[u8]) -> Option<(Vec<u8>, Vec<u8>)> {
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

// Set a video track's `FieldOrder` from the MEASURED coding of the first coded picture — the
// parser's value, never a guess.
pub(super) fn apply_coding_to_track(
    track: &mut MkvTrack,
    coding: Option<packetizer::codec::PictureInfo>,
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
    use packetizer::codec::FieldOrder;
    match coding.and_then(|c| c.field_order()) {
        Some(FieldOrder::Tff) => track.field_order = ebml::FIELD_ORDER_TFF,
        Some(FieldOrder::Bff) => track.field_order = ebml::FIELD_ORDER_BFF,
        // Measured progressive: no field order (UNDETERMINED, not a guess), and
        // the track is not interlaced — the DECLARED 480i/576i from the IFO is
        // superseded by the coded picture, exactly as TFF/BFF override it above.
        Some(FieldOrder::Progressive) => {
            track.field_order = ebml::FIELD_ORDER_UNDETERMINED;
            tracing::debug!(
                target: "mkv",
                "video track declared interlaced by the source scan but the first \
                 coded picture measures PROGRESSIVE; writing FlagInterlaced=progressive"
            );
            track.interlaced = false;
        }
        // Not measured, but declared by the source container: that stands.
        None if track.field_order != ebml::FIELD_ORDER_UNDETERMINED => {}
        None if video_picture_seen => {
            tracing::warn!(
                target: "mkv",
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
                target: "mkv",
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
pub(super) fn apply_coded_size(
    track: &mut MkvTrack,
    title: &DiscTitle,
    s: &Stream,
    v: &VideoStream,
    codec_private: &[u8],
) {
    let pid = s.pid();
    let declared = &title.selection_evidence.declared;
    if declared
        .iter()
        .find(|d| d.pid == pid)
        .is_some_and(|d| d.pixels.is_some())
    {
        return;
    }
    let Some((size, shape)) = packetizer::picture::settled_picture(v, codec_private) else {
        return;
    };
    set_picture(track, size, shape);
}

// Carry on what the source container declares and the stream's own fields cannot hold: a
// video track's coded size and field order, an audio track's unusual rate and channel count.
pub(super) fn apply_declared(track: &mut MkvTrack, s: &Stream, d: &DeclaredTrack) {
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
