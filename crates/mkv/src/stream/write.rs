//! Write side: build the muxer on the first picture and hand frames to it.

use super::write_setup::{apply_coding_to_track, emit_to_muxer};
use super::{MAX_PENDING_BYTES, MAX_PENDING_FRAMES, MkvStream, Mode, WriteMode, muxer_unusable};
use crate::error::held;
use crate::muxer::MkvMuxer;
use std::borrow::Cow;
use std::io;
use titles::Stream;

// The muxer refused a frame for a track it does not have, and wrote nothing.
fn is_track_range(e: &io::Error) -> bool {
    matches!(held(e), Some(crate::Error::TrackRange { .. }))
}

impl MkvStream {
    /// The counters of what the source lost, for the losses that the muxer reports at the end.
    pub fn set_lost(&mut self, lost: packetizer::LostUnits) {
        if let Mode::Write(WriteMode::Pending(p)) = &mut self.mode {
            p.lost = Some(lost);
        }
    }

    // Build the muxer from the pending state, setting the primary video track's
    // `FieldOrder` from the MEASURED `coding` of the first coded picture, then
    // write the header and replay buffered frames. No-op if not pending.
    pub(super) fn activate(
        &mut self,
        coding: Option<packetizer::codec::PictureInfo>,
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
        coding: Option<packetizer::codec::PictureInfo>,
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
                    target: "mkv",
                    "MVC: no dependent-view subset-SPS/PPS captured before activation; \
                     the base track will carry no mvcC mapping (3D not signalled)."
                );
            }
        }
        // --log-level 3: dump the FINAL TrackEntry metadata (field order set).
        for (i, track) in pending.tracks.iter().enumerate() {
            crate::diag::dump_mkv_track((i + 1) as u64, track);
        }
        let mut muxer = MkvMuxer::new_with_app(
            pending.writer,
            &pending.tracks,
            &pending.timings,
            Some(&self.disc_title.playlist),
            self.disc_title.duration_secs,
            &self.disc_title.chapters,
            &pending.app,
        )?;
        if let Some(mvc) = self.mvc.as_mut() {
            mvc.mapped = Some(muxer.has_mvc_mapping(mvc.base_track_idx));
        }
        // Seam correction from the playlist's marks where the title has them.
        muxer.set_clips(&self.disc_title.clips);
        if let Some(lost) = pending.lost.take() {
            muxer.set_lost(lost);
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
                Err(e) if is_track_range(&e) => {
                    tracing::warn!(
                        target: "mkv",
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
    pub(super) fn note_emptied(&mut self, empty: &[usize]) {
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
                    target: "mkv",
                    stream = i,
                    "mkv: every frame of this track was left out (outside the clip marks, or \
                     before the first keyframe); the track is empty"
                );
                self.emptied.push(i);
            } else {
                tracing::info!(target: "mkv", stream = i, "mkv: no frame came for this track; it is empty");
            }
        }
    }

    // `FrameSink::write` / `write_owned`: an owned frame is moved through the MVC merge and
    // the pre-activation buffer; a borrowed one is cloned only where it must be kept.
    pub(super) fn write_frame(&mut self, frame: Cow<'_, packetizer::Frame>) -> io::Result<()> {
        if matches!(self.mode, Mode::Read(_)) {
            return Err(crate::Error::ReadOnly.into());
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
            && !is_track_range(e)
        {
            self.mode = Mode::Write(WriteMode::Failed);
        }
        r
    }

    // Emit one frame on muxer track `track` (overrides `frame.track`) with an optional MVC
    // `BlockAdditional`: the first video frame builds the muxer (its coding sets FieldOrder);
    // earlier frames buffer, an owned frame moved in rather than cloned.
    pub(super) fn emit(
        &mut self,
        track: usize,
        frame: Cow<'_, packetizer::Frame>,
        additional: Option<Cow<'_, [u8]>>,
    ) -> io::Result<()> {
        if let Some(arrived) = self.arrived.get_mut(track) {
            *arrived = true;
        }
        match &mut self.mode {
            Mode::Read(_) => return Err(crate::Error::ReadOnly.into()),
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
                    target: "mkv",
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
                    .map(|c| packetizer::timeline::mpls_ticks_to_ns(c.in_time));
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
}
