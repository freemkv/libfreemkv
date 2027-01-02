//! Finishing the file: Cues, Tags and the back-patches that wait for the end.

use super::fixups::{ChannelSource, Layout, patch};
use super::header::SEEK_ENTRY_LEN;
use super::{MkvMuxer, TIMESTAMP_SCALE_NS, ebml};
use packetizer::decode_ts::DtsCounters;
use std::io::{self, Seek, Write};

impl<W: Write + Seek> MkvMuxer<W> {
    // Report the VfW block timestamps the deriver had to correct or guess, as the M2TS and
    // mpg sinks report theirs.
    fn warn_vfw_dts(&self) {
        let mut c = DtsCounters::default();
        for d in self.vfw_dts.iter().flatten() {
            c += d.counters();
        }
        if c != DtsCounters::default() {
            tracing::warn!(
                target: "mkv",
                dts_order_violations = c.order_violations,
                dts_hold_overflow = c.hold_overflow,
                "mkv: VC-1 block timestamps (DTS) needed correction"
            );
        }
    }

    /// Finish the MKV file: write Cues element. Returns the tracks that hold no block.
    ///
    /// A cluster opens on a keyframe of the primary video track. Without video the first one
    /// opens on the earliest held keyframe of any track, and later ones on those of the sound
    /// driver. With video, the caller must deliver its keyframe before or alongside other-track
    /// data, or every frame is dropped and `finish` returns `Error::Empty` rather than emit
    /// an empty MKV.
    pub fn finish(mut self) -> io::Result<Vec<usize>> {
        // End of input resolves a VfW start-up window still open (a title of one
        // picture); its held frames go out before anything is finalized.
        for d in self.vfw_dts.iter_mut().flatten() {
            d.finish();
        }
        self.drain_dts_hold()?;
        if self.primary_video_track.is_none() && self.base_pts_ticks.is_none() {
            self.open_from_held()?;
        }
        // No keyframe came for these.
        self.dropped_pre_cluster += self.pre_key.len() as u64;
        self.warn_vfw_dts();
        // Every frame is in: AC-3, E-AC-3, DTS and TrueHD settle on their main content's count,
        // an MP2 track shorter than the tracker's look on its base count.
        let settled: Vec<(usize, Layout)> = self
            .channel_fixups
            .iter_mut()
            .filter(|(_, f)| !f.settled)
            .filter_map(|(i, f)| {
                let count = match &mut f.source {
                    ChannelSource::MpegLayerII(t) => t.finish().map(|c| (c, 0)),
                    ChannelSource::Ac3
                    | ChannelSource::Dts
                    | ChannelSource::TrueHd
                    | ChannelSource::Eac3 => {
                        f.tally.main_content(&f.core_tally)
                    }
                };
                // A count read from the bitstream may still be the placeholder.
                if count.is_none() && f.claimed == 0 {
                    tracing::warn!(
                        target: "mkv",
                        track = i + 1,
                        "audio track's channel count is unknown and its frames state none; Channels says 1"
                    );
                }
                Some((i, count?))
            })
            .collect();
        for (track, layout) in settled {
            self.settle_channels(track, layout)?;
        }
        self.continuity.report_damaged(None, self.lost.as_ref());
        // Order matters: a title the seam plan dropped ENTIRELY also has zero frames,
        // and `Error::Empty` is classified as a skippable empty nav/menu stub — so that
        // case must be decided FIRST, or a real feature silently drops at exit 0.
        if self.frame_count == 0 && self.continuity.dropped_total() > 0 {
            return Err(packetizer::Error::NothingWritten.into());
        }
        if self.frame_count == 0 {
            // Skippable, so an all-titles rip goes on; frames that arrived and were all
            // dropped are still reported.
            if self.dropped_pre_cluster > 0 {
                tracing::warn!(
                    target: "mkv",
                    dropped = self.dropped_pre_cluster,
                    driver_track = self.cluster_driver(),
                    "every frame of the title was dropped: no keyframe arrived on the cluster-driving track; the title has no output"
                );
            }
            return Err(crate::Error::Empty.into());
        }
        // Partial pre-cluster drops don't fail the mux (leading audio ahead of the
        // first video IDR is normal), but must leave a record — this counter was
        // write-only, so frames silently vanished while the run reported success.
        if self.dropped_pre_cluster > 0 {
            tracing::warn!(
                target: "mkv",
                dropped = self.dropped_pre_cluster,
                frames_written = self.frame_count,
                driver_track = self.cluster_driver(),
                "frames were discarded before the first cluster opened (no keyframe on the cluster-driving track had arrived yet); they are absent from the output"
            );
        }
        for (i, &bytes) in self.track_bytes.iter().enumerate() {
            if bytes > 0 && self.codec_private_reserves.get(i).is_some() {
                tracing::warn!(
                    target: "mkv",
                    track = i + 1,
                    "the file holds no CodecPrivate for this AAC track; players cannot set up its decoder"
                );
            }
        }
        if self.additionals_dropped > 0 {
            tracing::warn!(
                target: "mkv",
                dropped = self.additionals_dropped,
                "3D: the dependent view was dropped because its parameter sets were not found or not usable; the output is base-view (2D) only"
            );
        }
        self.continuity
            .check_drops(self.continuity.dropped_total(), self.frame_count)?;
        // The source declared no duration up-front (DURATION was reserved as a
        // placeholder). Derive the real runtime from the muxed timeline so the
        // Segment declares it — and so the BPS tags below can be computed.
        if self.duration_patch_pos.is_some() && self.runtime_ticks() > 0 {
            self.duration_secs =
                self.runtime_ticks() as f64 * TIMESTAMP_SCALE_NS as f64 / 1_000_000_000.0;
        }
        // Close final cluster
        self.end_cluster()?;
        self.patch_cluster_sizes()?;
        self.patch_subtitle_ends()?;

        // Correct FlagForced for PGS tracks from what the mux saw (in-place rewrite).
        // PROMOTE (0->1) a track whose displays all carry `forced_on_flag`. DEMOTE
        // (1->0) a vendor-labelled track that contradicts it, per [`packetizer::codec::pgs::demotable`].
        let shown = || self.pgs_forced_fixups.values().map(|f| f.tracker.facts());
        let disc_uses_forced_flag = shown().any(|facts| facts.forced_displays > 0);
        let busiest = shown().map(|facts| facts.displays).max().unwrap_or(0);
        let mut patches: Vec<(u64, Vec<u8>)> = Vec::new();
        for f in self.pgs_forced_fixups.values() {
            let facts = f.tracker.facts();
            if f.tracker.is_forced() {
                if !f.initial_forced {
                    patches.push((f.value_offset, vec![1]));
                }
            } else if f.initial_forced
                && packetizer::codec::pgs::demotable(facts, disc_uses_forced_flag, busiest)
            {
                tracing::info!(
                    target: "mkv",
                    displays = facts.displays,
                    forced_displays = facts.forced_displays,
                    busiest,
                    "PGS track labelled forced showed no forced display sets on a disc that uses the flag; clearing FlagForced"
                );
                patches.push((f.value_offset, vec![0]));
            }
        }

        // Correct an MPEG-2 track's DefaultDuration from its measured frame period.
        for f in self.frame_rate_fixups.values() {
            if let Some(ns) = f.correction() {
                let value = &ns.to_be_bytes()[8 - f.value_len..];
                patches.push((f.value_offset, value.to_vec()));
            }
        }

        // Correct FlagInterlaced from the WHOLE-stream scan majority: the header
        // value came from only the FIRST coded picture. Rewrite the byte to the
        // dominant scan; on a demotion to progressive, Void the stale FieldOrder.
        for f in self.flag_interlaced_fixups.values() {
            // No scan signal at all (e.g. H.264/HEVC): keep the provisional value.
            if f.progressive_pics == 0 && f.interlaced_pics == 0 {
                continue;
            }
            // Interlaced only on a strict majority — a tie stays progressive so
            // a mostly-progressive title is not needlessly deinterlaced.
            let interlaced = f.interlaced_pics > f.progressive_pics;
            // The majority order, when it is not the one in the header. A tie keeps that.
            let majority = match f.tff_pics.cmp(&f.bff_pics) {
                std::cmp::Ordering::Greater => Some(ebml::FIELD_ORDER_TFF),
                std::cmp::Ordering::Less => Some(ebml::FIELD_ORDER_BFF),
                std::cmp::Ordering::Equal => None,
            };
            let order = majority.filter(|&o| interlaced && f.initial_field_order != Some(o));
            if order.is_some() && f.initial_field_order.is_some() {
                tracing::warn!(
                    target: "mkv",
                    tff = f.tff_pics,
                    bff = f.bff_pics,
                    "FieldOrder corrected from the whole-stream majority; the first coded picture did not represent the title"
                );
            }
            if interlaced == f.initial_interlaced && order.is_none() {
                continue; // the first picture already matched the majority
            }
            patches.push((
                f.value_offset,
                vec![ebml::interlaced_flag(interlaced) as u8],
            ));
            if let Some((at, len)) = f.field_order_span {
                if !interlaced {
                    // Demotion to progressive: the up-front FieldOrder element is now
                    // contradictory — overwrite it with a same-length Void so no later
                    // element shifts.
                    patches.push((at, ebml::void_element(len as usize)?));
                } else if let Some(order) = order {
                    let mut el = Vec::new();
                    ebml::write_uint(&mut el, ebml::FIELD_ORDER, u64::from(order))?;
                    if el.len() as u64 == len {
                        patches.push((at, el));
                    }
                }
            }
            if interlaced != f.initial_interlaced {
                tracing::warn!(
                    target: "mkv",
                    interlaced,
                    "FlagInterlaced corrected from the whole-stream scan majority; the first coded picture did not represent the title"
                );
            }
        }
        patch(&mut self.writer, self.pos, patches)?;

        // Cues and Tags are built in memory and written once: a size patched in the file costs
        // two seeks and a flush per element.
        let cues_start = self.writer.stream_position()?;
        let cues_offset = cues_start - self.segment_start;
        let mut tail: Vec<u8> = Vec::new();
        if !self.cues.is_empty() {
            self.element_offsets.push((ebml::CUES, cues_offset));
            let cues_pos = ebml::start_master_buf(&mut tail, ebml::CUES)?;
            for cue in &self.cues {
                let cp_pos = ebml::start_master_buf(&mut tail, ebml::CUE_POINT)?;
                ebml::write_uint(&mut tail, ebml::CUE_TIME, cue.timestamp_ticks as u64)?;
                let ctp_pos = ebml::start_master_buf(&mut tail, ebml::CUE_TRACK_POSITIONS)?;
                ebml::write_uint(&mut tail, ebml::CUE_TRACK, cue.track as u64)?;
                ebml::write_uint(&mut tail, ebml::CUE_CLUSTER_POSITION, cue.cluster_pos)?;
                ebml::end_master_buf_with(&mut tail, ctp_pos, 0)?;
                ebml::end_master_buf_with(&mut tail, cp_pos, 0)?;
            }
            ebml::end_master_buf_with(&mut tail, cues_pos, 0)?;
        }

        // Per-track BPS statistics tags (mkvmerge convention): a reader that shows
        // container `BPS` (Windows Explorer) rather than computing it from stream
        // size gets a bitrate for EVERY track this way, not just CBR audio.
        let tags_offset = cues_offset + tail.len() as u64;
        let before_tags = tail.len();
        self.append_bps_tags(&mut tail)?;
        if tail.len() > before_tags {
            self.element_offsets.push((ebml::TAGS, tags_offset));
        }
        self.writer.write_all(&tail)?;

        // Back-patch SeekHead SeekPosition values now offsets are known. The entry of an
        // element that was not written becomes a Void of the same size, so the SeekHead
        // points at nothing that is not there.
        for &(target, value_at) in &self.seek_fixups {
            let found = self.element_offsets.iter().find(|(id, _)| *id == target);
            let (at, bytes) = match found {
                Some((_, offset)) => (value_at, offset.to_be_bytes().to_vec()),
                // The value is the last 8 bytes of its entry.
                None if matches!(target, ebml::CUES | ebml::TAGS) => (
                    value_at + 8 - SEEK_ENTRY_LEN as u64,
                    ebml::void_element(SEEK_ENTRY_LEN)?,
                ),
                // The other targets are always written.
                None => return Err(crate::Error::Unencodable.into()),
            };
            self.writer.seek(std::io::SeekFrom::Start(at))?;
            self.writer.write_all(&bytes)?;
        }
        // Back-patch the DURATION placeholder (source supplied no duration) with
        // the real runtime from the muxed timeline. The seek-to-end below re-seeks
        // absolutely, so no position restore is needed here.
        if let Some(pos) = self.duration_patch_pos {
            if self.runtime_ticks() > 0 {
                self.writer.seek(std::io::SeekFrom::Start(pos))?;
                self.writer
                    .write_all(&(self.runtime_ticks() as f64).to_be_bytes())?;
            } else {
                // Timeline never advanced past tick 0 (degenerate single-frame recovery):
                // can't derive a runtime, so DON'T leave DURATION=0.0 (reads as corrupt).
                // Void the whole 11-byte element instead; `pos` is payload start (+3), back up 3.
                self.writer.seek(std::io::SeekFrom::Start(pos - 3))?;
                self.writer.write_all(&ebml::void_element(11)?)?;
            }
        }

        self.writer.seek(std::io::SeekFrom::End(0))?;
        // The Segment ends here. RFC 9559 §5.1: an unknown size is for live output, and
        // mkvmerge hangs on it in a file.
        ebml::end_master(&mut self.writer, self.segment_start - 8)?;

        self.writer.flush()?;
        Ok((0..self.track_bytes.len())
            .filter(|&t| self.track_bytes[t] == 0)
            .collect())
    }

    // Write a Tags master with a per-track BPS SimpleTag (bytes*8/duration),
    // mirroring mkvmerge so readers like Windows Explorer show a bitrate.
    // No-op when duration is unknown or no track carried any bytes.
    fn append_bps_tags(&self, out: &mut Vec<u8>) -> io::Result<()> {
        if self.duration_secs <= 0.0 {
            return Ok(());
        }
        if self.track_bytes.iter().all(|&b| b == 0) {
            return Ok(());
        }
        let tags_pos = ebml::start_master_buf(out, ebml::TAGS)?;
        for (&uid, &bytes) in self.track_uids.iter().zip(self.track_bytes.iter()) {
            if bytes == 0 {
                continue;
            }
            // bits per second = bytes * 8 / duration_secs, rounded to nearest.
            let bps = ((bytes as f64) * 8.0 / self.duration_secs).round() as u64;
            let tag_pos = ebml::start_master_buf(out, ebml::TAG)?;
            // Targets → TagTrackUID (this tag applies to one track).
            let targets_pos = ebml::start_master_buf(out, ebml::TARGETS)?;
            ebml::write_uint(out, ebml::TAG_TRACK_UID, uid)?;
            ebml::end_master_buf_with(out, targets_pos, 0)?;
            // SimpleTag(TagName="BPS", TagString="<bps>").
            let st_pos = ebml::start_master_buf(out, ebml::SIMPLE_TAG)?;
            ebml::write_string(out, ebml::TAG_NAME, "BPS")?;
            ebml::write_string(out, ebml::TAG_STRING, &bps.to_string())?;
            ebml::end_master_buf_with(out, st_pos, 0)?;
            ebml::end_master_buf_with(out, tag_pos, 0)?;
        }
        ebml::end_master_buf_with(out, tags_pos, 0)?;
        Ok(())
    }
}
