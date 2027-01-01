//! Finishing the file: Cues, Tags and the back-patches that wait for the end.

use super::fixups::{ChannelSource, InterlacedRewrite, Layout};
use super::{MkvMuxer, TIMESTAMP_SCALE_NS, ebml};
use crate::mux::decode_ts::DtsCounters;
use std::io::{self, Seek, Write};

// Bytes of one Seek entry the SeekHead reserves: a fixed-width SeekID and SeekPosition.
const SEEK_ENTRY_LEN: usize = 21;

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
                target: "mux",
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
    /// data, or every frame is dropped and `finish` returns `Error::MkvInvalid` rather than emit
    /// an empty MKV.
    pub(crate) fn finish(mut self) -> io::Result<Vec<usize>> {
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
            .filter_map(|(&i, f)| {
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
                        target: "mux",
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
        self.continuity.report_damaged(None, self.flush.as_ref());
        // Order matters: a title the seam plan dropped ENTIRELY also has zero frames,
        // and `MkvInvalid` is classified as a skippable empty nav/menu stub — so that
        // case must be decided FIRST, or a real feature silently drops at exit 0.
        if self.frame_count == 0 && self.continuity.dropped_total() > 0 {
            return Err(crate::error::Error::SinkWroteNothing.into());
        }
        if self.frame_count == 0 {
            // Skippable, so an all-titles rip goes on; frames that arrived and were all
            // dropped are still reported.
            if self.dropped_pre_cluster > 0 {
                tracing::warn!(
                    target: "mux",
                    dropped = self.dropped_pre_cluster,
                    driver_track = self.cluster_driver(),
                    "every frame of the title was dropped: no keyframe arrived on the cluster-driving track; the title has no output"
                );
            }
            return Err(crate::error::Error::MkvInvalid.into());
        }
        // Partial pre-cluster drops don't fail the mux (leading audio ahead of the
        // first video IDR is normal), but must leave a record — this counter was
        // write-only, so frames silently vanished while the run reported success.
        if self.dropped_pre_cluster > 0 {
            tracing::warn!(
                target: "mux",
                dropped = self.dropped_pre_cluster,
                frames_written = self.frame_count,
                driver_track = self.cluster_driver(),
                "frames were discarded before the first cluster opened (no keyframe on the cluster-driving track had arrived yet); they are absent from the output"
            );
        }
        if self.additionals_dropped > 0 {
            tracing::warn!(
                target: "mux",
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
        // (1->0) a vendor-labelled track that contradicts it, per [`super::codec::pgs::demotable`].
        let disc_uses_forced_flag = self
            .pgs_forced_fixups
            .values()
            .any(|f| f.tracker.facts().forced_displays > 0);
        let busiest = self
            .pgs_forced_fixups
            .values()
            .map(|f| f.tracker.facts().displays)
            .max()
            .unwrap_or(0);
        let rewrites: Vec<(u64, u8)> = self
            .pgs_forced_fixups
            .values()
            .filter_map(|f| {
                if f.tracker.is_forced() && !f.initial_forced {
                    return Some((f.value_offset, 1u8));
                }
                if f.initial_forced
                    && !f.tracker.is_forced()
                    && super::codec::pgs::demotable(
                        f.tracker.facts(),
                        disc_uses_forced_flag,
                        busiest,
                    )
                {
                    tracing::info!(
                        target: "mux",
                        displays = f.tracker.facts().displays,
                        forced_displays = f.tracker.facts().forced_displays,
                        busiest,
                        "PGS track labelled forced showed no forced display sets on a disc that uses the flag; clearing FlagForced"
                    );
                    return Some((f.value_offset, 0u8));
                }
                None
            })
            .collect();
        self.patch_bytes(
            &rewrites
                .into_iter()
                .map(|(off, value)| (off, vec![value]))
                .collect::<Vec<_>>(),
        )?;

        // Correct an MPEG-2 track's DefaultDuration from its measured frame period.
        let rate_patches: Vec<(u64, Vec<u8>)> = self
            .frame_rate_fixups
            .values()
            .filter_map(|f| {
                f.correction()
                    .map(|ns| (f.value_offset, ns.to_be_bytes()[8 - f.value_len..].to_vec()))
            })
            .collect();
        self.patch_bytes(&rate_patches)?;

        // Correct FlagInterlaced from the WHOLE-stream scan majority: the header
        // value came from only the FIRST coded picture. Rewrite the byte to the
        // dominant scan; on a demotion to progressive, Void the stale FieldOrder.
        let interlaced_rewrites: Vec<InterlacedRewrite> = self
            .flag_interlaced_fixups
            .values()
            .filter_map(|f| {
                // No scan signal at all (e.g. H.264/HEVC): keep the provisional value.
                if f.progressive_pics == 0 && f.interlaced_pics == 0 {
                    return None;
                }
                // Interlaced only on a strict majority — a tie stays progressive so
                // a mostly-progressive title is not needlessly deinterlaced.
                let final_interlaced = f.interlaced_pics > f.progressive_pics;
                // The majority order, when it is not the one in the header. A tie keeps that.
                let majority = match f.tff_pics.cmp(&f.bff_pics) {
                    std::cmp::Ordering::Greater => Some(ebml::FIELD_ORDER_TFF),
                    std::cmp::Ordering::Less => Some(ebml::FIELD_ORDER_BFF),
                    std::cmp::Ordering::Equal => None,
                };
                let field_order =
                    majority.filter(|&o| final_interlaced && f.initial_field_order != Some(o));
                if field_order.is_some() && f.initial_field_order.is_some() {
                    tracing::warn!(
                        target: "mux",
                        tff = f.tff_pics,
                        bff = f.bff_pics,
                        "FieldOrder corrected from the whole-stream majority; the first coded picture did not represent the title"
                    );
                }
                if final_interlaced == f.initial_interlaced && field_order.is_none() {
                    return None; // the first picture already matched the majority
                }
                Some(InterlacedRewrite {
                    value_offset: f.value_offset,
                    final_interlaced,
                    field_order_span: f.field_order_span,
                    field_order,
                    changed: final_interlaced != f.initial_interlaced,
                })
            })
            .collect();
        let mut interlaced_patches: Vec<(u64, Vec<u8>)> = Vec::new();
        for rw in &interlaced_rewrites {
            let value = if rw.final_interlaced {
                ebml::INTERLACED_INTERLACED
            } else {
                ebml::INTERLACED_PROGRESSIVE
            } as u8;
            interlaced_patches.push((rw.value_offset, vec![value]));
            if let (Some(order), Some((fo_off, fo_len))) = (rw.field_order, rw.field_order_span) {
                let mut el = Vec::new();
                ebml::write_uint(&mut el, ebml::FIELD_ORDER, u64::from(order))?;
                if el.len() as u64 == fo_len {
                    interlaced_patches.push((fo_off, el));
                }
            }
            // Demotion to progressive: the up-front FieldOrder element is now
            // contradictory — overwrite it with a same-length Void so no later
            // element shifts.
            if !rw.final_interlaced
                && let Some((fo_off, fo_len)) = rw.field_order_span
            {
                interlaced_patches.push((fo_off, ebml::void_element(fo_len as usize)?));
            }
            if rw.changed {
                tracing::warn!(
                    target: "mux",
                    interlaced = rw.final_interlaced,
                    "FlagInterlaced corrected from the whole-stream scan majority; the first coded picture did not represent the title"
                );
            }
        }
        self.patch_bytes(&interlaced_patches)?;

        // Cues and Tags are built in memory and written once: a size patched in the file costs
        // two seeks and a flush per element.
        let cues_start = self.writer.stream_position()?;
        let cues_offset = cues_start - self.segment_start;
        let have_cues = !self.cues.is_empty();
        let mut tail: Vec<u8> = Vec::new();
        if have_cues {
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
        let have_tags = tail.len() > before_tags;
        self.writer.write_all(&tail)?;

        // Back-patch SeekHead SeekPosition values now offsets are known. If no Cues
        // were written, skip the CUES fixup (else it'd point at whatever now sits at
        // `cues_offset` — Tags/EOF) and Void the whole entry below instead.
        for fixup in &self.seek_fixups {
            if (fixup.target_id == ebml::CUES && !have_cues)
                || (fixup.target_id == ebml::TAGS && !have_tags)
            {
                continue;
            }
            let offset = match fixup.target_id {
                ebml::INFO => self.info_offset,
                ebml::TRACKS => self.tracks_offset,
                // The CHAPTERS entry is reserved only with chapters, which set the offset.
                ebml::CHAPTERS => match self.chapters_offset {
                    Some(off) => off,
                    None => return Err(crate::error::Error::MkvUnencodable.into()),
                },
                ebml::CUES => cues_offset,
                ebml::TAGS => tags_offset,
                // The SeekHead reserves only the targets above.
                _ => return Err(crate::error::Error::MkvUnencodable.into()),
            };
            self.writer
                .seek(std::io::SeekFrom::Start(fixup.value_offset))?;
            self.writer.write_all(&offset.to_be_bytes())?;
        }
        // Back-patch the DURATION placeholder (source supplied no duration) with
        // the real runtime from the muxed timeline. The CUES-void and seek-to-end
        // below re-seek absolutely, so no position restore is needed here.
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

        // A Seek entry whose element was not written becomes a Void of the same size, so the
        // SeekHead points at nothing that is not there.
        for (written, entry) in [
            (have_cues, self.cues_seek_entry_pos),
            (have_tags, self.tags_seek_entry_pos),
        ] {
            if !written && let Some(at) = entry {
                self.writer.seek(std::io::SeekFrom::Start(at))?;
                self.writer
                    .write_all(&ebml::void_element(SEEK_ENTRY_LEN)?)?;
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
