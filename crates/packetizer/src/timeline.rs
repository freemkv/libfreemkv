//! Shared clip-boundary timeline corrector.
//!
//! A BD/UHD title's clips are read as one concatenated sector stream, so the source PES PTS
//! does not run continuously across a clip join. [`SeamPlan`] places frames exactly from the
//! playlist's marks when present; [`TimelineContinuity::adjust`] infers seams from PTS jumps
//! otherwise, and [`TimelineContinuity::map_picture`] picks between them so every muxer/sink shares one
//! correction path.

use crate::Error;

/// A backward PTS step larger than this is a clip-boundary discontinuity (source PES PTS reset),
/// NOT B-frame reorder (HEVC/H.264 tops out ~16 frames, <1s @24fps).
pub const DISCONTINUITY_BACKSTEP_NS: i64 = 3_000_000_000;
/// Sub-frame gap inserted after a rebased discontinuity so the first frame of
/// the new clip lands strictly after the previous timeline high (1 ms).
pub(crate) const DISCONTINUITY_GAP_NS: i64 = 1_000_000;

// A video step that comes back to where it began within JUMP_PICTURES pictures was damage. Over
// FORWARD_JUMP_NS ahead (after JUMP_MIN_RUN steady pictures) a return within JUMP_RETURN_NS
// proves it; a shorter step, or one back for more than one picture, needs a witness.
/// A step of the video further ahead than this may be a damaged time.
pub const FORWARD_JUMP_NS: i64 = 10_000_000_000;
/// A picture this close to where a step began has returned from it.
pub const JUMP_RETURN_NS: i64 = 1_000_000_000;
/// Pictures within which a step must return to count as damage.
pub const JUMP_PICTURES: u32 = 32;
const JUMP_MIN_RUN: u32 = 8;
// The longest a picture lasts in moving video: how far a damaged run can carry the clock.
const SLOWEST_PICTURE_NS: i64 = 100_000_000;
// The largest step back that counts as picture reorder when its depth is measured.
const MAX_REORDER_DIP_NS: i64 = 1_000_000_000;
// One turn of the 33-bit, 90 kHz PTS, in ns.
pub(crate) const PTS_WRAP_NS: i64 = (1i64 << 33) * 100_000 / 9;

// How close a frame's PTS must be to a clip's IN mark to be recognised as that clip's opening
// frame, vs. the previous clip's overlapping tail.
pub(crate) const CLIP_START_TOLERANCE_NS: i64 = 250_000_000;

/// MPLS 45 kHz tick → nanoseconds. PlayItem `in_time`/`out_time` are 45 kHz
/// (`titles::Clip`, and `titles::mpls` divides by 45000.0 for the same reason).
pub fn mpls_ticks_to_ns(ticks: u32) -> i64 {
    // Rounded as the PES PTS is, so a picture exactly on a mark compares equal to it.
    crate::codec::pts_to_ns(i64::from(ticks) * 2)
}

/// Showings of a clip that repeat content an earlier one took: the feed holds each clip once,
/// so they are gaps in the output.
pub fn lost_showings(clips: &[titles::Clip]) -> u64 {
    let mut marks: Vec<(&str, u32, u32)> = (clips.iter().filter(|c| c.marks_on_pes_clock))
        .map(|c| (&*c.clip_id, c.in_time, c.out_time))
        .collect();
    marks.sort_unstable();
    let mut lost = 0u64;
    let mut done: Option<(&str, u32)> = None;
    for (id, from, to) in marks {
        let end = done.filter(|d| d.0 == id).map(|d| d.1);
        lost += u64::from(end.is_some_and(|e| from < e));
        done = Some((id, end.map_or(to, |e| e.max(to))));
    }
    lost
}

/// Most units one damaged PES time is taken to cover.
pub const MAX_RUN: usize = 16;

/// How many of the outermost times `ends` (90 kHz ticks, outermost first, each with its output)
/// are one output's run under 1 s long and over 10 s from all others: the units one damaged PES
/// time stamps.
pub fn outlier_run(ends: &[(i64, usize)]) -> Option<usize> {
    const SECOND: i64 = 90_000;
    let gap = |w: &[(i64, usize)]| (w[1].0 - w[0].0).abs() > 10 * SECOND;
    let n = ends.windows(2).position(gap)? + 1;
    let (first, out) = ends[0];
    (ends[..n].iter())
        .all(|e| e.1 == out && (e.0 - first).abs() < SECOND)
        .then_some(n)
}

/// One clip's placement on the output timeline, derived from its PlayItem marks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct SeamClip {
    /// Clip IN mark in the shared source clock (ns).
    pub in_ns: i64,
    /// Clip OUT mark in the shared source clock (ns).
    pub out_ns: i64,
    /// Added to a raw PTS inside this clip to place it on the output timeline.
    /// Equals (sum of every earlier clip's playable duration) − `in_ns`.
    pub offset_ns: i64,
    /// Byte range this clip occupies in the title's feed, when known. A byte offset resolves an
    /// overlap that timestamps alone cannot.
    pub feed_span: Option<(u64, u64)>,
}

impl SeamClip {
    // Where a raw PTS inside the marks belongs on the output timeline.
    fn place(&self, raw_ns: i64) -> Option<i64> {
        let inside = raw_ns >= self.in_ns && raw_ns <= self.out_ns;
        inside.then(|| raw_ns.saturating_add(self.offset_ns))
    }
}

/// The playlist's own answer to "where does each clip belong on the timeline": a
/// seamless-branching title's PlayItems can overlap or skip in the shared clock.
pub struct SeamPlan {
    // Whether the per-clip feed spans tile the feed contiguously from 0, so a byte offset can
    // be trusted to identify a clip. If not, provenance is disabled.
    spans_trusted: bool,
    clips: Vec<SeamClip>,
    // The run of clips on each feed span, in feed order.
    by_byte: Vec<Run>,
    // Frames dropped (per track) for falling outside every clip's marks, or for predicting
    // from a picture that did. Counted so an unexpected volume is visible instead of silent.
    dropped: Vec<u64>,
    // Where each track is, and what it has shown so far (see `TrackPos`). Each track crosses a
    // join on its OWN frame, since overlap tails arrive after the next clip's video.
    cursors: Vec<TrackPos>,
    /// Per clip: the first and last raw PTS kept, over all tracks.
    reached: Vec<Option<(i64, i64)>>,
}

// Consecutive clips that share one feed span.
#[derive(Debug, Clone, Copy)]
struct Run {
    first: usize,
    end: usize,
    // The marks rise without overlap: a timestamp is found by binary search.
    rising: bool,
}

/// Where one track currently sits in the clip list.
#[derive(Debug, Clone, Copy, Default)]
struct TrackPos {
    clip: usize,
    last_raw_ns: Option<i64>,
    /// The last OUTPUT timestamp emitted for this track. The placement rules are heuristics
    /// over marks; this checks what they are for: a track's output never runs backwards.
    last_out_ns: Option<i64>,
    /// What this video track's trims took from the pictures after them.
    refs: TrimRefs,
    /// The clip on whose OUT mark a kept picture of this track sits.
    out_taken: Option<usize>,
    /// Highest output PTS kept.
    high_ns: Option<i64>,
    /// Output time crossed in steps a playing track makes.
    covered_ns: i64,
    /// Clip and raw PTS of the last picture that stood in its clip: kept, or lost only to damage.
    inside: Option<(usize, i64)>,
    /// Where a far step left from, and the pictures since.
    away: Option<(i64, u32)>,
    /// The references were broken by damage, not by a mark.
    hurt: bool,
    /// Pictures whose timestamps were damaged, not reported yet.
    damaged: u64,
    /// Placed by marks alone: the clip and last output before the last frame leapt ahead.
    leapt_from: Option<(usize, Option<i64>)>,
}

/// A video picture as the seam plan sees it: enough to keep its trims decodable.
#[derive(Debug, Clone, Copy)]
pub struct SeamPic {
    /// A decoder can start at this picture.
    pub keyframe: bool,
    /// The picture's type and what depends on it, when the stream says.
    pub coding: Option<crate::codec::PictureInfo>,
}

/// Whether a video track's kept pictures still have their references after a trim. A mark
/// need not sit on a random-access picture: a player decodes from it and shows from the
/// mark, but this output can only drop, so a picture predicting from a trimmed one goes too.
#[derive(Debug, Clone, Copy, Default)]
struct TrimRefs {
    /// A picture later ones may reference was not kept: drop up to the next keyframe.
    broken: bool,
    /// The keyframe that ended a broken run (PTS): its leading pictures predict from before it.
    /// Not set for a closed GOP.
    resumed_at: Option<i64>,
    /// The last keyframe's PTS: a picture displayed before it is leading, and no trailing
    /// picture predicts from a leading one.
    key_ns: Option<i64>,
    /// A leading reference picture was not kept: later leading pictures go too.
    lead_broken: bool,
    /// A lost reference whose time names no side of the keyframe.
    unsided: bool,
}

impl TrimRefs {
    // Decide a picture (decode order) the marks `placed`; true keeps it.
    fn admit(&mut self, raw_ns: i64, placed: bool, pic: SeamPic) -> bool {
        let leading = !pic.keyframe && self.key_ns.is_some_and(|k| raw_ns < k);
        let behind = self.key_ns.map_or(0, |k| k.saturating_sub(raw_ns));
        let sideless = leading && !placed && behind > DISCONTINUITY_BACKSTEP_NS;
        // The next picture names the side; after the last leading picture that errs towards dropping.
        if !sideless && std::mem::take(&mut self.unsided) {
            if leading {
                self.lead_broken = true;
            } else {
                self.broken = true;
            }
        }
        if pic.keyframe {
            let closed = pic.coding.is_some_and(|c| c.closed_gop());
            self.resumed_at = (self.broken && !closed).then_some(raw_ns);
            self.broken = false;
            self.key_ns = Some(raw_ns);
            self.lead_broken = false;
        }
        let keep =
            placed && !self.broken && !(leading && (self.resumed_at.is_some() || self.lead_broken));
        // Unknown coding may be a reference; an MPEG-2 B-picture never is.
        let referenced = pic.coding.is_none_or(|c| c.may_be_referenced());
        if !keep && referenced {
            if sideless {
                self.unsided = true;
            } else if leading {
                self.lead_broken = true;
            } else {
                self.broken = true;
            }
        }
        keep
    }
}

impl SeamPlan {
    /// Build a plan, or `None` when there's nothing to place (no clips, or unusable marks). A
    /// single clip still gets a plan, to trim to `[in, out]`.
    pub fn from_clips(clips: &[titles::Clip]) -> Option<Self> {
        if clips.is_empty() {
            return None;
        }
        // Trust the spans only if they tile the feed contiguously from 0 (a repeated
        // clip reusing its first span is fine). Any gap/overlap/missing span/nonzero
        // start means scan and mux disagree, so a byte offset would pick the wrong clip.
        let mut spans_trusted = true;
        let mut expect: u64 = 0;
        let mut prev_span: Option<(u64, u64)> = None;
        let mut by_byte: Vec<usize> = Vec::with_capacity(clips.len());
        for (i, c) in clips.iter().enumerate() {
            match c.feed_span {
                Some(sp) if Some(sp) == prev_span => {}
                Some((s, e)) if s == expect && e > s => {
                    expect = e;
                    prev_span = Some((s, e));
                    by_byte.push(i);
                }
                Some(sp) => {
                    // Shown again after other clips: only the same showing of the same bytes.
                    let first = by_byte
                        .binary_search_by_key(&Some(sp.0), |&f| clips[f].feed_span.map(|x| x.0))
                        .ok()
                        .map(|k| &clips[by_byte[k]]);
                    if !first.is_some_and(|f| {
                        f.feed_span == Some(sp)
                            && f.in_time == c.in_time
                            && f.out_time == c.out_time
                    }) {
                        spans_trusted = false;
                        break;
                    }
                    // What follows is not a run of the span shown before the repeat.
                    prev_span = None;
                }
                // It brought no bytes, so it owns none; its place on the timeline stays.
                None => prev_span = None,
            }
        }
        spans_trusted &= !by_byte.is_empty();
        if !spans_trusted {
            by_byte.clear();
            tracing::debug!(
                target: "packetizer",
                "clip feed spans do not tile the title's feed; placing by marks instead"
            );
        }
        let repeats = lost_showings(clips);
        if repeats > 0 {
            tracing::warn!(
                target: "packetizer",
                repeats,
                "a clip shown again later in the playlist is read once; its later showings are gaps"
            );
        }

        let mut out: Vec<SeamClip> = Vec::with_capacity(clips.len());
        let mut cum: i64 = 0;
        for c in clips {
            let in_ns = mpls_ticks_to_ns(c.in_time);
            let out_ns = mpls_ticks_to_ns(c.out_time);
            // Under trusted spans an empty clip holds nothing and takes no time. Without them
            // its frames cannot be told from its neighbours', and inverted marks select nothing.
            let empty = out_ns == in_ns && spans_trusted;
            if out_ns <= in_ns && !empty {
                tracing::warn!(
                    target: "packetizer",
                    in_ns, out_ns,
                    "no seam plan: a clip's marks are empty or inverted"
                );
                return None;
            }
            // Non-advancing marks across clips are normal (each clip has its own STC), so
            // timestamp inference refuses them, but provenance places by byte offset +
            // each clip's `offset_ns`, needing marks only to test `[in, out]` membership.
            if !spans_trusted
                && let Some(prev) = out.last()
                && in_ns <= prev.in_ns
            {
                tracing::info!(
                    target: "packetizer",
                    "no seam plan: the clips' marks do not advance and the feed \
                     spans cannot be trusted, so nothing can place them"
                );
                return None;
            }
            out.push(SeamClip {
                in_ns,
                // No timestamp stands in an empty clip.
                out_ns: if empty {
                    in_ns.saturating_sub(1)
                } else {
                    out_ns
                },
                offset_ns: cum.saturating_sub(in_ns),
                feed_span: c.feed_span,
            });
            cum = cum.saturating_add(out_ns - in_ns);
        }
        if cum == 0 {
            return None;
        }
        // `distinct_spans < clips`: clips share a feed span (a seamlessly branched title).
        let runs = out.chunk_by(|a, b| a.feed_span == b.feed_span).count();
        let distinct_spans = runs - usize::from(out[0].feed_span.is_none());

        tracing::info!(
            target: "packetizer",
            clips = out.len(),
            distinct_spans,
            spans_trusted,
            total_ns = cum,
            "seam plan built"
        );

        let by_byte = by_byte
            .into_iter()
            .map(|first| {
                let same = |c: &&SeamClip| c.feed_span == out[first].feed_span;
                let end = first + out[first..].iter().take_while(same).count();
                // The binary search needs ordered OUT marks, which an empty clip's are not.
                let run = &out[first..end];
                let rising = run.iter().all(|c| c.in_ns <= c.out_ns)
                    && run.windows(2).all(|w| w[0].out_ns <= w[1].in_ns);
                Run { first, end, rising }
            })
            .collect();

        Some(Self {
            spans_trusted,
            reached: vec![None; out.len()],
            clips: out,
            by_byte,
            cursors: Vec::new(),
            dropped: Vec::new(),
        })
    }

    // A frame was kept: evidence that the marks are on the frames' clock.
    fn note_kept(&mut self, raw_ns: i64, out_ns: i64, track: usize) {
        let Some(pos) = self.cursors.get_mut(track) else {
            return;
        };
        if let Some(r) = self.reached.get_mut(pos.clip) {
            *r = Some(r.map_or((raw_ns, raw_ns), |(a, b)| (a.min(raw_ns), b.max(raw_ns))));
        }
        let step = pos.high_ns.map_or(0, |h| out_ns.saturating_sub(h));
        if (1..=DISCONTINUITY_BACKSTEP_NS).contains(&step) {
            pos.covered_ns = pos.covered_ns.saturating_add(step);
        }
        // A far step, either way, restarts the count from there: one damaged time costs two steps.
        if pos.high_ns.is_none() || !(-DISCONTINUITY_BACKSTEP_NS..=0).contains(&step) {
            pos.high_ns = Some(out_ns);
        }
    }

    // Time the marks select, with what several clips select of one feed span counted once.
    fn promised_ns(&self) -> i64 {
        // A clip without bytes has no time any frame could fill.
        let mut marks: Vec<(u64, i64, i64)> = (self.clips.iter().enumerate())
            .filter(|(_, c)| !self.spans_trusted || c.feed_span.is_some())
            .map(|(i, c)| {
                let span = c.feed_span.filter(|_| self.spans_trusted);
                (span.map_or(i as u64, |s| s.0), c.in_ns, c.out_ns)
            })
            .collect();
        marks.sort_unstable();
        let mut sum = 0i64;
        let mut done: Option<(u64, i64)> = None;
        for (key, from, to) in marks {
            let end = done.filter(|d| d.0 == key).map_or(from, |d| d.1);
            sum = sum.saturating_add(to.saturating_sub(from.max(end)).max(0));
            done = Some((key, end.max(to)));
        }
        sum
    }

    // Whether the kept frames span 9/10 of what the marks select and one track plays through half
    // of it. Marks on another clock keep nothing, one end, or a few strays.
    fn marks_fit(&self) -> bool {
        let promised = i128::from(self.promised_ns());
        let reached: i128 = (self.reached.iter().flatten())
            .map(|&(a, b)| i128::from(b.saturating_sub(a)))
            .sum();
        promised > 0 && reached * 10 >= promised * 9 && self.covers_half(0..self.cursors.len())
    }

    // Whether one of `tracks` plays through half of what the marks select.
    fn covers_half(&self, tracks: impl Iterator<Item = usize>) -> bool {
        let covered = tracks
            .filter_map(|t| self.cursors.get(t))
            .map(|c| c.covered_ns)
            .max()
            .unwrap_or(0);
        i128::from(covered) * 2 >= i128::from(self.promised_ns())
    }

    // Whether byte `b` names exactly one clip. Where several share a file, a picture outside
    // the marks cannot be told from a trim.
    fn one_clip_at(&self, b: u64) -> bool {
        self.spans_trusted && self.run_at_byte(b).is_some_and(|r| r.end - r.first == 1)
    }

    // Count the pictures a damaged timestamp cost. Proof is a far step out of the marks that
    // comes back to where it left; a trim at a mark never does.
    fn note_damage(
        &mut self,
        raw_ns: i64,
        track: usize,
        keyframe: bool,
        placed: bool,
        keep: bool,
        was_broken: bool,
    ) {
        let pos = &mut self.cursors[track];
        let clip = pos.clip;
        if pos.inside.is_some_and(|(c, _)| c != clip) {
            (pos.inside, pos.away, pos.hurt) = (None, None, false);
        }
        let off = |left: i64| raw_ns.saturating_sub(left).saturating_abs();
        if !placed {
            pos.away = match (pos.away, pos.inside) {
                (Some((left, n)), _) if n < JUMP_PICTURES && off(left) > FORWARD_JUMP_NS => {
                    Some((left, n + 1))
                }
                (None, Some((_, left))) if off(left) > FORWARD_JUMP_NS => Some((left, 1)),
                _ => None,
            };
            if pos.away.is_none() {
                (pos.inside, pos.hurt) = (None, false);
            }
            return;
        }
        if let Some((left, n)) = pos.away.take()
            && off(left) <= JUMP_RETURN_NS
        {
            pos.damaged = pos.damaged.saturating_add(u64::from(n));
            pos.hurt |= was_broken;
        }
        // Damage reaches past the keyframe that ends it only for that one's leading pictures.
        if keyframe {
            pos.hurt &= was_broken;
        }
        if !keep && pos.hurt {
            pos.damaged = pos.damaged.saturating_add(1);
        }
        pos.inside = (keep || pos.hurt).then_some((clip, raw_ns));
    }

    /// How many frames this track has had dropped for falling outside every
    /// clip's marks.
    pub fn dropped_for(&self, track: usize) -> u64 {
        self.dropped.get(track).copied().unwrap_or(0)
    }

    /// Frames dropped across every track.
    pub fn dropped_total(&self) -> u64 {
        self.dropped.iter().fold(0u64, |a, b| a.saturating_add(*b))
    }

    /// Total playable duration (ns) — the sum of every clip's `out − in`. This
    /// is the length the title actually is, and what the output timeline must
    /// end at.
    #[cfg(test)]
    pub fn total_ns(&self) -> i64 {
        self.clips
            .iter()
            .map(|c| c.out_ns - c.in_ns)
            .fold(0i64, |a, b| a.saturating_add(b))
    }

    // Which clip owns feed byte `b`: the first of its run.
    #[cfg(test)]
    fn clip_at_byte(&self, b: u64) -> Option<usize> {
        self.run_at_byte(b).map(|r| r.first)
    }

    // The run that owns feed byte `b`, by BINARY SEARCH (spans tile the feed contiguously, so a
    // scan would be ~900 comparisons per frame on a large disc).
    fn run_at_byte(&self, b: u64) -> Option<Run> {
        let i = self
            .by_byte
            .partition_point(|r| self.clips[r.first].feed_span.is_some_and(|(s, _)| s <= b));
        let run = self.by_byte[i.checked_sub(1)?];
        let (s, e) = self.clips[run.first].feed_span?;
        (b >= s && b < e).then_some(run)
    }

    // Pick the member of a shared-span run whose marks contain `raw_ns` (several PlayItems can
    // reference one file). Falls back to the first.
    fn clip_in_run_for(&self, run: Run, raw_ns: i64) -> usize {
        let clips = &self.clips[run.first..run.end];
        let holds = |c: &SeamClip| c.place(raw_ns).is_some();
        let found = if run.rising {
            let i = clips.partition_point(|c| c.out_ns < raw_ns);
            clips.get(i).is_some_and(holds).then_some(i)
        } else {
            clips.iter().position(holds)
        };
        run.first + found.unwrap_or(0)
    }

    /// [`Self::place`] a video picture, also dropping one that predicts from a picture
    /// the marks dropped (see [`TrimRefs`]).
    fn place_picture(
        &mut self,
        raw_ns: i64,
        track: usize,
        has_reorder: bool,
        src_byte: Option<u64>,
        pic: SeamPic,
    ) -> Option<i64> {
        let placed = self.place(raw_ns, track, has_reorder, src_byte);
        // A lost leading reference costs the leading pictures behind it, up to the next keyframe.
        let refs = &self.cursors[track].refs;
        let was_broken = refs.broken || refs.unsided || (refs.lead_broken && !pic.keyframe);
        let keep = self.cursors[track]
            .refs
            .admit(raw_ns, placed.is_some(), pic);
        if src_byte.is_some_and(|b| self.one_clip_at(b)) {
            self.note_damage(
                raw_ns,
                track,
                pic.keyframe,
                placed.is_some(),
                keep,
                was_broken,
            );
        }
        if placed.is_some() && !keep {
            self.count_drop(track);
            return None;
        }
        // A picture on the OUT mark would share the next clip's first timestamp.
        let clip = self.cursors[track].clip;
        let (cur, next) = (self.clips[clip], self.clips.get(clip + 1).copied());
        let joins = next.is_some_and(|n| {
            n.in_ns != cur.out_ns || (self.spans_trusted && n.feed_span != cur.feed_span)
        });
        let on_out = joins && raw_ns >= cur.out_ns;
        // Untrusted spans: a second picture on a contiguous join's mark opens the next clip.
        let shared = !joins && !self.spans_trusted && next.is_some() && raw_ns == cur.out_ns;
        let p = placed?;
        if on_out {
            return Some(p.saturating_sub(DISCONTINUITY_GAP_NS));
        }
        if shared && self.cursors[track].out_taken.replace(clip) == Some(clip) {
            return Some(p.saturating_add(DISCONTINUITY_GAP_NS));
        }
        Some(p)
    }

    // Count a dropped frame of `track`; whether it is the track's first.
    fn count_drop(&mut self, track: usize) -> bool {
        self.dropped[track] = self.dropped[track].saturating_add(1);
        self.dropped[track] == 1
    }

    /// Place a raw PTS for `track`, advancing that track's own clip cursor.
    /// `None` means DROP: the frame lies outside every clip's marks, so the
    /// playlist does not include it.
    fn place(
        &mut self,
        raw_ns: i64,
        track: usize,
        has_reorder: bool,
        src_byte: Option<u64>,
    ) -> Option<i64> {
        if self.cursors.len() <= track {
            self.cursors.resize(track + 1, TrackPos::default());
            self.dropped.resize(track + 1, 0);
        }
        let pos = self.cursors[track];
        let mut clip = pos.clip;

        // Advance on a SKIP (past this OUT) or an OVERLAP (backward PTS step to next
        // clip's IN, since PTS only runs forward within a clip) — per track. Provenance
        // (byte offset) beats inference for overlaps; heuristics below are the fallback.
        if self.spans_trusted
            && let Some(b) = src_byte
            && let Some(run) = self.run_at_byte(b)
        {
            // One FILE can be referenced by several PlayItems sharing one feed span, so
            // provenance narrows only to the RUN; timestamp then picks the reference.
            let found = self.clip_in_run_for(run, raw_ns);
            let c = self.clips[found];
            let placed = c.place(raw_ns);
            self.cursors[track] = TrackPos {
                clip: found,
                last_raw_ns: Some(raw_ns),
                last_out_ns: placed.or(pos.last_out_ns),
                leapt_from: None,
                ..pos
            };
            // Outside its own clip's marks: material the playlist excludes (a clip's file is
            // not trimmed to its marks). Counted, so the volume gates in the sinks can see it;
            // the first per track is logged, as a clue to a volume-gate failure.
            if placed.is_none() && self.count_drop(track) {
                tracing::info!(
                    target: "packetizer",
                    track,
                    clip = found,
                    byte = b,
                    raw_ns,
                    in_ns = c.in_ns,
                    out_ns = c.out_ns,
                    "frame outside its clip's marks (by provenance); dropping"
                );
            }
            return placed;
        }

        // No byte offset means placing by marks across clips, which isn't expected
        // under a plan (every demuxed source stamps provenance) and can strand a
        // track if the marks don't advance. Log once per track, not silently.
        if src_byte.is_none() && pos.last_raw_ns.is_none() {
            tracing::info!(
                target: "packetizer",
                track,
                "track has no source offset under a seam plan; placing it from \
                 timestamps, which is only reliable while the marks advance"
            );
        }

        // Bounded by the clip count, so a wild PTS cannot spin here.
        let mut stepped = false;
        while clip + 1 < self.clips.len() {
            let cur = self.clips[clip];
            let next_in = self.clips[clip + 1].in_ns;
            let past_out = raw_ns > cur.out_ns;
            // Must land ON/after next IN or a backward step walks the cursor to the
            // list's end. Reorder tracks (e.g. a DV enhancement layer) require landing
            // ON the mark so a reorder dip isn't misread as a crossing; sparse tracks accept any step.
            let stepped_back = next_in < cur.out_ns
                && pos.last_raw_ns.is_some_and(|last| raw_ns < last)
                && if has_reorder {
                    // A dip of picture reorder is no join, unless this clip is at its end.
                    // saturating_abs: `abs()` panics on i64::MIN.
                    (raw_ns.saturating_sub(next_in)).saturating_abs() <= CLIP_START_TOLERANCE_NS
                        && pos.last_raw_ns.is_some_and(|last| {
                            cur.out_ns.saturating_sub(last) <= CLIP_START_TOLERANCE_NS
                                || last.saturating_sub(raw_ns) > MAX_REORDER_DIP_NS
                        })
                } else {
                    raw_ns >= next_in.saturating_sub(CLIP_START_TOLERANCE_NS)
                        && raw_ns <= self.clips[clip + 1].out_ns
                };
            if past_out || stepped_back {
                stepped |= stepped_back;
                clip += 1;
            } else {
                break;
            }
        }

        // Invariant enforced directly, not just via heuristics: output must never run
        // backwards, as a stale cursor would make it. Tolerance is
        // DISCONTINUITY_BACKSTEP_NS (B-frame jitter); a failing candidate is rejected, or dropped.
        let rewinds = |c: &SeamClip| {
            let out = raw_ns.saturating_add(c.offset_ns);
            (pos.last_out_ns)
                .is_some_and(|last| last.saturating_sub(out) > DISCONTINUITY_BACKSTEP_NS)
        };
        let accepts = |c: &SeamClip| c.place(raw_ns).filter(|_| !rewinds(c));
        // Move the cursor only if a later clip actually accepts this frame; leaving
        // it in place keeps a bad frame recoverable instead of stranding the track.
        if rewinds(&self.clips[clip])
            && let Some(n) = (self.clips[clip + 1..].iter()).position(|c| accepts(c).is_some())
        {
            clip += 1 + n;
        }

        let c = self.clips[clip];
        let mut placed = accepts(&c);
        // One damaged time moved the track ahead: this frame is back where it was.
        if placed.is_none()
            && rewinds(&c)
            && let Some((was, last)) = pos.leapt_from
        {
            let back = (self.clips[was].place(raw_ns)).filter(|out| {
                last.is_none_or(|l| l.saturating_sub(*out) <= DISCONTINUITY_BACKSTEP_NS)
            });
            if back.is_some() {
                (clip, placed) = (was, back);
            }
        }
        let leapt = placed.is_some_and(|out| {
            clip > pos.clip
                || (pos.last_out_ns)
                    .is_some_and(|l| out.saturating_sub(l) > DISCONTINUITY_BACKSTEP_NS)
        });
        let stray = placed.is_none() && clip != pos.clip && !stepped;
        self.cursors[track] = if stray {
            // A dropped frame that only ran past the marks says nothing about where the track is.
            TrackPos {
                last_raw_ns: pos.last_raw_ns.or(Some(raw_ns)),
                ..pos
            }
        } else {
            TrackPos {
                clip,
                last_raw_ns: Some(raw_ns),
                last_out_ns: placed.or(pos.last_out_ns),
                leapt_from: leapt.then_some((pos.clip, pos.last_out_ns)),
                ..pos
            }
        };
        // Once per track, and only on the first drop: a join legitimately
        // drops a handful of frames, so this must not become per-frame
        // noise on a normal title. The total is available to callers.
        if placed.is_none() && self.count_drop(track) {
            tracing::debug!(
                target: "packetizer",
                track,
                clip,
                raw_ns,
                in_ns = c.in_ns,
                out_ns = c.out_ns,
                "frame outside the playlist's clip marks; dropping"
            );
        }
        placed
    }
}

/// A video step that left the frontier and may prove damaged.
#[derive(Debug, Clone, Copy)]
struct Away {
    /// The frontier it left, and the offset at that time.
    before: i64,
    offset: i64,
    /// Epochs opened since, which a return takes back.
    opened: usize,
    /// Pictures since.
    seen: u32,
    /// It left by more than FORWARD_JUMP_NS ahead: its return needs no other track.
    far: bool,
    /// The reorder depth at that time.
    dip: i64,
    /// A steady passive track kept to the old clock since.
    kept: bool,
}

/// A passive track's own offset while its epoch has no video.
#[derive(Debug, Clone, Copy)]
struct Provisional {
    offset: i64,
    /// The raw PTS its clock left by the last far step since, and the offset there.
    left: Option<(i64, i64)>,
}

// `mapped`, moved by one PTS wrap when that and only that puts it within `near` of `high`.
fn unwrap_near(mapped: i64, high: i64, near: i64) -> i64 {
    [
        mapped,
        mapped.saturating_add(PTS_WRAP_NS),
        mapped.saturating_sub(PTS_WRAP_NS),
    ]
    .into_iter()
    .find(|p| p.saturating_sub(high).saturating_abs() <= near)
    .unwrap_or(mapped)
}

/// Global timeline corrector: holds a SeamPlan when usable, else falls back to PTS-jump
/// inference. The main video drives epoch decisions; without video the first sound track does.
#[derive(Default)]
pub struct TimelineContinuity {
    /// Offset (ns) added to raw PTS for the CURRENT epoch.
    pub offset_ns: i64,
    /// Highest adjusted VIDEO PTS (ns) accepted onto the timeline so far — the
    /// running frontier. `None` until the first video frame. Only video advances
    /// it; non-video tracks never touch it.
    pub high_ns: Option<i64>,
    /// The playlist's clip placement, when the source has one. Present = the
    /// marks are known and are used verbatim; absent = fall back to inferring
    /// seams from PTS jumps, which is all any non-BD source has ever had.
    pub seams: Option<SeamPlan>,
    // Every epoch already left behind, oldest first, as (offset, frontier when it closed) — a
    // single previous offset can't name a straggler's epoch.
    epoch_offsets: Vec<(i64, i64)>,
    // Last raw PTS seen per track, for spotting a track's own discontinuity (distinct from the
    // shared frontier).
    last_raw_ns: Vec<Option<i64>>,
    // Per track, its last frame of an epoch that closed: the raw PTS, and where it went.
    closed_at: Vec<Option<(i64, i64)>>,
    // The picture of the main video being placed is a keyframe.
    keyframe: bool,
    /// Per-track provisional offset for frames arriving before the video frame that opens their
    /// epoch, tagged with the epoch sequence it was captured in (see `epoch_seq`). Never
    /// written to offset_ns/high_ns and never retires an epoch.
    provisional: Vec<Option<(u64, Provisional)>>,
    /// Monotonic epoch counter, bumped once per `open_epoch`. Used as the epoch
    /// IDENTITY a provisional is tagged with, instead of `epoch_offsets.len()`:
    /// that length is capped at MAX_EPOCHS, so past the cap it stops changing and
    /// a provisional captured then would compare equal forever and never retire —
    /// outliving its epoch and mis-offsetting later passive frames. A monotonic
    /// counter always advances.
    epoch_seq: u64,
    // Video pictures since the epoch opened.
    run: u32,
    // An open step off the frontier, in either direction.
    away: Option<Away>,
    // Per passive track: the raw PTS before its own clock jumped away.
    left_raw: Vec<Option<i64>>,
    // Set when a jump proved damaged: the output timestamp the damaged ones were above.
    damaged_above: Option<i64>,
    // A forward gap was reported.
    warned_gap: bool,
    // The deepest reorder dip below the frontier in this epoch.
    dip_ns: i64,
    /// Set by a sink whose clock cannot move back: a forward jump is never taken back.
    pub forward_only: bool,
    // Without video: the sound track that drives the epochs, the first one heard.
    sound: Option<usize>,
}

/// Most epochs retained for straggler resolution. A title has a handful; this
/// only bounds a pathological source that rebases without end.
const MAX_EPOCHS: usize = 64;

impl TimelineContinuity {
    /// A timeline without clip marks: joins are found from jumps in the timestamps.
    pub fn new() -> Self {
        Self::default()
    }

    /// Whether `track` drives the epochs: the main video, or without one the first sound
    /// track that has a frame.
    pub fn drives(&mut self, track: usize, video: Option<usize>, is_sound: bool) -> bool {
        if video.is_some() {
            return video == Some(track);
        }
        if self.sound.is_none() && is_sound {
            self.sound = Some(track);
        }
        self.sound == Some(track)
    }

    /// Corrector driven by a title's PlayItem marks where they exist, else `Self::new`'s
    /// inference.
    pub fn with_clips(clips: &[titles::Clip]) -> Self {
        // Only marks on the PES clock plan seams: marks on another clock (HD DVD XPL times)
        // would drop content the PTS wasn't measured against, so those keep inference.
        let seams = (clips.iter().all(|c| c.marks_on_pes_clock))
            .then(|| SeamPlan::from_clips(clips))
            .flatten();
        Self {
            seams,
            ..Self::new()
        }
    }

    /// Total frames dropped for falling outside the playlist's clip marks. Zero without a seam
    /// plan.
    pub fn dropped_total(&self) -> u64 {
        self.seams.as_ref().map_or(0, |p| p.dropped_total())
    }

    /// Frames dropped for falling outside the playlist's clip marks, counted
    /// ONLY over `tracks` — the numerator/denominator alignment a filtered sink
    /// needs. A `demux://` variant that persists a subset of tracks (e.g.
    /// `audio://`) counts its written denominator over just those tracks, so the
    /// drop count it gates on must cover the SAME set: a video track dropped at a
    /// clip join during an `audio://` export is not evidence the audio files came
    /// up short. Zero without a seam plan.
    pub fn dropped_for(&self, tracks: &[usize]) -> u64 {
        self.seams.as_ref().map_or(0, |p| {
            tracks
                .iter()
                .fold(0u64, |a, &t| a.saturating_add(p.dropped_for(t)))
        })
    }

    /// The volume gate every sink runs at its end, over the frames it wrote and the `dropped` of
    /// the same tracks. Dropping more than was kept is normal when the marks select a small part
    /// of a clip's file; it fails only where the kept frames do not span what the marks select,
    /// as then the marks are not on the frames' clock.
    pub fn check_drops(&self, dropped: u64, written: u64) -> std::io::Result<()> {
        if dropped == 0 {
            return Ok(());
        }
        if written == 0 {
            return Err(Error::NothingWritten.into());
        }
        if dropped > written && !self.seams.as_ref().is_some_and(SeamPlan::marks_fit) {
            return Err(Error::MostDropped { dropped, written }.into());
        }
        tracing::info!(
            target: "packetizer",
            dropped,
            frames_written = written,
            "frames outside the playlist's clip marks were dropped"
        );
        Ok(())
    }

    /// `check_drops` for a sink that writes only `tracks`, `steady` being those that are not
    /// sparse subtitles. Marks that fit the title are right: a written track with little or
    /// nothing inside them is short, not misplaced, and that is said.
    pub fn check_drops_of(
        &self,
        tracks: &[usize],
        steady: &[usize],
        written: u64,
    ) -> std::io::Result<()> {
        let dropped = self.dropped_for(tracks);
        let fit = (self.seams.as_ref()).filter(|p| dropped > written && p.marks_fit());
        if let Some(p) = fit
            && (written == 0 || (!steady.is_empty() && !p.covers_half(steady.iter().copied())))
        {
            tracing::warn!(
                target: "packetizer",
                dropped,
                frames_written = written,
                "most frames of the exported tracks lie outside the playlist's clip marks and \
                 were left out"
            );
            return Ok(());
        }
        self.check_drops(dropped, written)
    }

    /// Report the pictures of `tracks` (all when `None`) that damaged timestamps cost or
    /// misplaced, to the log and to the run's loss count. Taken: a second call adds nothing.
    pub fn report_damaged(&mut self, tracks: Option<&[usize]>, lost: Option<&crate::LostUnits>) {
        let Some(plan) = &mut self.seams else { return };
        let mut damaged = 0u64;
        for (t, pos) in plan.cursors.iter_mut().enumerate() {
            if tracks.is_none_or(|ts| ts.contains(&t)) {
                damaged = damaged.saturating_add(std::mem::take(&mut pos.damaged));
            }
        }
        if damaged == 0 {
            return;
        }
        tracing::warn!(
            target: "packetizer",
            damaged,
            "pictures with a damaged timestamp were dropped, with the pictures that predict \
             from them, or kept at a wrong time"
        );
        if let Some(lost) = lost {
            lost.add(damaged);
        }
    }

    /// Map a raw PES PTS onto the output timeline, or `None` to drop the frame (only ever
    /// happens under a SeamPlan). Sinks call `map_picture`.
    #[cfg(any(test, feature = "test-util"))]
    pub fn map(
        &mut self,
        raw_pts_ns: i64,
        drives_epoch: bool,
        track: usize,
        has_reorder: bool,
        // Byte offset this frame was read from (`Frame::source`), when the
        // source stamps it. Under a seam plan this identifies the clip
        // directly; without it the mark heuristics are used instead.
        src_byte: Option<u64>,
    ) -> Option<i64> {
        self.map_picture(raw_pts_ns, drives_epoch, track, has_reorder, src_byte, None)
    }

    /// [`Self::map_picture`] for a frame as a sink gets it. `video` is `None` for any other
    /// track, else whether the picture is an entry point.
    pub fn map_frame(
        &mut self,
        frame: &crate::Frame,
        drives_epoch: bool,
        video: Option<bool>,
    ) -> Option<i64> {
        let pic = video.map(|keyframe| SeamPic {
            keyframe,
            coding: frame.coding,
        });
        let src_byte = frame.source.map(|s| s.byte);
        let has_reorder = video.is_some();
        self.map_picture(
            frame.pts,
            drives_epoch,
            frame.track,
            has_reorder,
            src_byte,
            pic,
        )
    }

    /// `map`, and for a video picture (`pic`) a seam plan also drops it when it predicts
    /// from a picture the marks dropped.
    #[inline]
    pub fn map_picture(
        &mut self,
        raw_pts_ns: i64,
        drives_epoch: bool,
        track: usize,
        has_reorder: bool,
        src_byte: Option<u64>,
        pic: Option<SeamPic>,
    ) -> Option<i64> {
        if let Some(plan) = &mut self.seams {
            let placed = match pic {
                Some(pic) => plan.place_picture(raw_pts_ns, track, has_reorder, src_byte, pic),
                None => plan.place(raw_pts_ns, track, has_reorder, src_byte),
            };
            // Marks alone may put a frame in the wrong clip: no evidence then.
            let known = plan.clips.len() == 1 || (plan.spans_trusted && src_byte.is_some());
            if let Some(p) = placed.filter(|_| known) {
                plan.note_kept(raw_pts_ns, p, track);
            }
            if let Some(p) = placed {
                // Keep the frontier meaningful for anything that reads it, and
                // keep `offset_ns` reporting the correction actually applied.
                if drives_epoch {
                    let high = self.high_ns.unwrap_or(p);
                    self.high_ns = Some(high.max(p));
                    let far = p.saturating_sub(high).saturating_abs() > DISCONTINUITY_BACKSTEP_NS;
                    if pic.is_some() && (far || self.away.is_some()) {
                        self.planned_leap(p, high, track);
                    }
                }
                self.offset_ns = p.saturating_sub(raw_pts_ns);
            }
            return placed;
        }
        if drives_epoch {
            self.keyframe = pic.is_some_and(|p| p.keyframe);
        }
        Some(self.adjust(raw_pts_ns, drives_epoch, track))
    }

    // Under a seam plan: a picture placed far off the frontier, or one soon after it. A return to
    // where the leap left proves the times since damaged, and the frontier goes back.
    #[cold]
    fn planned_leap(&mut self, placed: i64, high: i64, track: usize) {
        let Some(a) = self.away.take() else {
            self.away = Some(self.leave(high, true));
            return;
        };
        let seen = a.seen + 1;
        if placed.saturating_sub(a.before).saturating_abs() <= JUMP_RETURN_NS {
            self.high_ns = Some(a.before.max(placed));
            if high > a.before {
                self.damaged_above = Some(a.before);
            }
            let plan = self.seams.as_mut();
            if let Some(pos) = plan.and_then(|p| p.cursors.get_mut(track)) {
                pos.damaged = pos.damaged.saturating_add(u64::from(seen));
            }
        } else if seen < JUMP_PICTURES {
            self.away = Some(Away { seen, ..a });
        }
    }

    // Place a passive track's frame: it never advances the frontier and never opens an
    // epoch, as these tracks each run on their own (sparse or lagging) timeline.
    #[inline]
    fn adjust_passive(&mut self, raw: i64, track: usize) -> i64 {
        if self.last_raw_ns.len() <= track {
            self.last_raw_ns.resize(track + 1, None);
            self.provisional.resize(track + 1, None);
            self.left_raw.resize(track + 1, None);
        }
        let prev = self.last_raw_ns[track].replace(raw);
        // Nearly every frame: no step open, no offset of its own, close to the video.
        if let Some(high) = self.high_ns
            && self.away.is_none()
            && self.provisional[track].is_none()
        {
            let mapped = raw.saturating_add(self.offset_ns);
            if mapped.saturating_sub(high).saturating_abs() <= DISCONTINUITY_BACKSTEP_NS {
                self.left_raw[track] = None;
                return mapped;
            }
        }
        // A provisional only survives until the video opens the epoch for real. Told by the
        // epoch sequence, not `epoch_offsets.len()`, which stops at MAX_EPOCHS.
        if self.provisional[track].is_some_and(|(seq, _)| seq != self.epoch_seq) {
            self.provisional[track] = None;
            self.left_raw[track] = None;
        }
        let Some(high) = self.high_ns else {
            return raw.saturating_add(self.offset_ns);
        };
        let step = prev.map(|p| raw.saturating_sub(p));
        let steady = step.is_some_and(|s| s.saturating_abs() <= JUMP_RETURN_NS);
        // This track says whether the video's step was real.
        if let Some(mut a) = self.away {
            let near =
                |p: i64, q: i64| p.saturating_sub(q).saturating_abs() <= DISCONTINUITY_BACKSTEP_NS;
            let new = near(raw.saturating_add(self.offset_ns), high);
            let old = near(raw.saturating_add(a.offset), a.before);
            if new && !old && (a.offset != self.offset_ns || !a.far) {
                self.away = None;
            } else if old && !new && steady {
                a.kept = true;
                self.away = Some(a);
            }
        }
        let mapped = raw.saturating_add(self.passive_offset(track, raw, step, high));
        if mapped <= high.saturating_add(DISCONTINUITY_BACKSTEP_NS) {
            return mapped;
        }
        // A lagging tail frame of an earlier epoch, which the new offset would fling ahead. A
        // track that restarted ahead of its video has none.
        if self.provisional[track].is_none()
            && let Some(placed) = self.straggler_offset(raw)
        {
            if self.closed_at.len() <= track {
                self.closed_at.resize(track + 1, None);
            }
            self.closed_at[track] = Some((raw, placed));
            return placed;
        }
        // While the video's step back may still prove damaged, a track that did not step
        // with it stays on the offset of before.
        if let Some(a) = self.away
            && a.offset != self.offset_ns
            && steady
        {
            let at = raw.saturating_add(a.offset);
            if at.saturating_sub(high).saturating_abs() <= DISCONTINUITY_BACKSTEP_NS {
                return at;
            }
        }
        mapped
    }

    // The offset a passive frame rides: the current epoch's, unless its own clock jumped back
    // ahead of the video that opens its epoch. A clock that returns was damaged.
    fn passive_offset(&mut self, track: usize, raw: i64, step: Option<i64>, high: i64) -> i64 {
        let mapped = raw.saturating_add(self.offset_ns);
        let near = unwrap_near(mapped, high, FORWARD_JUMP_NS);
        if near != mapped {
            return near.saturating_sub(raw);
        }
        let fell = step.is_some_and(|s| s < -DISCONTINUITY_BACKSTEP_NS);
        let rose = step.is_some_and(|s| s > DISCONTINUITY_BACKSTEP_NS);
        let provisional = self.provisional[track].map(|(_, p)| p);
        let back = if provisional.is_some() { rose } else { fell };
        if let Some(left) = self.left_raw[track]
            && raw >= left.saturating_sub(JUMP_RETURN_NS)
            && mapped >= high.saturating_sub(DISCONTINUITY_BACKSTEP_NS)
            && back
        {
            self.provisional[track] = None;
            self.left_raw[track] = None;
            return self.offset_ns;
        }
        let prev = step.map(|s| raw.saturating_sub(s));
        if let Some(own) = provisional {
            let Some(prev) = prev.filter(|_| rose || fell) else {
                return own.offset;
            };
            let next = match own.left {
                // Back where an earlier far step left: that step was damage.
                Some((left, offset))
                    if (0..=JUMP_RETURN_NS).contains(&raw.saturating_sub(left)) =>
                {
                    Provisional { offset, left: None }
                }
                // A fall is one more join whose video has not come.
                _ => Provisional {
                    offset: if fell {
                        self.offset_behind(raw, high, Some(prev.saturating_add(own.offset)))
                    } else {
                        own.offset
                    },
                    left: Some((prev, own.offset)),
                },
            };
            self.provisional[track] = Some((self.epoch_seq, next));
            return next.offset;
        }
        let ahead = mapped.saturating_sub(high);
        if ahead.saturating_abs() <= DISCONTINUITY_BACKSTEP_NS {
            self.left_raw[track] = None;
        } else if rose && ahead > 0 {
            self.left_raw[track] = self.left_raw[track].or(prev);
        } else if fell && ahead < 0 {
            self.left_raw[track] = self.left_raw[track].or(prev);
            // The video can lag what this track played. A last output over FORWARD_JUMP_NS ahead
            // of it had a damaged time.
            let last = prev
                .map(|p| self.placed_at(track, p, self.offset_ns))
                .filter(|l| l.saturating_sub(high) <= FORWARD_JUMP_NS);
            let offset = self.offset_behind(raw, high, last);
            self.provisional[track] = Some((self.epoch_seq, Provisional { offset, left: None }));
            return offset;
        }
        self.offset_ns
    }

    // Where the last frame of `track`, at raw time `last`, went: by `offset`, unless none came
    // since the epoch opened.
    fn placed_at(&self, track: usize, last: i64, offset: i64) -> i64 {
        match self.closed_at.get(track) {
            Some(Some((raw, placed))) if *raw == last => *placed,
            _ => last.saturating_add(offset),
        }
    }

    // The offset that places `raw` just after the frontier and after the track's `last` output.
    fn offset_behind(&self, raw: i64, high: i64, last: Option<i64>) -> i64 {
        let end = high.saturating_add(self.dip_ns);
        last.map_or(end, |l| l.max(end))
            .saturating_add(DISCONTINUITY_GAP_NS)
            .saturating_sub(raw)
    }

    // Whether the clock is back where an open step left it. Restores the offset and frontier
    // of then and returns the picture's place.
    fn came_back(&mut self, raw: i64, high: i64) -> Option<i64> {
        let a = self.away?;
        let adj = raw.saturating_add(self.offset_ns);
        let at = raw.saturating_add(a.offset);
        let rebased = a.offset != self.offset_ns;
        let stepped = adj < high.saturating_sub(DISCONTINUITY_BACKSTEP_NS)
            || (rebased && adj > high.saturating_add(DISCONTINUITY_BACKSTEP_NS));
        // The damaged pictures were written above the place they left.
        let above = at < high.saturating_sub(DISCONTINUITY_BACKSTEP_NS);
        let returned = if a.far && !rebased {
            at.saturating_sub(a.before).saturating_abs() <= JUMP_RETURN_NS
        } else {
            // Stills after an intro reach its end time too, and its audio tail looks like a
            // witness: the clock must be where the pictures since can have brought it.
            let late = i64::from(a.seen + 2) * SLOWEST_PICTURE_NS;
            let late = if self.sound.is_some() {
                late.max(JUMP_RETURN_NS)
            } else {
                late
            };
            // A single picture stamped far back can pass before any other track has a frame. In
            // a title of pictures alone a still, a keyframe each, can fit by chance.
            let other_tracks = self.last_raw_ns.iter().any(Option::is_some);
            let lone = rebased && a.seen == 0 && (other_tracks || !self.keyframe);
            (a.kept || lone)
                && !(rebased && above)
                && at >= a.before.saturating_sub(a.dip)
                && at <= a.before.saturating_add(a.dip).saturating_add(late)
        };
        if !stepped || !returned || (above && self.forward_only) {
            return None;
        }
        if rebased {
            self.offset_ns = a.offset;
            self.epoch_offsets
                .truncate(self.epoch_offsets.len().saturating_sub(a.opened));
            self.epoch_seq = self.epoch_seq.saturating_add(1);
        }
        self.high_ns = Some(if above {
            self.damaged_above = Some(a.before);
            a.before.max(at)
        } else {
            high.max(at)
        });
        self.away = None;
        Some(at)
    }

    fn leave(&self, before: i64, far: bool) -> Away {
        Away {
            before,
            offset: self.offset_ns,
            opened: 0,
            seen: 0,
            far,
            dip: self.dip_ns,
            // Sound has no reorder: its return needs no other track as a witness.
            kept: self.sound.is_some(),
        }
    }

    // Retire the current epoch and open a new one continuing just after the frontier, recording
    // where this epoch closed for straggler lookups.
    fn open_epoch(&mut self, high: i64, mapped_now: i64) {
        if self.epoch_offsets.len() == MAX_EPOCHS {
            self.epoch_offsets.remove(0);
        }
        self.epoch_offsets.push((self.offset_ns, high));
        self.closed_at = (0..self.last_raw_ns.len())
            .map(|t| {
                let raw = self.last_raw_ns[t]?;
                let own = self.provisional[t].filter(|(seq, _)| *seq == self.epoch_seq);
                let offset = own.map_or(self.offset_ns, |(_, p)| p.offset);
                Some((raw, self.placed_at(t, raw, offset)))
            })
            .collect();
        // Advance the monotonic epoch identity so any provisional captured in the
        // just-closed epoch retires, regardless of the ring buffer's length cap.
        self.epoch_seq = self.epoch_seq.saturating_add(1);
        let bump = high
            .saturating_sub(mapped_now)
            .saturating_add(DISCONTINUITY_GAP_NS)
            .saturating_add(self.dip_ns);
        self.offset_ns = self.offset_ns.saturating_add(bump);
        // Each clip has its own reorder depth; one bad timestamp must not widen every later join.
        self.dip_ns = 0;
    }

    /// The output timestamp above which emitted video proved damaged, once.
    pub fn take_damaged_above(&mut self) -> Option<i64> {
        self.damaged_above.take()
    }

    // The offset of the epoch a straggler actually belongs to: the newest retained one in whose
    // tail it lands.
    fn straggler_offset(&self, raw_pts_ns: i64) -> Option<i64> {
        self.epoch_offsets
            .iter()
            .rev()
            .map(|(o, closing)| (raw_pts_ns.saturating_add(*o), *closing))
            // In the TAIL of that epoch, which sound plays out a little past the last picture;
            // far below, or well above, is a later epoch's normal frame, and demoting it mis-times
            // it by a clip.
            .find(|(m, closing)| {
                *m <= closing.saturating_add(CLIP_START_TOLERANCE_NS)
                    && *m >= closing.saturating_sub(DISCONTINUITY_BACKSTEP_NS)
            })
            .map(|(m, _)| m)
    }

    /// Map a raw PES PTS (ns) onto the continuous timeline. `drives_epoch` is true only for the
    /// primary video track.
    #[inline]
    pub fn adjust(&mut self, raw_pts_ns: i64, drives_epoch: bool, track: usize) -> i64 {
        // Passive track: ride the current epoch's offset. Never advance the
        // frontier and never open an epoch — these tracks each run on their own
        // (sparse/laggy/independent) timeline and would false-trigger the ratchet.
        if !drives_epoch {
            return self.adjust_passive(raw_pts_ns, track);
        }

        let Some(high) = self.high_ns else {
            let adj = raw_pts_ns.saturating_add(self.offset_ns);
            self.high_ns = Some(adj);
            self.run = 1;
            return adj;
        };
        let unwrapped = raw_pts_ns.saturating_add(self.offset_ns);
        // Nearly every picture: no step open, and this one is none either.
        let ahead = unwrapped.saturating_sub(high);
        if self.away.is_none() && ahead.saturating_abs() <= MAX_REORDER_DIP_NS {
            self.dip_ns = self.dip_ns.max(-ahead);
            self.run = self.run.saturating_add(1);
            self.high_ns = Some(high.max(unwrapped));
            return unwrapped;
        }
        if let Some(at) = self.came_back(raw_pts_ns, high) {
            return at;
        }
        let adj = unwrap_near(unwrapped, high, JUMP_RETURN_NS);
        if adj > unwrapped {
            // The clock wrapped. A later picture from before the wrap is placed without this.
            self.offset_ns = self.offset_ns.saturating_add(PTS_WRAP_NS);
            self.away = None;
        }
        let open = self.away.filter(|a| a.seen < JUMP_PICTURES);
        if adj < high.saturating_sub(DISCONTINUITY_BACKSTEP_NS) {
            // A clip-boundary reset, or damage: continue past the frontier, and remember
            // where the clock left. More damage does not move that place.
            let away = match open {
                Some(a) => Away {
                    seen: a.seen + 1,
                    opened: a.opened + 1,
                    ..a
                },
                None => Away {
                    opened: 1,
                    ..self.leave(high, false)
                },
            };
            // Both `high` and `adj` are untrusted, so `open_epoch` saturates.
            self.open_epoch(high, adj);
            self.away = Some(away);
            self.run = 1;
            let adj2 = raw_pts_ns.saturating_add(self.offset_ns);
            self.high_ns = Some(high.max(adj2));
            return adj2;
        }
        // Normal progression / sub-threshold B-frame reorder: keep true PTS.
        // Sound has no reorder: its first frames already show where a step began.
        let steady = self.run >= JUMP_MIN_RUN || self.sound.is_some();
        let leaps =
            !self.forward_only && steady && adj > high.saturating_add(DISCONTINUITY_BACKSTEP_NS);
        let far = adj > high.saturating_add(FORWARD_JUMP_NS);
        self.away = match open {
            // A longer step is the surer sign of damage: it replaces an open shorter one.
            Some(a) if !leaps || (a.offset == self.offset_ns && (a.far || !far)) => Some(Away {
                seen: a.seen + 1,
                ..a
            }),
            _ if leaps => Some(self.leave(high, far)),
            _ => None,
        };
        if !self.warned_gap && far {
            self.warned_gap = true;
            tracing::warn!(
                target: "packetizer",
                from_ns = high,
                to_ns = adj,
                "timestamps jump forward more than 10 s; kept as a gap"
            );
        }
        let dip = high.saturating_sub(adj);
        if (1..=MAX_REORDER_DIP_NS).contains(&dip) {
            self.dip_ns = self.dip_ns.max(dip);
        }
        self.run = self.run.saturating_add(1);
        self.high_ns = Some(high.max(adj));
        adj
    }
}

#[cfg(test)]
#[path = "timeline_tests.rs"]
mod tests;
