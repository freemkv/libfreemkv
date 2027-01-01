//! Content-based forced-subtitle detection for Blu-ray/UHD PGS tracks.
//!
//! Gives `freemkv info` the muxer's own verdict up front, by reading the title's PGS streams
//! through the shared [`crate::mux::codec::pgs::ForcedTracker`] classifier. A track is forced
//! iff EVERY display set seen carries `forced_on_flag` (over a sample, at least
//! [`PROMOTE_MIN_DISPLAY_SETS`] of them); a vendor flag is cleared only behind
//! [`crate::mux::codec::pgs::demotable`]. The read budget ([`PROBE_BUDGET_SECTORS`]) is SPREAD
//! over each extent as sample windows ([`plan_windows`]). [`StopReason`] narrows what a
//! truncated read may assert.

use crate::disc::{Codec, DiscTitle, Stream};
use crate::error::Error;
use crate::mux::codec::CodecParser;
use crate::mux::codec::pgs::{DEMOTE_MIN_DISPLAY_SETS, ForcedTracker, PgsParser};
use crate::mux::ts::TsDemuxer;
use crate::sector::SectorSource;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::rc::Rc;

// Ranges the sampled-sector bookkeeping walked, for the tests.
#[cfg(test)]
thread_local! {
    static SEEN_STEPS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

use crate::consts::SECTOR_BYTES;
// Read the clip in ~2 MiB chunks: a whole number of AACS aligned units (3 sectors / 6144 B;
// 1023 = 341 units).
const CHUNK_SECTORS: u16 = 1023;

// The alignment requirement above is enforced, not just described.
const _: () = assert!(
    (CHUNK_SECTORS as u32).is_multiple_of(crate::aacs::content::ALIGNED_UNIT_SECTORS),
    "probe chunks must be a whole number of AACS aligned units"
);

// Retries for a read that came back short of one AACS aligned unit before the run is declared
// truncated (`ReadFailed`, inconclusive).
const STALL_RETRY_LIMIT: u32 = 2;

// Hard ceiling on sectors read per probe call (256 MiB) — the same total the old head-first
// design used, now SPREAD via `plan_windows` instead of spent on the title's first 27 seconds.
pub(super) const PROBE_BUDGET_SECTORS: u32 = 131_072;

// Display sets a SAMPLED run must see on a track before "all forced" may be asserted: one hit
// alone can wrongly promote a mostly-unflagged track.
pub(super) const PROMOTE_MIN_DISPLAY_SETS: u32 = 2;

// One sample window: ~32 MiB, a whole number of AACS aligned units (16_383 = 5461 units). Sized
// against measured subtitle density.
const WINDOW_SECTORS: u32 = 16_383;

// Floor on a window (2 MiB): below this a window is too short to likely hit a display set.
const MIN_WINDOW_SECTORS: u32 = CHUNK_SECTORS as u32;

// Most windows spent on a single extent: past this, extra windows cost a seek each for no extra
// expected observations.
const MAX_WINDOWS_PER_EXTENT: u32 = 8;

// Windows must start (and, so that every chunk inside them does too, be sized)
// on the AACS aligned-unit grid — same requirement as CHUNK_SECTORS.
const _: () = assert!(
    WINDOW_SECTORS.is_multiple_of(crate::aacs::content::ALIGNED_UNIT_SECTORS),
    "a sample window must be a whole number of AACS aligned units"
);

// One sampled run inside an extent: `offset` from its `start_lba`, `len` sectors long. Both are
// whole AACS aligned units, except that a window over the whole extent is as long as the extent.
// Every read starts on the unit grid the decrypting source demands.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(super) struct SampleWindow {
    pub(super) offset: u32,
    pub(super) len: u32,
}

/// Round DOWN to the AACS aligned-unit grid.
fn align_down(sectors: u32) -> u32 {
    sectors - sectors % crate::aacs::content::ALIGNED_UNIT_SECTORS
}

// Where to read inside one extent, given the sector budget `share`: a pure function of
// `(sector_count, share)` so the per-extent memo is reproducible.
pub(super) fn plan_windows(sector_count: u32, share: u32) -> Vec<SampleWindow> {
    if sector_count == 0 {
        return Vec::new();
    }
    // Cheap enough to read outright — the complete answer, and the case every
    // small extent (menus, clips shorter than the share) takes.
    if sector_count <= share {
        return vec![SampleWindow {
            offset: 0,
            len: sector_count,
        }];
    }
    let windows = (share / WINDOW_SECTORS).clamp(1, MAX_WINDOWS_PER_EXTENT);
    let len = align_down((share / windows).max(MIN_WINDOW_SECTORS));
    if len >= sector_count {
        return vec![SampleWindow {
            offset: 0,
            len: sector_count,
        }];
    }
    // The last window ENDS at the extent's end, so the plan covers the whole
    // extent's span rather than clustering near its start.
    let span = sector_count - len;
    // Never overlap: overlapping windows re-read bytes already seen and buy no
    // new observation, so drop the surplus windows instead.
    let windows = windows.min(span / len + 1);
    (0..windows)
        .map(|i| SampleWindow {
            offset: if windows == 1 {
                // A single window per extent placed at the head would sample the
                // first clip's start — the one span a film reliably lacks subtitles.
                // Use the middle instead.
                align_down(span / 2)
            } else {
                // u64: `span * i` overflows u32 for a large extent.
                align_down((u64::from(span) * u64::from(i) / u64::from(windows - 1)) as u32)
            },
            len,
        })
        .collect()
}

/// Sectors a plan reads — the coverage a cached observation of this extent is
/// worth, and what a later playlist compares its own plan against.
fn planned_coverage(sector_count: u32, share: u32) -> u32 {
    plan_windows(sector_count, share)
        .iter()
        .fold(0u32, |acc, w| acc.saturating_add(w.len))
}

// What one probed extent showed about one PGS track — the monotone facts a `ForcedTracker`
// accumulates. Keeping evidence (not a composed verdict) is what makes per-extent memoisation
// sound.
#[derive(Clone, Copy, Default, PartialEq, Eq, Debug)]
pub(crate) struct TrackEvidence {
    /// A PGS display set was actually seen for this track in this extent.
    observed: bool,
    /// At least one of those display sets was NOT forced.
    non_forced: bool,
    /// At least one of them WAS forced. Monotone like the other two, and the
    /// fact the demotion guard rests on: it proves the authoring house sets
    /// `forced_on_flag` at all (see [`crate::mux::codec::pgs::demotable`]).
    forced_seen: bool,
    /// How many display sets were seen. Saturating, so a pathological stream
    /// pins the count instead of wrapping it.
    displays: u32,
    /// The bytes behind this evidence are a SAMPLE of the extent, not all of it
    /// — so "every display set seen was forced" is a claim about the sample.
    /// Merges by OR: a title is sampled if any part of it was.
    sampled: bool,
}

impl TrackEvidence {
    fn merge(&mut self, other: Self) {
        self.observed |= other.observed;
        self.non_forced |= other.non_forced;
        self.forced_seen |= other.forced_seen;
        self.displays = self.displays.saturating_add(other.displays);
        self.sampled |= other.sampled;
    }

    // Another read of the same bytes: facts add up, but the display sets may be the same ones,
    // so the larger count stands rather than the sum.
    fn overlay(&mut self, again: Self) {
        self.observed |= again.observed;
        self.non_forced |= again.non_forced;
        self.forced_seen |= again.forced_seen;
        self.displays = self.displays.max(again.displays);
        self.sampled &= again.sampled;
    }

    // What holds however little was read: an unflagged set, and a flagged one. Not the count,
    // which the next read gives.
    fn proven(self) -> Self {
        Self {
            observed: self.non_forced,
            non_forced: self.non_forced,
            forced_seen: self.forced_seen,
            ..Self::default()
        }
    }

    // The display count as a read of `part` of the `whole` sectors would have it.
    fn scaled(self, part: u32, whole: u32) -> Self {
        let displays = u64::from(self.displays) * u64::from(part) / u64::from(whole.max(1));
        Self {
            displays: u32::try_from(displays).unwrap_or(u32::MAX),
            ..self
        }
    }

    fn facts(&self) -> crate::mux::codec::pgs::ForcedFacts {
        crate::mux::codec::pgs::ForcedFacts {
            displays: self.displays,
            // Only the "did any set carry the flag" bit is kept per extent, so
            // the count is reconstructed at its weakest true value: enough to
            // tell "mixed" from "none forced", which is all `demotable` reads.
            forced_displays: u32::from(self.forced_seen),
        }
    }
}

// One extent's memoised evidence for one track, WITH the coverage it rests on — so a sampled
// read is never replayed as if the whole extent was read.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) struct CachedEvidence {
    evidence: TrackEvidence,
    /// Sectors of the extent actually read and demuxed to produce `evidence`.
    covered: u32,
}

impl CachedEvidence {
    // Whether this entry may stand in for re-reading the extent for a run that would cover
    // `wanted` sectors: `non_forced` settles it outright, an absence claim needs at least half
    // that coverage. So each re-read doubles it, and all of them cost two full reads at most.
    fn answers(&self, wanted: u32) -> bool {
        self.evidence.non_forced
            || !self.evidence.sampled
            || self.covered.saturating_mul(2) >= wanted
    }

    // Whether the entry is enough to clear a wrong forced label, which takes `demotable`'s count
    // of display sets: a thin one is, only if this run would not see much more.
    fn may_clear_a_label(&self, wanted: u32) -> bool {
        self.evidence.displays >= DEMOTE_MIN_DISPLAY_SETS
            || !self.evidence.sampled
            || self.covered.saturating_mul(2) >= wanted
    }
}

// Extents times PGS tracks one scan may plan for. A full disc of authored playlists stays
// below it; past it a title keeps its labels.
const MAX_PROBE_PAIRS: usize = if cfg!(test) { 1 << 16 } else { 1 << 24 };

// Memoises probe results across titles, keyed PER PHYSICAL EXTENT and per PGS track —
// `(start_lba, sector_count, pid)`, so playlists sharing clips without sharing extent LISTS
// still de-dupe. Derefs to those results; the extents that failed to read are kept beside them.
#[derive(Default)]
pub(crate) struct ForcedProbeCache {
    evidence: HashMap<(u32, u32, u16), CachedEvidence>,
    // Extents a read failed in, as (start, sectors).
    failed: HashMap<(u32, u32), FailedExtent>,
    sampled: Sampled,
    // Extents times tracks planned so far.
    pairs: usize,
    pairs_warned: bool,
}

// Sectors one scan may spend probing titles made mostly of sectors it has already sampled
// (16 GiB): decoy playlists would cost a full budget each. Past it a title keeps its labels.
const REPEAT_BUDGET_SECTORS: u32 = if cfg!(test) {
    2 * PROBE_BUDGET_SECTORS
} else {
    64 * PROBE_BUDGET_SECTORS
};

// What the titles one scan probed have sampled, and what it cost to sample it again.
#[derive(Default)]
pub(super) struct Sampled {
    // Sectors sampled so far: start -> sectors, never touching. A title costs its own cells only.
    seen: BTreeMap<u32, u32>,
    // Sectors read for titles that mostly sample those again.
    repeated: u32,
    warned: bool,
}

impl Sampled {
    // A title's `cells` sorted and merged, and whether most of them were sampled before.
    pub(super) fn judge(&self, mut cells: Vec<(u32, u32)>) -> (Vec<(u32, u32)>, bool) {
        cells.sort_unstable();
        let cells = crate::udf::merge_ranges(&cells);
        let total: u64 = cells.iter().map(|c| u64::from(c.1)).sum();
        let repeat = seen_sectors(&self.seen, &cells) * 2 > total;
        (cells, repeat)
    }

    // Whether repeats have used up `budget` sectors; the first title refused for it is logged.
    pub(super) fn spent(&mut self, budget: u32, title: &DiscTitle) -> bool {
        let spent = self.repeated >= budget;
        if spent && !std::mem::replace(&mut self.warned, true) {
            tracing::warn!(
                target: "freemkv::scan",
                title = title.playlist_id,
                "forced-subtitle probe budget spent on sectors sampled before; such titles keep their flags"
            );
        }
        spent
    }

    // Notes a title that sampled `cells` and read `sectors` for it.
    pub(super) fn note(&mut self, cells: &[(u32, u32)], repeat: bool, sectors: u32) {
        if repeat {
            self.repeated = self.repeated.saturating_add(sectors);
        }
        note_seen(&mut self.seen, cells);
    }
}

// Sectors of `cells` (sorted and merged) that `seen` holds.
fn seen_sectors(seen: &BTreeMap<u32, u32>, cells: &[(u32, u32)]) -> u64 {
    let end = |at: u32, n: u32| u64::from(at) + u64::from(n);
    let mut shared = 0;
    for &(at, n) in cells {
        let first = seen.range(..=at).next_back().map_or(at, |(&s, _)| s);
        for (&s, &m) in seen.range(first..) {
            #[cfg(test)]
            SEEN_STEPS.with(|c| c.set(c.get() + 1));
            if u64::from(s) >= end(at, n) {
                break;
            }
            shared += end(s, m)
                .min(end(at, n))
                .saturating_sub(u64::from(s.max(at)));
        }
    }
    shared
}

// Adds `cells` to `seen`, joined with what they touch.
fn note_seen(seen: &mut BTreeMap<u32, u32>, cells: &[(u32, u32)]) {
    for &(at, n) in cells {
        let (mut from, mut to) = (at, at.saturating_add(n));
        while let Some((s, e)) = seen
            .range(..=to)
            .next_back()
            .map(|(&s, &m)| (s, s.saturating_add(m)))
            .filter(|&(_, e)| e >= from)
        {
            #[cfg(test)]
            SEEN_STEPS.with(|c| c.set(c.get() + 1));
            seen.remove(&s);
            (from, to) = (from.min(s), to.max(e));
        }
        seen.insert(from, to - from);
    }
}

impl ForcedProbeCache {
    pub(crate) fn new() -> Self {
        Self::default()
    }
}

impl std::ops::Deref for ForcedProbeCache {
    type Target = HashMap<(u32, u32, u16), CachedEvidence>;

    fn deref(&self) -> &Self::Target {
        &self.evidence
    }
}

impl std::ops::DerefMut for ForcedProbeCache {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.evidence
    }
}

#[derive(Default)]
struct FailedExtent {
    tries: u8,
    // Runs a read failed in: (offset in the extent, sectors).
    bad: Vec<(u32, u32)>,
    // What the tries saw, per track.
    seen: Vec<(u16, TrackEvidence)>,
}

// Tries of an extent whose reads fail: one more than the first, as a fault can pass.
pub(super) const MAX_EXTENT_FAILURES: u8 = 2;
// Most failed extents remembered; past it one is read again.
const MAX_FAILED_EXTENTS: usize = 1024;
// Most bad runs remembered per extent.
const MAX_BAD_RUNS: usize = 16;

// Most entries the cache holds, about 40 MB: a disc needs its clips' extents times their PGS
// tracks, a crafted one could ask for half a billion. Past it an extent is read again.
const MAX_CACHED_EVIDENCE: usize = 1 << 20;

// Memoise what a read of one extent showed about one track, never replacing a richer memo with
// a thinner one: facts merge monotonically, and the larger coverage is the conservative claim.
fn memoise(
    cache: &mut ForcedProbeCache,
    key: (u32, u32, u16),
    fresh: CachedEvidence,
    max_entries: usize,
) {
    use std::collections::hash_map::Entry;
    let full = cache.len() >= max_entries;
    match cache.entry(key) {
        Entry::Occupied(mut known) => {
            let prev = known.get_mut();
            prev.evidence.overlay(fresh.evidence);
            prev.covered = prev.covered.max(fresh.covered);
        }
        Entry::Vacant(slot) if !full => {
            slot.insert(fresh);
        }
        Entry::Vacant(_) => {}
    }
}

// Tracks an extent must be read for. Extents that need the same ones share the list: a crafted
// title can have thousands of each.
type ProbeWork = Vec<(crate::disc::Extent, Rc<[u16]>)>;

// PIDs the lists of one plan may hold of their own (2 MB); past it an extent is read for
// every track.
const MAX_OWN_PIDS: usize = 1 << 20;

// Split a title's evidence into what the cache already knows, merged into `evidence`, and the
// tracks each extent must still be read for. `wanted` is the coverage a run would give an
// extent of that many sectors. `None` once stopped: the list may have millions of entries.
fn plan_probe(
    extents: &[crate::disc::Extent],
    pg_pids: &[u16],
    wanted: impl Fn(u32) -> u32,
    labelled: impl Fn(u16) -> bool,
    cache: &ForcedProbeCache,
    evidence: &mut HashMap<u16, TrackEvidence>,
    halt: Option<&crate::halt::Halt>,
) -> Option<ProbeWork> {
    let mut todo: ProbeWork = Vec::new();
    let mut fresh: Vec<u16> = Vec::new();
    let mut reread: HashSet<u16> = HashSet::new();
    let all: Rc<[u16]> = Rc::from(pg_pids);
    let mut own = 0usize;
    let any_label = pg_pids.iter().any(|&p| labelled(p));
    for ext in extents {
        if halt.is_some_and(|h| h.is_cancelled()) {
            return None;
        }
        let wanted = wanted(ext.sector_count);
        fresh.clear();
        let known = |pid: u16| cache.get(&(ext.start_lba, ext.sector_count, pid));
        // An entry that covers at least half of what this run meant to read, or settles the
        // track outright.
        let usable = |pid: u16| {
            known(pid).is_some_and(|hit| {
                hit.answers(wanted) && (!labelled(pid) || hit.may_clear_a_label(wanted))
            })
        };
        // The rest includes a PGS PID a previous playlist didn't declare, so it's genuinely
        // probed.
        fresh.extend(pg_pids.iter().copied().filter(|&p| !usable(p)));
        let cover = |pid: u16| known(pid).map_or(0, |hit| hit.covered);
        let labels = pg_pids.iter().copied().filter(|&p| labelled(p));
        let level = labels.map(cover).max().unwrap_or(0).min(wanted);
        // A label is judged by the track's share of the busiest one: once one track is read
        // again, all are, so that every count is over the same part of the extent.
        if (any_label && !fresh.is_empty()) || pg_pids.iter().any(|&p| cover(p) < level) {
            fresh.clear();
            fresh.extend_from_slice(pg_pids);
        }
        let least = pg_pids.iter().map(|&p| cover(p)).min().unwrap_or(0);
        // The list is chosen before the merge: past the cap it names every track.
        let pids = if fresh.is_empty() {
            None
        } else if fresh.len() == pg_pids.len() {
            Some(Rc::clone(&all))
        } else if let Some((_, last)) = todo.last().filter(|(_, last)| **last == fresh[..]) {
            Some(Rc::clone(last))
        } else if own + fresh.len() <= MAX_OWN_PIDS {
            own += fresh.len();
            Some(Rc::from(&fresh[..]))
        } else {
            fresh.clear();
            fresh.extend_from_slice(pg_pids);
            Some(Rc::clone(&all))
        };
        reread.clear();
        reread.extend(fresh.iter().copied());
        for &pid in pg_pids {
            let (Some(hit), Some(slot)) = (known(pid), evidence.get_mut(&pid)) else {
                continue;
            };
            slot.merge(if reread.contains(&pid) {
                hit.evidence.proven()
            } else if any_label && hit.covered > least {
                // A label is judged over equal coverage: all counts are scaled down to the
                // least-read track's. A promotion keeps the sets it needs.
                let mut e = hit.evidence.scaled(least, hit.covered);
                if !labelled(pid) {
                    let floor = hit.evidence.displays.min(PROMOTE_MIN_DISPLAY_SETS);
                    e.displays = e.displays.max(floor);
                }
                e
            } else {
                hit.evidence
            });
        }
        if let Some(pids) = pids {
            todo.push((*ext, pids));
        }
    }
    Some(todo)
}

// Why the read loop stopped — decides whether observations may be applied as an authoritative
// verdict: "not forced" is positive evidence (sound however the loop stopped); "forced" is an
// absence claim.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(super) enum StopReason {
    /// Every extent was read to its end, or every track had already settled as
    /// not-forced. The observation is as complete as it will ever get.
    Exhausted,
    // `PROBE_BUDGET_SECTORS` was reached: a DESIGNED stop, not a failure — a forced track's
    // display sets appear throughout the title, so a bounded prefix is representative.
    Budget,
    // Operator cancellation: bytes read were read correctly, but the cut-off is arbitrary, same
    // as a read fault.
    Halted,
    /// A read error, or a short/zero-length read. The rest of the data was never
    /// seen; what was accumulated is an arbitrary prefix. Genuinely inconclusive.
    ReadFailed,
}

impl StopReason {
    /// Whether "no non-forced display set was seen" is a meaningful statement
    /// about the track — i.e. whether a `forced` verdict may be asserted and the
    /// result memoised.
    pub(super) fn absence_is_conclusive(self) -> bool {
        match self {
            Self::Exhausted | Self::Budget => true,
            Self::Halted | Self::ReadFailed => false,
        }
    }
}

// Parse demuxed packets into display sets, each shown to its track's tracker.
fn observe(
    packets: Vec<crate::mux::ts::PesPacket>,
    parsers: &mut HashMap<u16, PgsParser>,
    trackers: &mut HashMap<u16, ForcedTracker>,
) {
    for pes in packets {
        if let (Some(parser), Some(tracker)) =
            (parsers.get_mut(&pes.pid), trackers.get_mut(&pes.pid))
        {
            for frame in parser.parse(&pes) {
                tracker.observe(&frame.data);
            }
        }
    }
}

// Read the title's PGS streams and set `SubtitleStream::forced` from their content (PGS only;
// DVD VobSub has its own probe, `dvd_forced_probe`).
// Best-effort: never fails, and an inconclusive run is NOT memoised.
pub(crate) fn probe_and_set_forced<S: SectorSource + ?Sized>(
    reader: &mut S,
    title: &mut DiscTitle,
    cache: &mut ForcedProbeCache,
    halt: Option<&crate::halt::Halt>,
) {
    // Each PID once, in order: a repeat would merge its cached display sets twice.
    let mut pg_pids: Vec<u16> = Vec::new();
    // The vendor-label flag each track arrived with. Read-only here: it decides whether there
    // is anything for content evidence to CORRECT, and hence whether reading further can still
    // change this track's outcome.
    let mut vendor_forced: HashMap<u16, bool> = HashMap::new();
    for s in &title.streams {
        if let Stream::Subtitle(sub) = s
            && sub.codec == Codec::Pgs
            && vendor_forced.insert(sub.pid, sub.forced).is_none()
        {
            pg_pids.push(sub.pid);
        }
    }
    if pg_pids.is_empty() {
        return;
    }
    // Planning costs extents times tracks, both the disc's claim, before any read budget.
    let pairs = title.extents.len().saturating_mul(pg_pids.len());
    if cache.pairs.saturating_add(pairs) > MAX_PROBE_PAIRS {
        if !std::mem::replace(&mut cache.pairs_warned, true) {
            tracing::warn!(
                target: "freemkv::scan",
                title = title.playlist_id,
                "too many clips and subtitle tracks to probe; such titles keep their labels"
            );
        }
        return;
    }
    cache.pairs += pairs;

    // Each extent's share of the sector budget is proportional to its size,
    // computed over the title's whole extent list (not just uncached ones), so the
    // sampling plan is a function of the title alone, not cache state or order.
    let total_sectors: u64 = title
        .extents
        .iter()
        .map(|e| u64::from(e.sector_count))
        .sum();
    let share = |sector_count: u32| -> u32 {
        if total_sectors == 0 {
            return 0;
        }
        ((u64::from(PROBE_BUDGET_SECTORS) * u64::from(sector_count)) / total_sectors)
            .min(u64::from(u32::MAX)) as u32
    };

    // Same extent, same plan → same evidence. Take from the cache what is already
    // known (per extent AND per track: evidence for one PID never stands in for
    // another) and read only what is missing.
    let mut evidence: HashMap<u16, TrackEvidence> = pg_pids
        .iter()
        .map(|&p| (p, TrackEvidence::default()))
        .collect();
    // Per extent, the tracks whose evidence must be READ because the cache has
    // nothing usable for them. A track already answered by the cache is not
    // demuxed again from that extent, so its evidence is counted exactly once.
    let wanted = |sector_count: u32| planned_coverage(sector_count, share(sector_count));
    let labelled = |pid: u16| vendor_forced.get(&pid).copied().unwrap_or(false);
    let Some(todo) = plan_probe(
        &title.extents,
        &pg_pids,
        wanted,
        labelled,
        cache,
        &mut evidence,
        halt,
    ) else {
        // Stopped part way: as after a cut-short read, only "not forced" may be said.
        apply_verdicts(title, &verdicts(&evidence, false));
        return;
    };

    // More extents than the budget reaches: take every step-th first, so the sample spans the
    // title instead of its head.
    let planned: u64 = todo
        .iter()
        .map(|(e, _)| u64::from(wanted(e.sector_count)))
        .sum();
    let step = planned.div_ceil(u64::from(PROBE_BUDGET_SECTORS)).max(1) as usize;
    let order = (0..step).flat_map(|s| (s..todo.len()).step_by(step));

    // Per-track early exit: once a track is disproven with nothing left to
    // correct, it stops asking for budget; when no track is asking, the run stops.
    let anything_left_to_learn = |pids: &[u16],
                                  evidence: &HashMap<u16, TrackEvidence>,
                                  trackers: &HashMap<u16, ForcedTracker>|
     -> bool {
        // What is known so far: the evidence carried in from other extents / the
        // cache, plus what THIS extent's trackers have seen.
        let known = |&pid: &u16| {
            let mut e = evidence.get(&pid).copied().unwrap_or_default();
            if let Some(t) = trackers.get(&pid) {
                // Mid-extent, so whatever this extent yields is by definition
                // still partial — the strongest claim available is "sampled".
                e.merge(tracker_evidence(t, true));
            }
            (pid, e)
        };
        let live: Vec<(u16, TrackEvidence)> = pids.iter().map(known).collect();
        let disc_uses_forced_flag = live.iter().any(|(_, e)| e.forced_seen);
        let busiest = live.iter().map(|(_, e)| e.displays).max().unwrap_or(0);
        live.iter().any(|&(pid, e)| {
            // Not yet disproven: the track can still be disproven (one non-forced
            // set) or confirmed forced. Always worth reading.
            if !e.non_forced {
                return true;
            }
            // Disproven, and its label already agrees — nothing to correct. Labelled forced:
            // keep reading only while the evidence a demotion needs (see `demotable`) is
            // still incomplete.
            labelled(pid)
                && !crate::mux::codec::pgs::demotable(e.facts(), disc_uses_forced_flag, busiest)
        })
    };

    if todo.is_empty() {
        // Every extent's evidence reached a designed stop and covered at least half
        // of what was planned, so an absence claim over it is as sound as its source.
        apply_verdicts(title, &verdicts(&evidence, true));
        return;
    }

    // What this title will sample, not its whole extents: a thin sample of a clip (a
    // play-all title) does not make a fuller one a repeat.
    let cells = todo
        .iter()
        .flat_map(|(e, _)| {
            plan_windows(e.sector_count, share(e.sector_count))
                .into_iter()
                .filter_map(move |w| Some((e.start_lba.checked_add(w.offset)?, w.len)))
        })
        .collect();
    let (cells, repeat) = cache.sampled.judge(cells);
    if repeat && cache.sampled.spent(REPEAT_BUDGET_SECTORS, title) {
        apply_verdicts(title, &verdicts(&evidence, false));
        return;
    }

    let mut buf = vec![0u8; CHUNK_SECTORS as usize * SECTOR_BYTES];
    let mut sectors_read: u32 = 0;
    // Record WHY the loop ended rather than leaving it implicit in the control
    // flow: every exit below names its reason, and the reason decides what may be
    // asserted from what was observed.
    let mut stop = StopReason::Exhausted;
    'outer: for (ext, fresh_pids) in order.map(|i| &todo[i]) {
        // Trackers are per-extent, for tracks this extent still owes evidence for;
        // an already-answered track isn't demuxed again, so no observation is
        // double-counted and no budget is spent on tracks with nothing left to say.
        let mut trackers: HashMap<u16, ForcedTracker> = fresh_pids
            .iter()
            .map(|&p| (p, ForcedTracker::new()))
            .collect();
        // Nothing on this extent can change any track's outcome — skip it whole.
        if !anything_left_to_learn(fresh_pids, &evidence, &trackers) {
            continue;
        }
        let plan = plan_windows(ext.sector_count, share(ext.sector_count));
        // Failed too often, on tracks it looked at and in sectors this plan would read again:
        // take what the tries saw, and stop as they did.
        let extent = (ext.start_lba, ext.sector_count);
        if let Some(f) = cache.failed.get(&extent)
            && f.tries >= MAX_EXTENT_FAILURES
            && fresh_pids
                .iter()
                .all(|p| f.seen.iter().any(|(s, _)| s == p))
            && plan.iter().any(|w| {
                f.bad.iter().any(|&(at, n)| {
                    at < w.offset.saturating_add(w.len) && w.offset < at.saturating_add(n)
                })
            })
        {
            for (pid, ev) in f.seen.iter().filter(|(p, _)| fresh_pids.contains(p)) {
                if let Some(slot) = evidence.get_mut(pid) {
                    slot.merge(*ev);
                }
            }
            stop = StopReason::ReadFailed;
            break 'outer;
        }
        // Read end to end (the only shape that can claim completeness).
        let complete_plan =
            matches!(plan.as_slice(), [w] if w.offset == 0 && w.len == ext.sector_count);
        // Sectors of this extent actually fed to the demuxer — the coverage the
        // memo will claim, never more.
        let mut covered: u32 = 0;
        // A label's count is compared with these: read as far as it was counted.
        let owed = fresh_pids
            .iter()
            .copied()
            .filter(|&p| labelled(p))
            .filter_map(|p| cache.get(&(ext.start_lba, ext.sector_count, p)))
            .map(|k| k.covered)
            .max()
            .unwrap_or(0);
        // AACS units are anchored at this extent's start LBA, so gate a decrypt-
        // on-read source relative to it (not disc LBA 0), or the first read of a
        // non-3-aligned clip is rejected. Mirrors the mux read paths.
        reader.set_unit_base(ext.start_lba);
        // `None` = the extent's whole plan ran. `Some(reason)` = it stopped early.
        let mut cut_short: Option<StopReason> = None;
        // The run of the read that failed, if one did.
        let mut failed_at: Option<(u32, u32)> = None;
        for window in &plan {
            // Demux/parse state is per-window: a window is a discontiguous run of
            // the clip, so carrying a demuxer across the gap would splice unrelated
            // byte runs into one PES (same trade as the per-extent reset).
            let mut demux = TsDemuxer::new(fresh_pids);
            let mut parsers: HashMap<u16, PgsParser> =
                fresh_pids.iter().map(|&p| (p, PgsParser::new())).collect();
            // A window that does not fit the 32-bit LBA space cannot be read;
            // skipping it is the only bounds-safe answer (and it can only arise
            // from a malformed extent).
            let Some(start) =
                u32::try_from(u64::from(ext.start_lba) + u64::from(window.offset)).ok()
            else {
                continue;
            };
            let mut lba = start;
            let mut remaining = window.len;
            // Consecutive reads that came back with less than one AACS aligned unit, so
            // the read position could not move (see the short-read handling below).
            let mut stalled: u32 = 0;
            // What the last such read gave, fed only if no longer read of it follows: display sets
            // are counted, so feeding every try would count them again.
            let mut short: Vec<u8> = Vec::new();
            while remaining > 0 {
                // Bounded work and a responsive cancel: without these the probe
                // reads the entire title whenever a track really is forced.
                if halt.is_some_and(|h| h.is_cancelled()) {
                    cut_short = Some(StopReason::Halted);
                    break;
                }
                if sectors_read >= PROBE_BUDGET_SECTORS {
                    cut_short = Some(StopReason::Budget);
                    break;
                }
                let budget_left = PROBE_BUDGET_SECTORS - sectors_read;
                let count = remaining.min(CHUNK_SECTORS as u32).min(budget_left) as u16;
                let want = count as usize * SECTOR_BYTES;
                let n = match reader.read_sectors(lba, count, &mut buf[..want], false) {
                    Ok(n) => n,
                    // Best-effort — stop reading, but the data past here was never
                    // seen, so the observation is a truncated prefix.
                    Err(e) => {
                        // A Stop or a gone source says nothing about these sectors.
                        if !matches!(e, Error::Halted | Error::SourceTerminated) {
                            failed_at = Some((lba - ext.start_lba, u32::from(count)));
                        }
                        cut_short = Some(StopReason::ReadFailed);
                        break;
                    }
                };
                // Advance by what was actually READ, not requested: a short-but-
                // nonzero read (e.g. `PrefetchedSectorSource`) used to advance by
                // the full `count`, silently skipping the unread tail as `Exhausted`.
                let served = (n.min(want) / SECTOR_BYTES) as u32;
                // Advancing by raw sector count would break unit-alignment (every
                // read must begin on an AACS aligned unit), so short reads advance only
                // by whole units; the residue sectors are simply re-read next pass.
                let got = if served >= u32::from(count) {
                    u32::from(count)
                } else {
                    served - served % crate::aacs::content::ALIGNED_UNIT_SECTORS
                };
                if got == 0 {
                    // Less than one aligned unit came back: retry the same lba, at most
                    // [`STALL_RETRY_LIMIT`] times.
                    short.clear();
                    short.extend_from_slice(&buf[..n.min(want)]);
                    stalled += 1;
                    if stalled > STALL_RETRY_LIMIT {
                        tracing::debug!(
                            target: "freemkv::scan",
                            lba,
                            requested = count,
                            served,
                            "forced-subtitle probe stalled below one aligned unit; stopping"
                        );
                        failed_at = Some((lba - ext.start_lba, u32::from(count)));
                        cut_short = Some(StopReason::ReadFailed);
                        break;
                    }
                    continue;
                }
                stalled = 0;
                short.clear();
                observe(
                    demux.feed(&buf[..got as usize * SECTOR_BYTES]),
                    &mut parsers,
                    &mut trackers,
                );
                // Saturating: a malformed extent can put the last chunk at the top of
                // the 32-bit LBA space; `remaining` is already 0 by then, so pinning is
                // harmless — wrapping (or a debug-build panic) is not.
                lba = lba.saturating_add(got);
                remaining -= got;
                sectors_read += got;
                covered = covered.saturating_add(got);
                // Per-track early exit: the moment every track is either disproven or
                // has all the evidence its outcome can use, stop — there is nothing
                // further to learn from this (huge) clip.
                if covered >= owed && !anything_left_to_learn(fresh_pids, &evidence, &trackers) {
                    cut_short = Some(StopReason::Exhausted);
                    break;
                }
            }

            observe(demux.feed(&short), &mut parsers, &mut trackers);
            // Drain the window's tail: the demuxer holds the last PES open until the
            // next PUSI, which a sampled read may put in another window (or nowhere),
            // so without this every window loses its last display set.
            observe(demux.flush(), &mut parsers, &mut trackers);
            // ...then any display set the PARSER still holds pending.
            for (pid, parser) in parsers.iter_mut() {
                if let Some(tracker) = trackers.get_mut(pid) {
                    for frame in parser.flush() {
                        tracker.observe(&frame.data);
                    }
                }
            }
            if cut_short.is_some() {
                break;
            }
        }

        // Fold in this extent's evidence; memoise only on a DESIGNED stop (plan
        // done, budget hit, or all tracks settled), with coverage stored so a later
        // playlist re-reads rather than inherits a halt/fault's arbitrary cutoff.
        let cacheable = cut_short.is_none_or(StopReason::absence_is_conclusive);
        let sampled = !(complete_plan && cut_short.is_none());
        for (&pid, t) in trackers.iter() {
            let ev = tracker_evidence(t, sampled);
            if let Some(slot) = evidence.get_mut(&pid) {
                slot.merge(ev);
            }
            if cacheable {
                let fresh = CachedEvidence {
                    evidence: ev,
                    covered,
                };
                let key = (ext.start_lba, ext.sector_count, pid);
                memoise(cache, key, fresh, MAX_CACHED_EVIDENCE);
            }
        }
        if let Some(reason) = cut_short {
            // Exhausted is judged from THIS extent's tracks only; a later extent may still owe
            // evidence for a track the cache answered here.
            if reason == StopReason::Exhausted {
                continue;
            }
            if let Some(run) = failed_at
                && (cache.failed.len() < MAX_FAILED_EXTENTS || cache.failed.contains_key(&extent))
            {
                let failed = cache.failed.entry(extent).or_default();
                failed.tries = failed.tries.saturating_add(1);
                if !failed.bad.contains(&run) && failed.bad.len() < MAX_BAD_RUNS {
                    failed.bad.push(run);
                }
                for (&pid, t) in trackers.iter() {
                    let ev = tracker_evidence(t, true);
                    match failed.seen.iter_mut().find(|(p, _)| *p == pid) {
                        Some(known) => known.1.overlay(ev),
                        None => failed.seen.push((pid, ev)),
                    }
                }
            }
            stop = reason;
            break 'outer;
        }
    }

    cache.sampled.note(&cells, repeat, sectors_read);

    let conclusive = stop.absence_is_conclusive();
    let verdicts = verdicts(&evidence, conclusive);
    if !conclusive {
        tracing::debug!(
            target: "freemkv::scan",
            stop = ?stop,
            sectors_read,
            asserted = verdicts.len(),
            tracks = pg_pids.len(),
            "forced-subtitle probe truncated; verdicts limited and truncated extents not cached"
        );
    }
    apply_verdicts(title, &verdicts);
}

/// One tracker's accumulated state as mergeable, memoisable evidence.
fn tracker_evidence(t: &ForcedTracker, sampled: bool) -> TrackEvidence {
    let facts = t.facts();
    TrackEvidence {
        observed: t.observed(),
        non_forced: t.settled_not_forced(),
        forced_seen: facts.forced_displays > 0,
        displays: facts.displays,
        sampled,
    }
}

// Compose the per-track verdicts a run is ENTITLED to assert from the evidence it gathered
// (four gates: observed, non_forced-on-truncation, demotable, PROMOTE_MIN_DISPLAY_SETS).
fn verdicts(evidence: &HashMap<u16, TrackEvidence>, conclusive: bool) -> HashMap<u16, bool> {
    // Disc-level facts the demotion gate rests on, over the tracks judged
    // together: does the authoring house set the flag at all, and how busy is the
    // busiest track (the yardstick a forced-narrative track is small against).
    let disc_uses_forced_flag = evidence.values().any(|e| e.forced_seen);
    let busiest = evidence.values().map(|e| e.displays).max().unwrap_or(0);
    evidence
        .iter()
        .filter(|(_, e)| e.observed && (conclusive || e.non_forced))
        .filter(|(_, e)| {
            if e.non_forced {
                // Clearing a label: the demotion guard.
                return crate::mux::codec::pgs::demotable(
                    e.facts(),
                    disc_uses_forced_flag,
                    busiest,
                );
            }
            // Calling a track FORCED is also an absence claim ("no set here was
            // un-flagged"); over a SAMPLE of a mixed track, one flagged set alone
            // is a wrong promotion, so require a minimum unless the read was complete.
            !e.sampled || e.displays >= PROMOTE_MIN_DISPLAY_SETS
        })
        .map(|(&pid, e)| (pid, !e.non_forced))
        .collect()
}

/// Set `forced` on every PGS subtitle track named in `verdicts`. A track absent
/// from the map was never observed and keeps its vendor-derived flag.
fn apply_verdicts(title: &mut DiscTitle, verdicts: &HashMap<u16, bool>) {
    for s in &mut title.streams {
        if let Stream::Subtitle(sub) = s
            && sub.codec == Codec::Pgs
            && let Some(&forced) = verdicts.get(&sub.pid)
        {
            sub.forced = forced;
            // Flag and qualifier render one fact for different consumers: they move together. A
            // qualifier that says something else (SDH) stays.
            use crate::disc::LabelQualifier::{Forced, None as Plain};
            match (forced, sub.qualifier) {
                (true, Plain) => sub.qualifier = Forced,
                (false, Forced) => sub.qualifier = Plain,
                _ => {}
            }
        }
    }
}

#[cfg(test)]
#[path = "pgs_forced_probe_tests.rs"]
mod tests;
