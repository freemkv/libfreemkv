//! Content-based forced-subtitle detection for DVD VobSub tracks.
//!
//! The DVD counterpart of [`super::pgs_forced_probe`]: a subpicture unit (SPU) whose display
//! control sequence opens with FSTA_DSP (0x00, "Forced Start Display") is shown even with
//! subtitles off. A track is forced iff EVERY sampled displayed SPU is forced and at least one
//! was seen, or [`PROMOTE_MIN_DISPLAY_SETS`] of them when only a sample of the title was read.
//! The sample is bounded by the same budget and windows as the PGS probe. A scrambled title
//! also costs a key search of up to [`crate::css::MAX_TRIES`] sectors, counted only against
//! the repeated-cells budget. The probe only ever SETS `forced`: the IFO code extension 9 is an
//! equal signal it never clears.

use super::pgs_forced_probe::{
    MAX_EXTENT_FAILURES, PROBE_BUDGET_SECTORS, PROMOTE_MIN_DISPLAY_SETS, SampleWindow, StopReason,
    plan_windows,
};
use crate::consts::SECTOR_BYTES;
use crate::disc::{Codec, DiscTitle, Extent, LabelQualifier, Stream};
use crate::error::Error;
use crate::mux::ps::PsDemuxer;
use crate::sector::SectorSource;
use std::collections::HashMap;

// Sectors per read (~2 MiB), the PGS probe's chunk.
const CHUNK_SECTORS: u16 = 1023;

// Sectors per read of the CSS crack, the image scan's batch.
const CRACK_BATCH_SECTORS: u16 = 32;

// Sectors one scan may spend probing titles made mostly of cells it has already probed (4 GiB):
// decoy titles would cost a full budget each. Past it a title keeps the flag its IFO gives.
const REPEAT_BUDGET_SECTORS: u32 = if cfg!(test) {
    4096
} else {
    16 * PROBE_BUDGET_SECTORS
};

// An SPU's 16-bit size field bounds it; a unit growing past this is corrupt.
const MAX_SPU_BYTES: usize = 0xFFFF;

// SP_DCSQ commands (mpucoder "Sub-Pictures"; FFmpeg dvdsubdec.c decode_dvd_subtitles).
const FSTA_DSP: u8 = 0x00;
const STA_DSP: u8 = 0x01;
const CMD_END: u8 = 0xFF;

/// How a displayed subpicture unit is started.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum SpuStart {
    /// FSTA_DSP: shown even when the player's subtitles are off.
    Forced,
    /// STA_DSP: shown only when the stream is selected.
    Normal,
}

/// How the SPU in `spu` (SPUH included) starts displaying, from the first FSTA_DSP or STA_DSP
/// command along its SP_DCSQ chain; `None` for a unit that never starts a display or does not
/// parse. Offsets are big-endian u16s relative to the SPU start.
pub(crate) fn spu_start(spu: &[u8]) -> Option<SpuStart> {
    let word = |o: usize| -> Option<usize> {
        Some(u16::from_be_bytes([*spu.get(o)?, *spu.get(o + 1)?]) as usize)
    };
    let size = word(0)?.min(spu.len());
    let mut dcsq = word(2)?;
    // Each SP_DCSQ moves forward or points at itself (the last one); bound the walk anyway.
    for _ in 0..64 {
        if dcsq + 4 > size {
            return None;
        }
        let next = word(dcsq + 2)?;
        let mut pos = dcsq + 4;
        while pos < size {
            let cmd = spu[pos];
            pos += 1;
            let args = match cmd {
                FSTA_DSP => return Some(SpuStart::Forced),
                STA_DSP => return Some(SpuStart::Normal),
                0x02 => 0,
                0x03 | 0x04 => 2,
                0x05 => 6,
                0x06 => 4,
                // CHG_COLCON: a size word counting itself, then its parameters.
                0x07 => word(pos).filter(|&n| n >= 2)?,
                CMD_END => break,
                _ => return None,
            };
            pos += args;
        }
        if next <= dcsq {
            return None;
        }
        dcsq = next;
    }
    None
}

// Reassembles one sub-stream's SPUs: a PES with a PTS starts a unit whose first two bytes give
// its size; PTS-less PES continue it. A gap drops the open unit rather than splice across it.
#[derive(Default)]
struct SpuAssembler {
    pending: Option<(usize, Vec<u8>)>,
}

impl SpuAssembler {
    fn push(&mut self, starts_unit: bool, data: &[u8]) -> Option<Vec<u8>> {
        if starts_unit {
            let size = match data {
                [hi, lo, ..] => u16::from_be_bytes([*hi, *lo]) as usize,
                _ => 0,
            };
            self.pending = (size >= 4).then(|| (size, Vec::with_capacity(size)));
        }
        let (size, buf) = self.pending.as_mut()?;
        buf.extend_from_slice(data);
        if buf.len() > MAX_SPU_BYTES {
            self.pending = None;
            return None;
        }
        if buf.len() < *size {
            return None;
        }
        let (size, mut buf) = self.pending.take()?;
        buf.truncate(size);
        Some(buf)
    }

    // Drops the open unit at a break in the data; whether there was one.
    fn gap(&mut self) -> bool {
        self.pending.take().is_some()
    }
}

// What the sampled SPUs showed about one subpicture track.
#[derive(Clone, Copy, Default, PartialEq, Eq, Debug)]
struct SpuEvidence {
    /// Displayed SPUs seen.
    units: u32,
    /// At least one of them started with STA_DSP.
    non_forced: bool,
    /// A pack of this track could not be descrambled: its units are not all known.
    skipped: bool,
}

impl SpuEvidence {
    fn observe(&mut self, start: SpuStart) {
        self.units = self.units.saturating_add(1);
        self.non_forced |= start == SpuStart::Normal;
    }
}

/// Conclusive evidence of probed titles keyed by their extent list (with whether it was a
/// sample), so a title reading the same cells as one already probed is not read again.
#[derive(Default)]
pub(crate) struct DvdForcedProbeCache {
    known: HashMap<Vec<(u32, u32)>, TitleEvidence>,
    // Sectors planned for the titles probed so far, as sorted, merged ranges.
    seen: Vec<(u32, u32)>,
    // Sectors read for titles made mostly of those, and whether running out was logged.
    repeated: u32,
    warned: bool,
    bad: Vec<BadRun>,
    searches: KeySearches,
}

// The key searches of the titles probed so far, by the sectors they start with.
#[derive(Default)]
struct KeySearches {
    // Those that could not read, and how often.
    failed: HashMap<Vec<(u32, u32)>, u8>,
    // Those that read and found no key.
    keyless: std::collections::HashSet<Vec<(u32, u32)>>,
    // Sectors they tried.
    tried: u32,
}

// Disc sectors a probe's read failed in, and how often.
struct BadRun {
    start: u32,
    sectors: u32,
    tries: u8,
}

// Most bad runs remembered; past it a failing title is read again.
const MAX_BAD_RUNS: usize = 1024;

// Notes a failed read of `sectors` at `start`: a try of every known run it covers whole.
fn note_bad(bad: &mut Vec<BadRun>, start: u32, sectors: u32) {
    let end = |s: u32, n: u32| u64::from(s) + u64::from(n);
    let mut known = false;
    for b in bad.iter_mut() {
        if start <= b.start && end(b.start, b.sectors) <= end(start, sectors) {
            b.tries = b.tries.saturating_add(1);
            known |= (b.start, b.sectors) == (start, sectors);
        }
    }
    if !known && bad.len() < MAX_BAD_RUNS {
        bad.push(BadRun {
            start,
            sectors,
            tries: 1,
        });
    }
}

// The sectors a title's key search reads: its first `MAX_TRIES`.
fn crack_head(extents: &[Extent]) -> Vec<(u32, u32)> {
    let mut left = crate::css::MAX_TRIES;
    let mut head = Vec::new();
    for e in extents.iter().filter(|e| e.sector_count > 0) {
        if left == 0 {
            break;
        }
        let n = e.sector_count.min(left);
        head.push((e.start_lba, n));
        left -= n;
    }
    head
}

// One probed title's per-track evidence, and whether it rests on a sample.
type TitleEvidence = (HashMap<u16, SpuEvidence>, bool);

// CSS for the probe's reads: the first scrambled pack runs the title's one keyless crack
// (the mux's own), after which packs are descrambled; with no key a scrambled pack is a gap.
#[derive(Default)]
struct Descrambler {
    key: Option<[u8; 5]>,
    tried: bool,
}

impl Descrambler {
    // Leaves `sector` parseable (`Ok(true)`), or `Ok(false)` for a sector to skip; `Err` is a
    // Stop or a read failure during the crack.
    fn clear(
        &mut self,
        sector: &mut [u8],
        reader: &mut dyn SectorSource,
        extents: &[Extent],
        halt: Option<&crate::halt::Halt>,
        searches: &mut KeySearches,
    ) -> Result<bool, StopReason> {
        if !crate::css::is_scrambled_pack(sector) {
            return Ok(true);
        }
        if !self.tried {
            self.tried = true;
            let head = crack_head(extents);
            if searches
                .failed
                .get(&head)
                .is_some_and(|&n| n >= MAX_EXTENT_FAILURES)
            {
                return Err(StopReason::ReadFailed);
            }
            if !searches.keyless.contains(&head) {
                let scan = crate::css::crack_key_scan(
                    reader,
                    extents,
                    CRACK_BATCH_SECTORS,
                    halt,
                    crate::css::MAX_TRIES,
                );
                searches.tried = searches.tried.saturating_add(scan.tried);
                match scan.outcome {
                    crate::css::CrackOutcome::Cracked(state) => self.key = Some(state.title_key),
                    crate::css::CrackOutcome::Halted => return Err(StopReason::Halted),
                    crate::css::CrackOutcome::Unreadable(e) => {
                        tracing::warn!(
                            target: "freemkv::scan",
                            code = e.code(),
                            "title key not found: the title does not read; forced subtitles not probed"
                        );
                        let tries = searches.failed.entry(head).or_default();
                        *tries = tries.saturating_add(1);
                        return Err(StopReason::ReadFailed);
                    }
                    crate::css::CrackOutcome::Unencrypted
                    | crate::css::CrackOutcome::ScrambledUncracked => {
                        searches.keyless.insert(head);
                    }
                }
            }
        }
        Ok(match self.key.as_mut() {
            Some(key) => crate::css::descramble_region(sector, key).is_ok(),
            None => false,
        })
    }
}

/// Read a sample of the title's VobSub streams and set `forced` on each whose sampled SPUs all
/// start with FSTA_DSP. Best-effort: never fails, never clears a flag, and an inconclusive run
/// (halt, read fault) asserts nothing and is not memoised.
pub(crate) fn probe_and_set_forced(
    reader: &mut dyn SectorSource,
    title: &mut DiscTitle,
    cache: &mut DvdForcedProbeCache,
    halt: Option<&crate::halt::Halt>,
) {
    // Streams the IFO already marks forced have nothing left to learn.
    let pids: Vec<u16> = title
        .streams
        .iter()
        .filter_map(|s| match s {
            Stream::Subtitle(sub) if sub.codec == Codec::DvdSub && !sub.forced => Some(sub.pid),
            _ => None,
        })
        .collect();
    if pids.is_empty() || title.extents.is_empty() {
        return;
    }
    let key: Vec<(u32, u32)> = title
        .extents
        .iter()
        .map(|e| (e.start_lba, e.sector_count))
        .collect();
    if let Some((known, sampled)) = cache.known.get(&key)
        && pids.iter().all(|p| known.contains_key(p))
    {
        let forced = verdicts(known, *sampled);
        apply_forced(title, &forced, true);
        return;
    }
    // A run that failed too often and lies whole in this title's plan would fail it again.
    // What this title will sample, not its whole extents: a thin sample of a play-all does not
    // make an episode's own a repeat.
    let mut cells: Vec<(u32, u32)> = sample_plan(&title.extents)
        .1
        .iter()
        .flat_map(|w| title_runs(&title.extents, w.offset, w.len))
        .map(|(_, lba, n)| (lba, n))
        .collect();
    let hopeless = cache.bad.iter().any(|b| b.tries >= MAX_EXTENT_FAILURES)
        && cells.iter().any(|&(lba, n)| {
            let end = u64::from(lba) + u64::from(n);
            cache.bad.iter().any(|b| {
                b.tries >= MAX_EXTENT_FAILURES
                    && lba <= b.start
                    && u64::from(b.start) + u64::from(b.sectors) <= end
            })
        });
    if hopeless {
        tracing::debug!(
            target: "freemkv::scan",
            title = title.playlist_id,
            "forced-subtitle probe skipped: its cells failed to read before"
        );
        return;
    }

    cells.sort();
    let cells = crate::udf::merge_ranges(&cells);
    let total: u64 = cells.iter().map(|c| u64::from(c.1)).sum();
    let repeat = shared_sectors(&cells, &cache.seen) * 2 > total;
    if repeat && cache.repeated >= REPEAT_BUDGET_SECTORS {
        if !std::mem::replace(&mut cache.warned, true) {
            tracing::warn!(
                target: "freemkv::scan",
                title = title.playlist_id,
                "forced-subtitle probe budget spent on repeated cells; such titles keep their IFO flags"
            );
        }
        return;
    }

    let before = cache.searches.tried;
    let (evidence, stop, sampled, sectors_read) = read_evidence(
        reader,
        &title.extents,
        &pids,
        halt,
        &mut cache.bad,
        &mut cache.searches,
    );
    if repeat {
        // A key search is reading too.
        let searched = cache.searches.tried - before;
        cache.repeated = cache
            .repeated
            .saturating_add(sectors_read.saturating_add(searched));
    }
    cache.seen.extend_from_slice(&cells);
    cache.seen.sort();
    cache.seen = crate::udf::merge_ranges(&cache.seen);
    let conclusive = stop.absence_is_conclusive();
    let forced = apply_forced(title, &verdicts(&evidence, sampled), conclusive);
    tracing::debug!(
        target: "freemkv::scan",
        title = title.playlist_id,
        stop = ?stop,
        sectors_read,
        tracks = pids.len(),
        forced,
        "dvd forced-subtitle probe"
    );
    if conclusive {
        cache.known.insert(key, (evidence, sampled));
    } else {
        tracing::debug!(
            target: "freemkv::scan",
            stop = ?stop,
            sectors_read,
            tracks = pids.len(),
            "forced-subtitle probe cut short; no verdict taken and nothing cached"
        );
    }
}

// Sectors two lists of sorted, merged ranges have in common.
pub(super) fn shared_sectors(a: &[(u32, u32)], b: &[(u32, u32)]) -> u64 {
    let end = |r: (u32, u32)| u64::from(r.0) + u64::from(r.1);
    let (mut i, mut j, mut shared) = (0, 0, 0u64);
    while let (Some(&x), Some(&y)) = (a.get(i), b.get(j)) {
        let from = u64::from(x.0.max(y.0));
        shared += end(x).min(end(y)).saturating_sub(from);
        if end(x) <= end(y) {
            i += 1;
        } else {
            j += 1;
        }
    }
    shared
}

// The disc runs that title sectors `offset..offset + len` cover, counting along `extents` in
// read order: (the extent's start, first LBA, sectors) each.
fn title_runs(extents: &[Extent], offset: u32, len: u32) -> Vec<(u32, u32, u32)> {
    let (from, to) = (u64::from(offset), u64::from(offset) + u64::from(len));
    let mut runs = Vec::new();
    let mut at = 0u64;
    for ext in extents {
        let end = at + u64::from(ext.sector_count);
        let (lo, hi) = (from.max(at), to.min(end));
        if lo < hi {
            let lba = u64::from(ext.start_lba) + (lo - at);
            if let Ok(lba) = u32::try_from(lba) {
                runs.push((ext.start_lba, lba, (hi - lo) as u32));
            }
        }
        if end >= to {
            break;
        }
        at = end;
    }
    runs
}

// The title's length in sectors, and the windows of it a probe samples.
fn sample_plan(extents: &[Extent]) -> (u32, Vec<SampleWindow>) {
    let total: u64 = extents.iter().map(|e| u64::from(e.sector_count)).sum();
    let total = u32::try_from(total).unwrap_or(u32::MAX);
    (total, plan_windows(total, PROBE_BUDGET_SECTORS))
}

// Sample the title for the tracks in `pids`: (evidence, why reading stopped, whether it was a
// sample, sectors read). Windows span the title end to end, so thousands of small extents are
// sampled across its length rather than read from the head until the budget runs out.
fn read_evidence(
    reader: &mut dyn SectorSource,
    extents: &[Extent],
    pids: &[u16],
    halt: Option<&crate::halt::Halt>,
    bad: &mut Vec<BadRun>,
    searches: &mut KeySearches,
) -> (HashMap<u16, SpuEvidence>, StopReason, bool, u32) {
    let mut evidence: HashMap<u16, SpuEvidence> =
        pids.iter().map(|&p| (p, SpuEvidence::default())).collect();
    let (total, plan) = sample_plan(extents);
    // Once every track has shown a non-forced SPU or lost a pack, no verdict can change.
    let settled = |ev: &HashMap<u16, SpuEvidence>| ev.values().all(|e| e.non_forced || e.skipped);

    let mut buf = vec![0u8; CHUNK_SECTORS as usize * SECTOR_BYTES];
    let mut css = Descrambler::default();
    let mut sectors_read: u32 = 0;
    let sampled = !matches!(plan.as_slice(), [w] if w.offset == 0 && w.len == total);
    for window in &plan {
        // Demux and reassembly state are per window: windows are discontiguous. The runs of
        // one window are the title's contiguous playback, so they share it.
        let mut demux = PsDemuxer::new();
        let mut spus: HashMap<u16, SpuAssembler> =
            pids.iter().map(|&p| (p, SpuAssembler::default())).collect();
        for (base, mut lba, mut remaining) in title_runs(extents, window.offset, window.len) {
            reader.set_unit_base(base);
            while remaining > 0 {
                if halt.is_some_and(|h| h.is_cancelled()) {
                    return (evidence, StopReason::Halted, true, sectors_read);
                }
                if sectors_read >= PROBE_BUDGET_SECTORS {
                    return (evidence, StopReason::Budget, true, sectors_read);
                }
                let count = remaining
                    .min(u32::from(CHUNK_SECTORS))
                    .min(PROBE_BUDGET_SECTORS - sectors_read) as u16;
                let want = count as usize * SECTOR_BYTES;
                let got = match reader.read_sectors(lba, count, &mut buf[..want], false) {
                    Ok(n) => (n.min(want) / SECTOR_BYTES) as u32,
                    Err(e) => {
                        // A Stop or a gone source says nothing about these sectors.
                        if !matches!(e, Error::Halted | Error::SourceTerminated) {
                            note_bad(bad, lba, u32::from(count));
                        }
                        return (evidence, StopReason::ReadFailed, true, sectors_read);
                    }
                };
                if got == 0 {
                    note_bad(bad, lba, u32::from(count));
                    return (evidence, StopReason::ReadFailed, true, sectors_read);
                }
                for sector in buf[..got as usize * SECTOR_BYTES].chunks_mut(SECTOR_BYTES) {
                    let clear = match css.clear(sector, reader, extents, halt, searches) {
                        Ok(clear) => clear,
                        Err(stop) => return (evidence, stop, true, sectors_read),
                    };
                    if !clear {
                        observe(demux.flush(), &mut spus, &mut evidence);
                        // A track that loses its open unit has lost evidence, as the pack's own.
                        for (pid, asm) in &mut spus {
                            if asm.gap()
                                && let Some(e) = evidence.get_mut(pid)
                            {
                                e.skipped = true;
                            }
                        }
                        if let Some(e) = scrambled_pid(sector).and_then(|p| evidence.get_mut(&p)) {
                            e.skipped = true;
                        }
                        continue;
                    }
                    observe(demux.feed(sector), &mut spus, &mut evidence);
                }
                lba = lba.saturating_add(got);
                remaining = remaining.saturating_sub(got);
                sectors_read += got;
                if settled(&evidence) {
                    // The rest of the title goes unread: the evidence is a sample.
                    return (evidence, StopReason::Exhausted, true, sectors_read);
                }
            }
        }
        observe(demux.flush(), &mut spus, &mut evidence);
    }
    (evidence, StopReason::Exhausted, sampled, sectors_read)
}

// The subpicture track of a scrambled pack: CSS leaves the bytes before 0x80 clear.
fn scrambled_pid(sector: &[u8]) -> Option<u16> {
    let flags = crate::css::scrambled_at(sector)?;
    if sector[flags - 3] != crate::consts::pes_stream_id::PRIVATE_STREAM_1 {
        return None;
    }
    let at = flags + 3 + usize::from(*sector.get(flags + 2)?);
    let sub = sector.get(at).filter(|_| at < 0x80)?;
    crate::mux::ps::dvd_subtitle_pid(*sub)
}

// Feed demuxed packets to their tracks' SPU reassembly, recording each completed unit's start.
fn observe(
    packets: Vec<crate::mux::ps::PsPacket>,
    spus: &mut HashMap<u16, SpuAssembler>,
    evidence: &mut HashMap<u16, SpuEvidence>,
) {
    for p in packets {
        let Some(pid) = p.dvd_pid() else { continue };
        let (Some(asm), Some(ev)) = (spus.get_mut(&pid), evidence.get_mut(&pid)) else {
            continue;
        };
        if let Some(start) = asm
            .push(p.pts.is_some(), &p.data)
            .as_deref()
            .and_then(spu_start)
        {
            ev.observe(start);
        }
    }
}

// The tracks the evidence calls forced: seen, never non-forced, with no pack lost to CSS, and
// over a sample at least PROMOTE_MIN_DISPLAY_SETS units, the PGS probe's guard against one
// stray forced unit.
fn verdicts(evidence: &HashMap<u16, SpuEvidence>, sampled: bool) -> HashMap<u16, SpuEvidence> {
    evidence
        .iter()
        .filter(|(_, e)| e.units > 0 && !e.non_forced && !e.skipped)
        .filter(|(_, e)| !sampled || e.units >= PROMOTE_MIN_DISPLAY_SETS)
        .map(|(&p, &e)| (p, e))
        .collect()
}

// Mark the tracks in `forced` as forced when the run that found them may assert it; returns
// how many were marked.
fn apply_forced(
    title: &mut DiscTitle,
    forced: &HashMap<u16, SpuEvidence>,
    conclusive: bool,
) -> usize {
    if !conclusive {
        return 0;
    }
    let mut marked = 0;
    for s in &mut title.streams {
        if let Stream::Subtitle(sub) = s
            && sub.codec == Codec::DvdSub
            && forced.contains_key(&sub.pid)
        {
            sub.forced = true;
            if sub.qualifier == LabelQualifier::None {
                sub.qualifier = LabelQualifier::Forced;
            }
            marked += 1;
        }
    }
    marked
}

#[cfg(test)]
#[path = "dvd_forced_probe_tests.rs"]
mod tests;
