//! FMTS (AACS 2.1) forensic keys up front (KU §5). No public spec: the `IndividualSegment.tbl`
//! / `.fmts` model and the index-1 anchor contract are evidence (KS-25, KS-26).

use super::evidence::holds_ciphertext;
use crate::aacs::content::ALIGNED_UNIT_LEN;
use crate::aacs::segment::{Segment, clip_byte_to_lba, parse_individual_segments};
use crate::consts::SECTOR_BYTES_U64;
use crate::decrypt::Phase;
use crate::disc::{ContentFormat, Extent};
use crate::error::{Error, Result};
use crate::halt::Halt;
use crate::sector::SectorSource;
use std::collections::HashMap;
use std::io;

/// Units per anchor or phase batch: the key service's sample floor.
const BATCH_UNITS: usize = crate::keysource::MIN_SAMPLE_UNITS;
/// Index-1 segments tried as the anchor, and same-index segments per phase probe (KU §2.3
/// step 11: "≤ 2 phases × the readable index-1 segments (≤ 16)").
const MAX_ANCHOR_ATTEMPTS: usize = 16;

// Requests per phase without the set: every index-1 batch asks the same question, a second one
// only allows for a batch that read wrong.
const MAX_PHASE_REQUESTS: usize = 2;

/// The disc's forensic layout: its segments, the forensic clip and each segment's sectors.
pub(crate) struct Layout {
    pub(crate) segments: Vec<Segment>,
    pub(crate) clip: Vec<Extent>,
    /// `[start, end)` sectors and index of each addressable segment.
    pub(crate) ranges: Vec<(u32, u32, u16)>,
    /// A segment that straddles a clip extent or leaves the clip: no defensible sector range.
    pub(crate) unresolved: bool,
    /// A blank sector hides some of the table's records.
    pub(crate) holed: bool,
}

// Bytes per source packet (the SPN unit).
const SPN_BYTES: u64 = 192;

// Whether a sector of the table's header or records is all zero: a hole an image copy filled.
// No record is all zero, its marker is 0x01000000.
fn has_hole(tbl: &[u8]) -> bool {
    let field = |at: usize| match tbl.get(at..at + 2) {
        Some(b) => usize::from(u16::from_be_bytes([b[0], b[1]])),
        None => 0,
    };
    let used = (8 + field(4) * field(6)).min(tbl.len());
    tbl[..used]
        .chunks(crate::consts::SECTOR_BYTES)
        .any(|sector| sector.iter().all(|&b| b == 0))
}

// Damage where the layout should be, as the read error it stands for.
fn unread(sector: u32) -> Error {
    Error::DiscRead {
        sector: sector.into(),
        status: None,
        sense: None,
    }
}

/// Read the disc's forensic layout. `Ok(None)`: not FMTS (no or empty segment table).
/// `FmtsKeyMissing`: a table that reads but does not parse, or no single forensic clip. Any
/// other error: damage hides the table or the clip.
pub(crate) fn layout(
    fs: &crate::udf::UdfFs,
    reader: &mut dyn SectorSource,
) -> Result<Option<Layout>> {
    let tbl = match fs.read_file(reader, "/AACS/IndividualSegment.tbl") {
        Ok(t) => t,
        Err(Error::UdfNotFound { .. }) => return Ok(None),
        Err(e) => return Err(e),
    };
    let holed = has_hole(&tbl);
    let damage = |reader: &mut dyn SectorSource| {
        unread(
            fs.file_start_lba(reader, "/AACS/IndividualSegment.tbl")
                .unwrap_or(0),
        )
    };
    let Some(mut segments) = parse_individual_segments(&tbl) else {
        if holed {
            return Err(damage(reader));
        }
        tracing::warn!(target: "freemkv::keys", "fmts: IndividualSegment.tbl present but unparseable");
        // Ok(None) would rip forensic units as base content: refuse.
        return Err(Error::FmtsKeyMissing);
    };
    if holed {
        // A record lies across each sector edge: the hole takes its index or its range.
        segments.retain(|s| s.index != 0 && s.end_spn != 0);
        // Index 1 anchors the set: without it nothing can be keyed.
        if segments.iter().all(|s| s.index != 1) {
            return Err(damage(reader));
        }
    }
    if segments.is_empty() {
        return Ok(None);
    }
    let Some(clip) = forensic_clip_extents(fs, reader)? else {
        if let Some(sector) = crate::whole_disc::hidden_streams(fs) {
            return Err(unread(sector));
        }
        // No defensible anchor for the segment byte space: refuse rather than guess.
        tracing::warn!(target: "freemkv::keys", "fmts: forensic clip not identifiable");
        return Err(Error::FmtsKeyMissing);
    };
    let listed = segments.len();
    let segments = filter_addressable_segments(segments, &clip);
    if segments.len() < listed {
        tracing::warn!(target: "freemkv::keys", listed, kept = segments.len(), "fmts: segments that start past the forensic clip were dropped");
    }
    let mut ranges = Vec::with_capacity(segments.len());
    let mut unresolved = false;
    let map = ClipMap::new(&clip);
    for seg in &segments {
        match segment_range(&map, seg) {
            Some((a, b)) => ranges.push((a, b, seg.index)),
            None => unresolved = true,
        }
    }
    Ok(Some(Layout {
        segments,
        clip,
        ranges,
        unresolved,
        holed,
    }))
}

// The clip's extents with the clip byte each ends at: `clip_byte_to_lba` without the walk.
struct ClipMap<'a> {
    extents: &'a [Extent],
    ends: Vec<u64>,
}

impl<'a> ClipMap<'a> {
    fn new(extents: &'a [Extent]) -> Self {
        let mut end = 0u64;
        let ends = extents
            .iter()
            .map(|e| {
                end += u64::from(e.sector_count) * SECTOR_BYTES_U64;
                end
            })
            .collect();
        ClipMap { extents, ends }
    }

    fn lba(&self, byte: u64) -> Option<u32> {
        let i = self.ends.partition_point(|&end| {
            super::step();
            end <= byte
        });
        let e = self.extents.get(i)?;
        let start = i.checked_sub(1).map_or(0, |p| self.ends[p]);
        Some(
            e.start_lba
                .saturating_add(((byte - start) / SECTOR_BYTES_U64) as u32),
        )
    }
}

// The `[start, end)` sectors `seg` touches, or `None` when they are not one run of the clip.
fn segment_range(clip: &ClipMap, seg: &Segment) -> Option<(u32, u32)> {
    if seg.start_spn > seg.end_spn {
        return None;
    }
    let first = seg.start_spn as u64 * SPN_BYTES;
    let last = (seg.end_spn as u64 + 1) * SPN_BYTES - 1;
    let a = clip.lba(first)?;
    let b = clip.lba(last)?;
    // Counted in the clip's sectors: a segment need not start on one.
    let run = last / SECTOR_BYTES_U64 - first / SECTOR_BYTES_U64;
    (u64::from(b.checked_sub(a)?) == run).then_some((a, b.saturating_add(1)))
}

/// What the index-1 anchor produced.
pub(crate) enum Anchor {
    /// The source's complete ordered forensic set (element i = index i + 1).
    Keys(Vec<[u8; 16]>),
    /// No anchor batch could be asked with: every index-1 read faulted or held no ciphertext,
    /// or no index-1 segment is addressable.
    Pending,
    /// Anchors were read and asked with, and no source had the set.
    Missing,
}

// Aligned unit `index` of `seg`: clip byte `start_spn * 192 + index * 6144`. `None`: a bad
// sector, or past the clip. A Stop or a lost source is `Err`, never a fault.
fn read_unit(
    reader: &mut dyn SectorSource,
    clip: &[Extent],
    seg: &Segment,
    index: usize,
) -> Result<Option<Vec<u8>>> {
    let byte = seg.start_spn as u64 * SPN_BYTES + index as u64 * ALIGNED_UNIT_LEN as u64;
    match clip_byte_to_lba(clip, byte) {
        Some(lba) => super::evidence::read_unit(reader, lba),
        None => Ok(None),
    }
}

/// Whether the forensic segments read in the clear: the first unit of each of up to
/// [`MAX_ANCHOR_ATTEMPTS`] segments is readable and needs no key (unflagged, or clear TS under a
/// stale CPI flag). `false` when a segment has no sector range or its unit does not read. A table
/// with no addressable segment has nothing to disagree.
pub(crate) fn segments_clear(
    reader: &mut dyn SectorSource,
    layout: &Layout,
    format: ContentFormat,
    halt: &Halt,
) -> Result<bool> {
    if layout.unresolved {
        return Ok(false);
    }
    for seg in layout.segments.iter().take(MAX_ANCHOR_ATTEMPTS) {
        halt.check()?;
        match read_unit(reader, &layout.clip, seg, 0)? {
            Some(u) if !holds_ciphertext(&u, format) => {}
            _ => return Ok(false),
        }
    }
    Ok(true)
}

/// Sends one anchor batch to the sources: `Ok(None)` for an empty answer.
pub(crate) type AskFn<'a> = dyn FnMut(&[Vec<u8>]) -> Result<Option<Vec<[u8; 16]>>> + 'a;

// One request with `batch`; `None` for no answer or an empty one. A failure of the request
// itself (a Stop) ends the anchor.
fn whole_set(ask: &mut AskFn, batch: &[Vec<u8>]) -> Result<Option<Vec<[u8; 16]>>> {
    Ok(ask(batch)?.filter(|keys| !keys.is_empty()))
}

/// Anchor the forensic set from index-1 batches (KU §5.1; evidence KS-26: the decode server
/// "returns the whole set only for an index-1 anchor"): up to [`MAX_PHASE_REQUESTS`] per phase,
/// from up to [`MAX_ANCHOR_ATTEMPTS`] segments, those a filled hole thinned last. `ask` sends
/// one batch and returns `Ok(None)` for an empty answer.
pub(crate) fn anchor(
    reader: &mut dyn SectorSource,
    layout: &Layout,
    halt: Option<&Halt>,
    ask: &mut AskFn,
) -> Result<Anchor> {
    let mut asked = [0usize; 2];
    // Batches a filled hole thinned, per phase: (units with ciphertext, the batch).
    let mut spare: [Vec<(usize, Vec<Vec<u8>>)>; 2] = [Vec::new(), Vec::new()];
    let anchors = layout.segments.iter().filter(|s| s.index == 1);
    for seg in anchors.take(MAX_ANCHOR_ATTEMPTS) {
        for phase in [0usize, 1] {
            if asked[phase] >= MAX_PHASE_REQUESTS {
                continue;
            }
            let mut batch = Vec::with_capacity(BATCH_UNITS);
            for p in 0..BATCH_UNITS {
                if halt.is_some_and(|h| h.is_cancelled()) {
                    return Err(Error::Halted);
                }
                match read_unit(reader, &layout.clip, seg, p * 2 + phase)? {
                    Some(u) => batch.push(u),
                    None => break,
                }
            }
            // Zero units (a hole an image copy filled) are no samples: a batch that holds some
            // is asked with only after the whole ones.
            let sound = batch
                .iter()
                .filter(|u| holds_ciphertext(u, ContentFormat::BdTs))
                .count();
            if batch.len() < BATCH_UNITS || sound == 0 {
                continue;
            }
            if sound < BATCH_UNITS {
                spare[phase].push((sound, batch));
                continue;
            }
            asked[phase] += 1;
            // KS-26 (evidence): a non-empty reply to an index-1 batch is the whole set.
            if let Some(keys) = whole_set(ask, &batch)? {
                return Ok(Anchor::Keys(keys));
            }
        }
    }
    for (phase, mut thin) in spare.into_iter().enumerate() {
        thin.sort_by_key(|s| std::cmp::Reverse(s.0));
        for (_, batch) in thin {
            if asked[phase] >= MAX_PHASE_REQUESTS {
                break;
            }
            asked[phase] += 1;
            if let Some(keys) = whole_set(ask, &batch)? {
                return Ok(Anchor::Keys(keys));
            }
        }
    }
    Ok(if asked != [0; 2] {
        Anchor::Missing
    } else {
        Anchor::Pending
    })
}

/// Each index's decrypt phase under its key (KU §5.1, §5.3). `Ok(None)`: an index whose
/// units read but decrypted clean in neither parity (a wrong key). An index with no unit to
/// try is `Phase::Verify`.
pub(crate) fn phases(
    reader: &mut dyn SectorSource,
    layout: &Layout,
    keys: &[[u8; 16]],
    format: ContentFormat,
    halt: Option<&Halt>,
) -> Result<Option<HashMap<u16, Phase>>> {
    let mut out = HashMap::new();
    for (i, key) in keys.iter().enumerate() {
        if halt.is_some_and(|h| h.is_cancelled()) {
            return Err(Error::Halted);
        }
        let tag = (i + 1) as u16;
        let mut fatal = None;
        let probe = probe_index_phase(
            &layout.segments,
            tag,
            BATCH_UNITS,
            MAX_ANCHOR_ATTEMPTS,
            format,
            key,
            |seg, unit| {
                if fatal.is_some() {
                    return None;
                }
                if halt.is_some_and(|h| h.is_cancelled()) {
                    fatal = Some(Error::Halted);
                    return None;
                }
                read_unit(reader, &layout.clip, seg, unit).unwrap_or_else(|e| {
                    fatal = Some(e);
                    None
                })
            },
        );
        if let Some(e) = fatal {
            return Err(e);
        }
        match probe {
            IndexProbe::Phase(p) => {
                out.insert(tag, p);
            }
            IndexProbe::WrongKey => return Ok(None),
            // KS-25/KS-26 (evidence, no public spec): unknown phase → `Phase::Verify` (§5.3).
            IndexProbe::ReadFault => {
                out.insert(tag, Phase::Verify);
            }
        }
    }
    Ok(Some(out))
}

// Decide a forensic index's decrypt phase from clean-sample counts of its EVEN vs ODD aligned
// units under that index's key. Extracted for unit-testing.
fn resolve_tie_phase(even_clean: usize, odd_clean: usize) -> Option<Phase> {
    use std::cmp::Ordering;
    match even_clean.cmp(&odd_clean) {
        Ordering::Greater => Some(Phase::Even),
        Ordering::Less => Some(Phase::Odd),
        Ordering::Equal if even_clean == 0 => None,
        Ordering::Equal => Some(Phase::Even),
    }
}

// Outcome of probing ONE forensic index's decrypt phase; the load-bearing split is WrongKey vs
// ReadFault — only the former is a real FmtsKeyMissing.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum IndexProbe {
    /// A parity decrypted clean under this index's key (or a padding tie) → its phase.
    Phase(crate::decrypt::Phase),
    /// At least one unit was decrypt-attempted, yet NEITHER parity came up
    /// clean under this index's key on any same-index segment → genuine wrong key.
    WrongKey,
    /// No unit of any same-index segment was decrypt-attempted: every read faulted, or what read
    /// held no ciphertext (a filled hole) or a damaged seed. Zero evidence, NOT a wrong key.
    ReadFault,
}

// Probe one forensic index's decrypt phase (EVEN vs ODD aligned units) under `key`, tolerating
// read faults without masking a genuine wrong key.
pub(crate) fn probe_index_phase(
    segments: &[crate::aacs::segment::Segment],
    tag: u16,
    batch_units: usize,
    max_segments: usize,
    format: ContentFormat,
    key: &[u8; 16],
    mut read: impl FnMut(&crate::aacs::segment::Segment, usize) -> Option<Vec<u8>>,
) -> IndexProbe {
    use crate::aacs::content::{aacs_unit_on_grid, decrypt_unit, is_clean};
    let mut any_tried = false;
    for seg in segments
        .iter()
        .filter(|s| s.index == tag)
        .take(max_segments)
    {
        let (mut even, mut odd) = (0usize, 0usize);
        let mut seg_tried = false;
        for p in 0..batch_units {
            for (phase_off, counter) in [(0usize, &mut even), (1usize, &mut odd)] {
                if let Some(mut c) = read(seg, p * 2 + phase_off)
                    && holds_ciphertext(&c, format)
                    && aacs_unit_on_grid(&c, format)
                {
                    seg_tried = true;
                    decrypt_unit(&mut c, key);
                    if is_clean(&c, format) {
                        *counter += 1;
                    }
                }
            }
        }
        if !seg_tried {
            continue; // no unit of this segment was tried: try the next same-index one
        }
        any_tried = true;
        // A clean parity or padding tie (even == odd > 0) resolves the phase;
        // even == odd == 0 is this segment's wrong-key signature, but a
        // different same-index segment could still anchor, so keep trying.
        if let Some(phase) = resolve_tie_phase(even, odd) {
            return IndexProbe::Phase(phase);
        }
    }
    if any_tried {
        IndexProbe::WrongKey
    } else {
        IndexProbe::ReadFault
    }
}

// Tag for an FMTS forensic index key banked into the key pool (base + slot); separates disc
// BASE CPS unit keys (< this) from forensic ones (>= this).
pub(crate) const FMTS_POOL_TAG_BASE: u32 = 1 << 24;

// FMTS forensic feature clip's own extents — the byte space every `IndividualSegment.tbl` SPN
// is relative to — or None if not exactly one such clip.
pub(crate) fn forensic_clip_extents(
    udf: &crate::udf::UdfFs,
    reader: &mut dyn SectorSource,
) -> io::Result<Option<Vec<crate::disc::Extent>>> {
    let Some(dir) = udf.find_dir("/BDMV/STREAM") else {
        return Ok(None);
    };
    let mut names = dir
        .entries
        .iter()
        .filter(|e| !e.is_dir && e.name.to_ascii_lowercase().ends_with(".fmts"))
        .map(|e| e.name.clone());
    let Some(name) = names.next() else {
        return Ok(None);
    };
    if names.next().is_some() {
        tracing::warn!(target: "freemkv::keys", "fmts: more than one forensic clip on the disc — segment byte space is ambiguous");
        return Ok(None);
    }
    // Addressing variant: these extents are a byte-space map for the forensic
    // segment table (`clip_byte_to_lba`), not a read plan — an unrecorded
    // extent must stay in place here or every later segment offset shifts.
    let exts: Vec<crate::disc::Extent> = udf
        .file_extents_addressing(reader, &format!("/BDMV/STREAM/{name}"))
        .map_err(io::Error::from)?
        .into_iter()
        .filter(|&(lba, sectors)| lba > 0 && sectors > 0)
        .map(|(start_lba, sector_count)| crate::disc::Extent {
            start_lba,
            sector_count,
        })
        .collect();
    Ok((!exts.is_empty()).then_some(exts))
}

// Keep only forensic segments addressable within the FORENSIC CLIP's extents; stale/foreign
// records past the clip's end are dropped. Split out of `layout` for direct testing.
pub(crate) fn filter_addressable_segments(
    segments: Vec<crate::aacs::segment::Segment>,
    extents: &[crate::disc::Extent],
) -> Vec<crate::aacs::segment::Segment> {
    let map = ClipMap::new(extents);
    segments
        .into_iter()
        .filter(|s| map.lba(s.start_spn as u64 * SPN_BYTES).is_some())
        .collect()
}

// The forensic ranges as the cuts [`fill_gaps`] takes: sorted, overlapping or touching ones
// merged.
pub(crate) fn gap_cuts(
    forensic_ranges: &[(u32, u32, usize, crate::decrypt::Phase)],
) -> Vec<(u32, u32)> {
    let mut all: Vec<(u32, u32)> = forensic_ranges
        .iter()
        .map(|&(s, e, _, _)| (s, e))
        .filter(|&(s, e)| s < e)
        .collect();
    all.sort_unstable();
    let mut cuts: Vec<(u32, u32)> = Vec::with_capacity(all.len());
    for (s, e) in all {
        match cuts.last_mut() {
            Some(last) if s <= last.1 => last.1 = last.1.max(e),
            _ => cuts.push((s, e)),
        }
    }
    cuts
}

// Back-fill LBA gaps NOT covered by forensic segment ranges with the base Unit Key, so the map
// is a COMPLETE positive list over the title's content extents.
pub(crate) fn fill_gaps(
    extents: &[crate::disc::Extent],
    cuts: &[(u32, u32)],
    base_idx: usize,
) -> Vec<(u32, u32, usize, crate::decrypt::Phase)> {
    let mut fills = Vec::new();
    for ext in extents {
        let end = ext.start_lba.saturating_add(ext.sector_count);
        let mut cur = ext.start_lba;
        // Disjoint and sorted, so their ends ascend too.
        for &(cs, ce) in &cuts[cuts.partition_point(|c| c.1 <= cur)..] {
            super::step();
            if cs >= end {
                break;
            }
            if cs > cur {
                fills.push((cur, cs, base_idx, crate::decrypt::Phase::All));
            }
            cur = cur.max(ce);
        }
        if cur < end {
            fills.push((cur, end, base_idx, crate::decrypt::Phase::All));
        }
    }
    fills
}

#[cfg(test)]
pub(crate) fn fill_base_key_gaps(
    extents: &[crate::disc::Extent],
    forensic_ranges: &[(u32, u32, usize, crate::decrypt::Phase)],
    base_idx: usize,
) -> Vec<(u32, u32, usize, crate::decrypt::Phase)> {
    fill_gaps(extents, &gap_cuts(forensic_ranges), base_idx)
}

#[cfg(test)]
#[path = "fmts_probe_tests.rs"]
mod probe_tests;

#[cfg(test)]
#[path = "fmts_fmts_helper_tests.rs"]
mod fmts_helper_tests;
