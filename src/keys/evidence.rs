//! Key evidence (pipeline design §2.6): what a source can tell key acquisition, with no
//! `Disc` in it. [`KeyRing::acquire`](super::KeyRing::acquire) takes evidence plus a
//! [`Sampler`] over the same source. Until the Layout stage exists, evidence comes from a
//! scanned disc through [`KeyEvidence::from_disc`].

use super::KeyScope;
use crate::aacs::content::{ALIGNED_UNIT_LEN, aacs_unit_encrypted, ts_sync_count};
use crate::aacs::mkb::{AacsVersion, mkb_type};
use crate::consts::{BD_SOURCE_PACKET_BYTES, SECTOR_BYTES};
use crate::ctx::Ctx;
use crate::disc::{ContentFormat, Disc, DiscFormat, Extent, ScanReads};
use crate::error::{Error, Result};
use crate::sector::SectorSource;
use crate::sector::decrypting::HdExtent;
use crate::whole_disc::{UNIT, UnitSpan, probe_units, subtract_ranges, unit_head};
use std::collections::BTreeMap;

/// The identity a ring is bound to: [`KeyRing::is_for`](super::KeyRing::is_for) compares
/// it. No key bytes; the Volume ID only as its fingerprint.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct MediaId {
    /// SHA-1 of the title-key file (`Unit_Key_RO.inf` / VTKF), hex; empty when the medium
    /// has no AACS identity.
    pub disc_hash: String,
    /// Capacity in sectors; 0 when unknown (then never compared).
    pub capacity: u32,
    pub format: DiscFormat,
    /// [`KeyRing::vid_fingerprint`](super::KeyRing::vid_fingerprint) of the Volume ID, when
    /// one is known.
    pub vid_fingerprint: Option<[u8; 32]>,
}

impl Disc {
    /// This disc's [`MediaId`]: its AACS disc hash, capacity, format and, when the
    /// handshake read one, its Volume ID fingerprint.
    pub fn media_id(&self) -> MediaId {
        let aacs = self.aacs.as_ref();
        MediaId {
            // KA9: a capture with no hash is identified by its title-key file.
            disc_hash: aacs.map_or_else(String::new, |a| {
                if a.disc_hash.is_empty() && !a.uk_ro.is_empty() {
                    crate::aacs::inf::disc_hash_hex(&crate::aacs::inf::disc_hash(&a.uk_ro))
                } else {
                    a.disc_hash.clone()
                }
            }),
            capacity: self.capacity_sectors,
            format: self.format,
            vid_fingerprint: self.aacs_volume_id().map(|v| super::vid_fp(&v)),
        }
    }
}

/// One unit of key proof (design §2.2): a stream file, a title extent no file covers, or a
/// whole loose file. Spans are sectors `(start, count, unit anchor)`, sorted pieces by
/// first sector.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Piece {
    pub spans: Vec<UnitSpan>,
    /// The titles (indices, ascending) that play it: only pieces sharing one lend samples (SG23).
    pub titles: Vec<usize>,
    /// Size in bytes of the largest of those titles: pieces are asked largest first.
    pub rank: u64,
}

impl Piece {
    /// The piece's first sector, its id.
    pub fn id(&self) -> u32 {
        self.spans.first().map_or(0, |s| s.0)
    }

    pub(crate) fn ranges(&self) -> impl Iterator<Item = (u32, u32)> + '_ {
        self.spans.iter().map(|&(s, n, _)| (s, s.saturating_add(n)))
    }

    // Whether one title plays both: only then may one lend the other samples (SG23), or one
    // answer cover both (KS-10).
    pub(crate) fn shares_title(&self, other: &Piece) -> bool {
        let mut a = self.titles.iter().peekable();
        let mut b = other.titles.iter().peekable();
        while let (Some(x), Some(y)) = (a.peek(), b.peek()) {
            super::step();
            match x.cmp(y) {
                std::cmp::Ordering::Equal => return true,
                std::cmp::Ordering::Less => a.next(),
                std::cmp::Ordering::Greater => b.next(),
            };
        }
        false
    }

    // Unit heads on the piece's grid, as (first head, unit count) per span. A unit that
    // would cross its span's end is not a unit of the piece (KS-7, Informative).
    pub(crate) fn grid(&self) -> Vec<(u64, u64)> {
        self.spans
            .iter()
            .map(|&(s, n, anchor)| {
                let head = unit_head(s, anchor);
                let end = s as u64 + n as u64;
                (head, end.saturating_sub(head) / UNIT)
            })
            .collect()
    }

    // A loose clip file's one piece: every aligned unit of the file (KS-1) on its own grid
    // from byte 0, title 0.
    pub(crate) fn loose_file(capacity: u32) -> Self {
        Piece {
            spans: vec![(0, capacity, 0)],
            titles: vec![0],
            rank: 0,
        }
    }
}

// The AACS structures a source supplied. Key material: never printed.
pub(crate) struct AacsEvidence {
    pub(crate) version: u8,
    pub(crate) mkb: std::sync::Arc<[u8]>,
    pub(crate) unit_key_ro: std::sync::Arc<[u8]>,
    // In memory only; `None` when no handshake read one.
    pub(crate) vid: Option<[u8; 16]>,
    // `Num_of_CPS_Unit` the title-key file declares (KS-14); `None` if unparseable.
    pub(crate) n_declared: Option<usize>,
    pub(crate) volume_label: Option<String>,
}

// The main feature: the samples a sample-independent request carries.
pub(crate) struct MainTitle {
    pub(crate) extents: Vec<Extent>,
    pub(crate) format: ContentFormat,
    // Where its clips start (`clip_starts`).
    pub(crate) starts: Vec<u64>,
}

/// What a source can tell key acquisition (design §2.6), scoped to what the rip decrypts:
/// the medium's identity and AACS structures, the pieces in scope, the main feature, the
/// container and the forensic layout. Holds key material (the title-key file, MKB, VID), so
/// its `Debug` redacts them.
pub(crate) struct KeyEvidence {
    pub(crate) scope: KeyScope,
    pub(crate) media: MediaId,
    pub(crate) aacs: Option<AacsEvidence>,
    pub(crate) pieces: Vec<Piece>,
    // No stream file was listed (no `/BDMV/STREAM` or `/HVDVD_TS`, or an empty one).
    pub(crate) no_stream_files: bool,
    // A whole-disc scope only: a File Entry of a content folder that is cut short.
    pub(crate) hidden_streams: Option<u32>,
    pub(crate) main: Option<MainTitle>,
    pub(crate) container: ContentFormat,
    pub(crate) fmts: Option<super::fmts::Layout>,
    // HD DVD: the extents of the stream files recorded in several places.
    pub(crate) hd_extents: Vec<HdExtent>,
    // Damage may hide the forensic segment table, part of it, or the clip it describes.
    pub(crate) segments_hidden: bool,
}

impl std::fmt::Debug for KeyEvidence {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("KeyEvidence")
            .field("scope", &self.scope)
            .field("media", &self.media)
            .field("aacs", &self.aacs.as_ref().map(|_| "<redacted>"))
            .field("pieces", &self.pieces.len())
            .field("container", &self.container)
            .field("fmts", &self.fmts.is_some())
            .finish()
    }
}

impl KeyEvidence {
    /// The scope this evidence was gathered for.
    pub fn scope(&self) -> &KeyScope {
        &self.scope
    }

    // The disc's forensic segments, in scope or not.
    pub(crate) fn segment_ranges(&self) -> Vec<(u32, u32)> {
        let layout = self.fmts.as_ref();
        layout
            .map(super::fmts::Layout::segment_ranges)
            .unwrap_or_default()
    }

    /// The medium's identity.
    pub fn media(&self) -> &MediaId {
        &self.media
    }

    /// The pieces in scope, sorted by first sector.
    pub fn pieces(&self) -> &[Piece] {
        &self.pieces
    }

    /// Evidence from a scanned disc over its raw `reader` (the interim adapter until the
    /// Layout stage supplies pieces). Reads the filesystem for the stream files and the
    /// forensic layout. An unreadable filesystem fails a `WholeDisc` scope and an AACS 2.1
    /// disc, whose forensic layout it holds; another title scope falls back to its title
    /// extents. A Stop, or a drive that no longer answers, ends it in every scope. A clear
    /// disc, a DVD, or `KeyScope::None`, reads nothing.
    pub(crate) fn from_disc(
        disc: &Disc,
        reader: &mut dyn SectorSource,
        scope: KeyScope,
        ctx: &Ctx,
    ) -> Result<Self> {
        ctx.halt.check()?;
        let mut ev = KeyEvidence {
            scope,
            media: disc.media_id(),
            aacs: None,
            pieces: Vec::new(),
            no_stream_files: false,
            hidden_streams: None,
            main: disc.main_title().map(|t| MainTitle {
                extents: t.extents.clone(),
                format: t.content_format,
                starts: clip_starts(&t.clips),
            }),
            container: disc.content_format,
            fmts: None,
            hd_extents: Vec::new(),
            segments_hidden: false,
        };
        // A DVD is CSS whatever AACS folder it carries: no AACS source is asked.
        let inputs = disc
            .inputs()
            .filter(|_| disc.content_format != ContentFormat::DvdPs);
        let (Some(inputs), false) = (inputs, ev.scope == KeyScope::None) else {
            return Ok(ev);
        };
        let sel: Vec<usize> = match &ev.scope {
            KeyScope::Titles(v) => {
                if let Some(&bad) = v.iter().find(|&&t| t >= disc.titles.len()) {
                    return Err(Error::DiscTitleRange {
                        index: bad,
                        count: disc.titles.len(),
                    });
                }
                v.clone()
            }
            _ => (0..disc.titles.len()).collect(),
        };
        let n_declared = disc.declared_cps_units();
        // AACS 2.1: the only discs with forensic segments.
        let forensic = disc.format == DiscFormat::Fmts
            || mkb_type(&inputs.mkb).is_some_and(|t| t.generation() == AacsVersion::V21);
        ev.aacs = Some(AacsEvidence {
            version: inputs.version,
            mkb: inputs.mkb,
            unit_key_ro: inputs.unit_key_ro,
            vid: Some(inputs.volume_id).filter(|v| *v != [0u8; 16]),
            n_declared,
            volume_label: inputs.volume_label,
        });
        // A sector of the filesystem that only hangs the drive is damage, as it is to the scan.
        let mut reads = ScanReads::new(reader).with_halt(Some(&ctx.halt));
        let read = ev.read_files(disc, &sel, forensic, &mut reads, &ctx.halt);
        reads.verdict(read)?;
        Ok(ev)
    }

    // The part of the evidence the filesystem holds: the pieces and the forensic layout.
    fn read_files(
        &mut self,
        disc: &Disc,
        sel: &[usize],
        forensic: bool,
        reader: &mut dyn SectorSource,
        halt: &crate::halt::Halt,
    ) -> Result<()> {
        let whole = self.scope == KeyScope::WholeDisc;
        // The filesystem the scan already read, re-read as the scan reads it: batched, with
        // the metadata partition prefetched, so the tree walk and every stream file's File
        // Entry cost a few commands, not one per sector.
        let mut buffered = crate::udf::BufferedSectorReader::new(reader, FS_BATCH_SECTORS);
        // An unreadable filesystem fails a whole-disc copy (it would otherwise ship ciphertext)
        // and an FMTS disc (its segments would be keyed as base content); another title rip
        // keys its title extents instead.
        let fs = match buffered_filesystem(&mut buffered, disc.capacity_sectors) {
            Ok(fs) => Some(fs),
            Err(e) if whole || forensic || fatal_read_of(&buffered, &e) => return Err(e),
            Err(e) => {
                tracing::warn!(target: "freemkv::keys", error = %e, "no filesystem: keying title extents");
                None
            }
        };
        let files = match &fs {
            Some(fs) => match crate::whole_disc::content_files_in(fs, &mut buffered) {
                Ok(f) => f,
                Err(e) if whole || fatal_read_of(&buffered, &e) => return Err(e),
                Err(e) => {
                    tracing::warn!(target: "freemkv::keys", error = %e, "no file list: keying title extents");
                    Vec::new()
                }
            },
            None => Vec::new(),
        };
        self.no_stream_files = files.is_empty();
        let whole_fs = fs.as_ref().filter(|_| whole);
        self.hidden_streams = whole_fs.and_then(crate::whole_disc::hidden_streams);
        self.pieces = pieces(disc, &files, sel, whole, Some(halt))?;
        // An HD DVD has no forensic layout.
        if self.container.aacs_per_pack() {
            self.hd_extents = HdExtent::of_split_files(&files);
        } else {
            self.fmts = match &fs {
                Some(fs) => match super::fmts::layout(fs, &mut buffered) {
                    Ok(layout) => {
                        self.segments_hidden = layout.as_ref().is_some_and(|l| l.holed);
                        if self.segments_hidden {
                            tracing::warn!(target: "freemkv::keys", code = crate::error::E_FMTS_KEY_MISSING, "a blank sector hides part of the forensic segment table: units the unit key does not open are blanked and counted");
                        }
                        layout
                    }
                    Err(e)
                        if matches!(e, Error::FmtsKeyMissing) || fatal_read_of(&buffered, &e) =>
                    {
                        return Err(e);
                    }
                    Err(e) => {
                        self.segments_hidden = true;
                        tracing::warn!(target: "freemkv::keys", error = %e, code = crate::error::E_FMTS_KEY_MISSING, "the forensic segment table or its clip cannot be read: units the unit key does not open are blanked and counted");
                        None
                    }
                },
                None => None,
            };
            if forensic
                && !self.segments_hidden
                && self.fmts.is_none()
                && let Some(fs) = &fs
            {
                let cut = fs.cut_short(fs.find_dir("/AACS").unwrap_or(&fs.root));
                if let Some(sector) = cut {
                    self.segments_hidden = true;
                    tracing::warn!(target: "freemkv::keys", sector, code = crate::error::E_FMTS_KEY_MISSING, "the damaged AACS folder may hide the forensic segment table: units the unit key does not open are blanked and counted");
                }
            }
        }
        Ok(())
    }
}

/// Sectors per batched read of the filesystem: the optical default the scan uses.
pub(super) const FS_BATCH_SECTORS: u16 = crate::disc::DEFAULT_BATCH_SECTORS_OPTICAL;

// The UDF tree, its metadata partition (every directory and File Entry) prefetched for the walk.
pub(super) fn buffered_filesystem<S: SectorSource + ?Sized>(
    reader: &mut crate::udf::BufferedSectorReader<'_, S>,
    capacity: u32,
) -> Result<crate::udf::UdfFs> {
    crate::udf::read_filesystem_buffered(reader, capacity)
}

// `v`, `[start, end)` ranges, sorted; overlapping and touching ones joined.
pub(crate) fn sorted_ranges(v: Vec<(u32, u32)>) -> Vec<(u32, u32)> {
    joined_ranges(v, true)
}

// The sectors of `extents`, as [`sorted_ranges`] gives them.
pub(crate) fn extent_ranges(extents: &[Extent]) -> Vec<(u32, u32)> {
    let range = |e: &Extent| (e.start_lba, e.start_lba.saturating_add(e.sector_count));
    sorted_ranges(extents.iter().map(range).collect())
}

// As [`sorted_ranges`]; ranges that only touch are joined when `touching`.
pub(crate) fn joined_ranges<T: Copy + Ord>(mut v: Vec<(T, T)>, touching: bool) -> Vec<(T, T)> {
    v.sort_unstable();
    v.dedup_by(|next, held| {
        let joined = next.0 < held.1 || (touching && next.0 == held.1);
        if joined {
            held.1 = held.1.max(next.1);
        }
        joined
    });
    v
}

// The pieces of `sel`: each content file the scope touches (on its own unit grid, KS-1),
// minus sectors an earlier file claimed (an SSIF re-lists m2ts sectors), then title extents
// no file covers (on the grid their title's extents give). A Stop is checked per file.
pub(crate) fn pieces(
    disc: &Disc,
    files: &[Vec<(u32, u32)>],
    sel: &[usize],
    whole: bool,
    halt: Option<&crate::halt::Halt>,
) -> Result<Vec<Piece>> {
    pieces_of(&disc.titles, files, sel, whole, halt)
}

// The feed sectors the clips start at, ascending: each has a unit grid of its own (KS-1).
pub(crate) fn clip_starts(clips: &[crate::disc::Clip]) -> Vec<u64> {
    let mut starts: Vec<u64> = clips
        .iter()
        .filter_map(|c| c.feed_span)
        .map(|s| s.0 / SECTOR_BYTES as u64)
        .collect();
    starts.sort_unstable();
    starts
}

// `extents` cut where a clip of `starts` begins: one slice per clip, one in all when none is
// known.
pub(crate) fn by_clip<'e>(extents: &'e [Extent], starts: &[u64]) -> Vec<&'e [Extent]> {
    let mut out = Vec::new();
    let (mut from, mut fed) = (0usize, 0u64);
    for (i, e) in extents.iter().enumerate() {
        if i > from && starts.binary_search(&fed).is_ok() {
            out.push(&extents[from..i]);
            from = i;
        }
        fed += u64::from(e.sector_count);
    }
    if from < extents.len() {
        out.push(&extents[from..]);
    }
    out
}

// Title links all pieces may hold in all (32 MiB). Past it a piece keeps only its largest title:
// it lends samples to fewer pieces, nothing else.
const MAX_TITLE_LINKS: usize = 1 << 22;

// `pieces` over a bare title list.
pub(crate) fn pieces_of(
    titles: &[crate::disc::DiscTitle],
    files: &[Vec<(u32, u32)>],
    sel: &[usize],
    whole: bool,
    halt: Option<&crate::halt::Halt>,
) -> Result<Vec<Piece>> {
    // A clip's units run on across its extents (KS-1): each range keeps the grid of its clip's
    // sectors so far. One that goes on inside a unit is joined.
    let mut title_ranges: Vec<(usize, u32, u32)> = Vec::new();
    let mut anchors: Vec<u64> = Vec::new();
    for &t in sel {
        // Each clip starts a grid of its own (KS-1).
        let starts = clip_starts(&titles[t].clips);
        let (mut off, mut fed) = (0u64, 0u64);
        for e in titles[t].extents.iter().filter(|e| e.sector_count > 0) {
            if starts.binary_search(&fed).is_ok() {
                off = 0;
            }
            fed += u64::from(e.sector_count);
            let (start, end) = (e.start_lba, e.start_lba.saturating_add(e.sector_count));
            let into = off % UNIT;
            off += u64::from(e.sector_count);
            match title_ranges.last_mut() {
                Some(last) if into != 0 && last.2 == start => last.2 = end,
                _ => {
                    title_ranges.push((t, start, end));
                    anchors.push(u64::from(start).saturating_sub(into));
                }
            }
        }
    }
    let index = TitleRangeIndex::new(&title_ranges);
    let touches = |ranges: &[(u32, u32)]| -> Vec<usize> { index.touching(ranges) };
    let mut claimed = Claimed::default();
    let mut out = Vec::new();
    let mut links = MAX_TITLE_LINKS;
    let mut push = |spans: Vec<UnitSpan>, out: &mut Vec<Piece>| {
        let ranges: Vec<(u32, u32)> = spans
            .iter()
            .map(|&(s, n, _)| (s, s.saturating_add(n)))
            .collect();
        let mut touched = touches(&ranges);
        let largest = touched
            .iter()
            .copied()
            .max_by_key(|&t| titles[t].size_bytes);
        let rank = largest.map_or(0, |t| titles[t].size_bytes);
        if touched.len() > links {
            if links > 0 {
                tracing::warn!(target: "freemkv::keys", "too many titles play the same files; samples are shared between fewer of them");
            }
            links = 0;
            touched = largest.into_iter().collect();
        }
        links = links.saturating_sub(touched.len());
        out.push(Piece {
            spans,
            titles: touched,
            rank,
        });
    };
    for file in files {
        if let Some(h) = halt {
            h.check()?;
        }
        let ends: Vec<(u32, u32)> = file
            .iter()
            .map(|&(s, n)| (s, s.saturating_add(n)))
            .collect();
        if !whole && touches(&ends).is_empty() {
            continue;
        }
        let mut spans = Vec::new();
        let mut off = 0u64;
        for &(lba, n) in file {
            let anchor = (lba as u64).saturating_sub(off % UNIT);
            let end = lba.saturating_add(n);
            for (s, e) in claimed.free(lba, end) {
                spans.push((s, e - s, anchor));
            }
            claimed.add(lba, end);
            off += n as u64;
        }
        if !spans.is_empty() {
            push(spans, &mut out);
        }
    }
    for (&(_, s, e), &anchor) in title_ranges.iter().zip(&anchors) {
        if let Some(h) = halt {
            h.check()?;
        }
        let left = claimed.free(s, e);
        if left.is_empty() {
            continue;
        }
        let spans = left.iter().map(|&(a, b)| (a, b - a, anchor)).collect();
        for (a, b) in left {
            claimed.add(a, b);
        }
        push(spans, &mut out);
    }
    out.sort_by_key(Piece::id);
    Ok(out)
}

// The sectors the pieces so far hold: disjoint ranges, start to end.
#[derive(Default)]
struct Claimed(BTreeMap<u32, u32>);

impl Claimed {
    // What of `start..end` no piece holds.
    fn free(&self, start: u32, end: u32) -> Vec<(u32, u32)> {
        let held = self.0.range(..end).rev().map(|(&s, &e)| (s, e));
        let mut held: Vec<(u32, u32)> = held.take_while(|&(_, e)| e > start).collect();
        held.reverse();
        subtract_ranges(&[(start, end - start)], &held)
    }

    // Hold `start..end` too, joined with the ranges it touches.
    fn add(&mut self, start: u32, end: u32) {
        if start >= end {
            return;
        }
        let (mut s, mut e) = (start, end);
        loop {
            let last = self.0.range(..=e).next_back().map(|(&a, &b)| (a, b));
            let Some((a, b)) = last.filter(|&(_, b)| b >= s) else {
                break;
            };
            self.0.remove(&a);
            (s, e) = (s.min(a), e.max(b));
        }
        self.0.insert(s, e);
    }
}

// Each selected title's extents, sorted, overlapping ones joined: whether a title touches a
// range is one binary search.
struct TitleRangeIndex {
    // (title, its ranges), ascending by title.
    titles: Vec<(usize, Vec<(u32, u32)>)>,
}

impl TitleRangeIndex {
    fn new(title_ranges: &[(usize, u32, u32)]) -> Self {
        let mut by_title: BTreeMap<usize, Vec<(u32, u32)>> = BTreeMap::new();
        for &(t, s, e) in title_ranges {
            by_title.entry(t).or_default().push((s, e));
        }
        // Ranges that only touch stay apart: an empty query between them meets neither.
        let joined = by_title
            .into_iter()
            .map(|(t, r)| (t, joined_ranges(r, false)));
        TitleRangeIndex {
            titles: joined.collect(),
        }
    }

    // Ascending titles with an extent overlapping any of `query` (half-open).
    fn touching(&self, query: &[(u32, u32)]) -> Vec<usize> {
        let meets = |r: &[(u32, u32)], &(a, b): &(u32, u32)| super::overlaps(r, a, b);
        let hit = self
            .titles
            .iter()
            .filter(|(_, r)| query.iter().any(|q| meets(r, q)));
        let mut out: Vec<usize> = hit.map(|&(t, _)| t).collect();
        out.shrink_to_fit();
        out
    }
}

/// The one source key acquisition reads ciphertext from (design KA6): the raw (never decrypted)
/// source the evidence describes. Stream files are probed one aligned unit at a time; the main
/// title's samples and the HD DVD proof windows are longer runs. Random access is required.
pub(crate) struct Sampler<'a> {
    reader: &'a mut dyn SectorSource,
    stats: ReadStats,
}

/// Read accounting for the sampler's units: how long key acquisition spent on the drive.
#[derive(Debug, Default, Clone, Copy)]
pub(crate) struct ReadStats {
    pub(crate) reads: u32,
    pub(crate) faults: u32,
    pub(crate) total: std::time::Duration,
    pub(crate) slowest: std::time::Duration,
}

impl<'a> Sampler<'a> {
    /// A sampler over the raw source `reader`.
    pub fn new(reader: &'a mut dyn SectorSource) -> Self {
        Sampler {
            reader,
            stats: ReadStats::default(),
        }
    }

    pub(crate) fn stats(&self) -> ReadStats {
        self.stats
    }

    pub(crate) fn source(&mut self) -> &mut dyn SectorSource {
        self.reader
    }

    // The aligned unit at `lba`, or `None` on a short or failed read. A Stop, a gone source
    // or a transport failure is `Err`: not a soft fault.
    pub(crate) fn unit(&mut self, lba: u32) -> Result<Option<Vec<u8>>> {
        let t0 = std::time::Instant::now();
        let r = read_unit(self.reader, lba);
        let took = t0.elapsed();
        self.stats.reads += 1;
        self.stats.total += took;
        self.stats.slowest = self.stats.slowest.max(took);
        if matches!(r, Ok(None)) {
            self.stats.faults += 1;
        }
        tracing::trace!(target: "freemkv::keys", lba, took_ms = took.as_millis() as u64, "sample unit read");
        r
    }

    // Up to `n` encrypted units spread over the main feature, none from an FMTS segment
    // (`segments`: its units carry a forensic key, not the unit key).
    pub(crate) fn main_samples(
        &mut self,
        main: Option<&MainTitle>,
        n: usize,
        segments: &[(u32, u32)],
        halt: &crate::halt::Halt,
    ) -> Result<Vec<Vec<u8>>> {
        let t0 = std::time::Instant::now();
        let out = main
            .map(|m| {
                crate::keysource::encrypted_units_until(
                    self.reader,
                    &by_clip(&m.extents, &m.starts),
                    m.format,
                    n,
                    segments,
                    Some(halt),
                    &|u: &[u8]| holds_ciphertext(u, m.format),
                )
            })
            .unwrap_or_default();
        tracing::info!(target: "freemkv::keys", phase = "main_samples", wanted = n, got = out.len(), elapsed_ms = t0.elapsed().as_millis() as u64, "main-title samples read");
        halt.check()?;
        Ok(out)
    }
}

// Fewest synced packets that show clear TS in a unit that is not whole (`whole_ts`): a short tail
// padded with zero packets is clear too, as ciphertext has no zero packet.
pub(crate) const MIN_CLEAR_SYNCS: usize = 9;

/// Whether `unit` is clear BD-TS whatever its CPI flag says (KS-2): its packets are synced, half
/// the non-zero ones at least and no fewer than [`MIN_CLEAR_SYNCS`] unless all the others are
/// zero. Ciphertext keeps only the seed's sync (KS-4).
pub(crate) fn plain_ts(unit: &[u8], format: ContentFormat) -> bool {
    format == ContentFormat::BdTs
        && unit.len() == ALIGNED_UNIT_LEN
        && crate::sector::stage::clear_ts(unit)
        && (ts_sync_count(unit) >= MIN_CLEAR_SYNCS || whole_ts(unit))
}

/// Whether `unit` needs a key: flagged encrypted (KS-5) and not clear TS under a stale flag.
pub(crate) fn holds_ciphertext(unit: &[u8], format: ContentFormat) -> bool {
    aacs_unit_encrypted(unit, format) && !plain_ts(unit, format)
}

// No part of `unit` is damaged: each packet is synced or all zero, or its sync byte lies in an
// unread, zero-filled sector (the packet across that sector's end keeps its tail). Who filled the
// hole counted it.
pub(crate) fn whole_ts(unit: &[u8]) -> bool {
    let hole = |at: usize| {
        let s = at / SECTOR_BYTES * SECTOR_BYTES;
        unit[s..(s + SECTOR_BYTES).min(unit.len())]
            .iter()
            .all(|&b| b == 0)
    };
    let packets = unit.as_chunks::<BD_SOURCE_PACKET_BYTES>().0;
    packets.iter().enumerate().all(|(i, p)| {
        p[4] == 0x47 || p.iter().all(|&b| b == 0) || hole(i * BD_SOURCE_PACKET_BYTES + 4)
    })
}

// The units sampled on `p`'s grid (KU §2.3 step 7), at most 32: (the grid's unit count, their
// LBAs), FMTS segment units skipped.
pub(crate) fn probe_lbas(p: &Piece, segments: &[(u32, u32)]) -> (u64, Vec<u32>) {
    let grid = p.grid();
    let units: u64 = grid.iter().map(|g| g.1).sum();
    let mut out = Vec::new();
    for idx in probe_units(units) {
        let mut k = idx;
        let Some(&(head, _)) = grid.iter().find(|g| {
            let hit = k < g.1;
            if !hit {
                k -= g.1;
            }
            hit
        }) else {
            continue;
        };
        let Ok(lba) = u32::try_from(head + k * UNIT) else {
            continue;
        };
        if !in_segment(segments, lba) {
            out.push(lba);
        }
    }
    (units, out)
}

pub(crate) fn read_unit(reader: &mut dyn SectorSource, lba: u32) -> Result<Option<Vec<u8>>> {
    let mut buf = vec![0u8; crate::aacs::content::ALIGNED_UNIT_LEN];
    let read = reader.read_sectors(lba, UNIT as u16, &mut buf, false);
    let whole = survivable(read, reader)? == Some(buf.len());
    Ok(whole.then_some(buf))
}

/// Whether `e`, from a read of `reader`, ends an acquisition or a scan instead of costing only
/// what was read: a [`fatal_read`], or a live drive's failed `ioctl`. That one is an `IoError`,
/// as is an image file's bad range. A file states its capacity
/// ([`SectorSource::capacity_sectors`]) and a drive has none to state, so that tells them apart.
/// A scan's reader has told a sector that hangs the drive from a dead bus before this sees it.
pub(crate) fn fatal_read_of(reader: &dyn SectorSource, e: &Error) -> bool {
    fatal_read(e) || (matches!(e, Error::IoError { .. }) && reader.capacity_sectors() == 0)
}

/// What a read of `reader` gave, `None` where it failed for its own sectors only. `Err` when it
/// ends the scan ([`fatal_read_of`]).
pub(crate) fn survivable<T>(read: Result<T>, reader: &dyn SectorSource) -> Result<Option<T>> {
    match read {
        Err(e) if fatal_read_of(reader, &e) => Err(e),
        read => Ok(read.ok()),
    }
}

/// `Err` when `e`, from a read beside the one that gave the data at `lba`, ends that read: a
/// Stop, a gone source, or a transport fault after which `lba` does not read again either or the
/// drive reports a reset: it hands that on only where an unlock or a session may be gone with it.
/// A sector that only hangs the drive is damage.
pub(crate) fn side_read_failed(inner: &mut dyn SectorSource, lba: u32, e: Error) -> Result<()> {
    if matches!(e, Error::Halted) || e.is_source_terminated() {
        return Err(e);
    }
    if fatal_read_of(inner, &e) {
        let mut sector = [0u8; crate::consts::SECTOR_BYTES];
        let probe = inner.read_sectors_fua(lba, 1, &mut sector, false, true);
        if let Err(gone) = probe
            && (fatal_read_of(inner, &gone) || crate::scsi::reports_reset(&gone))
        {
            return Err(gone);
        }
    }
    tracing::debug!(target: "freemkv::keys", lba, error_code = e.code(), "a sector beside a read is unreadable");
    Ok(())
}

// Fatal whatever was read: a Stop, a gone source, a transport failure the drive reported.
fn fatal_read(e: &Error) -> bool {
    matches!(e, Error::Halted)
        || e.is_source_terminated()
        || (e.is_scsi_transport_failure() && !matches!(e, Error::IoError { .. }))
}

pub(super) fn in_segment(segments: &[(u32, u32)], lba: u32) -> bool {
    let i = segments.partition_point(|s| s.0 <= lba);
    i > 0 && lba < segments[i - 1].1
}

#[cfg(test)]
#[path = "evidence_tests.rs"]
mod tests;
