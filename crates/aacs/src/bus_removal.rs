//! AACS bus-encryption removal for sectors read from a drive.
//!
//! [`BusStage::Passthrough`] leaves sectors untouched; [`BusStage::AacsHostKey`]
//! applies the host key obtained through the AACS handshake.
//!
//! A [`BusMap`] limits de-bussing to AACS stream files and, within them, to
//! aligned units whose copy-permission bits are set. A range whose place in its
//! file is unknown is always de-bussed. Without a map, the caller must supply
//! content-only sectors.

use std::collections::HashMap;
use std::sync::Arc;

use crate::SECTOR_BYTES;
use crate::content::BusCipher;

// AACS aligned unit = 3 sectors; only its first sector's bus-clear bytes carry
// the TP_extra_header copy-permission indicator.
const UNIT_SECTORS: u64 = (crate::content::ALIGNED_UNIT_LEN / SECTOR_BYTES) as u64;
const CPI_MASK: u8 = 0xC0;
// Bound on remembered per-unit decisions (cleared when full). Only heads read outside a
// buffer are remembered, which unit-aligned reads almost never need.
const CPI_CACHE_MAX: usize = 1 << 12;

#[derive(Debug, Clone, Copy)]
struct Span {
    lba: u32,
    count: u32,
    /// `None` = content of unknown unit alignment: always de-bussed.
    file: Option<u32>,
    off: u64,
}

/// Where a mapped LBA sits: its file and aligned unit, plus the first sector of
/// that unit when it lies in the same span (no extent walk needed).
struct Located {
    file: u32,
    unit: u64,
    head_in_span: Option<u32>,
}

/// A Clip AV stream file whose File Entry extents could not be read, so a
/// [`BusMap`] cannot locate its sectors and they pass through still bus-encrypted.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnmappedStreamFile {
    /// Disc path, e.g. `/BDMV/STREAM/00002.m2ts`. Past the first 1000 lost files of a disc the
    /// rest are not named: theirs is the pattern `/BDMV/STREAM/*`.
    pub path: String,
    /// Why the File Entry could not be read, as the error given to [`Self::new`] prints.
    pub cause: String,
    /// The file's ICB (File Entry) LBA in the metadata partition.
    pub icb: u32,
}

impl UnmappedStreamFile {
    /// `path` (a disc path), its File Entry `icb` and the read failure that lost it.
    pub fn new(path: String, icb: u32, cause: &dyn std::fmt::Display) -> Self {
        Self {
            path,
            cause: cause.to_string(),
            icb,
        }
    }
}

/// Whole-disc host-key de-bus map: each AACS stream file's extents in file
/// order, so an LBA resolves to its aligned unit and that unit's first sector.
#[derive(Debug, Default, Clone)]
pub struct BusMap {
    /// Sorted, disjoint LBA spans, each tagged with its file and file offset.
    spans: Vec<Span>,
    /// Per-file extents in file order; `None` start = unrecorded (a hole).
    files: Vec<Vec<(Option<u32>, u32)>>,
    /// Stream files the map could not locate (their sectors stay bus-encrypted).
    unmapped: Vec<UnmappedStreamFile>,
}

impl BusMap {
    /// Build from per-file extent lists in file order. Where files overlap
    /// (SSIF re-lists m2ts extents), the earlier span keeps the sectors.
    #[cfg(any(test, feature = "test-util"))]
    pub fn from_files(files: Vec<Vec<(u32, u32)>>) -> Self {
        let files = files
            .into_iter()
            .map(|f| f.into_iter().map(|(l, c)| (Some(l), c)).collect())
            .collect();
        Self::new(files, &[])
    }

    /// Full constructor: per-file extents (`None` start = unrecorded hole that
    /// still advances the file offset) plus `unknown` content ranges whose unit
    /// alignment is unknown; those are de-bussed wherever no file covers them.
    pub fn new(files: Vec<Vec<(Option<u32>, u32)>>, unknown: &[(u32, u32)]) -> Self {
        let mut raw = Vec::new();
        for (fi, exts) in files.iter().enumerate() {
            let mut off = 0u64;
            for &(lba, count) in exts {
                if let Some(lba) = lba.filter(|_| count > 0) {
                    raw.push(Span {
                        lba,
                        count,
                        file: Some(fi as u32),
                        off,
                    });
                }
                off += count as u64;
            }
        }
        let mut spans = disjoint(raw);
        let mut ranges = unknown.to_vec();
        ranges.sort_unstable();
        let mut gaps = Vec::new();
        // Ranges and spans both ascend, so each range takes up where the ones before it ended.
        let mut at = 0u64;
        for (lba, count) in ranges {
            at = at.max(lba as u64);
            let end = (lba as u64 + count as u64).min(1 << 32);
            let from = spans.partition_point(|s| s.lba as u64 + s.count as u64 <= at);
            for s in &spans[from..] {
                let (s0, s1) = (s.lba as u64, s.lba as u64 + s.count as u64);
                if s0 >= end {
                    break;
                }
                if s0 > at {
                    gaps.push(unknown_span(at, s0));
                }
                at = at.max(s1);
            }
            if at < end {
                gaps.push(unknown_span(at, end));
                at = end;
            }
        }
        spans.extend(gaps);
        spans = disjoint(spans);
        Self {
            spans,
            files,
            unmapped: Vec::new(),
        }
    }

    /// Record the stream files this map could not locate.
    pub fn with_unmapped(mut self, unmapped: Vec<UnmappedStreamFile>) -> Self {
        self.unmapped = unmapped;
        self
    }

    /// Stream files this map could not locate: whole-disc images must refuse them.
    pub fn unmapped(&self) -> &[UnmappedStreamFile] {
        &self.unmapped
    }

    /// Each range as its own unit-aligned file.
    #[cfg(any(test, feature = "test-util"))]
    pub fn from_ranges(ranges: &[(u32, u32)]) -> Self {
        Self::from_files(ranges.iter().map(|&r| vec![r]).collect())
    }

    /// Merged `(start_lba, sector_count)` coverage.
    #[cfg(any(test, feature = "test-util"))]
    pub fn covered_ranges(&self) -> Vec<(u32, u32)> {
        let mut merged: Vec<(u32, u32)> = Vec::new();
        for s in &self.spans {
            match merged.last_mut() {
                Some((lba, count)) if *lba as u64 + *count as u64 == s.lba as u64 => {
                    *count += s.count
                }
                _ => merged.push((s.lba, s.count)),
            }
        }
        merged
    }

    fn span_at(&self, lba: u32) -> Option<&Span> {
        let i = self.spans.partition_point(|s| s.lba <= lba);
        let s = self.spans.get(i.checked_sub(1)?)?;
        ((lba - s.lba) < s.count).then_some(s)
    }

    // Disc LBA of file-relative sector `off` in `file`; `None` in a hole.
    fn file_lba(&self, file: u32, mut off: u64) -> Option<u32> {
        for &(lba, count) in self.files.get(file as usize)? {
            if off < count as u64 {
                return u32::try_from(lba? as u64 + off).ok();
            }
            off -= count as u64;
        }
        None
    }
}

fn unknown_span(start: u64, end: u64) -> Span {
    Span {
        lba: start as u32,
        count: (end - start) as u32,
        file: None,
        off: 0,
    }
}

// Sort spans and clip overlaps so each sector belongs to the earliest span.
fn disjoint(mut raw: Vec<Span>) -> Vec<Span> {
    raw.sort_by_key(|s| (s.lba, s.file.is_none(), s.file));
    let mut spans: Vec<Span> = Vec::with_capacity(raw.len());
    let mut covered = 0u64;
    for mut s in raw {
        let end = (s.lba as u64 + s.count as u64).min(1 << 32);
        if end <= covered {
            continue;
        }
        if (s.lba as u64) < covered {
            s.off += covered - s.lba as u64;
            s.lba = covered as u32;
        }
        s.count = (end - s.lba as u64) as u32;
        covered = end;
        spans.push(s);
    }
    spans
}

impl BusMap {
    fn locate(&self, lba: u32) -> Option<Option<Located>> {
        let s = self.span_at(lba)?;
        let Some(file) = s.file else {
            return Some(None);
        };
        let off = s.off + (lba - s.lba) as u64;
        let unit = off / UNIT_SECTORS;
        let head = unit * UNIT_SECTORS;
        let head_in_span = (head >= s.off).then(|| s.lba + (head - s.off) as u32);
        Some(Some(Located {
            file,
            unit,
            head_in_span,
        }))
    }
}

/// A reader's [`BusMap`] plus its cache of per-unit copy-permission decisions.
#[derive(Debug, Clone)]
pub struct BusGate {
    map: Arc<BusMap>,
    cpi: HashMap<(u32, u64), bool>,
    /// Last decided unit, kept across reads (survives cache clears).
    last: Option<(u32, u64, bool)>,
}

impl BusGate {
    /// A gate for the content that `map` names.
    pub fn new(map: Arc<BusMap>) -> Self {
        Self {
            map,
            cpi: HashMap::new(),
            last: None,
        }
    }

    /// The content this gate knows.
    pub fn map(&self) -> &BusMap {
        &self.map
    }

    /// De-bus the whole sectors of `buf` (first at `base_lba`) that lie in
    /// mapped content AND whose aligned unit has copy-permission bits set, or is not known. A
    /// unit whose first sector is outside `buf` and uncached is decided by
    /// `head_byte0` (a raw one-sector read); unknown or unreadable = encrypted.
    pub fn debus(
        &mut self,
        buf: &mut [u8],
        read_data_key: &[u8; 16],
        base_lba: u32,
        head_byte0: &mut dyn FnMut(u32) -> Option<u8>,
    ) {
        let n = buf.len() / SECTOR_BYTES;
        let cipher = BusCipher::new(read_data_key);
        // The unit whose head could not be read, guessed for this buffer.
        let mut guess: Option<(u32, u64)> = None;
        for i in 0..n {
            let Some(lba) = base_lba.checked_add(i as u32) else {
                break;
            };
            let encrypted = match self.map.locate(lba) {
                None => continue,
                Some(None) => true,
                Some(Some(loc)) => {
                    self.unit_encrypted(&loc, buf, base_lba, n, head_byte0, &mut guess)
                }
            };
            if encrypted {
                let at = i * SECTOR_BYTES;
                cipher.decrypt_sector(&mut buf[at..at + SECTOR_BYTES]);
            }
        }
    }

    fn unit_encrypted(
        &mut self,
        loc: &Located,
        buf: &[u8],
        base_lba: u32,
        n: usize,
        head_byte0: &mut dyn FnMut(u32) -> Option<u8>,
        guess: &mut Option<(u32, u64)>,
    ) -> bool {
        let key = (loc.file, loc.unit);
        if let Some((f, u, e)) = self.last
            && (f, u) == key
        {
            return e;
        }
        if *guess == Some(key) {
            return true;
        }
        let e = match self.cpi.get(&key).copied() {
            Some(e) => e,
            None => {
                let head = loc
                    .head_in_span
                    .or_else(|| self.map.file_lba(loc.file, loc.unit * UNIT_SECTORS));
                let in_buf = head.filter(|&h| h >= base_lba && ((h - base_lba) as usize) < n);
                let byte0 = match (in_buf, head) {
                    (Some(h), _) => Some(buf[(h - base_lba) as usize * SECTOR_BYTES]),
                    (None, Some(h)) => head_byte0(h),
                    (None, None) => None,
                };
                // An unreadable head is a guess, not a measurement: it holds for this buffer
                // only, so a later read that has the head decides for real.
                // An unmapped head can never be measured, so that guess is stable.
                let e = byte0.is_none_or(|b| b & CPI_MASK != 0);
                // A head in the buffer is free to measure again, so only `last` keeps it.
                if in_buf.is_none() {
                    if byte0.is_none() && head.is_some() {
                        *guess = Some(key);
                        return e;
                    }
                    if self.cpi.len() >= CPI_CACHE_MAX {
                        self.cpi.clear();
                    }
                    self.cpi.insert(key, e);
                }
                e
            }
        };
        self.last = Some((loc.file, loc.unit, e));
        e
    }
}

/// Host-key de-bus of `buf` read at `lba`: through `gate` when mapped, else every
/// whole sector (content-only caller).
pub fn debus_read(
    gate: Option<&mut BusGate>,
    buf: &mut [u8],
    read_data_key: &[u8; 16],
    lba: u32,
    head_byte0: &mut dyn FnMut(u32) -> Option<u8>,
) {
    // KS-18 [BD] §3.7: BEF set for "the Aligned Unit with Copy_permission_indicator set to
    // 11₂" when BEE is 1₂. This gate diverges (KU §7.0.4), backlog: BEE is not read, and
    // unmapped or unknown-grid content is de-bussed by LBA range, whatever its CPI.
    match gate {
        Some(g) => g.debus(buf, read_data_key, lba, head_byte0),
        None => {
            let cipher = BusCipher::new(read_data_key);
            for sector in buf.as_chunks_mut::<SECTOR_BYTES>().0 {
                cipher.decrypt_sector(sector);
            }
        }
    }
}

/// How this drive's AACS bus encryption is removed — decided once from the
/// unlock result, never re-examined downstream.
#[derive(Clone)]
pub enum BusStage {
    /// Bus encryption was removed at the drive by a firmware/vendor unlocker
    /// (`Bus=off`), or the disc carries none (DVD / clear BD). Reads pass
    /// through untouched.
    Passthrough,
    /// AACS cert route: the host holds the Read Data Key from the AKE and
    /// de-busses each content sector in software.
    AacsHostKey([u8; 16]),
}

impl BusStage {
    /// Map an unlock/handshake result to the bus stage: a cert-route Read Data
    /// Key (`Some`) means the host must de-bus content in software
    /// ([`BusStage::AacsHostKey`]); its absence (`None`) means bus encryption was
    /// removed at the drive by a firmware/vendor unlock, or the disc never had it, or the drive kept
    /// the key, and then the sectors stay encrypted ([`BusStage::Passthrough`]). This is the SINGLE decision point that wires
    /// the handshake to the drive's de-bus.
    pub fn from_read_data_key(read_data_key: Option<[u8; 16]>) -> Self {
        match read_data_key {
            Some(rdk) => BusStage::AacsHostKey(rdk),
            None => BusStage::Passthrough,
        }
    }
}

// `BusStage` wraps a raw key; keep it out of logs.
impl std::fmt::Debug for BusStage {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            BusStage::Passthrough => write!(f, "BusStage::Passthrough"),
            BusStage::AacsHostKey(_) => write!(f, "BusStage::AacsHostKey([redacted])"),
        }
    }
}

#[cfg(test)]
#[path = "bus_removal_tests.rs"]
mod tests;
