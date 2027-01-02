//! Searches sectors of a disc for a title key.

use crate::error::{Error, Result};
use crate::{crack_pack_at, scrambled_at, verify};
use std::io;
use udf::{Fault, SectorRead};

// Consecutive reads refused as CSS-locked after which the drive's gate is taken as shut.
const CSS_LOCKED_BAIL: u32 = 64;

/// Most sectors one key search reads.
pub const MAX_TRIES: u32 = 50_000;

/// The key of a DVD title.
#[derive(Clone)]
pub struct CssState {
    /// 5-byte CSS title key, from the keyless crack.
    pub title_key: [u8; 5],
    /// The first sector of the extents this key was cracked from and the one after the last,
    /// `None` when unknown. Informational: nothing here re-cracks by it. CSS title keys are per
    /// VTS, so a key from one does not open a title in another.
    pub crack_span: Option<(u32, u32)>,
}

// Prints no key, as a caller may hold this in a type it logs.
impl std::fmt::Debug for CssState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CssState")
            .field("title_key", &"<redacted>")
            .field("crack_span", &self.crack_span)
            .finish()
    }
}

/// How a key search ended. Without a key never pass scrambled sectors on as plain: refuse the
/// content, or judge each scrambled sector when it is read.
#[derive(Debug)]
pub enum CrackOutcome {
    /// A key was found.
    Cracked(CssState),
    /// Nothing among the sectors read (at most [`MAX_TRIES`]) shows scrambling. A few marked packs
    /// that read as plain or cannot be judged are stray bits. No proof: keep watching.
    Unencrypted,
    /// No key recovered from sectors that are scrambled, that the drive refuses as CSS-locked, or
    /// that are all missing without an error, as past the end of a cut image.
    ScrambledUncracked,
    /// Reading is over ([`Fault::Ended`]), or more failed than was read and none was scrambled.
    Unreadable(io::Error),
    /// The caller's `stop` said so.
    Halted,
}

impl CrackOutcome {
    /// Whether it is [`CrackOutcome::ScrambledUncracked`]: an error, never "unencrypted".
    pub fn is_scrambled_uncracked(&self) -> bool {
        matches!(self, CrackOutcome::ScrambledUncracked)
    }
}

// The first span holding sector `lba`, and how far into it that is.
fn holding(spans: &[(u32, u32)], lba: u32) -> Option<(usize, u32)> {
    let into = |&(start, count): &(u32, u32)| {
        let off = lba.checked_sub(start)?;
        (off < count).then_some(off)
    };
    let mut offs = spans.iter().map(into).enumerate();
    offs.find_map(|(i, off)| Some((i, off?)))
}

/// `spans` from sector `lba` on: the one holding it, cut to start there, and those after it.
#[doc(hidden)]
pub fn spans_from(spans: &[(u32, u32)], lba: u32) -> Vec<(u32, u32)> {
    let Some((i, off)) = holding(spans, lba) else {
        return Vec::new();
    };
    let mut rest = spans[i..].to_vec();
    rest[0] = (lba, rest[0].1 - off);
    rest
}

// The last `max` sectors of `spans`, in file order, before sector `lba`.
pub(crate) fn spans_before(spans: &[(u32, u32)], lba: u32, max: u32) -> Vec<(u32, u32)> {
    let Some((i, off)) = holding(spans, lba) else {
        return Vec::new();
    };
    let mut out = spans[..=i].to_vec();
    out[i].1 = off;
    let mut left = max;
    for (start, count) in out.iter_mut().rev() {
        let keep = (*count).min(left);
        *start = start.saturating_add(*count - keep);
        *count = keep;
        left -= keep;
    }
    out.retain(|span| span.1 > 0);
    out
}

/// What a search for the key of some packs gave.
pub struct Search {
    /// The key, if one was met.
    pub key: Option<[u8; 5]>,
    /// Enough could be read to say there is no key.
    pub looked: bool,
    /// A sector it tried could not be read.
    pub missed: bool,
    /// Sectors tried, up to and with the pack that gave the key.
    pub tried: u32,
    /// What the marked packs it met are.
    pub marks: verify::Marks,
}

/// The key of packs met past a clear sample, searched for in `spans`, from there on. `Err` when
/// reading is over or `stop` says so.
pub fn crack_rest(
    reader: &mut dyn SectorRead,
    spans: &[(u32, u32)],
    batch_sectors: u16,
    stop: Option<&dyn Fn() -> bool>,
) -> Result<Search> {
    let scan = crack_key_scan(reader, spans, batch_sectors, stop, MAX_TRIES);
    let key = match scan.outcome {
        CrackOutcome::Cracked(state) => Some(state.title_key),
        CrackOutcome::Halted => return Err(Error::Stopped),
        CrackOutcome::Unreadable(e) if reader.fault(&e) == Fault::Ended => {
            return Err(Error::read(e));
        }
        _ => None,
    };
    Ok(Search {
        key,
        looked: key.is_some() || !scan.lost,
        missed: scan.missed,
        tried: scan.tried,
        marks: scan.marks,
    })
}

/// What one key search saw.
pub struct Scan {
    /// How it ended.
    pub outcome: CrackOutcome,
    /// Of the sectors tried, more could not be read, or are missing, than were read. Those refused
    /// as CSS-locked count only when nothing was read.
    pub lost: bool,
    /// A sector it tried could not be read.
    pub missed: bool,
    /// A read was refused as CSS-locked.
    pub locked: bool,
    /// Sectors tried; 0 for a scan a Stop or a dead source ended.
    pub tried: u32,
    /// The first marked packs that do not read as plain, to verify a key on. Empty when the scan
    /// found the key itself.
    pub packs: Vec<u8>,
    /// What the marked packs met are.
    pub marks: verify::Marks,
    /// The first read error, when `outcome` does not hold it.
    pub read_err: Option<io::Error>,
}

impl Scan {
    // A scan that ended before its budget or its extents did.
    fn ended(outcome: CrackOutcome) -> Self {
        Self {
            outcome,
            lost: false,
            missed: false,
            locked: false,
            tried: 0,
            packs: Vec::new(),
            marks: Default::default(),
            read_err: None,
        }
    }

    /// Whether what it saw may be damage or stray bits, no reason to refuse a disc: under four
    /// packs.
    pub fn few(&self) -> bool {
        self.marks.scrambled() && self.marks.sealed() < verify::MIN_PASSES as u64 && !self.locked
    }
}

// Packs a [`Scan`] keeps (128 KiB).
const SCAN_PACKS: usize = 64;

/// Where the data of a title is.
#[derive(Debug, Clone, Copy)]
pub enum TitleData<'a> {
    /// In these sectors: each a first one and a count.
    Spans(&'a [(u32, u32)]),
    /// From this sector on, which is all that a player knows. The title ends at the first sector
    /// without an MPEG start code, or where the source ends. With nothing scrambled in 2000 sectors
    /// it is taken for a clear one. A few bad sectors are passed over, one by one; a key behind
    /// them counts only if it opens what is before them, as the title may have ended in between.
    From(u32),
}

impl<'a, S: AsRef<[(u32, u32)]> + ?Sized> From<&'a S> for TitleData<'a> {
    fn from(spans: &'a S) -> Self {
        TitleData::Spans(spans.as_ref())
    }
}

// A title of unknown length with nothing scrambled in this many sectors is taken for a clear one.
const CLEAR_AFTER: u32 = 2000;

// The most of its sectors passed over at once when one cannot be read: the 16 of a damaged block.
const MAX_SKIP: u32 = 16;

/// Recovers a title key with no keys: reads at most `budget` sectors of `data`, and ends at the
/// first pack whose key the known-plaintext attack gives. `batch_sectors` is what the source takes
/// in one read.
///
/// "Encrypted, but no key" must become an error, never plaintext. `stop` is asked before each read.
pub fn crack_key_scan<'a>(
    reader: &mut dyn SectorRead,
    data: impl Into<TitleData<'a>>,
    batch_sectors: u16,
    stop: Option<&dyn Fn() -> bool>,
    budget: u32,
) -> Scan {
    #[cfg(any(test, feature = "test-util"))]
    crate::test_util::CRACK_SCANS.with(|n| n.set(n.get() + 1));
    let batch = u32::from(batch_sectors.max(1));
    let data = data.into();
    let rest = match data {
        TitleData::From(start) => [(start, u32::MAX - start)],
        TitleData::Spans(_) => [(0, 0)],
    };
    // Whether only its start is known.
    let (spans, open) = match data {
        TitleData::From(_) => (&rest[..], true),
        TitleData::Spans(spans) => (spans, false),
    };
    let crack_span = spans
        .iter()
        .filter(|&&(_, count)| count > 0 && !open)
        .map(|&(start, count)| (start, start.saturating_add(count)))
        .reduce(|(amin, amax), (bmin, bmax)| (amin.min(bmin), amax.max(bmax)));
    let mut tried = 0u32;
    let mut buf = vec![0u8; batch as usize * 2048];
    let mut marks = verify::Marks::default();
    let mut packs = Vec::new();
    // A refusal as CSS-locked proves encryption; only a run of them ends the scan.
    let mut saw_locked = false;
    let mut consecutive_locked = 0u32;
    // Sectors inspected. None of those tried: no verdict, never `Unencrypted`.
    let mut inspected = 0u32;
    // Empty reads, as past the end of a cut image: like `failed`, but they give no error.
    let mut empty = 0u32;
    // Sectors lost to non-locked read failures: more lost than inspected is no clear verdict.
    let mut failed = 0u32;
    let mut first_err: Option<io::Error> = None;
    // Of a title with only its start known: how many sectors are still read one at a time after a
    // failed batch, how many the next bad one costs, and how much of `packs` was before the first.
    let (mut single, mut skip, mut before) = (0u32, 1u32, None);

    'outer: for &(start, count) in spans {
        let mut i = 0u32;
        while i < count && tried < budget {
            if stopped(stop) {
                return Scan::ended(CrackOutcome::Halted);
            }
            // Saturating: `start` may come from a crafted IFO/UDF extent.
            let lba = start.saturating_add(i);
            let most = if single > 0 { 1 } else { batch };
            let n = (count - i).min(most).min(budget - tried);
            let want = n as usize * 2048;
            let mut advance = n;
            match reader.read_sectors(lba, &mut buf[..want], true) {
                Ok(got) => {
                    consecutive_locked = 0;
                    // A short read is gone on with from where it stopped. An empty one costs a
                    // sector, or the scan would never end.
                    let usable = (got / 2048).min(n as usize);
                    advance = (usable as u32).max(1);
                    single = single.saturating_sub(1);
                    if usable == 0 && open {
                        break 'outer;
                    }
                    if usable == 0 {
                        tried += 1;
                        empty += 1;
                    }
                    for s in 0..usable {
                        let sect = &buf[s * 2048..(s + 1) * 2048];
                        if open && sect[..3] != [0, 0, 1] {
                            break 'outer;
                        }
                        tried += 1;
                        inspected += 1;
                        if let Some(at) = scrambled_at(sect) {
                            if let Some(key) = crack_pack_at(sect, at) {
                                if let Some(before) = before
                                    && !verify::opens_most(&key, &packs[..before])
                                {
                                    return Scan {
                                        tried,
                                        missed: true,
                                        ..Scan::ended(CrackOutcome::ScrambledUncracked)
                                    };
                                }
                                let found = CrackOutcome::Cracked(CssState {
                                    title_key: key,
                                    crack_span,
                                });
                                return Scan {
                                    tried,
                                    marks,
                                    missed: inspected < tried,
                                    locked: saw_locked,
                                    read_err: first_err,
                                    ..Scan::ended(found)
                                };
                            }
                            // Stray bits: a pack that already reads as plain is no evidence.
                            let verdict = verify::raw_verdict([sect]);
                            marks.add(verdict);
                            if verdict != verify::Verdict::Pass && packs.len() < SCAN_PACKS * 2048 {
                                packs.extend_from_slice(sect);
                            }
                        }
                        if tried >= budget || (open && tried >= CLEAR_AFTER && marks.none()) {
                            break 'outer;
                        }
                    }
                }
                Err(e) => match reader.fault(&e) {
                    Fault::Ended => return Scan::ended(CrackOutcome::Unreadable(e)),
                    _ if open && single == 0 => {
                        single = batch;
                        continue;
                    }
                    Fault::Sector | Fault::NoAnswer if open && skip <= MAX_SKIP => {
                        // Twice as many each time, as a drive may take a minute to give one up.
                        (advance, skip) = (skip, skip * 2);
                        tried += advance;
                        failed += advance;
                        before.get_or_insert(packs.len());
                        first_err.get_or_insert(e);
                    }
                    // What cannot be read may be scrambled.
                    _ if open => return Scan::ended(CrackOutcome::Unreadable(e)),
                    Fault::Locked => {
                        tried += n;
                        saw_locked = true;
                        consecutive_locked += 1;
                        if consecutive_locked >= CSS_LOCKED_BAIL {
                            break 'outer;
                        }
                    }
                    _ => {
                        tried += n;
                        consecutive_locked = 0;
                        failed += n;
                        first_err.get_or_insert(e);
                    }
                },
            }
            i += advance;
        }
    }

    // Nothing inspected, or more unreadable than inspected, is no verdict: the read error, or
    // without one the same as uncracked.
    let no_verdict = match open {
        true => inspected == 0,
        false => tried > 0 && (inspected == 0 || failed > inspected),
    };
    // One sealed pack is enough where nobody judges the rest of the title when it is read.
    let sealed = marks.scrambled() || (open && marks.sealed() > 0);
    let outcome = if sealed || saw_locked {
        CrackOutcome::ScrambledUncracked
    } else if no_verdict {
        first_err
            .take()
            .map_or(CrackOutcome::ScrambledUncracked, CrackOutcome::Unreadable)
    } else {
        CrackOutcome::Unencrypted
    };
    Scan {
        outcome,
        lost: no_verdict || failed + empty > inspected,
        missed: inspected < tried,
        locked: saw_locked,
        tried,
        packs,
        marks,
        read_err: first_err,
    }
}

pub(crate) fn stopped(stop: Option<&dyn Fn() -> bool>) -> bool {
    stop.is_some_and(|stop| stop())
}

#[cfg(test)]
#[path = "scan_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "title_tests.rs"]
mod title_tests;
