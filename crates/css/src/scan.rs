//! Searches sectors of a disc for a title key.

use crate::error::{Error, Result};
use crate::{crack_pack_at, scrambled_at, verify};
use std::io;
use std::sync::atomic::{AtomicBool, Ordering};
use udf::{Fault, SectorRead};

// Consecutive CSS-locked reads before the crack scan early-bails, instead of grinding the full
// 50_000-sector budget. Resets to 0 on any readable batch.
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
    Cracked(CssState),
    /// Nothing among the sectors read (at most [`MAX_TRIES`]) shows scrambling. A few marked packs
    /// that read as plain or cannot be judged are stray bits. No proof: keep watching.
    Unencrypted,
    /// Scrambled, or the drive refuses to read: no key recovered.
    ScrambledUncracked,
    /// Reading is over ([`Fault::Ended`]), or more failed than was read and none was scrambled.
    Unreadable(io::Error),
    /// The caller's stop flag was set.
    Halted,
}

impl CrackOutcome {
    /// True when scrambled sectors were seen but no key was recovered — the
    /// case callers must surface as a hard error instead of "unencrypted".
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
/// reading is over or `stop` was set.
pub fn crack_rest(
    reader: &mut dyn SectorRead,
    spans: &[(u32, u32)],
    batch_sectors: u16,
    stop: Option<&AtomicBool>,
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
    /// Nothing was read, or more sectors failed to read than were read.
    pub lost: bool,
    /// A sector it tried could not be read.
    pub missed: bool,
    /// A read was refused as CSS-locked.
    pub locked: bool,
    /// Sectors tried; 0 for a scan a Stop or a dead source ended.
    pub tried: u32,
    /// The first marked packs that do not read as plain, to verify a key on.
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

    /// Whether what it saw may be damage or stray bits, no reason to refuse a disc: under
    /// [`verify::MIN_PASSES`] packs.
    pub fn few(&self) -> bool {
        self.marks.scrambled() && self.marks.sealed() < verify::MIN_PASSES as u64 && !self.locked
    }
}

// Packs a [`Scan`] keeps (128 KiB).
const SCAN_PACKS: usize = 64;

/// Recovers a title key with no keys: reads at most `budget` sectors of `spans`, each a first sector
/// and a count, and ends at the first pack whose key the known-plaintext attack gives.
/// `batch_sectors` is what the source takes in one read.
///
/// "Encrypted, but no key" must become an error, never plaintext. `stop` is polled before each read.
pub fn crack_key_scan(
    reader: &mut dyn SectorRead,
    spans: &[(u32, u32)],
    batch_sectors: u16,
    stop: Option<&AtomicBool>,
    budget: u32,
) -> Scan {
    #[cfg(any(test, feature = "test-util"))]
    crate::test_util::CRACK_SCANS.with(|n| n.set(n.get() + 1));
    // Batch the reads: a live drive at 1 sector/read is glacial. `batch_sectors`
    // MUST be sized to the source — a drive rejects a READ(10) larger than its
    // per-command max.
    let batch = (batch_sectors.max(1)) as u32;
    // Record the LBA span the key is cracked from. Half-open [min,max).
    let crack_span = spans
        .iter()
        .filter(|&&(_, count)| count > 0)
        .map(|&(start, count)| (start, start.saturating_add(count)))
        .reduce(|(amin, amax), (bmin, bmax)| (amin.min(bmin), amax.max(bmax)));
    let mut tried = 0u32;
    let mut buf = vec![0u8; batch as usize * 2048];
    // What the marked packs that yield no key are: scramble evidence with the budget
    // exhausted is a HARD failure, not "unencrypted". See `CrackOutcome::ScrambledUncracked`.
    let mut marks = verify::Marks::default();
    let mut packs = Vec::new();
    // Sense `05/6F/03` is positive proof of CSS encryption. Consecutive locked
    // reads mean the (global) bus-auth gate is shut, so the scan early-bails;
    // this resets on any readable batch, so an open-gate title never trips it.
    let mut saw_locked = false;
    let mut consecutive_locked = 0u32;
    // Sectors actually inspected: zero means no verdict (never Unencrypted).
    let mut inspected = 0u32;
    // Sectors lost to non-locked read failures: more lost than inspected is no clear verdict.
    let mut failed = 0u32;
    let mut first_err: Option<io::Error> = None;

    'outer: for &(start, count) in spans {
        let mut i = 0u32;
        while i < count && tried < budget {
            // Cooperative cancellation — poll once per batch, the same cadence
            // sweep/patch use, so a Stop / watchdog can interrupt the scan.
            if stopped(stop) {
                return Scan::ended(CrackOutcome::Halted);
            }
            // Saturating: `start` may come from a crafted IFO/UDF extent.
            let lba = start.saturating_add(i);
            let n = (count - i).min(batch);
            let want = n as usize * 2048;
            // Set from bytes actually READ on the Ok path so a short read is
            // RETRIED from where it stopped, not skipped — else those sectors
            // go unexamined on exactly the damaged media a key needs most.
            let mut advance = n;
            match reader.read_sectors(lba, &mut buf[..want], true) {
                Ok(got) => {
                    // A readable batch: the gate is open — reset the locked run.
                    consecutive_locked = 0;
                    // Inspect only what was READ: `buf` is reused across
                    // batches, so its tail may hold the PREVIOUS batch's
                    // sectors, risking a key crack for the wrong extent/VTS.
                    let usable = (got / 2048).min(n as usize);
                    // At least one, so a source returning Ok(0) cannot spin here.
                    advance = (usable as u32).max(1);
                    if usable == 0 {
                        // Nothing inspected, but the cursor still moves one
                        // sector — charge it here or `tried` stays frozen
                        // (mirrors the `Err` arm's `tried += n`).
                        tried += 1;
                    }
                    for s in 0..usable {
                        tried += 1;
                        inspected += 1;
                        let sect = &buf[s * 2048..(s + 1) * 2048];
                        // HARDENED pack-gated check: a clear stub sector with
                        // stray bits at 0x14 must NOT count as scramble evidence,
                        // or an unencrypted title is refused.
                        if let Some(at) = scrambled_at(sect) {
                            if let Some(key) = crack_pack_at(sect, at) {
                                let found = CrackOutcome::Cracked(CssState {
                                    title_key: key,
                                    crack_span,
                                });
                                return Scan {
                                    tried,
                                    marks,
                                    missed: inspected < tried,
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
                        if tried >= budget {
                            break 'outer;
                        }
                    }
                }
                Err(e) => match reader.fault(&e) {
                    // A Stop, a dead bus or a gone source: stop scanning immediately instead of
                    // grinding through thousands of sectors on an unplugged drive.
                    Fault::Ended => return Scan::ended(CrackOutcome::Unreadable(e)),
                    // A failed batch still counts toward the budget so a damaged region can't
                    // loop forever. A locked one proves encryption; a long enough run means the
                    // gate is shut.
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

    // ENCRYPTED-but-uncracked if a scrambled sector was seen or reads were CSS-locked. Nothing
    // inspected, or more unreadable than inspected, is no verdict: fail closed with the read
    // error (else as uncracked).
    let lost = tried > 0 && (inspected == 0 || failed > inspected);
    let outcome = if marks.scrambled() || saw_locked {
        CrackOutcome::ScrambledUncracked
    } else if lost {
        first_err
            .take()
            .map_or(CrackOutcome::ScrambledUncracked, CrackOutcome::Unreadable)
    } else {
        CrackOutcome::Unencrypted
    };
    Scan {
        outcome,
        lost,
        missed: inspected < tried,
        locked: saw_locked,
        tried,
        packs,
        marks,
        read_err: first_err,
    }
}

pub(crate) fn stopped(stop: Option<&AtomicBool>) -> bool {
    stop.is_some_and(|s| s.load(Ordering::Acquire))
}

#[cfg(test)]
#[path = "scan_tests.rs"]
mod tests;
