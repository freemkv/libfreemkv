//! CSS (Content Scramble System) — DVD disc encryption.
//!
//! CSS uses a weak 40-bit LFSR stream cipher (broken since 1999).
//!
//! The title key is recovered keylessly: the crack scan recovers it
//! directly from the scrambled data (see the [`keyless`] module), needing no
//! player keys, disc-key recovery, or external key file. Sectors are then
//! decrypted with [`descramble_sector`].

pub(crate) mod disc;

#[cfg(test)]
pub(crate) use ::css::test_util::{
    CRIB_SEARCHES, RECRACK_ATTEMPTS, checkable_sectors, crackable_sector, dvd_pack_header,
    false_positive_scrambled_pack,
};
pub(crate) use ::css::{
    PACK_START, crack_buffer, crack_pack_at, descramble_checked, scrambled_at, verify,
};
pub use ::css::{is_scrambled_pack, keyless, lfsr};

use crate::disc::Extent;
use crate::sector::SectorSource;

// Consecutive CSS-locked reads before the crack scan early-bails, instead of grinding the full
// 50_000-sector budget. Resets to 0 on any readable batch.
const CSS_LOCKED_BAIL: u32 = 64;

// Sector budget for one crack scan.
pub(crate) const MAX_TRIES: u32 = 50_000;

/// CSS decryption state for a DVD title.
#[derive(Clone)]
pub struct CssState {
    /// 5-byte CSS title key, from the keyless crack.
    pub title_key: [u8; 5],
    /// LBA half-open span `[start, end)` of the extents this key was cracked from, `None` when
    /// unknown. Informational: nothing here re-cracks by it. CSS title keys are per VTS, so a
    /// key from one does not open a title in another.
    pub crack_span: Option<(u32, u32)>,
}

// Redacting `Debug`: `CssState` is reachable via the public `Disc.css` field, so
// a `{:?}` on a `Disc` would otherwise print the raw CSS title key. Print only
// the (non-secret) crack span. Guarded by `css_state_debug_is_redacted`.
impl std::fmt::Debug for CssState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CssState")
            .field("title_key", &"<redacted>")
            .field("crack_span", &self.crack_span)
            .finish()
    }
}

/// Outcome of a CSS crack scan. Without a key never pass scrambled sectors on as plain: refuse
/// the content, or judge each scrambled sector when it is read.
///
/// - `Unencrypted`: nothing among the (at most 50,000) sectors read shows scrambling. A few marked
///   packs that read as plain or cannot be judged are stray bits. No proof: keep watching.
/// - `ScrambledUncracked`: scrambled or CSS-locked, no key recovered. `Cracked`: a key.
/// - `Unreadable`: the source died, or more failed than was read and none was scrambled.
/// - `Halted`: cancelled by the halt token or a read returning `Halted`.
#[derive(Debug)]
pub(crate) enum CrackOutcome {
    Cracked(CssState),
    Unencrypted,
    ScrambledUncracked,
    Unreadable(crate::error::Error),
    Halted,
}

impl CrackOutcome {
    /// True when scrambled sectors were seen but no key was recovered — the
    /// case callers must surface as a hard error instead of "unencrypted".
    pub fn is_scrambled_uncracked(&self) -> bool {
        matches!(self, CrackOutcome::ScrambledUncracked)
    }
}

// The first extent holding sector `lba`, and how far into it that is.
fn holding(extents: &[Extent], lba: u32) -> Option<(usize, u32)> {
    let into = |e: &Extent| {
        let off = lba.checked_sub(e.start_lba)?;
        (off < e.sector_count).then_some(off)
    };
    let mut offs = extents.iter().map(into).enumerate();
    offs.find_map(|(i, off)| Some((i, off?)))
}

// `extents` from sector `lba` on: the one holding it, cut to start there, and those after it.
pub(crate) fn extents_from(extents: &[Extent], lba: u32) -> Vec<Extent> {
    let Some((i, off)) = holding(extents, lba) else {
        return Vec::new();
    };
    let mut rest = extents[i..].to_vec();
    rest[0].sector_count -= off;
    rest[0].start_lba = lba;
    rest
}

// The last `max` sectors of `extents`, in file order, before sector `lba`.
pub(crate) fn extents_before(extents: &[Extent], lba: u32, max: u32) -> Vec<Extent> {
    let Some((i, off)) = holding(extents, lba) else {
        return Vec::new();
    };
    let mut out = extents[..=i].to_vec();
    out[i].sector_count = off;
    let mut left = max;
    for e in out.iter_mut().rev() {
        let keep = e.sector_count.min(left);
        e.start_lba = e.start_lba.saturating_add(e.sector_count - keep);
        e.sector_count = keep;
        left -= keep;
    }
    out.retain(|e| e.sector_count > 0);
    out
}

/// What a key scan of some extents gave.
pub(crate) struct Search {
    pub(crate) key: Option<[u8; 5]>,
    /// Enough could be read to say there is no key.
    pub(crate) looked: bool,
    /// A sector it tried could not be read.
    pub(crate) missed: bool,
    /// Sectors tried, up to and with the pack that gave the key.
    pub(crate) tried: u32,
    /// What the marked packs it met are.
    pub(crate) marks: verify::Marks,
}

// The key of packs met past a clear sample, scanned for from there on.
pub(crate) fn crack_rest(
    reader: &mut dyn SectorSource,
    extents: &[Extent],
    batch_sectors: u16,
    halt: Option<&crate::halt::Halt>,
) -> crate::error::Result<Search> {
    let scan = crack_key_scan(reader, extents, batch_sectors, halt, MAX_TRIES);
    let key = match scan.outcome {
        CrackOutcome::Cracked(state) => Some(state.title_key),
        CrackOutcome::Halted => return Err(crate::error::Error::Halted),
        CrackOutcome::Unreadable(e) if crate::keys::evidence::fatal_read_of(reader, &e) => {
            return Err(e);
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

// A DVD title's key when the caller supplied none: [`crack_title_key`] over its extents. A
// scrambled-but-uncrackable title is a hard, skippable per-title CssKeyMissing (another VTS may
// still crack).
pub(crate) fn resolve_dvd_title_key(
    reader: &mut dyn SectorSource,
    extents: &[Extent],
    keys: &mut crate::decrypt::DecryptKeys,
    batch_sectors: u16,
    format: crate::disc::ContentFormat,
    raw: bool,
    halt: Option<&crate::halt::Halt>,
) -> std::io::Result<()> {
    // `--raw` = deliberate ciphertext passthrough: never crack or descramble, and
    // never hard-fail on scrambled-uncrackable. Caller hands us `None` on
    // purpose; without this guard we'd silently DECRYPT or abort a raw mux.
    if raw {
        return Ok(());
    }
    // CSS is DVD-Video's alone: an HD DVD `.evo` or a plain program stream is never cracked.
    if matches!(keys, crate::decrypt::DecryptKeys::None)
        && format == crate::disc::ContentFormat::DvdPs
    {
        *keys = crack_title_key(reader, extents, batch_sectors, halt)?;
    }
    Ok(())
}

// The title path's crack (disc, image, loose PS file): the keys, or `None` for clear content.
// Whole-disc keying (`disc.rs`), the image scan and the forced-subtitle probe judge a
// `CrackOutcome` themselves. `halt` lets a Stop interrupt a long scan.
pub(crate) fn crack_title_key(
    reader: &mut dyn SectorSource,
    extents: &[Extent],
    batch_sectors: u16,
    halt: Option<&crate::halt::Halt>,
) -> std::io::Result<crate::decrypt::DecryptKeys> {
    let scan = crack_key_scan(reader, extents, batch_sectors, halt, MAX_TRIES);
    if scan.lost
        && !scan.locked
        && scan.outcome.is_scrambled_uncracked()
        && let Some(e) = &scan.read_err
    {
        tracing::warn!(target: "freemkv::css", error_code = e.code(), "css: no key found, but most of the sectors tried could not be read: the title is damaged, not empty");
    }
    match scan.outcome {
        CrackOutcome::Cracked(state) => Ok(crate::decrypt::DecryptKeys::Css {
            title_key: state.title_key,
        }),
        CrackOutcome::ScrambledUncracked => Err(crate::error::Error::CssKeyMissing.into()),
        CrackOutcome::Unreadable(e) => Err(e.into()),
        // A cancelled crack is a TRUNCATED scan, not a verdict.
        CrackOutcome::Halted => Err(crate::error::Error::Halted.into()),
        CrackOutcome::Unencrypted => Ok(crate::decrypt::DecryptKeys::None),
    }
}

#[cfg(test)]
thread_local! {
    /// Crack scans run on this thread (test-only: the mpg:// path must scan once).
    pub(crate) static CRACK_SCANS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// What one crack scan saw.
pub(crate) struct Scan {
    pub(crate) outcome: CrackOutcome,
    /// Nothing was read, or more sectors failed to read than were read.
    pub(crate) lost: bool,
    /// A sector it tried could not be read.
    pub(crate) missed: bool,
    /// A read was refused as CSS-locked.
    pub(crate) locked: bool,
    /// Sectors tried; 0 for a scan a Stop or a dead source ended.
    pub(crate) tried: u32,
    /// The first marked packs that do not read as plain, to verify a key on.
    pub(crate) packs: Vec<u8>,
    /// What the marked packs met are.
    pub(crate) marks: verify::Marks,
    /// The first read error, when `outcome` does not hold it.
    pub(crate) read_err: Option<crate::error::Error>,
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

    /// Under [`verify::MIN_PASSES`] packs are damage or stray bits, no reason to refuse a disc.
    pub(crate) fn few(&self) -> bool {
        self.marks.scrambled() && self.marks.sealed() < verify::MIN_PASSES as u64 && !self.locked
    }
}

// Packs a [`Scan`] keeps (128 KiB).
const SCAN_PACKS: usize = 64;

/// Recovers the CSS title key with no keys: scans at most `budget` sectors of `extents`, on a live
/// drive or an image, and ends at the first sector whose key the known-plaintext attack gives (see
/// [`keyless`]). "Encrypted but uncrackable" must become a hard error, never plaintext.
///
/// Polls `halt` once per batch and beats `freemkv::heartbeat` ("css_crack") each batch, so a scan
/// stuck over bad sectors stays visible in the log.
pub(crate) fn crack_key_scan(
    reader: &mut dyn SectorSource,
    extents: &[Extent],
    batch_sectors: u16,
    halt: Option<&crate::halt::Halt>,
    budget: u32,
) -> Scan {
    #[cfg(test)]
    CRACK_SCANS.with(|n| n.set(n.get() + 1));
    // Batch the reads: a live drive at 1 sector/read is glacial. `batch_sectors`
    // MUST be sized to the source — a drive rejects a READ(10) larger than its
    // per-command max, and `Drive::read` does not chunk an over-large batch.
    let batch = (batch_sectors.max(1)) as u32;
    // Record the LBA span the key is cracked from. Half-open [min,max).
    let crack_span = extents
        .iter()
        .filter(|e| e.sector_count > 0)
        .map(|e| (e.start_lba, e.start_lba.saturating_add(e.sector_count)))
        .reduce(|(amin, amax), (bmin, bmax)| (amin.min(bmin), amax.max(bmax)));
    let mut tried = 0u32;
    let mut buf = vec![0u8; batch as usize * 2048];
    let mut hb = crate::progress::Heartbeat::new("css_crack");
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
    let mut first_err: Option<crate::error::Error> = None;

    'outer: for (extent_idx, ext) in extents.iter().enumerate() {
        let mut i = 0u32;
        while i < ext.sector_count && tried < budget {
            // Cooperative cancellation — poll once per batch, the same cadence
            // sweep/patch use, so a Stop / watchdog can interrupt the scan.
            if halt.is_some_and(|h| h.is_cancelled()) {
                return Scan::ended(CrackOutcome::Halted);
            }
            // Saturating: `start_lba` comes from a crafted IFO/UDF extent.
            let lba = ext.start_lba.saturating_add(i);
            // Liveness beacon: a long scan over a damaged disc stays visible.
            // The heartbeat is time-throttled; only when it actually beats do
            // we emit the crack-specific context (tried/lba/extent_idx).
            if hb.tick(tried as u64, u64::from(budget)) {
                tracing::debug!(
                    target: "freemkv::heartbeat",
                    phase = "css_crack",
                    tried,
                    lba,
                    extent_idx,
                    "scanning"
                );
            }
            let n = (ext.sector_count - i).min(batch);
            let want = n as usize * 2048;
            // Set from bytes actually READ on the Ok path so a short read is
            // RETRIED from where it stopped, not skipped — else those sectors
            // go unexamined on exactly the damaged media a key needs most.
            let mut advance = n;
            match reader.read_sectors(lba, n as u16, &mut buf[..want], true) {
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
                        // or an unencrypted title falsely reports E7023.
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
                // A drive-level Stop ends the scan now — it is not a failed batch.
                Err(crate::error::Error::Halted) => return Scan::ended(CrackOutcome::Halted),
                // Dead bus / terminated source: stop scanning immediately instead of
                // grinding through thousands of sectors on an unplugged drive.
                Err(e) if crate::keys::evidence::fatal_read_of(reader, &e) => {
                    return Scan::ended(CrackOutcome::Unreadable(e));
                }
                // A failed batch still counts toward the budget so a damaged
                // region can't loop forever. A CSS-locked failure proves
                // encryption; a long enough run means the gate is shut.
                Err(e) => {
                    tried += n;
                    if e.scsi_sense().is_some_and(|s| s.is_css_locked()) {
                        saw_locked = true;
                        consecutive_locked += 1;
                        if consecutive_locked >= CSS_LOCKED_BAIL {
                            break 'outer;
                        }
                    } else {
                        consecutive_locked = 0;
                        failed += n;
                        first_err.get_or_insert(e);
                    }
                }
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

/// Descramble a single CSS-encrypted sector in place.
///
/// A no-op unless the sector is a scrambled MPEG-2 PS PACK ([`is_scrambled_pack`]): byte 0x14
/// alone is unreliable outside a pack. Making the guard part of the function, rather than
/// something each caller must remember, is what keeps the safe path the easy one.
pub fn descramble_sector(state: &CssState, sector: &mut [u8]) {
    ::css::descramble_sector(&state.title_key, sector);
}

/// Descramble a whole CSS buffer in place, re-cracking the title key on a VOB region boundary.
/// `title_key` is a CACHE of the last crack: validated against the clear-header crib on every
/// scrambled sector and re-cracked on a miss. A crib-less sector rides the cached key.
///
/// # Errors
///
/// Never returns `Err` and always returns `Ok(0)`: CSS drops no sectors.
pub fn descramble_region(buf: &mut [u8], title_key: &mut [u8; 5]) -> crate::error::Result<usize> {
    ::css::descramble_region(buf, title_key);
    Ok(0)
}

#[cfg(test)]
#[path = "mod_tests.rs"]
mod tests;
