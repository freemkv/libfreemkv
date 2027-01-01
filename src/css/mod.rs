//! CSS (Content Scramble System) — DVD disc encryption.
//!
//! CSS uses a weak 40-bit LFSR stream cipher (broken since 1999).
//!
//! The title key is recovered keylessly: [`crack_key_outcome`] recovers it
//! directly from the scrambled data (see the [`keyless`] module), needing no
//! player keys, disc-key recovery, or external key file. Sectors are then
//! decrypted with [`descramble_sector`].
//!
//! Usage:
//! ```rust,ignore
//! match css::crack_key_outcome(reader, extents, batch, None) {
//!     CrackOutcome::Cracked(state) => css::descramble_sector(&state, &mut sector),
//!     _ => { /* unencrypted, uncrackable, unreadable, or halted */ }
//! }
//! ```

pub(crate) mod disc;
pub mod keyless;
pub mod lfsr;
pub(crate) mod tables;
pub(crate) mod verify;

use crate::disc::Extent;
use crate::sector::SectorSource;
use rayon::iter::{IndexedParallelIterator, ParallelIterator};
use rayon::slice::ParallelSliceMut;

// Consecutive CSS-locked reads before the crack scan early-bails, instead of grinding the full
// 50_000-sector budget. Resets to 0 on any readable batch.
const CSS_LOCKED_BAIL: u32 = 64;

// Sector budget for one crack scan.
pub(crate) const MAX_TRIES: u32 = 50_000;

// Test-only: how many times descramble_region called the expensive re-crack.
// Pins a WORK bound (at most one per contiguous false-positive run).
#[cfg(test)]
thread_local! {
    static RECRACK_ATTEMPTS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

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

/// Recover the CSS title key with no keys, by scanning scrambled sectors and
/// running the known-plaintext attack (see the [`keyless`] module).
///
/// Scans a bounded sector budget across `extents` and returns the first sector
/// that yields a key — no player keys, no disc-key crack. Works on a live
/// drive and on disc images alike.
///
/// This convenience form runs to completion (no cancellation); callers needing a cancel token,
/// or the three-way [`CrackOutcome`], use [`crack_key_outcome`].
#[deprecated(
    since = "1.8.0",
    note = "collapses Halted/Unreadable to None, hiding a cancellation or a read \
            error as a plain crack failure; use crack_key_outcome and match on \
            CrackOutcome instead"
)]
pub fn crack_key(
    reader: &mut dyn SectorSource,
    extents: &[Extent],
    batch_sectors: u16,
) -> Option<CssState> {
    crack_key_outcome(reader, extents, batch_sectors, None).into_state()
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
#[non_exhaustive]
pub enum CrackOutcome {
    Cracked(CssState),
    Unencrypted,
    ScrambledUncracked,
    Unreadable(crate::error::Error),
    Halted,
}

impl CrackOutcome {
    /// The cracked `CssState`, if any. `None` for every other outcome. Lets the
    /// `Option`-returning wrappers stay thin.
    pub fn into_state(self) -> Option<CssState> {
        match self {
            CrackOutcome::Cracked(s) => Some(s),
            _ => None,
        }
    }

    /// True when scrambled sectors were seen but no key was recovered — the
    /// case callers must surface as a hard error instead of "unencrypted".
    pub fn is_scrambled_uncracked(&self) -> bool {
        matches!(self, CrackOutcome::ScrambledUncracked)
    }
}

/// [`crack_key`] returning the full [`CrackOutcome`] so callers can
/// distinguish "genuinely unencrypted" from "encrypted but uncrackable" — the
/// latter must become a hard error, never a silent fall-through to plaintext.
///
/// Takes an optional cooperative-cancellation token: polls `halt` once per
/// batch (the same cadence sweep/patch use) and emits a `freemkv::heartbeat`
/// beat ("css_crack") each batch so a stuck scan over bad sectors stays
/// visible in the log rather than hanging silently.
pub fn crack_key_outcome(
    reader: &mut dyn SectorSource,
    extents: &[Extent],
    batch_sectors: u16,
    halt: Option<&crate::halt::Halt>,
) -> CrackOutcome {
    crack_key_scan(reader, extents, batch_sectors, halt, MAX_TRIES).outcome
}

// `extents` from sector `lba` on: the one holding it, cut to start there, and those after it.
pub(crate) fn extents_from(extents: &[Extent], lba: u32) -> Vec<Extent> {
    let holds = |e: &Extent| {
        lba.checked_sub(e.start_lba)
            .is_some_and(|d| d < e.sector_count)
    };
    let Some(i) = extents.iter().position(holds) else {
        return Vec::new();
    };
    let mut rest = extents[i..].to_vec();
    rest[0].sector_count -= lba - rest[0].start_lba;
    rest[0].start_lba = lba;
    rest
}

// The last `max` sectors of `extents`, in file order, before sector `lba`.
pub(crate) fn extents_before(extents: &[Extent], lba: u32, max: u32) -> Vec<Extent> {
    let holds = |e: &Extent| {
        lba.checked_sub(e.start_lba)
            .is_some_and(|d| d < e.sector_count)
    };
    let Some(i) = extents.iter().position(holds) else {
        return Vec::new();
    };
    let mut out = extents[..=i].to_vec();
    out[i].sector_count = lba - out[i].start_lba;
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
    let (lost, tried, marks) = (scan.lost, scan.tried, scan.marks);
    let missed = scan.missed;
    let (key, looked) = match scan.outcome {
        CrackOutcome::Cracked(state) => (Some(state.title_key), true),
        CrackOutcome::Halted => return Err(crate::error::Error::Halted),
        CrackOutcome::Unreadable(e) if crate::keys::evidence::fatal_read_of(reader, &e) => {
            return Err(e);
        }
        _ => (None, !lost),
    };
    Ok(Search {
        key,
        looked,
        missed,
        tried,
        marks,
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

/// Whether stream id `sid` has the optional PES header with its flags byte. MS-31: "if (stream_id
/// != program_stream_map && stream_id != padding_stream && stream_id != private_stream_2 &&
/// stream_id != ECM && stream_id != EMM && …". 0xBB, the system header, is no PES packet.
pub(crate) fn has_pes_header(sid: u8) -> bool {
    matches!(sid, 0xBD..=0xFE) && !matches!(sid, 0xBE | 0xBF | 0xF0 | 0xF1 | 0xF2 | 0xF8)
}

/// Where a 13818-1 pack's first PES header flags byte sits, `Some` only when that PES is
/// scrambled: the ONE CSS pack test, disc and file alike. Leading packets with no PES header (a
/// system header, a map, padding) are walked by their length; only the first PES is judged.
pub(crate) fn scrambled_at(sector: &[u8]) -> Option<usize> {
    if sector.len() < 2048 || sector[..4] != PACK_START || sector[4] >> 6 != 0b01 {
        return None;
    }
    let mut p = 0x0E + usize::from(sector[0x0D] & 0x07);
    loop {
        let h = sector.get(p..p + 7)?;
        if h[..3] != [0, 0, 1] {
            return None;
        }
        match h[3] {
            // MS-31: only these have `'10'` and PES_scrambling_control after the length.
            sid if has_pes_header(sid) => {
                let at = p + 6;
                // CSS leaves bytes before 0x80 clear; a header past them cannot be read.
                return (at < keyless::ENCRYPTED_START
                    && h[6] >> 6 == 0b10
                    && (h[6] >> 4) & 0x03 != 0)
                    .then_some(at);
            }
            0xBB..=0xFF => p += 6 + usize::from(u16::from_be_bytes([h[4], h[5]])),
            _ => return None,
        }
    }
}

// Run `f` on `sector` with its flags byte `at` presented at 0x14, where the LFSR and the
// keyless crack read it; both bytes are put back after.
fn with_flags_at_0x14<T>(sector: &mut [u8], at: usize, f: impl FnOnce(&mut [u8]) -> T) -> T {
    if at == 0x14 {
        return f(sector);
    }
    let b14 = sector[0x14];
    sector[0x14] = sector[at];
    let out = f(sector);
    sector[at] = sector[0x14];
    sector[0x14] = b14;
    out
}

#[cfg(test)]
thread_local! {
    /// Crack scans run on this thread (test-only: the mpg:// path must scan once).
    pub(crate) static CRACK_SCANS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    /// Key searches run on this thread (test-only).
    pub(crate) static CRIB_SEARCHES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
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

// The crack scan over `extents`, at most `budget` sectors of them, judging each sector with
// [`scrambled_at`].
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

// The title key of one scrambled pack whose flags sit at `at`, when its crib cracks it.
fn crack_pack_at(sect: &[u8], at: usize) -> Option<[u8; 5]> {
    #[cfg(test)]
    CRIB_SEARCHES.with(|n| n.set(n.get() + 1));
    // A stuffed pack's flags sit past 0x14; a DVD-Video pack's never do.
    if at == 0x14 {
        keyless::crack_title_key(sect)
    } else {
        let mut copy = sect.to_vec();
        with_flags_at_0x14(&mut copy, at, |c| keyless::crack_title_key(c))
    }
}

/// The scramble state of `buf`'s 2048-byte sectors: `None` when none is a scrambled pack,
/// else the first title key any scrambled pack's crib cracks (`Some(None)`: none cracked).
pub(crate) fn crack_buffer(buf: &[u8]) -> Option<Option<[u8; 5]>> {
    let mut scrambled = false;
    for sect in buf.as_chunks::<2048>().0 {
        if let Some(at) = scrambled_at(sect) {
            scrambled = true;
            if let Some(key) = crack_pack_at(sect, at) {
                return Some(Some(key));
            }
        }
    }
    scrambled.then_some(None)
}

/// Descramble a single CSS-encrypted sector in place.
///
/// A no-op unless the sector is a scrambled MPEG-2 PS PACK ([`is_scrambled_pack`]): byte 0x14
/// alone is unreliable outside a pack. Making the guard part of the function, rather than
/// something each caller must remember, is what keeps the safe path the easy one.
pub fn descramble_sector(state: &CssState, sector: &mut [u8]) {
    let Some(at) = scrambled_at(sector) else {
        return;
    };
    with_flags_at_0x14(sector, at, |s| lfsr::descramble_sector(&state.title_key, s));
}

// How many mismatches a failed re-crack's "false positive" verdict covers before the next retry —
// bounded so a genuine key change right after a false-positive run is still picked up.
// A buffer that ends in between tries its last and first open mismatch once more.
const RECRACK_RETRY_EVERY: u32 = 16;

/// Descramble a whole CSS buffer in place, re-cracking the title key on a VOB region boundary.
/// `title_key` is a CACHE of the last crack: validated against the clear-header crib on every
/// scrambled sector and re-cracked on a miss. A crib-less sector rides the cached key.
///
/// # Errors
///
/// Never returns `Err` and always returns `Ok(0)` (CSS drops no sectors); `Result` only
/// matches the decrypt seam this is dispatched from (see [`crate::decrypt::decrypt_sectors`]).
pub fn descramble_region(buf: &mut [u8], title_key: &mut [u8; 5]) -> crate::error::Result<usize> {
    // Consecutive crib mismatches since the last re-crack attempt (0 = none
    // pending). Reset by a validated cache hit; a fresh run always attempts
    // on its first mismatch, then at most once every RECRACK_RETRY_EVERY.
    let mut mismatches_since_attempt: u32 = 0;
    let pool = crate::decrypt::pool_for(buf.len() / 2048);
    // Packs left for phase 2, each with its flags offset and the key it gets.
    let mut later: Vec<Option<(u8, [u8; 5])>> = Vec::new();
    // Those of them whose crib the cached key missed, since a key was last proven.
    let mut unproven: Vec<(usize, [u8; 10])> = Vec::new();
    // The pack test, NOT raw byte 0x14: this sees arbitrary regions (IFO/UDF/ISO 9660).
    // Measured: an IFO misread by 0x14 alone was destroyed, dropping titles 38→10.
    for i in 0..buf.len() / 2048 {
        let chunk = &mut buf[i * 2048..(i + 1) * 2048];
        let Some(at) = scrambled_at(chunk) else {
            continue;
        };
        // With a pool a crib-less pack, which never moves the key, waits; so does one met
        // while the key in force at its place is in doubt.
        let wait = pool.is_some() || !unproven.is_empty();
        let step = with_flags_at_0x14(chunk, at, |chunk| match keyless::attack_crib(chunk) {
            None if wait => Step::Waits,
            None => {
                lfsr::descramble_sector(title_key, chunk);
                Step::Done
            }
            Some(crib) => descramble_cribbed(chunk, crib, title_key, &mut mismatches_since_attempt),
        });
        if matches!(step, Step::Waits | Step::Unproven(_)) {
            later.resize(i + 1, None);
            later[i] = Some((at as u8, *title_key));
        }
        match step {
            Step::Unproven(crib) => unproven.push((i, crib)),
            Step::Proven => unproven.clear(),
            Step::Fresh => rekey(buf, &mut later, &mut unproven, title_key),
            Step::Done | Step::Waits => {}
        }
    }
    // The buffer ends with packs the cached key missed: one of them may still give the new key.
    let ends = [unproven.last(), unproven.first()].map(|u| u.map(|&(i, _)| i));
    for i in ends.into_iter().flatten().take(unproven.len().min(2)) {
        let Some(&Some((at, _))) = later.get(i) else {
            continue;
        };
        #[cfg(test)]
        RECRACK_ATTEMPTS.with(|c| c.set(c.get() + 1));
        if let Some(fresh) = crack_pack_at(&buf[i * 2048..(i + 1) * 2048], usize::from(at)) {
            *title_key = fresh;
            rekey(buf, &mut later, &mut unproven, title_key);
            break;
        }
    }
    if !unproven.is_empty() {
        tracing::debug!(target: "freemkv::css", packs = unproven.len(), "css: packs the key does not fit yield no other; descrambled with it");
    }
    // Phase 2: the waiting packs are independent, each under its recorded key.
    if !later.is_empty() {
        let run = |(i, chunk): (usize, &mut [u8])| {
            if let Some(&Some((at, key))) = later.get(i) {
                with_flags_at_0x14(chunk, usize::from(at), |s| lfsr::descramble_sector(&key, s));
            }
        };
        match pool {
            Some(pool) => pool.install(|| {
                buf.par_chunks_mut(2048)
                    .enumerate()
                    .with_min_len(32)
                    .for_each(run)
            }),
            None => buf.chunks_mut(2048).enumerate().for_each(run),
        }
    }
    Ok(0)
}

// Gives the packs left scrambled since the key was last proven the `fresh` one, from the first
// whose crib it opens. A later one whose crib it misses keeps the old key: a false crib.
fn rekey(
    buf: &[u8],
    later: &mut [Option<(u8, [u8; 5])>],
    unproven: &mut Vec<(usize, [u8; 10])>,
    fresh: &[u8; 5],
) {
    let mut from = None;
    let mut missed = Vec::new();
    for (i, crib) in unproven.drain(..) {
        let Some((at, _)) = later[i] else { continue };
        let mut copy = [0u8; 2048];
        copy.copy_from_slice(&buf[i * 2048..(i + 1) * 2048]);
        with_flags_at_0x14(&mut copy, usize::from(at), |s| {
            lfsr::descramble_sector(fresh, s)
        });
        if copy[verify::CRIB_WINDOW] == crib {
            from.get_or_insert(i);
        } else {
            missed.push(i);
        }
    }
    let Some(from) = from else { return };
    for (i, slot) in later.iter_mut().enumerate().skip(from) {
        if let Some((_, key)) = slot
            && missed.binary_search(&i).is_err()
        {
            *key = *fresh;
        }
    }
}

/// [`descramble_region`], then judged: how many packs a check shows the key did not open. They
/// are zero-filled, or with `keep` put back scrambled as they were. A pack that was plain under
/// stray scramble bits is put back too, uncounted. One no check applies to stays descrambled.
pub(crate) fn descramble_checked(
    buf: &mut [u8],
    title_key: &mut [u8; 5],
    keep: bool,
) -> crate::error::Result<u64> {
    // The packs a check applies to as read: index, flags offset, whether plain already, bytes.
    let mut judged: Vec<(usize, usize, bool, [u8; 2048])> = Vec::new();
    for (i, pack) in buf.as_chunks::<2048>().0.iter().enumerate() {
        if let Some(at) = scrambled_at(pack)
            && let Some(plain) = verify::placed(pack, at)
        {
            judged.push((i, at, plain, *pack));
        }
    }
    let held = *title_key;
    descramble_region(buf, title_key)?;
    let now = *title_key;
    let mut sealed = 0;
    for (i, at, plain, raw) in &judged {
        let pack = &mut buf.as_chunks_mut::<2048>().0[*i];
        if verify::placed(pack, *at) != Some(false) {
            continue;
        }
        if *plain {
            *pack = *raw;
        } else if !verify::plain_all_the_same(pack, raw, *at) {
            // The key may have changed further on in the buffer: the new one may open it.
            let mut again = *raw;
            if now != held {
                with_flags_at_0x14(&mut again, *at, |s| lfsr::descramble_sector(&now, s));
            }
            if now != held && verify::placed(&again, *at) == Some(true) {
                *pack = again;
            } else {
                *pack = if keep { *raw } else { [0; 2048] };
                sealed += 1;
            }
        }
    }
    Ok(sealed)
}

// What one scrambled pack told `descramble_region`.
enum Step {
    /// Descrambled; it says nothing new about the key.
    Done,
    /// The cached key opened its crib.
    Proven,
    /// Crib-less: left scrambled until the key at its place is settled.
    Waits,
    /// The cached key missed its crib (given here) between two re-cracks: left scrambled.
    Unproven([u8; 10]),
    /// Its own crack gave a new key.
    Fresh,
}

// One scrambled pack (flags at 0x14) with a crib, validated against it and re-cracked on a miss.
fn descramble_cribbed(
    chunk: &mut [u8],
    crib: [u8; 10],
    title_key: &mut [u8; 5],
    mismatches_since_attempt: &mut u32,
) -> Step {
    // Snapshot the ciphertext (chunk is exactly 2048 here) to restore it for a re-crack.
    let mut original = [0u8; 2048];
    original.copy_from_slice(chunk);
    lfsr::descramble_sector(title_key, chunk);
    if chunk[verify::CRIB_WINDOW] == crib[..] {
        *mismatches_since_attempt = 0; // validated: cached key still matches
        return Step::Proven;
    }
    *mismatches_since_attempt += 1;
    if *mismatches_since_attempt % RECRACK_RETRY_EVERY != 1 {
        // Within a suppressed run, not yet due for its periodic retry: a retry further
        // on may show the key changed here.
        chunk.copy_from_slice(&original);
        return Step::Unproven(crib);
    }
    // Due for an attempt: either the first mismatch of a run, or a
    // periodic retry into an ongoing one. Restore the ciphertext and
    // crack this sector's own key.
    chunk.copy_from_slice(&original);
    #[cfg(test)]
    RECRACK_ATTEMPTS.with(|c| c.set(c.get() + 1));
    match keyless::crack_title_key(chunk) {
        Some(fresh) => {
            *title_key = fresh;
            lfsr::descramble_sector(title_key, chunk);
            *mismatches_since_attempt = 0;
            Step::Fresh
        }
        None => {
            // Re-crack found nothing; descramble with the CACHED key
            // anyway — mismatch+failure signals a crib false positive,
            // not a stale key (`DecryptFailed` here made discs unrippable).
            lfsr::descramble_sector(title_key, chunk);
            Step::Done
        }
    }
}

/// Whether bits 4-5 of the sub-header byte 0x14 are set. NOTHING MORE.
///
/// This is deliberately NOT called `is_scrambled`: byte 0x14 is only meaningful inside an
/// MPEG-2 PS pack, and treating the flag alone as proof of scrambling corrupted a real disc.
///
/// **Callers want [`is_scrambled_pack`].** It also requires the pack start
/// code, which every genuinely scrambled VOB sector carries and no IFO sector
/// does. This stays public only because an integration test asserts the flag
/// extraction directly; it has no production callers.
#[doc(hidden)]
pub fn has_scramble_flag_bits(sector: &[u8]) -> bool {
    sector.len() >= 2048 && (sector[0x14] >> 4) & 0x03 != 0
}

/// The 4-byte MPEG-2 Program Stream pack-start code (`00 00 01 BA`) every DVD
/// video sector opens with. CSS leaves the clear header (`0x00..0x80`)
/// untouched, so this signature survives scrambling.
pub(crate) const PACK_START: [u8; 4] = [0x00, 0x00, 0x01, 0xBA];

/// Check if a sector is a CSS-scrambled pack: a 13818-1 pack whose first PES header (past any
/// pack stuffing and packets with no PES header: system header, map, padding, nav) is MPEG-2
/// and carries scramble bits. The one test the crack scan and every descramble share, disc and
/// file alike. An IFO/UDF sector, an 11172-1 pack and an MPEG-1 PES are never scrambled.
pub fn is_scrambled_pack(sector: &[u8]) -> bool {
    scrambled_at(sector).is_some()
}

/// Test fixture: the DVD-Video pack layout every real VOB sector has (13818-1 pack header, no
/// stuffing, a `stream_id` PES at 0x0E with MPEG-2 flags at 0x14), keeping its scramble bits.
#[cfg(test)]
pub(crate) fn dvd_pack_header(sector: &mut [u8], stream_id: u8) {
    sector[..4].copy_from_slice(&PACK_START);
    sector[4] = 0x44;
    sector[0x0D] = 0xF8;
    sector[0x0E..0x11].copy_from_slice(&[0, 0, 1]);
    sector[0x11] = stream_id;
    sector[0x12..0x14].copy_from_slice(&0x07ECu16.to_be_bytes());
    sector[0x14] = 0x80 | (sector[0x14] & 0x30);
}

/// Test fixture: `n` crib-less scrambled packs whose plaintext carries the structure a key can
/// be verified against, as `(wire, plain)`. Even packs are MPEG-2 video (aligned PES opening
/// with a sequence header, a picture and a slice start code past 0x80, a padding packet at
/// 0x700); odd packs are AC-3 (substream header pointing at a `0B 77` frame at 0x300). Every
/// other byte is non-zero noise from `seed`, so no stray start code or periodic run appears.
#[cfg(test)]
pub(crate) fn checkable_sectors(key: &[u8; 5], n: usize, seed: u32) -> (Vec<u8>, Vec<u8>) {
    let mut state = seed.wrapping_mul(2_654_435_761).max(1);
    let mut noise = move || loop {
        state ^= state << 13;
        state ^= state >> 17;
        state ^= state << 5;
        let b = (state >> 7) as u8;
        if b != 0 {
            return b;
        }
    };
    let (mut wire, mut plain) = (Vec::new(), Vec::new());
    for i in 0..n {
        let mut s = vec![0u8; 2048];
        s.iter_mut().for_each(|b| *b = noise());
        s[0x14] = 0;
        let video = i % 2 == 0;
        dvd_pack_header(
            &mut s,
            if video {
                0xE0
            } else {
                crate::consts::pes_stream_id::PRIVATE_STREAM_1
            },
        );
        s[0x15..0x17].fill(0); // no PTS/DTS, empty header: payload at 0x17
        if video {
            s[0x14] |= 0x04; // data_alignment_indicator
            s[0x12..0x14].copy_from_slice(&(0x700u16 - 0x14).to_be_bytes());
            s[0x17..0x1B].copy_from_slice(&[0, 0, 1, 0xB3]);
            s[0x200..0x204].copy_from_slice(&[0, 0, 1, 0x00]);
            s[0x400..0x404].copy_from_slice(&[0, 0, 1, 0x01]);
            s[0x700..0x704].copy_from_slice(&[0, 0, 1, 0xBE]);
            s[0x704..0x706].copy_from_slice(&(0x800u16 - 0x706).to_be_bytes());
            s[0x706..].fill(0xFF);
        } else {
            s[0x17..0x1B].copy_from_slice(&[0x80, 0x01, 0x02, 0xE6]); // AU at 0x1A + 0x2E6
            s[0x300..0x302].copy_from_slice(&[0x0B, 0x77]);
        }
        let mut w = s.clone();
        lfsr::scramble_sector(key, &mut w);
        assert!(scrambled_at(&w).is_some());
        assert!(
            keyless::attack_crib(&w).is_none(),
            "fixture pack {i} has a crib"
        );
        wire.extend_from_slice(&w);
        plain.extend_from_slice(&s);
    }
    (wire, plain)
}

#[cfg(test)]
#[allow(deprecated)] // this module exercises crack_key itself, deliberately
#[path = "mod_tests.rs"]
mod tests;
