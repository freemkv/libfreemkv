use super::*;
use crate::error::{Error, Result};
use crate::test_util::parts;

// The key a scan with no halt gives, if any.
fn crack_key(
    reader: &mut dyn SectorSource,
    extents: &[Extent],
    batch_sectors: u16,
) -> Option<CssState> {
    match crack_key_outcome(reader, extents, batch_sectors, None) {
        CrackOutcome::Cracked(state) => Some(state),
        _ => None,
    }
}

// How a whole crack scan ends.
fn crack_key_outcome(
    reader: &mut dyn SectorSource,
    extents: &[Extent],
    batch_sectors: u16,
    halt: Option<&crate::halt::Halt>,
) -> CrackOutcome {
    crack_key_scan(reader, extents, batch_sectors, halt, MAX_TRIES).outcome
}

// CSS has no loss term of its own: a pack whose crib is false is descrambled with the cached key,
// and neither counted nor failed.
#[test]
fn a_crib_false_positive_is_no_loss_at_the_decrypt_seam() {
    let mut sector = false_positive_scrambled_pack();
    let mut keys = crate::decrypt::DecryptKeys::Css {
        title_key: [0xAA; 5],
    };
    let lost = crate::decrypt::decrypt_sectors(&mut sector, &mut keys)
        .expect("a crib false positive must NOT fail the rip");
    assert_eq!(lost, 0);
    assert_eq!(sector[0x14] & 0x30, 0, "the seam must process the pack too");
}

/// `CssState` is reachable via the public `Disc.css` field, so a `{:?}` on a
/// `Disc` must not print the raw CSS title key. Sentinel byte 213 (0xD5);
/// `crack_span` is non-secret and none of its values are 213.
#[test]
fn css_state_debug_is_redacted() {
    let s = CssState {
        title_key: [0xD5; 5],
        crack_span: Some((10, 20)),
    };
    let dbg = format!("{s:?}");
    assert!(
        !dbg.contains("213"),
        "CssState Debug leaked the title key: {dbg}"
    );
    assert!(
        dbg.contains("redacted"),
        "CssState Debug missing marker: {dbg}"
    );
}

// ── crack_key scanning over a mock SectorSource ────────────────────────

/// Records every (lba, count) read; returns a caller-supplied flag byte at
/// 0x14 so we can drive scrambled/clear sectors, or an injected error.
struct MockSource {
    reads: std::cell::RefCell<Vec<u32>>,
    flag_byte: u8,
    fail_all: bool,
    /// Every read fails with CSS-locked sense `05/6F/03` (drive refusing
    /// scrambled reads because the bus-auth gate isn't open).
    lock_all: bool,
    /// LBA ranges whose reads fail CSS-locked (a gate that opens elsewhere).
    locked: Vec<std::ops::Range<u32>>,
    /// When set, the sector at `crackable.0` is served as a full
    /// crackable scrambled sector instead of the uniform `flag_byte`
    /// fill, so the scan can reach `CrackOutcome::Cracked`.
    crackable: Option<(u32, Vec<u8>)>,
    /// Sectors actually filled per batch — models the SHORT READ a
    /// `recovery: true` source may return. `Some(0)` must not spin
    /// the scan.
    short_read: Option<usize>,
    /// PES `stream_id` at offset 0x11 of each uniform-fill sector; `0xBF` models an HD-DVD
    /// `.evo` RDI nav pack (pack-start + 0x14 bits, no CSS).
    stream_id: u8,
}

impl MockSource {
    fn new(flag_byte: u8) -> Self {
        Self {
            reads: std::cell::RefCell::new(Vec::new()),
            flag_byte,
            fail_all: false,
            lock_all: false,
            locked: Vec::new(),
            crackable: None,
            short_read: None,
            stream_id: 0xE0,
        }
    }
}

impl SectorSource for MockSource {
    fn read_sectors(
        &mut self,
        lba: u32,
        count: u16,
        buf: &mut [u8],
        _recovery: bool,
    ) -> Result<usize> {
        self.reads.borrow_mut().push(lba);
        if self.lock_all || self.locked.iter().any(|r| r.contains(&lba)) {
            return Err(Error::DiscRead {
                sector: lba as u64,
                status: Some(2),
                sense: Some(crate::scsi::ScsiSense {
                    sense_key: 0x05,
                    asc: 0x6F,
                    ascq: 0x03,
                }),
            });
        }
        if self.fail_all {
            return Err(Error::DecryptFailed);
        }
        // A short read fills, and reports, fewer sectors than asked.
        let filled = match self.short_read {
            Some(k) => (k as u16).min(count),
            None => count,
        };
        let n = filled as usize * 2048;
        let end = n.min(buf.len());
        for b in buf[..end].iter_mut() {
            *b = 0;
        }
        // Fill each sector in the batch with the uniform flag byte, EXCEPT a
        // designated crackable LBA which gets the full synthetic sector.
        for s in 0..filled as u32 {
            let sect_lba = lba + s;
            let base = s as usize * 2048;
            if base + 2048 > end {
                break;
            }
            match &self.crackable {
                Some((clba, sector)) if *clba == sect_lba => {
                    buf[base..base + 2048].copy_from_slice(sector);
                }
                _ => {
                    // A DVD-Video pack; `stream_id` defaults to video (scramblable)
                    // vs. an RDI nav pack's 0xBF, which CSS never scrambles.
                    buf[base + 0x14] = self.flag_byte;
                    dvd_pack_header(&mut buf[base..base + 2048], self.stream_id);
                }
            }
        }
        Ok(n)
    }
}

// ── Short reads: the branch nothing exercised ──────────
// `recovery = true` means a `SectorSource` may return Ok with fewer bytes
// than asked; no source here did, so `usable`/`advance`/`.max(1)` were dead.

/// A short batch is RE-READ from where it stopped, not skipped. Skipping
/// would quietly shrink the crack's coverage on exactly the damaged media
/// where a key is hardest to find.
#[test]
fn a_short_read_resumes_from_where_it_stopped() {
    let mut src = MockSource::new(0x00);
    src.short_read = Some(1);
    let ext = [parts::extent(100, 4)];
    let _ = crack_key_outcome(&mut src, &ext, 4, None);
    let reads = src.reads.borrow().clone();
    assert_eq!(
        reads,
        vec![100, 101, 102, 103],
        "a source that filled one sector per batch must be asked for the \
             next one, not advanced a whole batch past it"
    );
}

/// A source that reads NOTHING must terminate. Without `.max(1)` the
/// cursor never moves and the budget cannot end the loop — the scan
/// would spin forever on hostile input.
#[test]
fn a_source_that_returns_zero_sectors_terminates() {
    let mut src = MockSource::new(0x00);
    src.short_read = Some(0);
    let ext = [parts::extent(0, 8)];
    let outcome = crack_key_outcome(&mut src, &ext, 4, None);
    assert!(
        outcome.is_scrambled_uncracked(),
        "nothing was read → no verdict, fail closed (never Unencrypted)"
    );
    assert!(
        src.reads.borrow().len() <= 8,
        "the cursor must advance even on an empty read; got {} reads over \
             an 8-sector extent",
        src.reads.borrow().len()
    );
}

// The 50_000-sector budget must hold even when a source always returns Ok(0): `tried` is
// charged in the `usable == 0` arm so a short-answering source can't turn off the
// anti-grind bound.
#[test]
fn a_source_that_returns_zero_sectors_still_obeys_the_scan_budget() {
    const MAX_TRIES: usize = 50_000;
    let mut src = MockSource::new(0x00);
    src.short_read = Some(0);
    // Deliberately LARGER than the budget: if the budget is what stops the
    // scan, the extent's own length is never reached.
    let ext = [parts::extent(0, 60_000)];
    let _ = crack_key_outcome(&mut src, &ext, 4, None);
    let reads = src.reads.borrow().len();
    assert!(
        reads <= MAX_TRIES,
        "an Ok(0)-returning source must be stopped by the {MAX_TRIES}-sector \
             budget, not by the disc-declared extent length; got {reads} reads"
    );
}

// crack_key caps total scanned sectors at 50_000 even over a far larger
// extent, counting every scanned (clear or not) sector toward the budget.
#[test]
fn crack_key_caps_total_tries_at_50000() {
    let mut src = MockSource::new(0x00); // clear sectors, never a hit
    let extents = [parts::extent(0, 200_000)];
    let res = crack_key(&mut src, &extents, 1);
    assert!(res.is_none(), "clear sectors yield no key");
    assert_eq!(
        src.reads.borrow().len(),
        50_000,
        "scan must stop at the 50_000-sector budget"
    );
}

// ── CrackOutcome: scrambled-but-uncracked vs genuinely unencrypted (Fix 6) ─

/// A scan over CLEAR sectors (scramble flag never set) returns
/// `Unencrypted` — the content is genuinely plaintext, so proceeding
/// without a key is correct.
#[test]
fn crack_outcome_clear_sectors_is_unencrypted() {
    let mut src = MockSource::new(0x00); // never scrambled
    let extents = [parts::extent(0, 100)];
    let outcome = crack_key_outcome(&mut src, &extents, 1, None);
    assert!(
        matches!(outcome, CrackOutcome::Unencrypted),
        "no scrambled sector seen → Unencrypted, got {outcome:?}"
    );
    // The Option wrapper collapses Unencrypted → None.
    assert!(crack_key(&mut MockSource::new(0x00), &extents, 1).is_none());
}

// Fix 6 regression: a scan that SEES scrambled sectors but recovers no
// key must return ScrambledUncracked (a hard failure), not Unencrypted
// — the old code muxed scrambled MPEG as plaintext garbage.
#[test]
fn crack_outcome_scrambled_uncracked_is_hard_failure() {
    let mut src = MockSource::new(0x30); // scrambled flag set, no crackable crib
    let extents = [parts::extent(0, 100)];
    let outcome = crack_key_outcome(&mut src, &extents, 1, None);
    assert!(
        outcome.is_scrambled_uncracked(),
        "scrambled sectors seen but no key → ScrambledUncracked, got {outcome:?}"
    );
    // The legacy Option wrapper still collapses this to None (the callers
    // that need the distinction now use crack_key_outcome instead).
    assert!(crack_key(&mut MockSource::new(0x30), &extents, 1).is_none());
}

// Every read FAILS: nothing was inspected, so there is no verdict. Must fail
// closed, never Unencrypted (that muxes scrambled VOBs as clear).
#[test]
fn crack_outcome_all_reads_fail_is_not_unencrypted() {
    let mut src = MockSource::new(0x30);
    src.fail_all = true; // no sector is ever inspected
    let extents = [parts::extent(0, 10)];
    let outcome = crack_key_outcome(&mut src, &extents, 1, None);
    assert!(
        matches!(&outcome, CrackOutcome::Unreadable(e) if e.code() == Error::DecryptFailed.code()),
        "nothing inspected → fail closed with the first read error, got {outcome:?}"
    );
}

// Fix C: on the INITIAL scan, a drive that refuses every read with
// CSS-locked sense is encrypted-but-locked → ScrambledUncracked, NOT
// Unencrypted (the rc4.3 bug: wrongly declared unencrypted → garbage).
#[test]
fn crack_outcome_css_locked_initial_is_scrambled_uncracked() {
    let mut src = MockSource::new(0x30);
    src.lock_all = true; // every read → 05/6F/03
    let extents = [parts::extent(0, 100)];
    let outcome = crack_key_outcome(&mut src, &extents, 1, None);
    assert!(
        outcome.is_scrambled_uncracked(),
        "every read 6F/03 on the initial scan → ScrambledUncracked, got {outcome:?}"
    );
}

// crack_key (the Option wrapper) collapses ScrambledUncracked and Unencrypted alike to
// None; callers needing to tell them apart must use crack_key_outcome.
#[test]
fn crack_key_all_locked_collapses_to_none() {
    let mut src = MockSource::new(0x30);
    src.lock_all = true;
    let extents = [parts::extent(0, 100)];
    assert!(crack_key(&mut src, &extents, 1).is_none());
}

/// Fix F: a fully CSS-locked scan early-bails near `CSS_LOCKED_BAIL`
/// consecutive locked reads instead of grinding the whole 50_000-sector
/// budget (the rc5 "stuck Scanning…" hang on a wedged bridge).
#[test]
fn crack_css_locked_scan_early_bails() {
    let mut src = MockSource::new(0x30);
    src.lock_all = true;
    let extents = [parts::extent(0, 10_000)];
    let _ = crack_key_outcome(&mut src, &extents, 1, None);
    let n = src.reads.borrow().len();
    assert_eq!(
        n, CSS_LOCKED_BAIL as usize,
        "locked scan bails at exactly {CSS_LOCKED_BAIL} reads, not 10000; read {n}"
    );
}

// A locked run shorter than the bail, then an open gate, must reach the sector.
#[test]
fn a_short_locked_run_before_an_open_gate_still_cracks() {
    let key = [0x42, 0x13, 0x37, 0xBE, 0xEF];
    let last = CSS_LOCKED_BAIL - 1;
    let mut src = MockSource::new(0x00);
    src.locked.push(0..last);
    src.crackable = Some((last, crackable_sector(&key, &[1, 2, 3, 4, 5], 8)));
    let extents = [parts::extent(0, 10_000)];
    let outcome = crack_key_outcome(&mut src, &extents, 1, None);
    assert!(
        matches!(outcome, CrackOutcome::Cracked(_)),
        "got {outcome:?}"
    );
}

// A readable batch resets the locked run: two sub-bail runs split by one open read never bail.
#[test]
fn a_readable_batch_resets_the_locked_run() {
    let key = [0x42, 0x13, 0x37, 0xBE, 0xEF];
    let run = CSS_LOCKED_BAIL - 1;
    let mut src = MockSource::new(0x00);
    src.locked = vec![0..run, run + 1..2 * run + 1];
    src.crackable = Some((2 * run + 1, crackable_sector(&key, &[1, 2, 3, 4, 5], 8)));
    let extents = [parts::extent(0, 10_000)];
    let outcome = crack_key_outcome(&mut src, &extents, 1, None);
    assert!(
        matches!(outcome, CrackOutcome::Cracked(_)),
        "got {outcome:?}"
    );
}

// The budget spans ALL extents, not per-extent: two extents summing past
// the cap must still stop at 50_000 total reads.
#[test]
fn crack_key_budget_is_shared_across_extents() {
    let mut src = MockSource::new(0x00);
    let extents = [parts::extent(0, 40_000), parts::extent(100_000, 40_000)];
    let res = crack_key(&mut src, &extents, 1);
    assert!(res.is_none());
    assert_eq!(
        src.reads.borrow().len(),
        50_000,
        "the 50_000 budget is shared across all extents"
    );
}

// crack_key scans sequentially from each extent's start_lba: reads must
// begin at start_lba, start_lba+1, ...
#[test]
fn crack_key_scans_from_extent_start_lba() {
    let mut src = MockSource::new(0x00);
    let extents = [parts::extent(5_000, 4)];
    let _ = crack_key(&mut src, &extents, 1);
    let reads = src.reads.borrow();
    assert_eq!(
        &reads[..],
        &[5_000, 5_001, 5_002, 5_003],
        "sequential scan from start_lba"
    );
}

// A read error on a sector does NOT abort the scan: crack_key keeps
// scanning subsequent sectors, and every sector in a small failing
// extent is attempted.
#[test]
fn crack_key_continues_past_read_errors() {
    let mut src = MockSource::new(0x30);
    src.fail_all = true;
    let extents = [parts::extent(0, 10)];
    let res = crack_key(&mut src, &extents, 1);
    assert!(res.is_none());
    assert_eq!(
        src.reads.borrow().len(),
        10,
        "read errors must not abort the scan"
    );
}

// Empty extents (no sectors) -> crack_key reads nothing and returns None;
// a zero-sector extent must not read its start_lba.
#[test]
fn crack_key_empty_extent_reads_nothing() {
    let mut src = MockSource::new(0x30);
    let extents = [parts::extent(42, 0)];
    let res = crack_key(&mut src, &extents, 1);
    assert!(res.is_none());
    assert_eq!(
        src.reads.borrow().len(),
        0,
        "zero-sector extent reads nothing"
    );
}

// No extents at all -> immediate None, zero reads.
#[test]
fn crack_key_no_extents_is_none() {
    let mut src = MockSource::new(0x30);
    let res = crack_key(&mut src, &[], 1);
    assert!(res.is_none());
    assert_eq!(src.reads.borrow().len(), 0);
}

// ── Scan-level Cracked branch + per-VTS re-crack success (audit §2 / §5 #8) ─

// SCAN-LEVEL CRACKED: exercises the Cracked branch and crack_span recording end-to-end,
// previously untested.
#[test]
fn crack_outcome_reaches_cracked_with_span() {
    let title_key = [0x42, 0x13, 0x37, 0xBE, 0xEF];
    let seed = [0x11, 0x22, 0x33, 0x44, 0x55];
    let crackable = crackable_sector(&title_key, &seed, 8);
    // The crackable sector sits a few sectors into the extent.
    let mut src = MockSource::new(0x00); // surrounding sectors: clear
    src.crackable = Some((1003, crackable.clone()));
    let extents = [parts::extent(1000, 50)];
    let outcome = crack_key_outcome(&mut src, &extents, 4, None);
    let state = match outcome {
        CrackOutcome::Cracked(s) => s,
        other => panic!("expected Cracked, got {other:?}"),
    };
    // The recovered key descrambles the crackable sector body.
    let mut test = crackable.clone();
    descramble_sector(&state, &mut test);
    let mut plain = crackable;
    lfsr::descramble_sector(&title_key, &mut plain);
    assert_eq!(
        &test[0x80..],
        &plain[0x80..],
        "recovered key must round-trip the scrambled sector body"
    );
    // crack_span = half-open [start, start+count) of the scanned extent.
    assert_eq!(
        state.crack_span,
        Some((1000, 1050)),
        "crack_span must record the extent LBA span for per-VTS routing"
    );
}

// `is_scrambled_uncracked` must be FALSE for Cracked/Unencrypted too, not just TRUE for
// ScrambledUncracked, else clear/cracked discs alike get routed to a hard error.
#[test]
fn is_scrambled_uncracked_is_true_for_that_case_and_false_for_the_other_two() {
    let extents = [parts::extent(1000, 50)];

    // Cracked: a real crackable sector in an otherwise clear scan.
    let title_key = [0x42, 0x13, 0x37, 0xBE, 0xEF];
    let seed = [0x11, 0x22, 0x33, 0x44, 0x55];
    let mut cracked_src = MockSource::new(0x00);
    cracked_src.crackable = Some((1003, crackable_sector(&title_key, &seed, 8)));
    let cracked = crack_key_outcome(&mut cracked_src, &extents, 4, None);
    assert!(
        matches!(cracked, CrackOutcome::Cracked(_)),
        "fixture malformed — expected a real crack, got {cracked:?}"
    );
    assert!(
        !cracked.is_scrambled_uncracked(),
        "a disc whose key WAS recovered is not scrambled-uncracked; saying \
             so aborts a rip that had its key in hand"
    );

    // Unencrypted: scramble flag never set across the scan.
    let mut clear_src = MockSource::new(0x00);
    let clear = crack_key_outcome(&mut clear_src, &extents, 4, None);
    assert!(
        matches!(clear, CrackOutcome::Unencrypted),
        "fixture malformed — expected Unencrypted, got {clear:?}"
    );
    assert!(
        !clear.is_scrambled_uncracked(),
        "a genuinely plaintext disc is not scrambled-uncracked; saying so \
             turns every unencrypted DVD into a hard CSS key error"
    );

    // ScrambledUncracked: scrambled sectors seen, no crackable crib.
    let mut locked_src = MockSource::new(0x30);
    let locked = crack_key_outcome(&mut locked_src, &extents, 4, None);
    assert!(
        matches!(locked, CrackOutcome::ScrambledUncracked),
        "fixture malformed — expected ScrambledUncracked, got {locked:?}"
    );
    assert!(
        locked.is_scrambled_uncracked(),
        "scrambled sectors seen and no key recovered IS the hard-failure case"
    );
}

// `resolve_dvd_title_key` is the SINGLE shared per-title CSS step both
// read paths call. Crack path: a None-keyed MPEG-PS title with a
// crackable sector installs a Css key that round-trips it.
#[test]
fn resolve_dvd_title_key_cracks_none_mpegps() {
    let title_key = [0x42, 0x13, 0x37, 0xBE, 0xEF];
    let seed = [0x11, 0x22, 0x33, 0x44, 0x55];
    let crackable = crackable_sector(&title_key, &seed, 8);
    let mut src = MockSource::new(0x00);
    src.crackable = Some((1003, crackable));
    let extents = [parts::extent(1000, 50)];
    let mut keys = crate::decrypt::DecryptKeys::None;
    resolve_dvd_title_key(
        &mut src,
        &extents,
        &mut keys,
        4,
        crate::disc::ContentFormat::DvdPs,
        false,
        None,
    )
    .expect("crackable title resolves");
    match keys {
        crate::decrypt::DecryptKeys::Css { title_key: got } => {
            assert_eq!(got, title_key, "installed key must be the cracked key")
        }
        _ => panic!("expected Css key"),
    }
}

/// Hard-fail path: a scrambled-but-uncrackable `None`-keyed MPEG-PS title must
/// return `CssKeyMissing`, never leave `keys` as `None` (which would mux
/// scrambled bytes as plaintext — the 328k-decode-error corruption).
#[test]
fn resolve_dvd_title_key_scrambled_uncrackable_hard_fails() {
    let mut src = MockSource::new(0x00);
    src.lock_all = true; // every read CSS-locked → ScrambledUncracked
    let extents = [parts::extent(0, 4)];
    let mut keys = crate::decrypt::DecryptKeys::None;
    let err = resolve_dvd_title_key(
        &mut src,
        &extents,
        &mut keys,
        4,
        crate::disc::ContentFormat::DvdPs,
        false,
        None,
    )
    .expect_err("scrambled-uncrackable must hard-fail");
    // The Error::CssKeyMissing flattens into io::Error carrying its E-code
    // (7023) in the message — assert that specific code survived.
    assert!(
        err.to_string()
            .contains(&format!("E{}", crate::error::E_CSS_KEY_MISSING)),
        "must surface CssKeyMissing (E{}), got: {err}",
        crate::error::E_CSS_KEY_MISSING
    );
    assert!(
        matches!(keys, crate::decrypt::DecryptKeys::None),
        "keys must stay None on hard-fail (never a scrambled-passthrough key)"
    );
}

// The decrypted-HD-DVD regression end to end: its 0xBF RDI nav packs must not flip
// `saw_scrambled` (no CSS exists on HD-DVD), else the scan hard-fails a good disc with
// CssKeyMissing (E7023).
#[test]
fn resolve_dvd_title_key_decrypted_hddvd_rdi_packs_scan_clean_no_e7023() {
    let mut src = MockSource::new(0x30); // 0x14 bits set…
    src.stream_id = crate::consts::pes_stream_id::PRIVATE_STREAM_2; // …but a 0xBF nav pack
    let extents = [parts::extent(0, 64)];
    let mut keys = crate::decrypt::DecryptKeys::None;
    resolve_dvd_title_key(
        &mut src,
        &extents,
        &mut keys,
        8,
        crate::disc::ContentFormat::MpegPs,
        false,
        None,
    )
    .expect("a decrypted HD-DVD's RDI nav packs are not CSS — the scan must not hard-fail");
    assert!(
        matches!(keys, crate::decrypt::DecryptKeys::None),
        "no CSS key exists on an HD-DVD; keys must stay None and the title mux clean"
    );
    assert!(
        src.reads.borrow().is_empty(),
        "an HD DVD title never enters the crack"
    );
}

// The same 0xBF packs on a DVD title (where the crack does run) still are not CSS.
#[test]
fn resolve_dvd_title_key_dvd_nav_packs_scan_clean() {
    let mut src = MockSource::new(0x30);
    src.stream_id = crate::consts::pes_stream_id::PRIVATE_STREAM_2;
    let extents = [parts::extent(0, 64)];
    let mut keys = crate::decrypt::DecryptKeys::None;
    resolve_dvd_title_key(
        &mut src,
        &extents,
        &mut keys,
        8,
        crate::disc::ContentFormat::DvdPs,
        false,
        None,
    )
    .expect("nav packs are never scrambled");
    assert!(matches!(keys, crate::decrypt::DecryptKeys::None));
    assert!(!src.reads.borrow().is_empty(), "a DVD title is scanned");
}

/// `raw` is deliberate ciphertext passthrough: even a scrambled-uncrackable
/// title must return `Ok` and leave `keys` untouched (`None`) — no crack, no
/// hard-fail. This is the `--raw` guarantee.
#[test]
fn resolve_dvd_title_key_raw_skips_crack_and_never_fails() {
    let mut src = MockSource::new(0x00);
    src.lock_all = true;
    let extents = [parts::extent(0, 4)];
    let mut keys = crate::decrypt::DecryptKeys::None;
    resolve_dvd_title_key(
        &mut src,
        &extents,
        &mut keys,
        4,
        crate::disc::ContentFormat::DvdPs,
        true, // raw
        None,
    )
    .expect("raw must never hard-fail");
    assert!(
        matches!(keys, crate::decrypt::DecryptKeys::None),
        "raw must leave keys None (no descramble)"
    );
    assert!(
        src.reads.borrow().is_empty(),
        "raw must not read any sector for a crack"
    );
}

/// AACS gate: an MPEG-PS title carrying `Aacs` keys (HD-DVD `.evo`) must be
/// left untouched — resolve only fires on `None` keys, never overwriting a
/// real key set or cracking AACS ciphertext as CSS.
#[test]
fn resolve_dvd_title_key_leaves_aacs_untouched() {
    let mut src = MockSource::new(0x00);
    src.lock_all = true; // would hard-fail IF it ran the crack
    let extents = [parts::extent(0, 4)];
    let aacs = crate::decrypt::DecryptKeys::Aacs {
        unit_keys: vec![(0, [0u8; 16])],
        format: crate::disc::ContentFormat::MpegPs,
    };
    let css = crate::decrypt::DecryptKeys::Css { title_key: [7; 5] };
    // DvdPs, so only the held keys keep the crack from running.
    for mut keys in [aacs, css] {
        let held = std::mem::discriminant(&keys);
        resolve_dvd_title_key(
            &mut src,
            &extents,
            &mut keys,
            4,
            crate::disc::ContentFormat::DvdPs,
            false,
            None,
        )
        .expect("held keys must be left untouched, not cracked");
        assert_eq!(std::mem::discriminant(&keys), held, "keys must survive");
        if let crate::decrypt::DecryptKeys::Css { title_key } = keys {
            assert_eq!(title_key, [7; 5]);
        }
    }
    assert!(
        src.reads.borrow().is_empty(),
        "held keys must not trigger a crack"
    );
}

/// Clear DVD: a `None`-keyed MPEG-PS title with no scrambled sector stays
/// `None` (a mux no-op) and returns `Ok` — genuinely-unencrypted DVDs pass.
#[test]
fn resolve_dvd_title_key_clear_dvd_stays_none() {
    let mut src = MockSource::new(0x00); // all-clear sectors
    let extents = [parts::extent(0, 4)];
    let mut keys = crate::decrypt::DecryptKeys::None;
    resolve_dvd_title_key(
        &mut src,
        &extents,
        &mut keys,
        4,
        crate::disc::ContentFormat::DvdPs,
        false,
        None,
    )
    .expect("clear DVD passes");
    assert!(
        matches!(keys, crate::decrypt::DecryptKeys::None),
        "a clear DVD must keep None keys"
    );
}

// A cancelled crack (user Stop mid-scan) must surface as Halted, not be
// misread from the truncated scan as Unencrypted or ScrambledUncracked.
#[test]
fn resolve_dvd_title_key_halt_surfaces_as_halted_not_a_verdict() {
    let mut src = MockSource::new(0x00);
    src.lock_all = true; // without the halt guard this would be ScrambledUncracked
    let extents = [parts::extent(0, 4)];
    let halt = crate::halt::Halt::new();
    halt.cancel(); // Stop already pressed
    let mut keys = crate::decrypt::DecryptKeys::None;
    let err = resolve_dvd_title_key(
        &mut src,
        &extents,
        &mut keys,
        4,
        crate::disc::ContentFormat::DvdPs,
        false,
        Some(&halt),
    )
    .expect_err("a cancelled crack must return an error");
    assert!(
        err.to_string()
            .contains(&format!("E{}", crate::error::E_HALTED)),
        "cancelled crack must surface Halted (E{}), got: {err}",
        crate::error::E_HALTED
    );
}

// CSS_ERROR WIRING: an all-locked synthetic ISO across MULTIPLE extents must produce
// ScrambledUncracked, the signal disc/mod.rs converts into css_error = CssKeyMissing.
#[test]
fn all_locked_synthetic_iso_yields_css_key_missing_signal() {
    let mut src = MockSource::new(0x30);
    src.lock_all = true; // every read → 05/6F/03 across the whole "ISO"
    let extents = [parts::extent(0, 30), parts::extent(5_000, 30)];
    let outcome = crack_key_outcome(&mut src, &extents, 16, None);
    assert!(
        outcome.is_scrambled_uncracked(),
        "all-locked ISO → ScrambledUncracked (the css_error=CssKeyMissing \
             signal), got {outcome:?}"
    );
    // The legacy Option wrapper still collapses it to None — callers that
    // surface the hard error must use crack_key_outcome, which this proves.
    let mut src2 = MockSource::new(0x30);
    src2.lock_all = true;
    assert!(crack_key(&mut src2, &extents, 16).is_none());
}

// PER-VTS RE-CRACK SUCCESS: a re-crack over a DIFFERENT VTS's extents finds that VTS's own
// key, proving it is genuinely re-derived, not reused.
#[test]
fn recrack_succeeds_on_other_vts_extents() {
    let title_key = [0xFE, 0xDC, 0xBA, 0x98, 0x76];
    let seed = [0x00, 0xFF, 0x80, 0x7F, 0x01];
    let crackable = crackable_sector(&title_key, &seed, 5);
    let mut src = MockSource::new(0x00);
    // The second VTS lives at a disjoint LBA range; its crackable sector is
    // the first one in the extent.
    src.crackable = Some((9000, crackable));
    let other_vts = [parts::extent(9000, 20)];
    let state = crack_key(&mut src, &other_vts, 4).expect("re-crack must recover a key");
    assert_eq!(
        state.crack_span,
        Some((9000, 9020)),
        "re-crack span must reflect the OTHER VTS extents, not a reused span"
    );
}

// Reader whose every read fails with a NON-CSS-locked error.
struct AlwaysFails;
impl SectorSource for AlwaysFails {
    fn read_sectors(&mut self, lba: u32, _c: u16, _b: &mut [u8], _r: bool) -> Result<usize> {
        Err(Error::DiscRead {
            sector: lba as u64,
            status: None,
            sense: None,
        })
    }
}

// Cancelled mid-scan after only CLEAR sectors: the scan is truncated and must
// not hand a public caller an Unencrypted verdict.
#[test]
fn a_halted_scan_is_not_unencrypted() {
    struct ClearThenStop(crate::halt::Halt);
    impl SectorSource for ClearThenStop {
        fn read_sectors(&mut self, _l: u32, c: u16, b: &mut [u8], _r: bool) -> Result<usize> {
            let n = c as usize * 2048;
            b[..n].fill(0);
            self.0.cancel(); // operator Stop lands during the scan
            Ok(n)
        }
    }
    let halt = crate::halt::Halt::new();
    let ext = [parts::extent(100, 64)];
    let mut src = ClearThenStop(halt.clone());
    let out = crack_key_outcome(&mut src, &ext, 16, Some(&halt));
    assert!(matches!(out, CrackOutcome::Halted), "got {out:?}");
}

// A drive-level Stop (a read returning `Halted`) ends the scan at once and
// reports Halted — not a failed batch that grinds on into ScrambledUncracked.
#[test]
fn a_halted_read_stops_the_scan_and_reports_halted() {
    struct StopsDrive(u32);
    impl SectorSource for StopsDrive {
        fn read_sectors(&mut self, _l: u32, _c: u16, _b: &mut [u8], _r: bool) -> Result<usize> {
            self.0 += 1;
            Err(Error::Halted)
        }
    }
    let ext = [parts::extent(100, 64)];
    let mut src = StopsDrive(0);
    let out = crack_key_outcome(&mut src, &ext, 16, None);
    assert!(matches!(out, CrackOutcome::Halted), "got {out:?}");
    assert_eq!(src.0, 1, "no read after the Stop");
}

// A crafted extent near u32::MAX must not overflow `start_lba + i`.
#[test]
fn crack_scan_does_not_overflow_an_extent_near_u32_max() {
    let ext = [parts::extent(u32::MAX - 1, 8)];
    let _ = crack_key_outcome(&mut AlwaysFails, &ext, 1, None);
}

// A first batch with no scrambled PES, then a scrambled region that will not read: the
// unreadable sectors outnumber the inspected ones, so the scan must not call it clear.
#[test]
fn a_clear_head_then_unreadable_tail_is_not_unencrypted() {
    struct ClearThenDamaged;
    impl SectorSource for ClearThenDamaged {
        fn read_sectors(&mut self, lba: u32, c: u16, b: &mut [u8], _r: bool) -> Result<usize> {
            if lba >= 2 {
                return Err(Error::DiscRead {
                    sector: lba as u64,
                    status: None,
                    sense: None,
                });
            }
            let n = c as usize * 2048;
            b[..n].fill(0);
            Ok(n)
        }
    }
    let ext = [parts::extent(0, 200)];
    let out = crack_key_outcome(&mut ClearThenDamaged, &ext, 2, None);
    assert!(matches!(out, CrackOutcome::Unreadable(_)), "got {out:?}");
}

// A dead bus or a source that is gone ends the crack scan at that read, with the error itself:
// it is neither ground through the sector budget nor taken for a clear or dirty disc.
#[test]
fn a_dead_bus_ends_the_crack_scan_at_once() {
    // Clear sectors up to `dies_at`, then nothing but the fault.
    struct Dies {
        reads: u32,
        dies_at: u32,
        fault: fn() -> Error,
    }
    impl SectorSource for Dies {
        fn read_sectors(&mut self, lba: u32, n: u16, buf: &mut [u8], _: bool) -> Result<usize> {
            self.reads += 1;
            if lba >= self.dies_at {
                return Err((self.fault)());
            }
            buf[..usize::from(n) * 2048].fill(0);
            Ok(usize::from(n) * 2048)
        }
    }
    let faults: [fn() -> Error; 4] = [
        || Error::ScsiError {
            opcode: 0x28,
            status: crate::scsi::SCSI_STATUS_TRANSPORT_FAILURE,
            sense: None,
        },
        || Error::IoError {
            source: std::io::Error::from(std::io::ErrorKind::Other),
        },
        || Error::DeviceNotFound {
            path: String::new(),
        },
        || Error::SourceTerminated,
    ];
    let extents = [parts::extent(0, 10_000)];
    for fault in faults {
        for (dies_at, reads) in [(0, 1), (32, 3)] {
            let mut src = Dies {
                reads: 0,
                dies_at,
                fault,
            };
            let outcome = crack_key_outcome(&mut src, &extents, 16, None);
            assert!(
                matches!(&outcome, CrackOutcome::Unreadable(e) if e.code() == fault().code()),
                "{outcome:?}"
            );
            assert_eq!(src.reads, reads, "{outcome:?}");
        }
    }
}

#[test]
fn extents_before_keeps_the_last_sectors_in_file_order() {
    let extent = |start_lba, sector_count| Extent {
        start_lba,
        sector_count,
    };
    let file = [extent(0, 100), extent(500, 100)];
    let before = |lba, max| {
        extents_before(&file, lba, max)
            .iter()
            .map(|e| (e.start_lba, e.sector_count))
            .collect::<Vec<_>>()
    };
    assert_eq!(before(510, 30), [(80, 20), (500, 10)]);
    assert_eq!(before(510, 5), [(505, 5)]);
    assert!(before(0, 30).is_empty());
    assert!(before(300, 30).is_empty());
}

#[test]
fn a_scan_that_finds_a_key_still_says_what_it_missed() {
    let mut src = MockSource::new(0);
    src.locked = std::iter::once(0..1).collect();
    let sector = crackable_sector(
        &[0x11, 0x22, 0x33, 0x44, 0x55],
        &[0x00, 0xFF, 0x80, 0x7F, 0x01],
        5,
    );
    src.crackable = Some((1, sector));
    let extents = [parts::extent(0, 4)];
    let got = crack_rest(&mut src, &extents, 1, None).unwrap();
    assert!(got.key.is_some());
    assert!(got.missed, "the locked sector was never inspected");
}

#[test]
fn a_mostly_unread_title_says_so() {
    struct Head(Vec<u8>);
    impl SectorSource for Head {
        fn read_sectors(&mut self, lba: u32, c: u16, b: &mut [u8], _r: bool) -> Result<usize> {
            let (at, n) = (lba as usize * 2048, usize::from(c) * 2048);
            let Some(src) = self.0.get(at..at + n) else {
                return Err(Error::DiscRead {
                    sector: lba as u64,
                    status: None,
                    sense: None,
                });
            };
            b[..n].copy_from_slice(src);
            Ok(n)
        }
    }
    let mut src = Head(checkable_sectors(&[1, 2, 3, 4, 5], 4, 1).0);
    let extents = [parts::extent(0, 100)];
    let (got, events) =
        crate::testlog::capture(|| crack_title_key(&mut src, &extents, 1, None).map(|_| ()));
    let err = got.expect_err("no key");
    assert!(
        err.to_string()
            .contains(&format!("E{}", crate::error::E_CSS_KEY_MISSING)),
        "{err}"
    );
    assert!(
        events.iter().any(|e| e.level == tracing::Level::WARN
            && e.target == "freemkv::css"
            && e.field("error_code").is_some()),
        "{events:?}"
    );
}
