//! CSS title-key verification: does a key not cracked from these sectors open them? Copies of
//! scrambled packs are descrambled and checked against structure fixed by the clear bytes before
//! 0x80 or by MPEG syntax:
//!
//! - **Next packet** (13818-1 §2.5.3): a PES whose clear length ends at or past 0x80 inside the
//!   pack must be followed by `00 00 01` with `stream_id` ≥ 0xBC and a length that fits.
//! - **AC-3 / DTS** (private stream 1): a frame the clear `first_access_unit_pointer` (counted
//!   from the field's last byte) places at or past 0x80 opens with `0B 77` / `7F FE 80 01`.
//! - **MPEG video** (13818-2 Table 6-1): every decrypted start code has a valid value; with
//!   `data_alignment_indicator` a payload starting at or past 0x80 opens with one.
//! - **Crib** ([`keyless::attack_crib`]): a match passes; a mismatch is no verdict.
//!
//! A wrong key passes one check with at most ~1e-4 (video start code), and a pass needs
//! [`MIN_PASSES`] checks and no failure (`verify_most`: few): ~1e-16 for four packs. A sample of
//! n packs with start codes alone gives up to about C(n, 4) times that (3e-7 for 500), and an
//! aligned start code past 0x80 counts twice. A next-packet or audio check fails a wrong key.

use super::keyless::ENCRYPTED_START;
use super::{keyless, lfsr, scrambled_at, with_flags_at_0x14};

/// Passing checks a key needs (with no failing one) to verify.
pub(crate) const MIN_PASSES: usize = 4;
/// Where a pack's crib lies: the first ten encrypted bytes.
pub(crate) const CRIB_WINDOW: std::ops::Range<usize> = ENCRYPTED_START..ENCRYPTED_START + 10;
// `verify_most` takes a key that fails on under one in this many of the packs it is shown on.
const FAILED_SHARE: usize = 4;

/// A key's verdict over a sample of scrambled packs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Verdict {
    /// At least [`MIN_PASSES`] checks passed and none failed (`verify_most`: few did).
    Pass,
    /// A check failed (`verify_most`: too many did): the key does not open these packs.
    Fail,
    /// Too little to judge; the key is not used.
    Inconclusive,
}

/// What the packs marked scrambled among `sectors` are as they stand: `Pass`, they already
/// read as plain (stray bits); `Fail`, a structure check fails, so they are ciphertext.
pub(crate) fn raw_verdict<'a>(sectors: impl IntoIterator<Item = &'a [u8]>) -> Verdict {
    let mut passes = 0;
    for sector in sectors {
        let Ok(pack) = <&[u8; 2048]>::try_from(sector) else {
            continue;
        };
        let Some(at) = scrambled_at(pack) else {
            continue;
        };
        match check_pack(pack, at) {
            Some((n, true)) => passes += n,
            Some((_, false)) => return Verdict::Fail,
            None => {}
        }
    }
    if passes > 0 {
        Verdict::Pass
    } else {
        Verdict::Inconclusive
    }
}

/// Zero-fills the packs of `buf` marked scrambled that fail a structure check, and with `unjudged`
/// those nothing judges too: as many as [`Marks::sealed`] counts. Returns how many. A pack that
/// reads as plain carries stray bits and stays.
pub(crate) fn blank_sealed(buf: &mut [u8], unjudged: bool) -> u64 {
    let mut blanked = 0;
    for pack in buf.as_chunks_mut::<2048>().0 {
        if scrambled_at(pack).is_none() {
            continue;
        }
        let blank = match raw_verdict([&pack[..]]) {
            Verdict::Fail => true,
            Verdict::Inconclusive => unjudged,
            Verdict::Pass => false,
        };
        if blank {
            pack.fill(0);
            blanked += 1;
        }
    }
    blanked
}

/// What the packs marked scrambled among some sectors are, as they stand.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct Marks {
    plain: usize,
    cipher: usize,
    unjudged: usize,
}

impl Marks {
    pub(crate) fn of(sectors: &[u8]) -> Self {
        let mut marks = Self::default();
        for s in sectors.chunks(2048).filter(|s| scrambled_at(s).is_some()) {
            marks.add(raw_verdict([s]));
        }
        marks
    }

    /// Counts one marked pack by its [`raw_verdict`].
    pub(crate) fn add(&mut self, verdict: Verdict) {
        match verdict {
            Verdict::Pass => self.plain += 1,
            Verdict::Fail => self.cipher += 1,
            Verdict::Inconclusive => self.unjudged += 1,
        }
    }

    pub(crate) fn none(&self) -> bool {
        self.plain + self.cipher + self.unjudged == 0
    }

    /// Marked packs that do not read as plain.
    pub(crate) fn sealed(&self) -> u64 {
        (self.cipher + self.unjudged) as u64
    }

    /// `Pass` only when every marked pack reads as plain, `Fail` when any is ciphertext.
    pub(crate) fn verdict(&self) -> Verdict {
        match (self.cipher, self.unjudged, self.plain) {
            (1.., _, _) => Verdict::Fail,
            (0, 0, 1..) => Verdict::Pass,
            _ => Verdict::Inconclusive,
        }
    }

    /// Enough packs read as plain, and none otherwise, to need no key search.
    pub(crate) fn proven_plain(&self) -> bool {
        self.plain >= MIN_PASSES && self.verdict() == Verdict::Pass
    }

    /// Proof of scrambling: at least [`MIN_PASSES`] packs fail a structure check and as good as
    /// none reads as plain.
    pub(crate) fn proven_cipher(&self) -> bool {
        self.cipher >= MIN_PASSES && self.mostly_cipher()
    }

    /// A pack fails a structure check and as good as none reads as plain.
    pub(crate) fn mostly_cipher(&self) -> bool {
        self.cipher > 0 && self.plain.saturating_mul(1000) <= self.cipher + self.unjudged
    }

    /// Evidence of scrambling: a pack is ciphertext, or [`MIN_PASSES`] are marked that nothing
    /// judges. Ciphertext reads as plain about once in 10,000 packs, so a rare one clears nothing.
    pub(crate) fn scrambled(&self) -> bool {
        self.cipher > 0
            || (self.unjudged >= MIN_PASSES && self.plain.saturating_mul(1000) <= self.unjudged)
    }
}

// The sectors of `sectors` but for marked packs that already read as plain: those carry stray
// bits, and no key opens them.
fn not_plain(sectors: &[u8]) -> impl Iterator<Item = &[u8]> {
    let sectors = sectors.chunks(2048);
    sectors.filter(|s| raw_verdict([*s]) != Verdict::Pass)
}

/// Whether `key` may open the packs marked scrambled among `sectors`: no check speaks against it.
pub(crate) fn fits(key: &[u8; 5], sectors: &[u8]) -> bool {
    verify_key(key, not_plain(sectors)) != Verdict::Fail
}

/// Whether `key` opens the packs marked scrambled among `sectors`, but for damaged ones: no check
/// speaks against it, or [`MIN_PASSES`] pass and it fails on fewer packs than it is shown on.
pub(crate) fn opens_most(key: &[u8; 5], sectors: &[u8]) -> bool {
    let (passes, shown, failed) = tally(key, not_plain(sectors));
    failed == 0 || (passes >= MIN_PASSES && failed < shown)
}

// What `key` does to the marked packs: checks passed, packs it is shown on, packs it fails on.
fn tally<'a>(key: &[u8; 5], sectors: impl IntoIterator<Item = &'a [u8]>) -> (usize, usize, usize) {
    let (mut passes, mut shown, mut failed) = (0, 0, 0);
    for s in sectors {
        match passed(key, s) {
            Some((n, crib)) => {
                let n = n + usize::from(crib);
                passes += n;
                shown += usize::from(n > 0);
            }
            None => failed += 1,
        }
    }
    (passes, shown, failed)
}

/// Whether `key`, taken from another file, opens the packs marked scrambled among `sectors` but
/// for a few damaged ones: [`MIN_PASSES`] checks pass and it fails on under a quarter as many
/// packs as it is shown on. Packs that read as plain count: the key would garble them.
pub(crate) fn verify_most(key: &[u8; 5], sectors: &[u8]) -> Verdict {
    let (passes, shown, failed) = tally(key, sectors.chunks(2048));
    if passes >= MIN_PASSES && failed * FAILED_SHARE < shown {
        Verdict::Pass
    } else if failed > 0 {
        Verdict::Fail
    } else {
        Verdict::Inconclusive
    }
}

/// Verify `key` on the scrambled packs among `sectors` (2048-byte chunks; clear ones are
/// skipped). Stops at the first failing check.
pub(crate) fn verify_key<'a>(
    key: &[u8; 5],
    sectors: impl IntoIterator<Item = &'a [u8]>,
) -> Verdict {
    let mut passes = 0;
    for sector in sectors {
        match passed(key, sector) {
            Some((n, crib)) => passes += n + usize::from(crib),
            None => return Verdict::Fail,
        }
    }
    if passes >= MIN_PASSES {
        Verdict::Pass
    } else {
        Verdict::Inconclusive
    }
}

/// The checks `key` passes on the scrambled pack `sector`, and whether its crib shows
/// (`(0, false)`: none applies, or it is clear); `None` when one fails.
pub(crate) fn passed(key: &[u8; 5], sector: &[u8]) -> Option<(usize, bool)> {
    let Some(at) = (sector.len() >= 2048)
        .then(|| scrambled_at(sector))
        .flatten()
    else {
        return Some((0, false));
    };
    let mut copy = [0u8; 2048];
    copy.copy_from_slice(&sector[..2048]);
    let crib = with_flags_at_0x14(&mut copy, at, |c| {
        let crib = keyless::attack_crib(c);
        lfsr::descramble_sector(key, c);
        crib
    });
    let shows = crib.is_some_and(|crib| copy[CRIB_WINDOW] == crib);
    match check_pack(&copy, at) {
        Some((n, true)) => Some((n, shows)),
        Some((_, false)) => None,
        None => Some((0, shows)),
    }
}

// Where the payload of the pack's first PES starts and where that PES ends, from clear bytes. A
// length past the pack is damaged metadata, not a verdict.
fn pes_span(s: &[u8; 2048], at: usize) -> Option<(usize, usize)> {
    let pes_end = at + usize::from(u16::from_be_bytes([s[at - 2], s[at - 1]]));
    let payload = at + 3 + usize::from(s[at + 2]);
    (pes_end <= s.len() && payload <= pes_end).then_some((payload, pes_end))
}

// A start code value MPEG-2 video may hold.
fn valid_start_code(code: u8) -> bool {
    !matches!(code, 0xB0 | 0xB1 | 0xB6 | 0xB9..=0xFF)
}

// The checks at places the clear bytes name: how many pass, `None` when one fails.
fn placed_checks(s: &[u8; 2048], at: usize, payload: usize, pes_end: usize) -> Option<usize> {
    let mut passed = 0;
    // The packet after this PES (usually padding) must start where the length says.
    if (ENCRYPTED_START..=s.len() - 6).contains(&pes_end) {
        let next = &s[pes_end..];
        let len = usize::from(u16::from_be_bytes([next[4], next[5]]));
        if next[..3] != [0, 0, 1] || next[3] < 0xBC || pes_end + 6 + len > s.len() {
            return None;
        }
        passed += 1;
    }
    match s[at - 3] {
        0xBD if payload + 4 <= ENCRYPTED_START => {
            let sync: &[u8] = match s[payload] {
                0x80..=0x87 => &[0x0B, 0x77],
                0x88..=0x8F => &[0x7F, 0xFE, 0x80, 0x01],
                _ => &[],
            };
            let frames = s[payload + 1];
            let pointer = usize::from(u16::from_be_bytes([s[payload + 2], s[payload + 3]]));
            let au = payload + 3 + pointer;
            if !sync.is_empty()
                && frames != 0
                && pointer != 0
                && au >= ENCRYPTED_START
                && au + sync.len() <= pes_end
            {
                if s[au..au + sync.len()] != *sync {
                    return None;
                }
                passed += 1;
            }
        }
        0xE0..=0xEF
            if s[at] & 0x04 != 0 && payload >= ENCRYPTED_START && payload + 4 <= pes_end =>
        {
            if s[payload..payload + 3] != [0, 0, 1] || !valid_start_code(s[payload + 3]) {
                return None;
            }
            passed += 1;
        }
        _ => {}
    }
    Some(passed)
}

// The structure checks on one descrambled pack whose first PES flags byte is at `at`:
// `Some((passed, true))`, `Some((_, false))` on any failed check, `None` when none applies.
fn check_pack(s: &[u8; 2048], at: usize) -> Option<(usize, bool)> {
    let (payload, pes_end) = pes_span(s, at)?;
    let Some(mut passed) = placed_checks(s, at, payload, pes_end) else {
        return Some((0, false));
    };
    if matches!(s[at - 3], 0xE0..=0xEF) {
        // Start codes whose value byte is decrypted can fail a key; only one wholly past
        // the clear bytes counts towards it (a clear prefix holds under any key).
        let from = payload.max(ENCRYPTED_START - 3);
        let mut found = false;
        for i in from..pes_end.saturating_sub(3) {
            if s[i..i + 3] == [0, 0, 1] {
                if !valid_start_code(s[i + 3]) {
                    return Some((0, false));
                }
                found |= i >= ENCRYPTED_START;
            }
        }
        passed += usize::from(found);
    }
    (passed > 0).then_some((passed, true))
}

/// What the checks at places the clear bytes name say of `pack`, whose flags byte is at `at`:
/// `None` when none applies. Nothing is searched for, so it costs next to nothing per pack.
pub(crate) fn placed(pack: &[u8; 2048], at: usize) -> Option<bool> {
    let (payload, pes_end) = pes_span(pack, at)?;
    match placed_checks(pack, at, payload, pes_end) {
        Some(0) => None,
        passed => Some(passed.is_some()),
    }
}

/// Whether `pack`, descrambled from `raw`, is plain although [`placed`] fails it: an encoder's
/// wrong pointer or filler, not the key's fault. Its crib shows, a start code or the filler of
/// one value follows the PES, or the payload holds a start code (video) or a sync word (audio).
/// A wrong key leaves such a sync word in about 3 % of packs, the other signs hardly ever.
pub(crate) fn plain_all_the_same(pack: &[u8; 2048], raw: &[u8; 2048], at: usize) -> bool {
    let Some((payload, pes_end)) = pes_span(pack, at) else {
        return true;
    };
    let tail = &pack[pes_end..];
    if tail.starts_with(&[0, 0, 1]) || (tail.len() >= 6 && tail.iter().all(|&b| b == tail[0])) {
        return true;
    }
    let sign = |w: &[u8]| match pack[at - 3] {
        0xBD => w[..2] == [0x0B, 0x77] || w[..] == [0x7F, 0xFE, 0x80, 0x01],
        _ => w[..3] == [0, 0, 1],
    };
    // Audio from its first byte: a sync word before the place the pointer names shows that the
    // pointer is wrong, not the key.
    let from = match pack[at - 3] {
        0xBD => payload + 4,
        _ => ENCRYPTED_START,
    };
    let mut copy = *raw;
    let crib = with_flags_at_0x14(&mut copy, at, |c| keyless::attack_crib(c));
    crib.is_some_and(|crib| pack[CRIB_WINDOW] == crib)
        || pack[from.min(pes_end)..pes_end].windows(4).any(sign)
}

#[cfg(test)]
#[path = "verify_tests.rs"]
mod tests;
