//! Proof on first read (KU §2.4): the decrypting readers prove a held key on a piece that
//! `resolve` could not prove up front, the first time one of its encrypted units is read.
//!
//! A partner is another readable non-segment `Enc` unit of the piece, from the batch, else one
//! backward and one forward side read (`recovery = false`, never retried; a sector there that
//! is bad or hangs the drive only means no partner, a Stop or a lost source ends the read).
//! A held key opening the unit and a partner is `Proven`; else `Provisional` until another
//! readable unit confirms it. A later unit of a proven piece that the key does not open is
//! damage too. A unit the key does not open is damage, blanked and counted, when a held key
//! opens a partner or no partner is readable; it stops E7022 when another held key opens it,
//! when partners are readable and none opens, or when a second partnerless unit (another LBA)
//! opens under no key before any proof; never in a clear piece. An image or folder
//! (`StopKind::Image`) never stops: a unit no held key opens is blanked and counted, with no
//! partner looked for.

use super::{KeyRing, Proof, ProofCache, StopKind};
use crate::aacs::content::{
    ALIGNED_UNIT_LEN, aacs_unit_encrypted, aacs_unit_on_grid, clear_copy_permission_indicator,
    decrypt_unit, decrypt_unit_with, is_clean, ts_unit_key_opens,
};
use crate::aacs::crypto::unit_key_cipher;
use crate::consts::SECTOR_BYTES;
use crate::disc::ContentFormat;
use crate::error::{Error, Result};
use crate::sector::SectorSource;
use crate::whole_disc::UNIT;
use rayon::prelude::*;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Mutex, OnceLock};

/// Units a side read covers at most, each way (KU §2.4: "up to 32 units").
const SIDE_UNITS: u64 = 32;

/// Units per task on the decrypt pool.
const POOL_TASK_UNITS: usize = 32;

/// The on-arrival proof a set's reader carries (KU §2.4). Holds the set's lazy and clear
/// pieces, and the keyed ones too when the segment table is hidden (`segments_hidden`), its
/// base-key count, the FMTS segment ranges and the set's [`ProofCache`].
pub(crate) struct Arrival {
    // (start, end, anchor, piece index), sorted by start, disjoint.
    spans: Vec<(u32, u32, u64, usize)>,
    // (piece id, candidate slot, resolved clear).
    pieces: Vec<(u32, Option<usize>, bool)>,
    base: usize,
    segments: Vec<(u32, u32)>,
    cache: ProofCache,
    format: ContentFormat,
    stop: StopKind,
    // Per piece: the LBA of a partnerless unit no held key opened since the last proof.
    strikes: Mutex<Vec<Option<u32>>>,
}

impl Arrival {
    pub(crate) fn new(set: &KeyRing, stop: StopKind) -> Self {
        let i = &set.0;
        let mut spans = Vec::new();
        let mut pieces = Vec::with_capacity(i.arrival.len());
        for (p, piece) in i.arrival.iter().enumerate() {
            pieces.push((piece.id, piece.candidate, piece.clear));
            for &(s, n, anchor) in &piece.spans {
                spans.push((s, s.saturating_add(n), anchor, p));
            }
        }
        spans.sort_unstable_by_key(|s| s.0);
        let mut segments = i.segments.clone();
        segments.sort_unstable();
        Arrival {
            spans,
            pieces,
            base: i.pool.len(),
            segments,
            cache: i.proofs.clone(),
            format: i.content_format,
            stop,
            strikes: Mutex::new(vec![None; i.arrival.len()]),
        }
    }

    // The arrival span holding `lba`: (start, end, anchor, piece).
    fn span_at(&self, lba: u32) -> Option<(u32, u32, u64, usize)> {
        let i = self.spans.partition_point(|s| s.0 <= lba).checked_sub(1)?;
        let s = self.spans[i];
        (lba < s.1).then_some(s)
    }

    fn opens(&self, unit: &[u8], key: &[u8; 16]) -> bool {
        // BD-TS: each packet's head block gives the verdict of a full decrypt, without a copy.
        if self.format == ContentFormat::BdTs && unit.len() == ALIGNED_UNIT_LEN {
            return ts_unit_key_opens(unit, key);
        }
        let mut u = unit.to_vec();
        decrypt_unit(&mut u, key);
        is_clean(&u, self.format)
    }

    /// Is `lba` in a piece this proof covers?
    pub(crate) fn covers(&self, lba: u32) -> bool {
        self.span_at(lba).is_some()
    }

    // A readable, non-segment encrypted unit of piece `piece` (a partner candidate).
    fn is_partner(&self, lba: u32, unit: &[u8], piece: usize) -> bool {
        // KS-4 [BD] §3.10.1: "The first 16 bytes of each Aligned Unit is used as the seed" —
        // a unit whose seed is damaged (no TS sync) opens under no key: damage, not a partner.
        unit.len() == ALIGNED_UNIT_LEN
            && self.span_at(lba).is_some_and(|s| s.3 == piece)
            && !super::evidence::in_segment(&self.segments, lba)
            && super::evidence::holds_ciphertext(unit, self.format)
            && aacs_unit_on_grid(unit, self.format)
    }

    // The stop of an unopenable unit in a title rip (E7022).
    fn stop(disc_hash: &str, lba: u32, why: &'static str) -> Error {
        let err = Error::NoDiscKey {
            disc_hash: disc_hash.to_string(),
        };
        tracing::error!(
            target: "freemkv::keys",
            lba,
            code = err.code(),
            why,
            "a readable encrypted unit opens with no held key; stopping (output stays .partial)"
        );
        err
    }

    /// Prove and decrypt the units of `buf`, read at `lba` on the unit grid, that lie in the
    /// pieces held here. Pieces in the key map are left to it; with the segment table hidden a
    /// keyed piece is here instead, already `Proven`. Segment units are untouched, and so are
    /// clear units, but for a stale CPI flag, which is cleared. Returns how many damaged units
    /// it blanked (see [`unopened`](Self::unopened)). With `only`, units outside those ranges
    /// are left as they are.
    pub(crate) fn process(
        &self,
        inner: &mut dyn SectorSource,
        lba: u32,
        buf: &mut [u8],
        unit_keys: &[(u32, [u8; 16])],
        only: Option<&[(u32, u32)]>,
    ) -> Result<usize> {
        if self.spans.is_empty() {
            return Ok(0);
        }
        let mut blanked = 0;
        let n_units = buf.len() / ALIGNED_UNIT_LEN;
        // Units of a piece already proven need no partner and are no unit's evidence: decrypted
        // together at the end.
        let mut jobs: Vec<Option<usize>> = vec![None; n_units];
        for (u, job) in jobs.iter_mut().enumerate() {
            let at = lba.saturating_add(u as u32 * UNIT as u32);
            if only.is_some_and(|r| !crate::decrypt::span_in_content_ranges(at, UNIT as u32, r)) {
                continue;
            }
            let Some(span) = self.span_at(at) else {
                continue;
            };
            let range = u * ALIGNED_UNIT_LEN..(u + 1) * ALIGNED_UNIT_LEN;
            if super::evidence::in_segment(&self.segments, at)
                || !aacs_unit_encrypted(&buf[range.clone()], self.format)
            {
                continue;
            }
            // KS-5: flagged but clear TS is a stale flag, never evidence for or against a key.
            // With no key held for an unresolved piece a damaged one passes too, as it was read.
            let unit = &buf[range.clone()];
            let plain = super::evidence::plain_ts(unit, self.format);
            let keyless = self.base == 0 && !self.pieces[span.3].2;
            if (plain && super::evidence::whole_ts(unit))
                || (keyless && crate::sector::stage::clear_ts(unit))
            {
                clear_copy_permission_indicator(&mut buf[range], self.format);
                continue;
            }
            // A garbled head over clear TS opens under no key: damage.
            if plain {
                buf[range].fill(0);
                blanked += 1;
                continue;
            }
            let (id, candidate, _) = self.pieces[span.3];
            let slot = match self.cache.get(id) {
                Some(Proof::Proven(s)) => {
                    *job = Some(s);
                    continue;
                }
                Some(Proof::Provisional(s, from)) => {
                    // KU §2.4: another readable unit confirms a provisional key; one it does
                    // not open is damage or a stop (`unopened`).
                    if self.opens(&buf[range.clone()], &unit_keys[s].1) {
                        if at != from {
                            self.cache.set(id, Proof::Proven(s));
                        }
                        self.clear_strike(span.3);
                        s
                    } else if let Some(other) =
                        self.other_key(&buf[range.clone()], s, candidate, unit_keys)
                    {
                        self.cache.set(id, Proof::Provisional(other, at));
                        other
                    } else {
                        // The unit that made the key provisional is a partner that opened. In
                        // this batch it is decrypted already, so `unopened` cannot find it.
                        let end = lba.saturating_add((n_units * UNIT as usize) as u32);
                        let vouched = (lba..end).contains(&from)
                            && !self
                                .held(candidate)
                                .any(|k| self.opens(&buf[range.clone()], &unit_keys[k].1));
                        if !vouched {
                            self.unopened(inner, lba, buf, u, &[s], unit_keys)?;
                        }
                        buf[range].fill(0);
                        blanked += 1;
                        continue;
                    }
                }
                None => match self.prove(inner, lba, buf, u, span, candidate, unit_keys)? {
                    Some(s) => s,
                    None => {
                        buf[range].fill(0);
                        blanked += 1;
                        continue;
                    }
                },
            };
            let key = unit_key_cipher(&unit_keys[slot].1);
            if !Self::decrypt_proven(&mut buf[range], &key, self.format) {
                blanked += 1;
            }
        }
        blanked += self.decrypt_jobs(buf, &jobs, unit_keys);
        if blanked > 0 {
            tracing::warn!(
                target: "freemkv::keys",
                lba,
                units = blanked,
                "damaged AACS unit (no held key opens it): blanked, the rip carries on"
            );
        }
        Ok(blanked)
    }

    // The held keys, the piece's candidate first.
    fn held(&self, candidate: Option<usize>) -> impl Iterator<Item = usize> {
        let rest = (0..self.base).filter(move |&s| Some(s) != candidate);
        candidate.into_iter().chain(rest)
    }

    // The held key besides the provisional `s` that opens `unit`, for an image copy: that one
    // never stops at a conflict, so the unit that made `s` provisional may be the odd one.
    fn other_key(
        &self,
        unit: &[u8],
        s: usize,
        candidate: Option<usize>,
        unit_keys: &[(u32, [u8; 16])],
    ) -> Option<usize> {
        if !matches!(self.stop, StopKind::Image) {
            return None;
        }
        self.held(candidate)
            .find(|&k| k != s && self.opens(unit, &unit_keys[k].1))
    }

    /// Unit `u`, which no key of `witnesses` opens: `Ok` is damage, to blank. KS-4 \[BD\]
    /// §3.10.1: "The first 16 bytes of each Aligned Unit is used as the seed", and a garbled
    /// head can keep its CPI flag and TS sync. A wrong key opens no unit of the piece; damage
    /// fails one. So it stops only when another held key opens `u`, when readable partners
    /// exist and no witness opens one, or at a second partnerless unopened unit. An image never
    /// stops, so there the partners are not even read.
    fn unopened(
        &self,
        inner: &mut dyn SectorSource,
        lba: u32,
        buf: &[u8],
        u: usize,
        witnesses: &[usize],
        unit_keys: &[(u32, [u8; 16])],
    ) -> Result<()> {
        // Blanked whatever its partners show: a file no held key opens must not cost an image
        // copy a side read for each of its units.
        let StopKind::Title { disc_hash } = &self.stop else {
            return Ok(());
        };
        let at = lba.saturating_add(u as u32 * UNIT as u32);
        let Some(span) = self.span_at(at) else {
            return Ok(());
        };
        let candidate = self.pieces[span.3].1;
        let unit = &buf[u * ALIGNED_UNIT_LEN..(u + 1) * ALIGNED_UNIT_LEN];
        let opens = |p: &[u8], s: usize| self.opens(p, &unit_keys[s].1);
        if self.held(candidate).any(|s| opens(unit, s)) {
            return Err(Self::stop(disc_hash, at, "another held key opens the unit"));
        }
        // No key held for a piece not resolved clear (a mux given no set): nothing to prove.
        if self.base == 0 && !self.pieces[span.3].2 {
            return Err(Self::stop(disc_hash, at, "no key held"));
        }
        // A clear piece has no partners and no key to be wrong: a flagged unit is damage.
        if self.pieces[span.3].2 {
            return Ok(());
        }
        let mut partners = false;
        let mut vouches = |p: &[u8]| {
            partners = true;
            witnesses.iter().any(|&s| opens(p, s))
        };
        if self.batch_partners(lba, buf, u, span.3).any(&mut vouches)
            || self.side_partners(inner, at, span, &mut vouches)?
        {
            return Ok(());
        }
        if partners {
            return Err(Self::stop(
                disc_hash,
                at,
                "no held key opens the unit or a partner",
            ));
        }
        let mut strikes = self.strikes.lock().unwrap_or_else(|e| e.into_inner());
        match strikes.get_mut(span.3) {
            Some(Some(prev)) if *prev != at => Err(Self::stop(
                disc_hash,
                at,
                "a second partnerless unit no held key opens",
            )),
            Some(slot) => {
                *slot = Some(at);
                Ok(())
            }
            None => Ok(()),
        }
    }

    // A unit of piece `piece` opened: forget its partnerless failure.
    fn clear_strike(&self, piece: usize) {
        let mut strikes = self.strikes.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(slot) = strikes.get_mut(piece) {
            *slot = None;
        }
    }

    // Unit `u`'s partners already in the batch, both ways (KU §2.4 step 1).
    fn batch_partners<'b>(
        &'b self,
        lba: u32,
        buf: &'b [u8],
        u: usize,
        piece: usize,
    ) -> impl Iterator<Item = &'b [u8]> {
        buf.chunks(ALIGNED_UNIT_LEN)
            .enumerate()
            .filter(move |&(j, c)| {
                j != u && self.is_partner(lba.saturating_add(j as u32 * UNIT as u32), c, piece)
            })
            .map(|(_, c)| c)
    }

    // Decrypt one unit of a proven piece and mark it plaintext. `false`: the key does not open
    // it, so it is damage, zero-filled.
    fn decrypt_proven(unit: &mut [u8], key: &aes::Aes128Enc, format: ContentFormat) -> bool {
        decrypt_unit_with(unit, key);
        if !is_clean(unit, format) {
            unit.fill(0);
            return false;
        }
        // KS-5 [BD] §3.10.2: CPI "shall be set to 00₂ if the data is not encrypted" — a unit
        // freemkv decrypted, on-arrival proven included (KU §5.4).
        clear_copy_permission_indicator(unit, format);
        true
    }

    // Decrypt the units `jobs` gives a key slot, on the decrypt pool when they are many. Returns
    // how many their key did not open.
    fn decrypt_jobs(
        &self,
        buf: &mut [u8],
        jobs: &[Option<usize>],
        unit_keys: &[(u32, [u8; 16])],
    ) -> usize {
        let n = jobs.iter().flatten().count();
        if n == 0 {
            return 0;
        }
        let format = self.format;
        let schedules: Vec<OnceLock<aes::Aes128Enc>> =
            unit_keys.iter().map(|_| OnceLock::new()).collect();
        let failed = AtomicUsize::new(0);
        let run = |(i, unit): (usize, &mut [u8])| {
            let Some(slot) = jobs[i] else { return };
            let key = schedules[slot].get_or_init(|| unit_key_cipher(&unit_keys[slot].1));
            if !Self::decrypt_proven(unit, key, format) {
                failed.fetch_add(1, Ordering::Relaxed);
            }
        };
        match crate::decrypt::pool_for(n) {
            Some(pool) => pool.install(|| {
                buf.par_chunks_exact_mut(ALIGNED_UNIT_LEN)
                    .enumerate()
                    .with_min_len(POOL_TASK_UNITS)
                    .for_each(run)
            }),
            None => buf
                .as_chunks_mut::<ALIGNED_UNIT_LEN>()
                .0
                .iter_mut()
                .map(|unit| unit.as_mut_slice())
                .enumerate()
                .for_each(run),
        }
        failed.into_inner()
    }

    // Find the held key for unit `u` of `buf` (KU §2.4 steps 1–2) and record it. `None`:
    // no held key opens U and `unopened` judged it damage, not proof.
    #[allow(clippy::too_many_arguments)]
    fn prove(
        &self,
        inner: &mut dyn SectorSource,
        lba: u32,
        buf: &[u8],
        u: usize,
        span: (u32, u32, u64, usize),
        candidate: Option<usize>,
        unit_keys: &[(u32, [u8; 16])],
    ) -> Result<Option<usize>> {
        let at = lba.saturating_add(u as u32 * UNIT as u32);
        let unit = &buf[u * ALIGNED_UNIT_LEN..(u + 1) * ALIGNED_UNIT_LEN];
        // The held keys that open U, the candidate first. None: damage, or a wrong key.
        let openers: Vec<usize> = self
            .held(candidate)
            .filter(|&s| self.opens(unit, &unit_keys[s].1))
            .collect();
        if openers.is_empty() {
            let held: Vec<usize> = self.held(candidate).collect();
            self.unopened(inner, lba, buf, u, &held, unit_keys)?;
            return Ok(None);
        }
        self.clear_strike(span.3);
        // Step 1: partners already in the batch, both ways; then the side reads, also when
        // no batch partner opens (they may be damaged heads that kept their sync).
        let opens = |p: &[u8], s: usize| self.opens(p, &unit_keys[s].1);
        let mut proven = openers.iter().copied().find(|&s| {
            self.batch_partners(lba, buf, u, span.3)
                .any(|p| opens(p, s))
        });
        if proven.is_none() {
            self.side_partners(inner, at, span, &mut |p| {
                proven = openers.iter().copied().find(|&s| opens(p, s));
                proven.is_some()
            })?;
        }
        let id = self.pieces[span.3].0;
        match proven {
            Some(s) => {
                self.cache.set(id, Proof::Proven(s));
                Ok(Some(s))
            }
            None => {
                // No partner opens (none readable, or all damaged): a provisional one-unit
                // proof, false-accept ≈ pool × 1e-5; a unit the key fails decides later.
                tracing::debug!(target: "freemkv::keys", lba = at, "provisional one-unit proof");
                self.cache.set(id, Proof::Provisional(openers[0], at));
                Ok(Some(openers[0]))
            }
        }
    }

    // Step 1.2: at most one backward and one forward side read inside U's span, each up to 32
    // units, `recovery = false`, never retried, until `vouches` accepts a partner. A bad sector
    // only means "no partner there".
    fn side_partners(
        &self,
        inner: &mut dyn SectorSource,
        at: u32,
        (start, end, anchor, piece): (u32, u32, u64, usize),
        vouches: &mut dyn FnMut(&[u8]) -> bool,
    ) -> Result<bool> {
        // KS-1 [BD] §3.10.1: "encryption is applied to every Aligned Unit in the file"; units
        // on the file's own grid (KS-2, KS-7 Informative: sectors of a unit are contiguous).
        let first = crate::whole_disc::unit_head(start, anchor);
        let last_end = anchor + (end as u64).saturating_sub(anchor) / UNIT * UNIT;
        let unit = at as u64;
        let back = (first.max(unit.saturating_sub(SIDE_UNITS * UNIT)), unit);
        let fwd = (unit + UNIT, last_end.min(unit + UNIT + SIDE_UNITS * UNIT));
        for (from, to) in [back, fwd] {
            if to > from && self.side_read(inner, at, (from, to), piece, vouches)? {
                return Ok(true);
            }
        }
        Ok(false)
    }

    // The partners in sectors `from..to`, beside the unit at `at`.
    fn side_read(
        &self,
        inner: &mut dyn SectorSource,
        at: u32,
        (from, to): (u64, u64),
        piece: usize,
        vouches: &mut dyn FnMut(&[u8]) -> bool,
    ) -> Result<bool> {
        let (Ok(lba), Ok(count)) = (u32::try_from(from), u16::try_from(to - from)) else {
            return Ok(false);
        };
        let mut side = vec![0u8; count as usize * SECTOR_BYTES];
        match inner.read_sectors(lba, count, &mut side, false) {
            Ok(n) => Ok(side[..n.min(side.len())]
                .chunks(ALIGNED_UNIT_LEN)
                .enumerate()
                .filter(|&(j, c)| self.is_partner(lba + j as u32 * UNIT as u32, c, piece))
                .any(|(_, c)| vouches(c))),
            Err(e) => {
                super::evidence::side_read_failed(inner, at, e)?;
                Ok(false)
            }
        }
    }
}

#[cfg(test)]
#[path = "arrival_tests.rs"]
mod tests;
