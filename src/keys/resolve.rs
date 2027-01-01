//! [`KeyRing::acquire`] (KU §2.3): pieces, probes, sources, verdicts, over [`KeyEvidence`].

use super::evidence::{
    KeyEvidence, MainTitle, Piece, Sampler, holds_ciphertext, plain_ts, probe_lbas, sorted_ranges,
};
use super::{
    AcquireOptions, ArrivalPiece, ForensicState, Inner, KeyResolution, KeyRing, KeyScope, overlaps,
};
use crate::aacs::content::{
    ALIGNED_UNIT_LEN, aacs_unit_on_grid, decrypt_unit, is_clean, ts_unit_key_opens,
};
use crate::aacs::hddvd::{
    Cpi, PACK_LEN, PackKind, classify, decrypt_pack_with, needs_key, payload_check,
};
use crate::aacs::trace::{KeyNode, KeyOutcome, KeyStep, ResolutionTrace};
use crate::ctx::Ctx;
use crate::decrypt::{AacsKeyMap, Phase};
use crate::disc::ScanReads;
use crate::disc::{ContentFormat, Extent};
use crate::error::{Error, Result};
use crate::halt::{Halt, Liveness};
use crate::keysource::{DiscInputs, DiscInputsCtx, KeySource, MIN_SAMPLE_UNITS};
use crate::sector::SectorSource;
use crate::session::KeySourceFactory;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

/// First wait before re-asking a source that gave no answer (J13).
const RETRY_FIRST: Duration = Duration::from_secs(1);
/// The retry wait doubles up to this (J13).
const RETRY_CAP: Duration = Duration::from_secs(8);
/// A source is given up after this long with no answer (J13; Stop T31). A stall window, not
/// a total: any answer ends the retry at once.
const NO_ANSWER_WINDOW: Duration = Duration::from_secs(60);
/// Encrypted units sent in one per-piece request, at most.
const SAMPLE_CAP: usize = 32;
// Most keys taken from one source answer, unless the disc declares more CPS units: a source
// cannot flood the pool or starve a later source.
const MAX_POOL_KEYS: usize = 256;
// Times one source may answer a base-key request with no new key: one answer speaks for the
// samples sent, but a disc the source does not know must not cost an upload per piece.
const MAX_EMPTY_ANSWERS: u8 = 2;
/// Bytes of sampled ciphertext held at once over all pieces: far more than a real disc's files
/// need, a bound for a crafted one listing files without end.
const MAX_SAMPLED_BYTES: usize = 256 << 20;

/// Time for the J13 retry: injected so tests use a fake clock and never sleep.
pub(crate) trait Clock {
    fn now(&self) -> Duration;
    /// Wait `d`, returning `Err(Halted)` as soon as `halt` is cancelled.
    fn sleep(&self, d: Duration, halt: &Halt) -> Result<()>;
}

/// The wall clock; waits are halt-aware ([`Halt::wait`]).
pub(crate) struct RealClock(Instant);

impl RealClock {
    pub(crate) fn new() -> Self {
        RealClock(Instant::now())
    }
}

impl Clock for RealClock {
    fn now(&self) -> Duration {
        self.0.elapsed()
    }
    fn sleep(&self, d: Duration, halt: &Halt) -> Result<()> {
        halt.wait(d)
    }
}

/// A piece's verdict (KU §2.3 step 9). `Ask` is transient: resolved before `resolve` ends.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Verdict {
    Keyed(usize),
    Clear,
    Lazy(Option<usize>),
    Missing,
    Ask,
}

// One piece in scope with its probes.
struct Probed {
    piece: Piece,
    units: u64,
    // The probe units not read yet, in reading order.
    left: std::vec::IntoIter<u32>,
    enc: Vec<Vec<u8>>,
    faults: usize,
    // The first unit that did not read.
    bad: Option<u32>,
    // Units that read as clear TS: a zero hole is not one.
    clear: usize,
    verdict: Verdict,
}

impl Probed {
    // FMTS segment units are not base probes (KU §2.3 step 6).
    fn new(piece: Piece, segments: &[(u32, u32)]) -> Self {
        let (units, lbas) = probe_lbas(&piece, segments);
        Probed {
            piece,
            units,
            left: lbas.into_iter(),
            enc: Vec::new(),
            faults: 0,
            bad: None,
            clear: 0,
            verdict: Verdict::Ask,
        }
    }

    fn id(&self) -> u32 {
        self.piece.id()
    }

    fn ranges(&self) -> impl Iterator<Item = (u32, u32)> + '_ {
        self.piece.ranges()
    }

    // Read on along the piece's probe units until `n` encrypted ones are held or none is left.
    // `room` is what may still be held, in bytes: ciphertext past it is not kept and counts as
    // unread, so the piece is proven on arrival, never taken for clear or keyless.
    fn read_until(
        &mut self,
        n: usize,
        sampler: &mut Sampler,
        format: ContentFormat,
        halt: &Halt,
        room: &mut usize,
    ) -> Result<()> {
        while self.enc.len() < n {
            let Some(lba) = self.left.next() else { break };
            halt.check()?;
            match sampler.unit(lba)? {
                None => {
                    self.faults += 1;
                    self.bad = self.bad.or(Some(lba));
                }
                Some(u) if !holds_ciphertext(&u, format) => {
                    self.clear += usize::from(plain_ts(&u, format));
                }
                Some(u) if u.len() <= *room => {
                    *room -= u.len();
                    self.enc.push(u);
                }
                Some(_) => {
                    self.faults += 1;
                    self.left = Vec::new().into_iter();
                }
            }
        }
        Ok(())
    }

    // Holds ciphertext a key could open. A flagged unit with no seed sync is a damaged one (KS-4).
    fn ciphertext(&self, format: ContentFormat) -> bool {
        self.enc.iter().any(|u| aacs_unit_on_grid(u, format))
    }
}

// Content that read clear but for damage: some unit is clear TS and none holds ciphertext a key
// could open. Nothing here is known to need a key, so nothing is refused for want of one.
fn reads_clear(ps: &[Probed], format: ContentFormat) -> bool {
    ps.iter().any(|p| p.clear > 0) && !ps.iter().any(|p| p.ciphertext(format))
}

// What one request to one source produced.
enum Asked {
    /// The keys, and each one's number (CPS unit / HD DVD Title Key entry).
    Keys(Vec<[u8; 16]>, Vec<u32>),
    Empty,
    /// The source failed; the error is the run's `first_failure` if it came first.
    Failed,
    Skipped,
}

// The state of one `resolve` run.
struct Run<'a> {
    halt: &'a Halt,
    // Keys taken from one answer at most.
    max_keys: usize,
    // The op's progress: busy around each source call (stop design §2.1 item 2).
    progress: Option<&'a Liveness>,
    clock: &'a dyn Clock,
    format: ContentFormat,
    sources: Vec<Box<dyn KeySource>>,
    // Sources that failed: never asked again, for base or forensic keys.
    dead: Vec<bool>,
    // Sources that gave this disc's unit keys.
    gave: Vec<bool>,
    // Base-key requests each source answered with no new key (`MAX_EMPTY_ANSWERS`), and whether it
    // was asked for base keys at all.
    empties: Vec<u8>,
    asked: Vec<bool>,
    inputs: Arc<DiscInputs>,
    // The title keys of `inputs`, parsed once per acquire.
    enc_keys: Arc<[[u8; 16]]>,
    pool: Vec<[u8; 16]>,
    origin: Vec<&'static str>,
    requests: u32,
    trace: ResolutionTrace,
    // A source matched the disc and held a Media Key but had no VID (KU J23).
    km_needs_vid: bool,
    // The run's first source failure: a Missing refusal is this failure when there was one,
    // whichever piece's request failed (review B-1, KU-E1b); never E7022, so never E7034.
    first_failure: Option<Error>,
}

impl Run<'_> {
    fn check_halt(&self) -> Result<()> {
        self.halt.check()
    }

    // Whether source `i` has nothing more to say to a base-key request.
    fn spent(&self, i: usize) -> bool {
        self.dead[i] || self.empties[i] >= MAX_EMPTY_ANSWERS
    }

    // The sample-dependent sources that may still be asked for base keys.
    fn live(&self) -> Vec<usize> {
        (0..self.sources.len())
            .filter(|&i| self.sources[i].answer_depends_on_samples() && !self.spent(i))
            .collect()
    }

    // The held key that opens most of `units`, and how many it opens.
    fn best(&self, units: &[Vec<u8>]) -> Option<(usize, usize)> {
        (0..self.pool.len())
            .map(|s| (s, units.iter().filter(|u| self.opens(u, s)).count()))
            .filter(|&(_, n)| n > 0)
            .max_by_key(|&(s, n)| (n, std::cmp::Reverse(s)))
    }

    // Source `i`'s answer to a base-key request into the pool. `false`: every key was held
    // already, which is no more use to a piece they do not open than an empty answer.
    fn take(&mut self, i: usize, keys: &[[u8; 16]]) -> bool {
        let held = self.pool.len();
        let who = self.sources[i].label();
        self.add_keys(keys, who);
        let new = self.pool.len() > held;
        if !new {
            self.empties[i] = self.empties[i].saturating_add(1);
        }
        new
    }

    // Add keys to the pool (deduplicated): the pool only grows during `resolve`.
    fn add_keys(&mut self, keys: &[[u8; 16]], who: &'static str) {
        if keys.len() > self.max_keys {
            tracing::warn!(target: "freemkv::keys", who, "source answer truncated: extra keys ignored");
        }
        for k in keys.iter().take(self.max_keys) {
            if !self.pool.contains(k) {
                self.pool.push(*k);
                self.origin.push(who);
            }
        }
    }

    fn opens(&self, unit: &[u8], slot: usize) -> bool {
        // BD-TS: decrypt only each packet's head block, the same verdict as a full decrypt;
        // a wrong key fails without a copy or a whole-unit CBC pass.
        if self.format == ContentFormat::BdTs && unit.len() == ALIGNED_UNIT_LEN {
            return ts_unit_key_opens(unit, &self.pool[slot]);
        }
        let mut u = unit.to_vec();
        decrypt_unit(&mut u, &self.pool[slot]);
        is_clean(&u, self.format)
    }

    // One request to source `i` with `samples`, retried only while it gives no answer (J13,
    // J15): `last_failure_was_transport()`, backoff 1 s doubling to 8 s, given up after 60 s
    // with no answer. Any answer ends it; a given-up or answered-with-failure source is dead.
    fn ask(&mut self, i: usize, samples: &[Vec<u8>], forensic: bool) -> Result<Asked> {
        if self.dead[i] || (!forensic && self.spent(i)) {
            return Ok(Asked::Skipped);
        }
        if !forensic {
            self.asked[i] = true;
        }
        self.requests += 1;
        // Refcounts only: the ctx borrows the inputs, the parsed keys and `samples`.
        let (inputs, enc_keys) = (Arc::clone(&self.inputs), Arc::clone(&self.enc_keys));
        let ctx = DiscInputsCtx::borrowed(&inputs, samples, &enc_keys)
            .with_stop(Some(self.halt), self.progress);
        let start = self.clock.now();
        let mut wait = RETRY_FIRST;
        let mut attempted = false;
        loop {
            if let Err(stop) = self.check_halt() {
                if attempted {
                    self.unanswered(i);
                }
                return Err(stop);
            }
            attempted = true;
            let src = &self.sources[i];
            let who = src.label().to_string();
            // Stop §2.1 item 2 (ST4-2): a source call (a keydb parse, a key-service call)
            // moves no CDB, so it is busy for the idle-only T29 probe.
            let busy = self.progress.map(Liveness::busy);
            let answer = if forensic {
                src.get_fmts_indexes(&ctx).map(|k| (k, None))
            } else {
                src.resolve_unit_keys(&ctx).map(|r| {
                    let info = (r.matched, r.matched_entry, r.store_entries, r.miss_path);
                    (r.keys, Some(info))
                })
            };
            drop(busy);
            match answer {
                Ok((keys, info)) => {
                    let (matched, entry, store, miss) =
                        info.unwrap_or((false, None, None, Vec::new()));
                    tracing::info!(
                        target: "freemkv::keys",
                        who,
                        samples = samples.len(),
                        forensic,
                        keys = keys.len(),
                        matched,
                        "key source answered"
                    );
                    // It gave this disc's unit keys: the disc is there, its segment keys are not.
                    let matched = matched || (forensic && self.gave[i]);
                    self.gave[i] |= !forensic && !keys.is_empty();
                    self.km_needs_vid |= miss.contains(&KeyNode::NoVid);
                    let (path, outcome) = match (keys.is_empty(), matched) {
                        (false, _) => (vec![KeyNode::FoundUnitKeys], KeyOutcome::Resolved),
                        // The source's own reason (e.g. `NoVid`: `MissingVid`), else a bare no-key.
                        (true, true) => {
                            let outcome = if miss.contains(&KeyNode::NoVid) {
                                KeyOutcome::MissingVid
                            } else {
                                KeyOutcome::NoKey
                            };
                            let why = if miss.is_empty() {
                                vec![KeyNode::NoDerivableKey]
                            } else {
                                miss
                            };
                            ([vec![KeyNode::MatchedDisc], why].concat(), outcome)
                        }
                        (true, false) => (vec![KeyNode::NoEntry], KeyOutcome::NoKey),
                    };
                    self.trace.keys.push(KeyStep {
                        who,
                        path,
                        outcome,
                        matched_entry: entry,
                        store_entries: store,
                    });
                    if keys.is_empty() && !forensic {
                        self.empties[i] = self.empties[i].saturating_add(1);
                    }
                    return Ok(if keys.is_empty() {
                        Asked::Empty
                    } else {
                        Asked::Keys(
                            keys.iter().map(|u| u.key).collect(),
                            keys.iter().map(|u| u.idx).collect(),
                        )
                    });
                }
                Err(Error::Halted) => {
                    // A source stopped mid-request: the request went out (minor 1).
                    self.unanswered(i);
                    return Err(Error::Halted);
                }
                Err(e) => {
                    let waited = self.clock.now().saturating_sub(start);
                    if src.last_failure_was_transport() && waited < NO_ANSWER_WINDOW {
                        tracing::info!(
                            target: "freemkv::keys",
                            who,
                            waited_secs = waited.as_secs(),
                            error_code = e.code(),
                            "key source gave no answer; retrying"
                        );
                        let pause = wait.min(NO_ANSWER_WINDOW - waited);
                        // Busy through the wait too: nothing else moves, and a launch probe
                        // gives an idle disc up after 30 s.
                        let busy = self.progress.map(Liveness::busy);
                        let slept = self.clock.sleep(pause, self.halt);
                        drop(busy);
                        if let Err(stop) = slept {
                            self.unanswered(i);
                            return Err(stop);
                        }
                        wait = (wait * 2).min(RETRY_CAP);
                        continue;
                    }
                    self.dead[i] = true;
                    tracing::warn!(
                        target: "freemkv::keys",
                        who,
                        error_code = e.code(),
                        waited_ms = waited.as_millis() as u64,
                        "key source failed; not asked again for this disc"
                    );
                    self.trace.keys.push(KeyStep {
                        who,
                        path: Vec::new(),
                        outcome: KeyOutcome::NoKey,
                        matched_entry: None,
                        store_entries: None,
                    });
                    self.first_failure.get_or_insert(e);
                    return Ok(Asked::Failed);
                }
            }
        }
    }

    // A request to source `i` went out and a Stop ended its retries with no answer: the
    // trace keeps it, so a caller counting requests sees one was made.
    fn unanswered(&mut self, i: usize) {
        self.trace.keys.push(KeyStep {
            who: self.sources[i].label().to_string(),
            path: Vec::new(),
            outcome: KeyOutcome::NoKey,
            matched_entry: None,
            store_entries: None,
        });
    }

    // KU §2.3 step 9, rules 1 and 3–5, against the current pool. `Ask` means rule 2 applies:
    // an `Enc` probe no held key opens.
    fn judge(&self, p: &Probed) -> Verdict {
        if p.units == 0 {
            return Verdict::Clear;
        }
        let mut count = vec![0usize; self.pool.len()];
        let mut first_opened = None;
        let mut unopened = false;
        for u in &p.enc {
            match (0..self.pool.len()).find(|&s| self.opens(u, s)) {
                Some(s) => {
                    count[s] += 1;
                    first_opened.get_or_insert(s);
                }
                None => unopened = true,
            }
        }
        let best = (0..count.len()).max_by_key(|&s| (count[s], std::cmp::Reverse(s)));
        match best {
            // Rule 1: two probes, or the one probe of a one-unit piece.
            Some(s) if count[s] >= 2 || (p.units == 1 && count[s] == 1) => Verdict::Keyed(s),
            _ if unopened => Verdict::Ask,
            // Rule 3 (J21): one probe opened, never keyed from it.
            _ if p.enc.len() == 1 => Verdict::Lazy(first_opened),
            // Rule 4: every probe read clear.
            _ if p.enc.is_empty() && p.faults == 0 => Verdict::Clear,
            _ => Verdict::Lazy(first_opened),
        }
    }
}

// A loose clip file's one piece, proven on arrival.
pub(crate) fn loose_file_piece(capacity: u32) -> ArrivalPiece {
    let p = Piece::loose_file(capacity);
    ArrivalPiece {
        id: p.id(),
        spans: p.spans,
        candidate: None,
        clear: false,
    }
}

// Each whole-disc piece's unit spans, for the unit-grid guards in `whole_disc_tests`.
#[cfg(test)]
pub(crate) fn whole_disc_pieces(
    disc: &crate::disc::Disc,
    files: &[Vec<(u32, u32)>],
) -> Vec<Vec<crate::whole_disc::UnitSpan>> {
    let sel: Vec<usize> = (0..disc.titles.len()).collect();
    super::evidence::pieces(disc, files, &sel, true, None)
        .into_iter()
        .flatten()
        .map(|p| p.spans)
        .collect()
}

fn missing_error(scope: &KeyScope, disc_hash: &str) -> Error {
    match scope {
        KeyScope::WholeDisc => Error::WholeDiscKeyMissing,
        _ => Error::NoDiscKey {
            disc_hash: crate::hex::strip_hex_prefix(disc_hash).to_string(),
        },
    }
}

/// The body of [`KeyRing::acquire`] with an injected clock.
pub(crate) fn acquire(
    ev: &KeyEvidence,
    sampler: &mut Sampler,
    sources: &KeySourceFactory,
    opts: AcquireOptions,
    ctx: &Ctx,
    clock: &dyn Clock,
) -> Result<KeyResolution> {
    let halt = &ctx.halt;
    halt.check()?;
    // Step 1: not AACS, or nothing decrypted: no source call.
    let (Some(aacs), false) = (ev.aacs.as_ref(), ev.scope == KeyScope::None) else {
        return Ok(KeyResolution {
            keys: KeyRing::none(),
            trace: ResolutionTrace::new(),
        });
    };
    // Step 3: KS-14 [BD] §3.9.3 "Num_of_CPS_Unit field (16 bits) indicates the number of CPS
    // Units on the disc" — the declared count; `None` (unparseable) fails closed.
    let n_decl = aacs.n_declared;
    // KA9: evidence with no captured hash is still looked up by its title-key file.
    let disc_hash = if ev.media.disc_hash.is_empty() && !aacs.unit_key_ro.is_empty() {
        crate::aacs::inf::disc_hash_hex(&crate::aacs::inf::disc_hash(&aacs.unit_key_ro))
    } else {
        ev.media.disc_hash.clone()
    };
    let media = super::MediaId {
        disc_hash: disc_hash.clone(),
        ..ev.media.clone()
    };
    let seed = opts.seed.filter(|s| s.is_aacs() && s.is_for(&media));
    // Step 4: the VID, in memory only.
    let vid = aacs.vid.or(opts.vid).or(seed.and_then(|s| s.0.vid));
    let inputs = DiscInputs {
        disc_hash: disc_hash.clone(),
        volume_id: vid.unwrap_or([0u8; 16]),
        version: aacs.version,
        mkb: aacs.mkb.clone(),
        unit_key_ro: aacs.unit_key_ro.clone(),
        samples: Vec::new(),
        volume_label: aacs.volume_label.clone(),
    };
    let enc_keys: Arc<[[u8; 16]]> = crate::keysource::parse_enc_title_keys(&inputs).into();
    let built = sources();
    let n_src = built.len();
    let vid_consumer = built.iter().any(|s| s.uses_vid());
    let mut run = Run {
        halt,
        max_keys: MAX_POOL_KEYS.max(n_decl.unwrap_or(0)),
        progress: opts.liveness,
        clock,
        format: ev.container,
        sources: built,
        dead: vec![false; n_src],
        gave: vec![false; n_src],
        empties: vec![0; n_src],
        asked: vec![false; n_src],
        inputs: Arc::new(inputs),
        enc_keys,
        pool: Vec::new(),
        origin: Vec::new(),
        requests: 0,
        trace: ResolutionTrace::new(),
        km_needs_vid: false,
        first_failure: None,
    };
    if let Some(s) = seed {
        run.add_keys(&s.0.pool, "seed");
    }
    // The drive's end is the result whatever a step made of the failed read, and a sector that
    // only hangs it is damage.
    let mut reads = ScanReads::new(sampler.source()).with_halt(Some(halt));
    let result = decide(
        ev,
        &mut Sampler::new(&mut reads),
        &disc_hash,
        n_decl,
        seed,
        &mut run,
    );
    let result = reads.verdict(result);
    // Every source is dropped here: nothing can ask after `acquire` (LK7).
    let trace = std::mem::take(&mut run.trace);
    drop(run.sources);
    if let Some(out) = opts.trace {
        *out.lock().unwrap_or_else(|e| e.into_inner()) = trace.clone();
    }
    // KU J23: the VID would help only through a Km path or a source that consumes it.
    if let Some(flag) = opts.vid_would_help
        && vid.is_none()
        && (run.km_needs_vid || vid_consumer)
    {
        flag.store(true, std::sync::atomic::Ordering::SeqCst);
    }
    // The final check (Stop §6 ST-L3): a Stop during the last source call ends `Halted`,
    // never a refusal or a set.
    halt.check()?;
    let mut inner = result?;
    inner.disc_hash = disc_hash;
    inner.capacity = media.capacity;
    inner.format = media.format;
    inner.content_format = ev.container;
    inner.vid = vid;
    inner.n_decl = n_decl;
    inner.scope = ev.scope.clone();
    inner.requests = run.requests;
    tracing::info!(
        target: "freemkv::keys",
        requests = inner.requests,
        keyed = inner.keyed,
        clear = inner.clear,
        lazy = inner.lazy_pieces(),
        forensic = ?inner.forensic,
        declared = ?n_decl,
        "keys: resolved up front"
    );
    Ok(KeyResolution {
        keys: KeyRing(Arc::new(inner)),
        trace,
    })
}

// A fresh `Inner` for an AACS set with the evidence's facts, filled by the caller with the disc
// identity.
fn aacs_inner(ev: &KeyEvidence, run: &Run) -> Inner {
    let mut inner = Inner::empty();
    inner.aacs = true;
    inner.no_stream_files = ev.no_stream_files;
    inner.hidden_streams = ev.hidden_streams;
    inner.segments_hidden = ev.segments_hidden;
    inner.pool = run.pool.clone();
    inner
}

// The pieces in scope with their probes, and the forensic layout when its clip is in scope.
struct Scoped<'e> {
    ps: Vec<Probed>,
    layout: Option<&'e super::fmts::Layout>,
    clip: Vec<(u32, u32)>,
}

// KU §2.3 steps 5–7, every AACS format: the evidence's pieces, the forensic layout when its
// clip is in scope, and each piece probed by its container's own encrypted test.
fn probe_scope<'e>(ev: &'e KeyEvidence, sampler: &mut Sampler, halt: &Halt) -> Result<Scoped<'e>> {
    let (layout, clip) = scope_layout(ev);
    let segments = layout_segments(layout);
    let mut ps: Vec<Probed> = ev
        .pieces
        .iter()
        .map(|p| Probed::new(p.clone(), &segments))
        .collect();
    let mut room = MAX_SAMPLED_BYTES;
    let t0 = std::time::Instant::now();
    let before = sampler.stats();
    // HD DVD: no piece is judged by its probes (`resolve_hddvd`), so one request's samples are
    // enough, from the largest pieces first.
    let per_pack = ev.container.aacs_per_pack();
    let mut order: Vec<usize> = (0..ps.len()).collect();
    if per_pack {
        order.sort_by_key(|&i| (std::cmp::Reverse(ps[i].piece.rank), ps[i].id()));
    }
    let mut held = 0;
    for i in order {
        let p = &mut ps[i];
        let want = match per_pack {
            true => MIN_SAMPLE_UNITS.saturating_sub(held),
            false => usize::MAX,
        };
        let tp = std::time::Instant::now();
        let reads_before = sampler.stats().reads;
        p.read_until(want, sampler, ev.container, halt, &mut room)?;
        held += p.enc.len();
        tracing::debug!(
            target: "freemkv::keys",
            phase = "probe_piece",
            piece = p.id(),
            units = p.units,
            reads = sampler.stats().reads - reads_before,
            enc = p.enc.len(),
            faults = p.faults,
            elapsed_ms = tp.elapsed().as_millis() as u64,
            "piece probed"
        );
    }
    let after = sampler.stats();
    let reads = after.reads - before.reads;
    let read_ms = (after.total - before.total).as_millis() as u64;
    tracing::info!(
        target: "freemkv::keys",
        phase = "probe_scope",
        pieces = ps.len(),
        reads,
        faults = after.faults - before.faults,
        read_ms,
        avg_read_ms = read_ms.checked_div(u64::from(reads)).unwrap_or(0),
        slowest_read_ms = after.slowest.as_millis() as u64,
        elapsed_ms = t0.elapsed().as_millis() as u64,
        "sampled every piece before asking a key source"
    );
    Ok(Scoped { ps, layout, clip })
}

// The forensic segments' sectors, sorted and merged: no unit there is a unit-key sample.
fn layout_segments(layout: Option<&super::fmts::Layout>) -> Vec<(u32, u32)> {
    layout
        .map(|l| sorted_ranges(l.ranges.iter().map(|&(s, e, _)| (s, e)).collect()))
        .unwrap_or_default()
}

// The forensic layout when its clip is in scope (KU §2.3 step 6), and that clip. Reads nothing.
fn scope_layout(ev: &KeyEvidence) -> (Option<&super::fmts::Layout>, Vec<(u32, u32)>) {
    let layout = ev.fmts.as_ref();
    let clip: Vec<(u32, u32)> = layout
        .map(|l| {
            sorted_ranges(
                l.clip
                    .iter()
                    .map(|e| (e.start_lba, e.start_lba.saturating_add(e.sector_count)))
                    .collect(),
            )
        })
        .unwrap_or_default();
    let layout = layout.filter(|_| {
        ev.pieces
            .iter()
            .any(|p| p.ranges().any(|(s, e)| overlaps(&clip, s, e)))
    });
    (layout, clip)
}

/// KS-14 \[BD\] §3.9.3: one declared CPS unit is one Unit Key for every stream file, so the disc
/// is trusted as declared: the main title's samples ask the sources once, and the key that
/// opens them keys every piece in scope. No per-piece probing (32 reads a piece: minutes of
/// seeks on a many-clip disc). FMTS segment units are never samples; the segments are keyed
/// by their forensic set.
/// `None` (no ciphertext found, too little to ask with, or held keys that do not open it)
/// falls back to the probed path. No source left to ask, no key held, ciphertext in scope:
/// refused here.
fn resolve_one_unit(
    ev: &KeyEvidence,
    sampler: &mut Sampler,
    disc_hash: &str,
    seed: Option<&KeyRing>,
    run: &mut Run,
) -> Result<Option<Inner>> {
    let (layout, clip) = scope_layout(ev);
    // The disc's segments, in scope or not: the main title sampled may hold the clip.
    let segments = layout_segments(ev.fmts.as_ref());
    // With the segments hidden some samples can be forensic units, and one window can lie in a
    // segment: take the samples of several windows, and the key that opens the most.
    let wanted = match ev.segments_hidden {
        true => SAMPLE_CAP,
        false => MIN_SAMPLE_UNITS,
    };
    let samples = sampler.main_samples(ev.main.as_ref(), wanted, &segments, run.halt)?;
    if samples.is_empty() {
        return Ok(None);
    }
    // Two opened samples prove a key (rule 1), or the one when only one was found.
    let need = samples.len().min(2);
    let opener = |run: &Run| {
        run.best(&samples)
            .filter(|&(_, n)| n >= need)
            .map(|(slot, _)| slot)
    };
    let mut slot = opener(run);
    // Sample-independent sources (a local keydb) before those that need the samples.
    let mut order: Vec<usize> = (0..run.sources.len()).collect();
    order.sort_by_key(|&i| run.sources[i].answer_depends_on_samples());
    let mut tried: Vec<usize> = Vec::new();
    // A sample-dependent source passed over here for want of ciphertext.
    let mut thin = false;
    run.check_halt()?;
    for i in order {
        if slot.is_some() {
            break;
        }
        // Too little ciphertext to ask with unambiguously (KU step 9.2): the probed path decides.
        if run.sources[i].answer_depends_on_samples() && samples.len() < MIN_SAMPLE_UNITS {
            thin = true;
            continue;
        }
        run.check_halt()?;
        let mut answer = run.ask(i, &samples, false)?;
        // A service may want one key to open all it is sent, which samples of several windows can
        // rule out: ask again with one window's.
        if matches!(answer, Asked::Empty)
            && run.sources[i].answer_depends_on_samples()
            && samples.len() > MIN_SAMPLE_UNITS
        {
            run.check_halt()?;
            answer = run.ask(i, &samples[..MIN_SAMPLE_UNITS], false)?;
        }
        if let Asked::Keys(k, _) = answer {
            let who = run.sources[i].label();
            run.add_keys(&k, who);
            slot = opener(run);
        }
        tried.push(i);
    }
    let Some(slot) = slot else {
        // Sources asked, or none there, and no key held: with one declared unit nothing in scope can
        // be keyed, so refuse now, not after probing every piece. Not while a source is still unasked
        // (the probed path may find it samples), nor when no piece in scope is encrypted.
        if !thin
            && (!tried.is_empty() || run.sources.is_empty())
            && run.pool.is_empty()
            && any_encrypted(ev, sampler, &segments, run.halt)?
        {
            let failure = run.first_failure.take();
            return Err(failure.unwrap_or_else(|| missing_error(&ev.scope, disc_hash)));
        }
        // Asked already: the probed path never asks these for a base key again.
        for i in tried {
            run.empties[i] = MAX_EMPTY_ANSWERS;
        }
        return Ok(None);
    };
    let ps: Vec<Probed> = ev
        .pieces
        .iter()
        .map(|piece| {
            let mut p = Probed::new(piece.clone(), &segments);
            p.verdict = if p.units == 0 {
                Verdict::Clear
            } else {
                Verdict::Keyed(slot)
            };
            p
        })
        .collect();
    tracing::info!(
        target: "freemkv::keys",
        phase = "one_cps_unit",
        pieces = ps.len(),
        samples = samples.len(),
        "one CPS unit declared: every piece keyed by the key that opens the main title"
    );
    let mut inner = aacs_inner(ev, run);
    let forensic = match layout {
        None => None,
        Some(l) => Some(resolve_forensic(sampler, l, seed, run, ev.container)?),
    };
    build(&mut inner, ps, layout, forensic, run, clip);
    Ok(Some(inner))
}

// Whether any piece in scope holds ciphertext, the largest title's looked at first: one unit
// read is the common answer.
fn any_encrypted(
    ev: &KeyEvidence,
    sampler: &mut Sampler,
    segments: &[(u32, u32)],
    halt: &Halt,
) -> Result<bool> {
    let mut order: Vec<&Piece> = ev.pieces.iter().collect();
    order.sort_by_key(|p| (std::cmp::Reverse(p.rank), p.id()));
    for piece in order {
        let mut p = Probed::new(piece.clone(), segments);
        loop {
            // One unit is held at a time. A damaged seed says nothing of the rest: read on.
            let mut room = MAX_SAMPLED_BYTES;
            p.enc.clear();
            p.read_until(1, sampler, ev.container, halt, &mut room)?;
            if p.ciphertext(ev.container) {
                return Ok(true);
            }
            if p.enc.is_empty() {
                break;
            }
        }
    }
    Ok(false)
}

// Key `p` with the held key that opens two of its units, or its only encrypted one: a lone unit
// may be damaged, or open under a wrong key. Reads on while the units read decide nothing:
// `deep`, up to the units a request carries; else only while a held key opens one.
fn settle(
    run: &Run,
    sampler: &mut Sampler,
    p: &mut Probed,
    room: &mut usize,
    deep: bool,
) -> Result<()> {
    if p.verdict != Verdict::Ask || run.pool.is_empty() {
        return Ok(());
    }
    loop {
        let all_read = p.left.as_slice().is_empty();
        let best = run.best(&p.enc);
        if let Some((slot, n)) = best
            && (n >= 2 || (all_read && p.enc.len() == 1))
        {
            p.verdict = Verdict::Keyed(slot);
            return Ok(());
        }
        if all_read || p.enc.len() >= MIN_SAMPLE_UNITS || (!deep && best.is_none()) {
            return Ok(());
        }
        p.read_until(p.enc.len() + 1, sampler, run.format, run.halt, room)?;
    }
}

/// Several declared CPS units: each stream file sits in exactly one (KS-10), so one held key
/// opening two of a piece's units (or its only one) keys it; [`settle`] reads no more than that
/// takes. The main title's samples ask first; a piece no held key opens then asks with its own
/// units, at most `n_decl` requests that bring keys. Every piece read clear and so do the
/// forensic segments in scope: content in the clear, no source asked. `None` (an unopened piece
/// and no source asked, though there is a source or a seed's key) leaves it to the probed path.
fn resolve_per_unit(
    ev: &KeyEvidence,
    sampler: &mut Sampler,
    disc_hash: &str,
    seed: Option<&KeyRing>,
    run: &mut Run,
    n_decl: usize,
) -> Result<Option<Inner>> {
    let (layout, clip) = scope_layout(ev);
    // The disc's segments, in scope or not: the main title sampled may hold the clip.
    let segments = layout_segments(ev.fmts.as_ref());
    let mut room = MAX_SAMPLED_BYTES;
    let mut ps: Vec<Probed> = Vec::with_capacity(ev.pieces.len());
    for piece in &ev.pieces {
        let mut p = Probed::new(piece.clone(), &segments);
        // A damaged seed says nothing of the rest: read on to a unit a key could open.
        let mut n = 1;
        loop {
            p.read_until(n, sampler, ev.container, run.halt, &mut room)?;
            if p.ciphertext(ev.container) || p.enc.len() < n {
                break;
            }
            n += 1;
        }
        if p.enc.is_empty() {
            // Faults and no ciphertext found: left to the proof on arrival.
            p.verdict = if p.faults > 0 {
                Verdict::Lazy(None)
            } else {
                Verdict::Clear
            };
        }
        ps.push(p);
    }
    // The one encryption decision (`in_clear`): pieces and forensic segments in the clear ask
    // no source, forensic keys included.
    let all_clear = ps.iter().all(|p| p.verdict == Verdict::Clear);
    let (layout, clip) = match layout {
        Some(l)
            if (all_clear || reads_clear(&ps, ev.container))
                && super::fmts::segments_clear(sampler.source(), l, ev.container, run.halt)? =>
        {
            if all_clear {
                tracing::info!(target: "freemkv::keys", pieces = ps.len(), "content and forensic segments in the clear: no key source asked");
                let mut inner = aacs_inner(ev, run);
                build(&mut inner, ps, None, None, run, Vec::new());
                return Ok(Some(inner));
            }
            // Clear but for damage: no forensic keys to ask for.
            (None, Vec::new())
        }
        l => (l, clip),
    };
    for p in &mut ps {
        settle(run, sampler, p, &mut room, false)?;
    }
    // Sample-independent sources (a local keydb) give their whole answer once.
    if run.sources.iter().any(|s| !s.answer_depends_on_samples())
        && ps
            .iter()
            .any(|p| matches!(p.verdict, Verdict::Ask | Verdict::Lazy(_)))
    {
        let main = sampler.main_samples(ev.main.as_ref(), MIN_SAMPLE_UNITS, &segments, run.halt)?;
        for i in 0..run.sources.len() {
            if run.sources[i].answer_depends_on_samples() {
                continue;
            }
            run.check_halt()?;
            if let Asked::Keys(k, _) = run.ask(i, &main, false)? {
                let who = run.sources[i].label();
                run.add_keys(&k, who);
            }
        }
        for p in &mut ps {
            settle(run, sampler, p, &mut room, false)?;
        }
    }
    // Largest piece first, each unopened piece asks with its own ciphertext (topped up from its
    // title's pieces, KS-10). Only a request that brought keys counts against `n_decl`.
    let mut budget = n_decl;
    let mut thin = vec![false; ps.len()];
    let mut done = vec![false; ps.len()];
    let mut order: Vec<usize> = (0..ps.len())
        .filter(|&i| ps[i].verdict == Verdict::Ask)
        .collect();
    order.sort_by_key(|&i| (std::cmp::Reverse(ps[i].piece.rank), ps[i].id()));
    for &lead in &order {
        run.check_halt()?;
        let live = run.live();
        if budget == 0 || live.is_empty() {
            break;
        }
        if ps[lead].verdict != Verdict::Ask || done[lead] {
            continue;
        }
        // A held key may open its next units: then it needs no request.
        settle(run, sampler, &mut ps[lead], &mut room, true)?;
        if ps[lead].verdict != Verdict::Ask {
            continue;
        }
        ps[lead].read_until(MIN_SAMPLE_UNITS, sampler, ev.container, run.halt, &mut room)?;
        let mut samples: Vec<Vec<u8>> = ps[lead]
            .enc
            .iter()
            .take(MIN_SAMPLE_UNITS)
            .cloned()
            .collect();
        let mut borrowed = false;
        // KS-10: only its titles' pieces can lend it units, and a piece in no title has none.
        if !ps[lead].piece.titles.is_empty() {
            // Thin pieces lend last: a request that needs none of them is unchanged.
            let (late, first): (Vec<usize>, Vec<usize>) = order.iter().partition(|&&j| thin[j]);
            for j in first.into_iter().chain(late) {
                let want = MIN_SAMPLE_UNITS - samples.len();
                if want == 0 {
                    break;
                }
                if j == lead
                    || done[j]
                    || ps[j].verdict != Verdict::Ask
                    || !ps[j].piece.shares_title(&ps[lead].piece)
                {
                    continue;
                }
                // A held key may key the lender, which then lends nothing.
                settle(run, sampler, &mut ps[j], &mut room, true)?;
                if ps[j].verdict != Verdict::Ask {
                    continue;
                }
                ps[j].read_until(want, sampler, ev.container, run.halt, &mut room)?;
                samples.extend(ps[j].enc.iter().take(want).cloned());
                borrowed |= thin[j];
            }
        }
        if samples.len() < MIN_SAMPLE_UNITS {
            // Too little ciphertext to ask with (KU step 9.2): proven on arrival instead.
            thin[lead] = true;
            continue;
        }
        done[lead] = true;
        let mut keys = false;
        for i in live {
            run.check_halt()?;
            if let Asked::Keys(k, _) = run.ask(i, &samples, false)?
                && run.take(i, &k)
            {
                keys = true;
                settle(run, sampler, &mut ps[lead], &mut room, true)?;
                if ps[lead].verdict != Verdict::Ask {
                    break;
                }
            }
        }
        if keys {
            budget -= 1;
            for p in &mut ps {
                settle(run, sampler, p, &mut room, false)?;
            }
        } else if borrowed {
            // Too few units without the thin pieces': proven on arrival, as a thin piece is.
            thin[lead] = true;
        } else {
            // One title is one CPS unit (KS-10): no key for this piece is none for its others.
            for (j, p) in ps.iter().enumerate() {
                done[j] |= p.piece.shares_title(&ps[lead].piece);
            }
        }
    }
    let asked = run.asked.contains(&true);
    // What is still open reads on, up to a request's units, before it is judged.
    let mut refused = false;
    for &i in &order {
        if ps[i].verdict != Verdict::Ask {
            continue;
        }
        // With no key held one missing file refuses the scope: the rest need no reads.
        if refused {
            ps[i].verdict = Verdict::Missing;
            continue;
        }
        run.check_halt()?;
        settle(run, sampler, &mut ps[i], &mut room, true)?;
        let p = &mut ps[i];
        if p.verdict != Verdict::Ask {
            continue;
        }
        p.read_until(MIN_SAMPLE_UNITS, sampler, ev.container, run.halt, &mut room)?;
        // A few flagged units among clear ones, or none with a sound seed: damage, not a file
        // whose key is missing.
        let damage = p.enc.len() < MIN_SAMPLE_UNITS && (p.clear > 0 || !p.ciphertext(ev.container));
        p.verdict = match run.best(&p.enc) {
            // One unit of several opens: the reader decides from the units it reads.
            Some((slot, _)) => Verdict::Lazy(Some(slot)),
            None if thin[i] || damage => Verdict::Lazy(None),
            // No source and no key: the probed path could only refuse the same way.
            None if run.sources.is_empty() && run.pool.is_empty() && p.ciphertext(ev.container) => {
                return Err(missing_error(&ev.scope, disc_hash));
            }
            // No source to ask, only a seed's keys: the probed path decides.
            None if !asked => return Ok(None),
            None => Verdict::Missing,
        };
        refused = p.verdict == Verdict::Missing && run.pool.is_empty();
    }
    refuse_keyless(ev, run, &mut ps, layout.is_some(), disc_hash)?;
    tracing::info!(
        target: "freemkv::keys",
        phase = "per_cps_unit",
        declared = n_decl,
        pieces = ps.len(),
        "each piece keyed by the key that opens its sampled units"
    );
    let mut inner = aacs_inner(ev, run);
    let forensic = match layout {
        None => None,
        Some(l) => Some(resolve_forensic(sampler, l, seed, run, ev.container)?),
    };
    build(&mut inner, ps, layout, forensic, run, clip);
    Ok(Some(inner))
}

/// The end of both per-piece paths. A whole-disc copy blanks a piece no held key opens (counted
/// on arrival) while a held key keys another piece, or may still open one that did not read;
/// content in the clear is no such piece. What is left without a key refuses before any output:
/// with the run's first source failure, else with the read error that left no source to ask,
/// else as a missing key. Content that read clear but for damage, with no forensic layout left,
/// is not refused: what a key would open is still caught on arrival.
fn refuse_keyless(
    ev: &KeyEvidence,
    run: &mut Run,
    ps: &mut [Probed],
    forensic: bool,
    disc_hash: &str,
) -> Result<()> {
    if !forensic && reads_clear(ps, ev.container) {
        let unread = ps.iter().find(|p| p.enc.is_empty() && p.faults > 0);
        if unread.is_some() || run.first_failure.is_some() {
            tracing::warn!(
                target: "freemkv::keys",
                lba = unread.and_then(|p| p.bad).unwrap_or(0),
                code = run.first_failure.as_ref().map_or(0, Error::code),
                "what could be read is in the clear, but a file did not read or a key source failed: encrypted units found later have no key"
            );
        }
        for p in ps.iter_mut().filter(|p| p.verdict == Verdict::Missing) {
            p.verdict = Verdict::Lazy(None);
        }
        return Ok(());
    }
    let whole = ev.scope == KeyScope::WholeDisc;
    let no_key = run.pool.is_empty();
    let usable = !no_key
        && ps.iter().any(|p| match p.verdict {
            Verdict::Keyed(_) | Verdict::Lazy(Some(_)) => true,
            Verdict::Lazy(None) => p.enc.is_empty(),
            _ => false,
        });
    if whole && usable && run.first_failure.is_none() {
        let missing = ps.iter().find(|p| p.verdict == Verdict::Missing);
        let opened = ps
            .iter()
            .any(|p| matches!(p.verdict, Verdict::Keyed(_) | Verdict::Lazy(Some(_))));
        if let Some(p) = missing.filter(|_| !opened) {
            tracing::error!(
                target: "freemkv::keys",
                lba = p.id(),
                code = Error::WholeDiscKeyMissing.code(),
                "the held keys open none of the stream files that could be read: those are blanked and counted; only an unread file may still open"
            );
        }
        for p in ps.iter_mut().filter(|p| p.verdict == Verdict::Missing) {
            tracing::warn!(target: "freemkv::keys", lba = p.id(), "no held key opens this stream file: it will be blanked in the image");
            p.verdict = Verdict::Lazy(None);
        }
    }
    let Some(p) = ps.iter().find(|p| match p.verdict {
        Verdict::Missing => true,
        // KU §2.7: an empty pool on an encrypted scope is the keyless case.
        Verdict::Lazy(_) if no_key => true,
        Verdict::Lazy(None) => whole && !usable,
        _ => false,
    }) else {
        return Ok(());
    };
    let err = run
        .first_failure
        .take()
        .or_else(|| unread_error(run, ps))
        .unwrap_or_else(|| missing_error(&ev.scope, disc_hash));
    tracing::error!(target: "freemkv::keys", lba = p.id(), code = err.code(), "a stream file in scope has no key; refusing before any output");
    Err(err)
}

// The read error behind a refusal with no key held: a sample-dependent source was never asked,
// and the units that did not read would have made a request. `None`: units too few in any case.
fn unread_error(run: &Run, ps: &[Probed]) -> Option<Error> {
    let mut dependent = (0..run.sources.len())
        .filter(|&i| run.sources[i].answer_depends_on_samples())
        .peekable();
    if !run.pool.is_empty() || dependent.peek().is_none() || dependent.any(|i| run.asked[i]) {
        return None;
    }
    // The units a title's pieces could have lent each other.
    let mut lent: HashMap<usize, usize> = HashMap::new();
    for p in ps {
        for &t in &p.piece.titles {
            *lent.entry(t).or_default() += p.enc.len() + p.faults;
        }
    }
    let lba = ps.iter().find_map(|p| {
        let titles = p.piece.titles.iter().filter_map(|t| lent.get(t).copied());
        let units = titles.max().unwrap_or(p.enc.len() + p.faults);
        p.bad.filter(|_| units >= MIN_SAMPLE_UNITS)
    })?;
    Some(Error::DiscRead {
        sector: u64::from(lba),
        status: None,
        sense: None,
    })
}

// The one encryption decision, every AACS format and source (CSS makes it on its scramble
// flag): content read in the clear asks no source, whatever key files the disc declares;
// encrypted content is keyed by the format's rules, refused when no key is found.
fn decide(
    ev: &KeyEvidence,
    sampler: &mut Sampler,
    disc_hash: &str,
    n_decl: Option<usize>,
    seed: Option<&KeyRing>,
    run: &mut Run,
) -> Result<Inner> {
    // BD/UHD, FMTS included: trusted as declared (segment units are never unit-key samples).
    if !ev.container.aacs_per_pack() {
        let trusted = match n_decl {
            Some(1) => resolve_one_unit(ev, sampler, disc_hash, seed, run)?,
            Some(n) if n > 1 => resolve_per_unit(ev, sampler, disc_hash, seed, run, n)?,
            _ => None,
        };
        if let Some(inner) = trusted {
            return Ok(inner);
        }
    }
    let scoped = probe_scope(ev, sampler, run.halt)?;
    if in_clear(&scoped, sampler, ev.container, run.halt)? {
        tracing::info!(target: "freemkv::keys", pieces = scoped.ps.len(), "content in the clear: no key source asked");
        let ps: Vec<Probed> = scoped
            .ps
            .into_iter()
            .map(|p| Probed {
                verdict: Verdict::Clear,
                ..p
            })
            .collect();
        let mut inner = aacs_inner(ev, run);
        build(&mut inner, ps, None, None, run, Vec::new());
        return Ok(inner);
    }
    if ev.container.aacs_per_pack() {
        resolve_hddvd(ev, scoped, sampler, disc_hash, seed, run)
    } else {
        resolve_bd(ev, scoped, sampler, disc_hash, n_decl, seed, run)
    }
}

// Whether every piece's probes read clear (a piece with no whole unit holds no AACS unit)
// and so do the forensic segments in scope.
fn in_clear(
    scoped: &Scoped,
    sampler: &mut Sampler,
    format: ContentFormat,
    halt: &Halt,
) -> Result<bool> {
    let pieces_clear = scoped
        .ps
        .iter()
        .all(|p| p.units == 0 || (p.enc.is_empty() && p.faults == 0));
    if !pieces_clear {
        return Ok(false);
    }
    match scoped.layout {
        None => Ok(true),
        Some(l) => super::fmts::segments_clear(sampler.source(), l, format, halt),
    }
}

// `[HD]` §4.3: an HD DVD EVOBU is keyed by its CPI's `TITLE_KEY_PTR`, not by a CPS-unit map,
// so every Title Key a source gives is held under its entry number and proven on decrypted
// packs of the pieces in scope. Sources are asked until every number those packs name is held.
fn resolve_hddvd(
    ev: &KeyEvidence,
    scoped: Scoped,
    sampler: &mut Sampler,
    disc_hash: &str,
    seed: Option<&KeyRing>,
    run: &mut Run,
) -> Result<Inner> {
    let mut keys = HdKeys::default();
    let seeded: Vec<(u32, [u8; 16])> = seed
        .map(|s| {
            s.0.key_nums
                .iter()
                .copied()
                .zip(s.0.pool.iter().copied())
                .collect()
        })
        .unwrap_or_default();
    if !seeded.is_empty() {
        keys.add(ev, sampler.source(), seeded, "seed", run.halt)?;
    }
    if !keys.complete() {
        let samples = hddvd_samples(ev, &scoped.ps, sampler, run.halt)?;
        for i in 0..run.sources.len() {
            // Too few units can match a key by chance (`MIN_SAMPLE_UNITS`): such a source
            // is not asked.
            if samples.len() < MIN_SAMPLE_UNITS && run.sources[i].answer_depends_on_samples() {
                continue;
            }
            let Asked::Keys(k, idx) = run.ask(i, &samples, false)? else {
                continue;
            };
            let nums = idx.iter().map(|&i| title_key_number(ev, i));
            let given = nums.zip(k).take(MAX_POOL_KEYS).collect();
            let who = run.sources[i].label();
            keys.add(ev, sampler.source(), given, who, run.halt)?;
            if keys.complete() {
                break;
            }
        }
    }
    // With no pack read there is nothing to hold a key against: the first keys given are used.
    if !keys.complete() && (keys.held.is_empty() || keys.read()) {
        return Err(match run.first_failure.take() {
            Some(failure) => failure,
            None if keys.wrong && !keys.held.iter().any(|k| k.proven) => Error::DecryptFailed,
            None => {
                unread_error(run, &scoped.ps).unwrap_or_else(|| missing_error(&ev.scope, disc_hash))
            }
        });
    }
    let proven: Vec<usize> = (0..keys.held.len())
        .filter(|&s| keys.held[s].proven)
        .collect();
    let origin = proven.first().copied().unwrap_or(0);
    let origin = keys.held.get(origin).map(|k| k.who);
    if proven.is_empty() {
        tracing::warn!(target: "freemkv::keys", who = origin, "no decrypted HD DVD pack could be checked: keys applied unproven");
    }
    let mut inner = aacs_inner(ev, run);
    inner.best_effort = proven.is_empty();
    inner.pool = keys.held.iter().map(|k| k.key).collect();
    inner.key_nums = keys.held.iter().map(|k| k.num).collect();
    inner.origin = origin;
    inner.proven = proven;
    inner.keyed = ev.pieces.len();
    let mut ranges = Vec::new();
    for p in &ev.pieces {
        ranges.extend(p.ranges().map(|(s, e)| (s, e, 0usize)));
        inner.spans.extend(p.spans.iter().copied());
    }
    // `span_at` bisects: a fragmented file or interleaved pieces arrive out of LBA order.
    inner.spans.sort_unstable_by_key(|s| s.0);
    inner.map = Arc::new(AacsKeyMap::from_ranges(ranges));
    inner.hd_extents = Arc::from(ev.hd_extents.as_slice());
    Ok(inner)
}

// The units an HD DVD's sources are asked with: the main title's when it is in scope. Damage
// that leaves too few there is made up for with the units the probes found, and a scope with too
// few of its own with the main title's all the same: a source answers for the disc.
fn hddvd_samples(
    ev: &KeyEvidence,
    ps: &[Probed],
    sampler: &mut Sampler,
    halt: &Halt,
) -> Result<Vec<Vec<u8>>> {
    let main = main_in_scope(ev);
    let mut samples = sampler.main_samples(main, MIN_SAMPLE_UNITS, &[], halt)?;
    if samples.len() >= MIN_SAMPLE_UNITS {
        return Ok(samples);
    }
    let mut order: Vec<&Probed> = ps.iter().collect();
    order.sort_by_key(|p| (std::cmp::Reverse(p.piece.rank), p.id()));
    let probed: Vec<Vec<u8>> = order
        .into_iter()
        .flat_map(|p| p.enc.iter().cloned())
        .take(MIN_SAMPLE_UNITS)
        .collect();
    if probed.len() > samples.len() {
        samples = probed;
    }
    if samples.len() < MIN_SAMPLE_UNITS && main.is_none() {
        let disc = sampler.main_samples(ev.main.as_ref(), MIN_SAMPLE_UNITS, &[], halt)?;
        if disc.len() > samples.len() {
            samples = disc;
        }
    }
    Ok(samples)
}

// The main title, when a piece in scope holds any of it.
fn main_in_scope(ev: &KeyEvidence) -> Option<&MainTitle> {
    ev.main.as_ref().filter(|m| {
        let ranges = sorted_ranges(
            m.extents
                .iter()
                .map(|e| (e.start_lba, e.start_lba.saturating_add(e.sector_count)))
                .collect(),
        );
        ev.pieces
            .iter()
            .any(|p| p.ranges().any(|(s, e)| overlaps(&ranges, s, e)))
    })
}

// A source's key `idx` is its position among the title-key file's present entries
// (`UnitKey::idx`); the VTKF entry number (`TITLE_KEY_PTR`) is that entry's slot.
fn title_key_number(ev: &KeyEvidence, idx: u32) -> u32 {
    ev.aacs
        .as_ref()
        .and_then(|a| crate::aacs::inf::parse_vtkf(&a.unit_key_ro))
        .and_then(|f| f.encrypted_keys.get(idx as usize).map(|k| k.0))
        .unwrap_or(idx.saturating_add(1))
}

// Sectors read per HD DVD proof window, the windows spread over the main title, and the most
// windows read over all pieces.
const HD_PROOF_SECTORS: u32 = 2048;
const HD_PROOF_WINDOWS: u64 = 3;
const HD_PROOF_MAX_WINDOWS: usize = 12;
// A window that does not read is read again in pieces this long, until this many of them, over
// all windows, have failed.
const HD_PROOF_RETRY_SECTORS: u32 = 32;
const HD_PROOF_MAX_FAULTS: usize = 8;

// A Title Key held for an HD DVD, under the entry number its packs name it by.
struct HdKey {
    num: u32,
    key: [u8; 16],
    who: &'static str,
    // It opened packs that name it, not only packs nothing can check.
    proven: bool,
    // A key it came with did.
    vouched: bool,
}

// The Title Keys gathered from the sources, each judged on the packs in scope.
#[derive(Default)]
struct HdKeys {
    held: Vec<HdKey>,
    // Read once, with the first keys to judge.
    packs: Option<HdPacks>,
    // A key that does not open the packs naming its number was given.
    wrong: bool,
}

impl HdKeys {
    // Every Title Key the packs name is held.
    fn complete(&self) -> bool {
        !self.held.is_empty()
            && self.packs.as_ref().is_some_and(|p| {
                p.read
                    && p.named
                        .iter()
                        .all(|n| self.held.iter().any(|k| k.num == *n))
            })
    }

    // Any pack was read.
    fn read(&self) -> bool {
        self.packs.as_ref().is_some_and(|p| p.read)
    }

    // Take `who`'s keys, but for those that fail the packs naming them. A set that only fails is
    // another disc's: none of it is taken, not even the keys no pack names. Nor is a set of such
    // keys alone: nothing checks them, and the rip would decrypt with a wrong one unnoticed.
    fn add(
        &mut self,
        ev: &KeyEvidence,
        reader: &mut dyn SectorSource,
        mut keys: Vec<(u32, [u8; 16])>,
        who: &'static str,
        halt: &Halt,
    ) -> Result<()> {
        if self.packs.is_none() {
            self.packs = Some(HdPacks::read(ev, reader, halt)?);
        }
        let Some(packs) = &self.packs else {
            return Ok(());
        };
        // A key that comes alone is numbered by its position only: its packs know better.
        if let &[(_, key)] = keys.as_slice() {
            let opened: Vec<(u32, [u8; 16])> = packs
                .named
                .iter()
                .filter(|&&n| packs.tally(n, &key).proves())
                .map(|&n| (n, key))
                .collect();
            if !opened.is_empty() {
                keys = opened;
            }
        }
        let tallies: Vec<Tally> = keys.iter().map(|(n, k)| packs.tally(*n, k)).collect();
        let proven = tallies.iter().any(|t| t.proves());
        // In a set that opens the disc, one odd pack does not make a key wrong.
        let floor = if proven { 2 } else { 1 };
        let wrong = tallies.iter().filter(|t| t.fails(floor)).count();
        if wrong > 0 {
            self.wrong = true;
            tracing::warn!(target: "freemkv::keys", who, keys = keys.len(), wrong, code = crate::error::E_DECRYPT_FAILED, "Title Keys that do not open the HD DVD's packs were given: ignored");
            if !proven {
                return Ok(());
            }
        }
        let named = |n: &u32| packs.named.binary_search(n).is_ok();
        if !packs.named.is_empty() && !keys.iter().any(|(n, _)| named(n)) {
            tracing::warn!(target: "freemkv::keys", who, keys = keys.len(), "no HD DVD pack read names a Title Key this source gave: ignored");
            return Ok(());
        }
        for ((num, key), t) in keys.into_iter().zip(tallies) {
            if t.fails(floor) {
                continue;
            }
            let new = HdKey {
                num,
                key,
                who,
                proven: t.proves(),
                vouched: proven,
            };
            match self.held.iter_mut().find(|k| k.num == num) {
                Some(old) if (new.proven, new.vouched) > (old.proven, old.vouched) => *old = new,
                Some(_) => {}
                None => self.held.push(new),
            }
        }
        Ok(())
    }
}

// How the packs naming one Title Key verified under a key.
#[derive(Clone, Copy, Default)]
struct Tally {
    opened: usize,
    failed: usize,
}

impl Tally {
    fn proves(self) -> bool {
        self.opened > self.failed
    }

    fn fails(self, floor: usize) -> bool {
        self.failed >= floor.max(self.opened)
    }
}

// The encrypted packs of a few windows over the pieces in scope, each with the CPI its EVOBU's
// NV_PCK gives (`[HD]` §4.3.4).
#[derive(Default)]
struct HdPacks {
    // Each read, with its first sector.
    bufs: Vec<(u32, Vec<u8>)>,
    // (index in `bufs`, pack in it, its CPI).
    packs: Vec<(usize, usize, Cpi)>,
    // The Title Key numbers the packs name, sorted.
    named: Vec<u32>,
    // Any window read.
    read: bool,
}

impl HdPacks {
    fn read(ev: &KeyEvidence, reader: &mut dyn SectorSource, halt: &Halt) -> Result<Self> {
        let mut out = HdPacks::default();
        let mut faults = 0;
        for (lba, sectors) in proof_windows(ev) {
            halt.check()?;
            out.window(reader, lba, sectors, &mut faults, halt)?;
        }
        out.named = out.packs.iter().map(|p| p.2.title_key_ptr()).collect();
        out.named.sort_unstable();
        out.named.dedup();
        Ok(out)
    }

    // One window; around a bad sector, in smaller reads.
    fn window(
        &mut self,
        reader: &mut dyn SectorSource,
        lba: u32,
        sectors: u32,
        faults: &mut usize,
        halt: &Halt,
    ) -> Result<()> {
        let mut cpi = None;
        if self.chunk(reader, lba, sectors, &mut cpi)? || sectors <= HD_PROOF_RETRY_SECTORS {
            return Ok(());
        }
        let mut at = 0;
        while at < sectors && *faults < HD_PROOF_MAX_FAULTS {
            halt.check()?;
            let n = (sectors - at).min(HD_PROOF_RETRY_SECTORS);
            if !self.chunk(reader, lba.saturating_add(at), n, &mut cpi)? {
                *faults += 1;
            }
            at += n;
        }
        Ok(())
    }

    // Read `sectors` at `lba` and keep their encrypted packs; `cpi` is the one in force before
    // them, then after them. `false`: the read failed.
    fn chunk(
        &mut self,
        reader: &mut dyn SectorSource,
        lba: u32,
        sectors: u32,
        cpi: &mut Option<Cpi>,
    ) -> Result<bool> {
        let mut buf = vec![0u8; sectors as usize * PACK_LEN];
        let got = match reader.read_sectors(lba, sectors as u16, &mut buf, false) {
            Ok(got) => got.min(buf.len()),
            Err(e) if super::evidence::fatal_read_of(reader, &e) => return Err(e),
            Err(_) => {
                *cpi = None;
                return Ok(false);
            }
        };
        let b = self.bufs.len();
        for (i, pack) in buf[..got].as_chunks::<PACK_LEN>().0.iter().enumerate() {
            // A lost sector may have been the next NV_PCK: what follows names no key until one comes.
            if crate::aacs::hddvd::is_hole(pack) {
                *cpi = None;
                continue;
            }
            let kind = classify(pack);
            if let PackKind::Nav(c) = kind {
                *cpi = c;
            } else if let Some(c) = *cpi
                && needs_key(kind, Some(&c))
                && c.key_vf() == 0b10
            {
                self.packs.push((b, i, c));
            }
        }
        if got < buf.len() {
            // An NV_PCK may be among the sectors that did not come.
            *cpi = None;
        }
        self.read |= got >= PACK_LEN;
        self.bufs.push((lba, buf));
        Ok(true)
    }

    // Decrypt the packs naming Title Key `num` with `key` and judge them by
    // `hddvd::payload_check`: a wrong key leaves bytes 128.. random, so a structural test
    // passes about once in 2^16.
    fn tally(&self, num: u32, key: &[u8; 16]) -> Tally {
        let mut t = Tally::default();
        let mut bad = std::collections::HashSet::new();
        let cipher = crate::aacs::crypto::new_cipher_for(key);
        for (b, i, c) in self.packs.iter().filter(|p| p.2.title_key_ptr() == num) {
            let mut plain = self.bufs[*b].1[i * PACK_LEN..(i + 1) * PACK_LEN].to_vec();
            decrypt_pack_with(&mut plain, &cipher, c);
            match payload_check(&plain) {
                Some(true) => t.opened += 1,
                // Windows may overlap: one damaged pack is one failure.
                Some(false) => {
                    t.failed += usize::from(bad.insert(self.bufs[*b].0.saturating_add(*i as u32)));
                }
                None => {}
            }
        }
        t
    }
}

// Where the packs that prove an HD DVD's keys are read, as (lba, sectors): over the main title,
// or over the largest piece when that is out of scope, then in the middle of each piece no
// window touched yet, largest first.
fn proof_windows(ev: &KeyEvidence) -> Vec<(u32, u32)> {
    let mut out = main_in_scope(ev)
        .map(|m| spread_windows(&m.extents, HD_PROOF_WINDOWS))
        .unwrap_or_default();
    let mut order: Vec<&Piece> = ev.pieces.iter().collect();
    order.sort_by_key(|p| (std::cmp::Reverse(p.rank), p.id()));
    for p in order {
        if out.len() >= HD_PROOF_MAX_WINDOWS {
            break;
        }
        let touched = |&(lba, n): &(u32, u32)| {
            p.ranges()
                .any(|(s, e)| s < lba.saturating_add(n) && lba < e)
        };
        if out.iter().any(touched) {
            continue;
        }
        let extents: Vec<Extent> = p
            .ranges()
            .map(|(s, e)| Extent {
                start_lba: s,
                sector_count: e - s,
            })
            .collect();
        let n = if out.is_empty() { HD_PROOF_WINDOWS } else { 1 };
        out.extend(spread_windows(&extents, n));
    }
    out
}

// `n` windows spread evenly over `extents`.
fn spread_windows(extents: &[Extent], n: u64) -> Vec<(u32, u32)> {
    let total: u64 = extents.iter().map(|e| u64::from(e.sector_count)).sum();
    (0..n)
        .filter_map(|w| sector_at(extents, total * (2 * w + 1) / (2 * n)))
        .map(|(lba, left)| (lba, left.min(HD_PROOF_SECTORS)))
        .collect()
}

// The sector `off` sectors into `extents`, and how many sectors of its extent follow it.
fn sector_at(extents: &[Extent], mut off: u64) -> Option<(u32, u32)> {
    for e in extents {
        let n = u64::from(e.sector_count);
        if off < n {
            let lba = u64::from(e.start_lba) + off;
            return Some((u32::try_from(lba).ok()?, (n - off) as u32));
        }
        off -= n;
    }
    None
}

// KU §2.3 steps 8–14 for BD/UHD content not in the clear, over `probe_scope`'s probes.
fn resolve_bd(
    ev: &KeyEvidence,
    scoped: Scoped,
    sampler: &mut Sampler,
    disc_hash: &str,
    n_decl: Option<usize>,
    seed: Option<&KeyRing>,
    run: &mut Run,
) -> Result<Inner> {
    let format = ev.container;
    let Scoped {
        mut ps,
        layout,
        clip,
    } = scoped;
    // Clear but for damage, the forensic segments too: no forensic keys to ask for.
    let clear = layout.filter(|_| reads_clear(&ps, format));
    let (layout, clip) = match clear {
        Some(l) if super::fmts::segments_clear(sampler.source(), l, format, run.halt)? => {
            (None, Vec::new())
        }
        _ => (layout, clip),
    };
    // Step 8: sample-independent sources, once, with the main title's samples.
    let needs_keys = ps
        .iter()
        .any(|p| p.units > 0 && (!p.enc.is_empty() || p.faults > 0));
    if needs_keys {
        let main = ev.main.as_ref().map(|t| {
            sorted_ranges(
                t.extents
                    .iter()
                    .map(|e| (e.start_lba, e.start_lba.saturating_add(e.sector_count)))
                    .collect(),
            )
        });
        let samples: Vec<Vec<u8>> = ps
            .iter()
            .filter(|p| {
                main.as_ref()
                    .is_none_or(|m| p.ranges().any(|(s, e)| overlaps(m, s, e)))
            })
            .flat_map(|p| p.enc.iter().take(MIN_SAMPLE_UNITS))
            .take(SAMPLE_CAP)
            .cloned()
            .collect();
        for i in 0..run.sources.len() {
            if run.sources[i].answer_depends_on_samples() {
                continue;
            }
            if let Asked::Keys(k, _) = run.ask(i, &samples, false)? {
                let who = run.sources[i].label();
                run.add_keys(&k, who);
            }
        }
    }
    // Step 9: verdicts from the pool, then rule 2 for the rest, largest title first.
    for p in &mut ps {
        p.verdict = run.judge(p);
    }
    let mut order: Vec<usize> = (0..ps.len())
        .filter(|&i| ps[i].verdict == Verdict::Ask)
        .collect();
    order.sort_by_key(|&i| (std::cmp::Reverse(ps[i].piece.rank), ps[i].id()));
    // Step 11: sample-dependent requests that bring keys ≤ n_decl (or the number of pieces, when
    // the file declares none or does not parse).
    let mut budget = n_decl.filter(|&n| n > 0).unwrap_or(ps.len());
    // Pieces of a title whose other piece got no key from any source (KS-10).
    let mut covered = vec![false; ps.len()];
    // Pieces that had too few units to ask with.
    let mut thin = vec![false; ps.len()];
    for &i in &order {
        run.check_halt()?;
        let v = run.judge(&ps[i]);
        if v != Verdict::Ask {
            ps[i].verdict = v;
            continue;
        }
        let (samples, borrowed) = borrow_samples(run, &ps, i, &|j| thin[j] && !covered[j]);
        let live = run.live();
        let barred = covered[i] || budget == 0 || live.is_empty();
        if samples.len() < MIN_SAMPLE_UNITS || (borrowed && barred) {
            thin[i] = true;
            // Step 9.2: too little ciphertext to ask with: Lazy, proven on arrival.
            ps[i].verdict = Verdict::Lazy(run.best(&ps[i].enc).map(|b| b.0));
            continue;
        }
        if barred {
            ps[i].verdict = Verdict::Missing;
            continue;
        }
        let mut keys = false;
        for s in live {
            if let Asked::Keys(k, _) = run.ask(s, &samples, false)?
                && run.take(s, &k)
            {
                keys = true;
                if run.judge(&ps[i]) != Verdict::Ask {
                    break;
                }
            }
        }
        if keys {
            budget -= 1;
        } else if !borrowed {
            for (j, p) in ps.iter().enumerate() {
                covered[j] |= p.piece.shares_title(&ps[i].piece);
            }
        }
        // Proven on this piece's own units: ≥ 2 → Keyed; an unopened unit → Missing. A piece
        // with a single own `Enc` unit that the answer opens stays Lazy (J21).
        ps[i].verdict = match run.judge(&ps[i]) {
            // Asked with thin pieces' units only: proven on arrival, as they are.
            Verdict::Ask if borrowed => Verdict::Lazy(run.best(&ps[i].enc).map(|b| b.0)),
            Verdict::Ask => Verdict::Missing,
            v => v,
        };
    }
    apply_single_unit_rule(run, &mut ps, n_decl, layout.is_some())?;
    refuse_keyless(ev, run, &mut ps, layout.is_some(), disc_hash)?;
    let mut inner = aacs_inner(ev, run);
    // Step 6 (continued): forensic keys, reused from the seed or anchored once.
    let forensic = match layout {
        None => None,
        Some(l) => Some(resolve_forensic(sampler, l, seed, run, format)?),
    };
    build(&mut inner, ps, layout, forensic, run, clip);
    Ok(inner)
}

// Step 9.2: this piece's unopened `Enc` units first, topped up from other unopened pieces
// of the same playlist, never across playlists (SG23). `true`: thin pieces had to lend.
fn borrow_samples(
    run: &Run,
    ps: &[Probed],
    i: usize,
    thin: &dyn Fn(usize) -> bool,
) -> (Vec<Vec<u8>>, bool) {
    // KS-10 [BD] §3.9.2: "All AV stream files that are referred to by one Title are included
    // in the same CPS Unit" — so only pieces sharing a title may lend units.
    let unopened = |p: &Probed| -> Vec<Vec<u8>> {
        p.enc
            .iter()
            .filter(|u| !(0..run.pool.len()).any(|s| run.opens(u, s)))
            .cloned()
            .collect()
    };
    let mut out = unopened(&ps[i]);
    for (j, q) in ps.iter().enumerate() {
        if out.len() >= SAMPLE_CAP {
            break;
        }
        if j == i || q.verdict != Verdict::Ask || !q.piece.shares_title(&ps[i].piece) {
            continue;
        }
        out.extend(unopened(q));
    }
    // Too few to ask with: units of pieces that were too short to ask for themselves.
    let borrowed = out.len() < MIN_SAMPLE_UNITS;
    for (j, q) in ps.iter().enumerate() {
        if out.len() >= MIN_SAMPLE_UNITS {
            break;
        }
        if j != i && thin(j) && q.piece.shares_title(&ps[i].piece) {
            out.extend(unopened(q));
        }
    }
    out.truncate(SAMPLE_CAP);
    (out, borrowed)
}

// Step 10: the `n_decl == 1` rule.
fn apply_single_unit_rule(
    run: &mut Run,
    ps: &mut [Probed],
    n_decl: Option<usize>,
    forensic: bool,
) -> Result<()> {
    // KS-14 [BD] §3.9.3: "Num_of_CPS_Unit field (16 bits) indicates the number of CPS Units
    // on the disc" — with one declared, a key proven on one piece keys them all.
    if n_decl != Some(1) {
        return Ok(());
    }
    // A damaged seed on a clear disc is no evidence of a wrong key.
    if !forensic && reads_clear(ps, run.format) {
        return Ok(());
    }
    if let Some(slot) = ps.iter().find_map(|p| match p.verdict {
        Verdict::Keyed(s) => Some(s),
        _ => None,
    }) {
        for p in ps.iter_mut() {
            // J22 ("never guessed"; J21 parity): keyed only on step 9's evidence, the key
            // opening every Enc probe, two or more (or one of a one-unit piece); else Lazy.
            let opens_all = !p.enc.is_empty() && p.enc.iter().all(|u| run.opens(u, slot));
            let enough = p.enc.len() >= 2 || p.units == 1;
            match p.verdict {
                Verdict::Lazy(_) if opens_all && enough => p.verdict = Verdict::Keyed(slot),
                Verdict::Lazy(_) if opens_all || p.enc.is_empty() => {
                    p.verdict = Verdict::Lazy(Some(slot));
                }
                _ => {}
            }
        }
        return Ok(());
    }
    let any_enc = ps.iter().any(|p| !p.enc.is_empty());
    let any_opened = ps
        .iter()
        .flat_map(|p| &p.enc)
        .any(|u| (0..run.pool.len()).any(|s| run.opens(u, s)));
    if any_enc && !run.pool.is_empty() && !any_opened {
        tracing::error!(
            target: "freemkv::keys",
            code = crate::error::E_DECRYPT_FAILED,
            "one CPS unit declared and the held key opens none of the ciphertext: wrong key"
        );
        // A source that failed may hold the right one: its failure is what to act on.
        return Err(run.first_failure.take().unwrap_or(Error::DecryptFailed));
    }
    Ok(())
}

// The forensic outcome: resolved keys and phases, or Pending.
enum Forensic {
    Resolved(Vec<[u8; 16]>, HashMap<u16, Phase>),
    Pending,
}

fn resolve_forensic(
    sampler: &mut Sampler,
    layout: &super::fmts::Layout,
    seed: Option<&KeyRing>,
    run: &mut Run,
    format: ContentFormat,
) -> Result<Forensic> {
    if layout.unresolved {
        return Err(Error::FmtsKeyMissing);
    }
    let covers = |s: &KeyRing| {
        (layout.ranges.iter()).all(|&(_, _, i)| i > 0 && usize::from(i) <= s.0.fmts_keys.len())
    };
    if let Some(s) = seed.filter(|s| s.0.forensic == ForensicState::Resolved && covers(s)) {
        return Ok(Forensic::Resolved(
            s.0.fmts_keys.clone(),
            s.0.fmts_phases.clone(),
        ));
    }
    let halt = run.halt;
    // A failed request is kept as the run's first failure, not returned per batch.
    let mut ask = |batch: &[Vec<u8>]| -> Result<Option<Vec<[u8; 16]>>> {
        for i in 0..run.sources.len() {
            if let Asked::Keys(k, _) = run.ask(i, batch, true)? {
                return Ok(Some(k));
            }
        }
        Ok(None)
    };
    let keys = match super::fmts::anchor(sampler.source(), layout, Some(halt), &mut ask)? {
        super::fmts::Anchor::Keys(mut k) => {
            // A key past the last index the table names opens nothing: a source cannot flood
            // the set, and any real table's keys fit.
            let last = layout.ranges.iter().map(|r| r.2).max().unwrap_or(0);
            k.truncate(usize::from(last));
            k
        }
        super::fmts::Anchor::Pending => {
            let why = if layout.segments.iter().any(|s| s.index == 1) {
                "no index-1 anchor batch read as ciphertext"
            } else {
                "the segment table has no addressable index-1 segment"
            };
            tracing::warn!(target: "freemkv::keys", why, "fmts: forensic keys pending");
            return Ok(Forensic::Pending);
        }
        super::fmts::Anchor::Missing => {
            return Err(run.first_failure.take().unwrap_or(Error::FmtsKeyMissing));
        }
    };
    // Every segment must map to a held index key; a hole would fall to the base key.
    if layout
        .ranges
        .iter()
        .any(|&(_, _, idx)| idx == 0 || idx as usize > keys.len())
    {
        return Err(run.first_failure.take().unwrap_or(Error::FmtsKeyMissing));
    }
    match super::fmts::phases(sampler.source(), layout, &keys, format, Some(halt))? {
        Some(p) => Ok(Forensic::Resolved(keys, p)),
        None => Err(run.first_failure.take().unwrap_or(Error::FmtsKeyMissing)),
    }
}

// Step 14: maps from Keyed pieces (and the forensic ranges); arrival pieces for the rest.
fn build(
    inner: &mut Inner,
    ps: Vec<Probed>,
    layout: Option<&super::fmts::Layout>,
    forensic: Option<Forensic>,
    run: &Run,
    clip: Vec<(u32, u32)>,
) {
    let base = run.pool.len();
    let mut ranges: Vec<(u32, u32, usize, Phase)> = Vec::new();
    let mut seg_ranges: Vec<(u32, u32, usize, Phase)> = Vec::new();
    if let (Some(l), Some(f)) = (layout, &forensic) {
        inner.forensic_clip = clip.clone();
        inner.segments = sorted_ranges(l.ranges.iter().map(|&(s, e, _)| (s, e)).collect());
        match f {
            Forensic::Pending => inner.forensic = ForensicState::Pending,
            Forensic::Resolved(keys, phases) => {
                inner.forensic = ForensicState::Resolved;
                inner.fmts_keys = keys.clone();
                inner.fmts_phases = phases.clone();
                for &(s, e, idx) in &l.ranges {
                    let slot = base + (idx as usize).saturating_sub(1);
                    if (idx as usize) <= keys.len() && idx > 0 {
                        let phase = phases.get(&idx).copied().unwrap_or(Phase::Verify);
                        seg_ranges.push((s, e, slot, phase));
                    }
                }
            }
        }
    }
    // Sorted and merged once: every piece's gaps are filled around the same cuts.
    let cuts = crate::keys::fmts::gap_cuts(&seg_ranges);
    let mut proven = Vec::new();
    for p in ps {
        inner.spans.extend(p.piece.spans.iter().copied());
        match p.verdict {
            Verdict::Keyed(slot) => {
                inner.keyed += 1;
                if !proven.contains(&slot) {
                    proven.push(slot);
                }
                inner.origin = inner.origin.or(run.origin.get(slot).copied());
                // The segment table is hidden: a unit this key does not open is a forensic one,
                // or damage. The proof on arrival checks each, blanks and counts it.
                if inner.segments_hidden && run.format == ContentFormat::BdTs {
                    let id = p.id();
                    inner.proofs.set(id, super::Proof::Proven(slot));
                    inner.arrival.push(ArrivalPiece {
                        id,
                        spans: p.piece.spans,
                        candidate: Some(slot),
                        clear: false,
                    });
                    continue;
                }
                let extents: Vec<Extent> = p
                    .ranges()
                    .map(|(s, e)| Extent {
                        start_lba: s,
                        sector_count: e - s,
                    })
                    .collect();
                // Base content around the forensic segments keeps the piece's own key (K-3).
                ranges.extend(crate::keys::fmts::fill_gaps(&extents, &cuts, slot));
            }
            Verdict::Clear | Verdict::Lazy(_) => {
                if p.verdict == Verdict::Clear {
                    inner.clear += 1;
                } else {
                    inner.lazy.extend(p.ranges());
                }
                // An HD DVD has no proof on arrival: its pack decrypt refuses what no key
                // covers (E7013).
                if run.format == ContentFormat::BdTs {
                    inner.arrival.push(ArrivalPiece {
                        id: p.id(),
                        // Moved, not cloned: `ps` is consumed and `inner.spans` copied above.
                        spans: p.piece.spans,
                        candidate: match p.verdict {
                            Verdict::Lazy(c) => c,
                            _ => None,
                        },
                        clear: p.verdict == Verdict::Clear,
                    });
                }
            }
            Verdict::Missing | Verdict::Ask => {}
        }
    }
    inner.lazy = sorted_ranges(std::mem::take(&mut inner.lazy));
    inner.spans.sort_unstable_by_key(|s| s.0);
    inner.proven = proven;
    ranges.extend(seg_ranges);
    ranges.sort_unstable_by_key(|r| r.0);
    inner.map = Arc::new(AacsKeyMap::from_ranges_phased(ranges));
}

#[cfg(test)]
#[path = "resolve_tests.rs"]
mod tests;
