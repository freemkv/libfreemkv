//! Keys up front, memory only (keys-upfront design, KU; pipeline design §2.6).
//!
//! [`KeyRing::acquire`] is the one place that asks a [`crate::KeySource`] for keys. It
//! takes [`KeyEvidence`] (what the source can tell: identity, AACS structures, pieces) and
//! a [`Sampler`] over that source, never a `Disc`; [`KeyEvidence::from_disc`] builds the
//! evidence from a scanned disc. It runs once per rip, before any output, over the rip's
//! [`KeyScope`]. It proves each
//! held key against real ciphertext of each stream file (a *piece*), counting CPS units by
//! the DECLARED `Num_of_CPS_Unit` (KS-14), never by the keys held. The result is an
//! immutable, in-memory set: keys and the disc's Volume ID live in it for this rip only,
//! behind a redacting `Debug`, with no byte or VID accessor and no `Serialize`.
//!
//! A piece that could not be proven up front is *Lazy*: its readers prove a held key on it the
//! first time it is read (see `arrival`). A unit no held key opens is damage, blanked and
//! counted, in an image or folder copy and where a held key opens a unit beside it; otherwise
//! a title stops, E7022.

mod arrival;
pub(crate) mod evidence;
mod fmts;
#[cfg(doctest)]
mod public_api_cannot_decrypt_aacs;
mod resolve;
#[cfg(test)]
mod tests;

pub(crate) use arrival::Arrival;
pub use evidence::{KeyEvidence, MediaId, Piece, Sampler};
#[cfg(test)]
pub(crate) use resolve::whole_disc_pieces;

// Range comparisons made on this thread.
#[cfg(test)]
thread_local! {
    pub(crate) static STEPS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

#[inline]
fn step() {
    #[cfg(test)]
    STEPS.with(|n| n.set(n.get() + 1));
}

use crate::aacs::trace::ResolutionTrace;
use crate::ctx::Ctx;
use crate::decrypt::{AacsKeyMap, DecryptKeys};
use crate::disc::{ContentFormat, Disc, DiscFormat};
use crate::error::{Error, Result};
use crate::halt::{Halt, Liveness};
use crate::sector::{DecryptingSectorSource, SectorSource};
use crate::session::KeySourceFactory;
use crate::whole_disc::{UnitSpan, WholeDiscReader};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

// Each content file's extents, and the sector of a cut content folder.
type ContentFiles = (Vec<Vec<(u32, u32)>>, Option<u32>);

// A test's own phased map; map construction stays in `keys` (KU §2.2).
#[cfg(test)]
pub(crate) fn test_key_map(
    ranges: Vec<(u32, u32, usize, crate::decrypt::Phase)>,
) -> Arc<AacsKeyMap> {
    Arc::new(AacsKeyMap::from_ranges_phased(ranges))
}

// `src` reading through a test's map, for the tests outside `keys`.
#[cfg(test)]
pub(crate) fn test_keyed_source<S: SectorSource>(
    src: DecryptingSectorSource<S>,
    map: Arc<AacsKeyMap>,
) -> DecryptingSectorSource<S> {
    src.keyed_for_test(map)
}

/// What a rip decrypts, and so what `acquire` must key (KU §2.5).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum KeyScope {
    /// Nothing is decrypted (a raw copy): no key-source call at all.
    None,
    /// These titles (indices into `Disc::titles`): an MKV/M2TS/MP4/demux rip.
    Titles(Vec<usize>),
    /// Every stream file: a decrypted ISO or folder.
    WholeDisc,
}

/// Options for [`KeyRing::acquire`]. The stop token is the run's [`Ctx`].
#[derive(Default)]
pub struct AcquireOptions<'a> {
    /// A ring this rip already holds (e.g. from `info` or the scan): its keys join the pool
    /// first, and its in-memory VID is used when the evidence has none (KU §5.4).
    pub seed: Option<&'a KeyRing>,
    /// An in-memory VID the caller re-read from the drive (KU §4.2). Never written.
    pub vid: Option<[u8; 16]>,
    /// Set when no VID was in hand and one would help (KU J23): a source reported a Media
    /// Key it could not finish without the VID (`KeyNode::NoVid`), or a configured source
    /// [`uses_vid`](crate::KeySource::uses_vid). Never cleared.
    pub vid_would_help: Option<&'a std::sync::atomic::AtomicBool>,
    /// Filled with the per-source walk on `Ok` and on `Err` alike, so a refusal still says
    /// which source answered what. It holds labels, node enums and counts, never key bytes.
    pub trace: Option<&'a Mutex<ResolutionTrace>>,
    /// The op's progress (stop design §2.1, T29): every source call, and each wait before
    /// a retry, runs [`busy`](Liveness::busy) on it, and each source's ctx hands it out.
    pub liveness: Option<&'a Liveness>,
}

/// The outcome of [`KeyRing::acquire`]: the ring, plus the per-source walk.
pub struct KeyResolution {
    pub keys: KeyRing,
    pub trace: ResolutionTrace,
}

/// Which held key opened a piece on arrival.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Proof {
    /// The key opened the piece's unit and a partner unit.
    Proven(usize),
    /// The key opened the unit at this LBA with no readable partner; a different readable
    /// unit confirms it (a re-read of the same unit is not independent).
    Provisional(usize, u32),
}

/// The rip's in-memory record of on-arrival proofs (KU §2.4, J2, J16): which HELD key
/// opened a piece. It never adds a key and is never written. The set owns one, shared by
/// every clone of the set and handed to each reader the set builds, so later passes and
/// the mux reuse a proof instead of side-reading again.
#[derive(Clone, Default)]
pub struct ProofCache(Arc<Mutex<HashMap<u32, Proof>>>);

impl ProofCache {
    /// Pieces with a recorded proof.
    pub fn len(&self) -> usize {
        self.lock().len()
    }

    /// No proof recorded yet.
    pub fn is_empty(&self) -> bool {
        self.lock().is_empty()
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<u32, Proof>> {
        self.0.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub(crate) fn get(&self, piece: u32) -> Option<Proof> {
        self.lock().get(&piece).copied()
    }

    // A proof only moves forward: a reader that began before another one proved the piece must
    // not put `Provisional` back.
    pub(crate) fn set(&self, piece: u32, proof: Proof) {
        let mut map = self.lock();
        let proven = matches!(map.get(&piece), Some(Proof::Proven(_)));
        if !(proven && matches!(proof, Proof::Provisional(..))) {
            map.insert(piece, proof);
        }
    }
}

impl std::fmt::Debug for ProofCache {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ProofCache")
            .field("pieces", &self.len())
            .finish()
    }
}

/// The forensic (AACS 2.1 FMTS) state of a set (KU §5).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ForensicState {
    /// No forensic clip in scope, or none that is known: every segment read clear, or damage
    /// hides the segment table or its clip. The log warns then, and a rip blanks and counts the
    /// units the unit key does not open.
    None,
    /// The index keys and each index's phase are held.
    Resolved,
    /// No index-1 anchor batch read as ciphertext: its reads faulted, or it lies in a hole an
    /// image copy filled. The keys are asked for once more from the recovered image (KU §5.4); a
    /// table with no addressable index-1 segment stays pending.
    Pending,
}

/// A set's shape, for the front end's status line and the qa log (KU §7.6). No key bytes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KeySetStatus {
    /// Distinct held keys proven on a piece.
    pub proven: usize,
    /// `Num_of_CPS_Unit` of the disc's title-key file (KS-14); `None` if unparseable.
    pub declared: Option<usize>,
    /// Pieces keyed by a held key: a proven one, or with `best_effort` an unproven one.
    pub keyed: usize,
    /// Pieces whose every probe read clear.
    pub clear: usize,
    /// Pieces left to the on-arrival proof.
    pub lazy: usize,
    pub forensic: ForensicState,
    /// The `label()` of the source whose key keyed the first keyed piece (`"seed"` for a
    /// key the seed set held).
    pub origin: Option<&'static str>,
    /// HD DVD: the Title Keys were applied without proof, as no pack could be checked (KU §2.6).
    pub best_effort: bool,
    /// Key-source requests [`KeyRing::acquire`] made (retries of one request count once).
    pub requests: u32,
}

/// Whether a disc can be decrypted with a set (KU §3.5).
#[derive(Debug)]
pub enum DecryptStatus {
    NotEncrypted,
    Ready,
    AacsKeysMissing(Error),
    CssNotCracked(Error),
    ForensicPending,
}

// What a unit no held key opens does: stop a title rip (E7022), or be blanked and counted in an
// image or folder copy.
#[derive(Clone, Debug)]
pub(crate) enum StopKind {
    Title { disc_hash: String },
    Image,
}

// A piece the readers prove on arrival: its id (first sector), its unit grid, and the key
// to try first (KU §2.3 step 9.3, J21).
#[derive(Clone, Debug)]
pub(crate) struct ArrivalPiece {
    pub(crate) id: u32,
    pub(crate) spans: Vec<UnitSpan>,
    pub(crate) candidate: Option<usize>,
    // Resolved clear (every probe unflagged), not left to a key.
    pub(crate) clear: bool,
}

// Everything a set holds. Key bytes and the VID never leave the crate.
pub(crate) struct Inner {
    pub(crate) aacs: bool,
    pub(crate) disc_hash: String,
    pub(crate) capacity: u32,
    pub(crate) format: DiscFormat,
    pub(crate) content_format: ContentFormat,
    pub(crate) vid: Option<[u8; 16]>,
    pub(crate) n_decl: Option<usize>,
    pub(crate) scope: KeyScope,
    // Base keys (pool slot = index); forensic index keys follow them in `decrypt_keys`.
    pub(crate) pool: Vec<[u8; 16]>,
    // HD DVD: each pool key's Title Key number (`TITLE_KEY_PTR`); empty numbers slot + 1.
    pub(crate) key_nums: Vec<u32>,
    pub(crate) fmts_keys: Vec<[u8; 16]>,
    pub(crate) fmts_phases: HashMap<u16, crate::decrypt::Phase>,
    pub(crate) map: Arc<AacsKeyMap>,
    pub(crate) spans: Vec<UnitSpan>,
    // HD DVD: the extents of the stream files recorded in several places.
    pub(crate) hd_extents: Arc<[crate::sector::decrypting::HdExtent]>,
    // `resolve` found no stream file (no `/BDMV/STREAM` or `/HVDVD_TS`, or an empty one).
    pub(crate) no_stream_files: bool,
    // A File Entry of a cut content folder, for a whole-disc set: no decrypted image.
    pub(crate) hidden_streams: Option<u32>,
    // Damage may hide the forensic segment table, part of it, or the clip it describes.
    pub(crate) segments_hidden: bool,
    pub(crate) arrival: Vec<ArrivalPiece>,
    pub(crate) lazy: Vec<(u32, u32)>,
    pub(crate) proven: Vec<usize>,
    pub(crate) keyed: usize,
    pub(crate) clear: usize,
    pub(crate) forensic: ForensicState,
    pub(crate) forensic_clip: Vec<(u32, u32)>,
    pub(crate) segments: Vec<(u32, u32)>,
    pub(crate) requests: u32,
    pub(crate) best_effort: bool,
    pub(crate) origin: Option<&'static str>,
    pub(crate) proofs: ProofCache,
}

impl Inner {
    // Pieces left to the proof on arrival. With the segment table hidden the keyed ones are in
    // `arrival` too (`build`), already proven.
    pub(crate) fn lazy_pieces(&self) -> usize {
        let hidden = self.segments_hidden && self.content_format == ContentFormat::BdTs;
        let keyed = if hidden { self.keyed } else { 0 };
        self.arrival.len().saturating_sub(self.clear + keyed)
    }

    // A piece no key proved: its spans, and for a Blu-ray its on-arrival proof.
    fn add_unproven(&mut self, p: evidence::Piece) {
        self.spans.extend(p.spans.iter().copied());
        if self.content_format == ContentFormat::BdTs {
            self.arrival.push(ArrivalPiece {
                id: p.id(),
                spans: p.spans,
                candidate: None,
                clear: false,
            });
        }
    }

    fn empty() -> Self {
        Inner {
            aacs: false,
            disc_hash: String::new(),
            capacity: 0,
            format: DiscFormat::BluRay,
            content_format: ContentFormat::BdTs,
            vid: None,
            n_decl: None,
            scope: KeyScope::None,
            pool: Vec::new(),
            key_nums: Vec::new(),
            fmts_keys: Vec::new(),
            fmts_phases: HashMap::new(),
            map: Arc::new(AacsKeyMap::from_ranges(Vec::new())),
            spans: Vec::new(),
            hd_extents: Arc::from(Vec::new()),
            no_stream_files: false,
            hidden_streams: None,
            segments_hidden: false,
            arrival: Vec::new(),
            lazy: Vec::new(),
            proven: Vec::new(),
            keyed: 0,
            clear: 0,
            forensic: ForensicState::None,
            forensic_clip: Vec::new(),
            segments: Vec::new(),
            requests: 0,
            best_effort: false,
            origin: None,
            proofs: ProofCache::default(),
        }
    }
}

/// The rip's keys, acquired up front and held in memory only (KU §2.1).
///
/// Immutable and cheap to clone (an `Arc`); `Send + Sync`. Bound to one medium
/// ([`is_for`](Self::is_for)) and one [`KeyScope`]. Holds no key-source factory, so nothing
/// can ask a source after [`acquire`](Self::acquire) returns. No `Serialize`, no accessor
/// for key bytes or the Volume ID, and a redacting `Debug`.
#[derive(Clone)]
pub struct KeyRing(pub(crate) Arc<Inner>);

impl std::fmt::Debug for KeyRing {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let i = &self.0;
        f.debug_struct("KeyRing")
            .field("aacs", &i.aacs)
            .field("disc_hash", &i.disc_hash)
            .field("scope", &i.scope)
            .field("keys", &"<redacted>")
            .field("keys_len", &i.pool.len())
            .field("vid", &i.vid.map(|_| "<redacted>"))
            .field("status", &self.status())
            .finish()
    }
}

fn norm_hash(h: &str) -> String {
    crate::hex::strip_hex_prefix(h).to_ascii_lowercase()
}

// Whether `[s, e)` meets a range of `sorted`, a list `evidence::sorted_ranges` gave.
pub(super) fn overlaps(sorted: &[(u32, u32)], s: u32, e: u32) -> bool {
    let i = sorted.partition_point(|r| {
        step();
        r.1 <= s
    });
    sorted.get(i).is_some_and(|r| r.0 < e)
}

// `SHA-256("freemkv-vid-fp-v1" ‖ VID)`, the only form of a VID that may be written.
pub(crate) fn vid_fp(vid: &[u8; 16]) -> [u8; 32] {
    sha256(b"freemkv-vid-fp-v1", vid)
}

// SHA-256 over a domain tag and bytes (KU §4.1 fingerprints).
fn sha256(tag: &[u8], bytes: &[u8]) -> [u8; 32] {
    use sha2::Digest;
    let mut h = sha2::Sha256::new();
    h.update(tag);
    h.update(bytes);
    h.finalize().into()
}

impl KeyRing {
    /// Acquire the keys `ev.scope()` needs, once, before any output (KU §2.3): the only code
    /// that asks a [`crate::KeySource`]; every source `sources` builds is dropped before this
    /// returns (LK7). `sampler` reads the pieces from the same raw source. Content the
    /// format's own detector reads in the clear asks no source, whatever key files it declares.
    ///
    /// `Err` refuses the rip before any output: E7022 (a title piece is Missing), E7032 (an
    /// image or folder piece is Missing), E7013 (a single declared key, or an HD DVD's Title
    /// Keys, open none of the ciphertext), E7026 (forensic keys Missing), E7028–30 and E7035–41
    /// (a source failed), E6000 (read errors left too little to ask a source with), `Halted`.
    pub fn acquire(
        ev: &KeyEvidence,
        sampler: &mut Sampler,
        sources: &KeySourceFactory,
        opts: AcquireOptions,
        ctx: &Ctx,
    ) -> Result<KeyResolution> {
        resolve::acquire(ev, sampler, sources, opts, ctx, &resolve::RealClock::new())
    }

    /// [`from_disc`](KeyEvidence::from_disc) then [`acquire`](Self::acquire) over the same
    /// raw `reader`: the scanned-disc form until the Layout stage supplies evidence.
    pub fn acquire_for_disc(
        disc: &Disc,
        reader: &mut dyn SectorSource,
        scope: KeyScope,
        sources: &KeySourceFactory,
        opts: AcquireOptions,
        ctx: &Ctx,
    ) -> Result<KeyResolution> {
        let t0 = std::time::Instant::now();
        let ev = KeyEvidence::from_disc(disc, reader, scope, ctx)?;
        tracing::info!(target: "freemkv::keys", phase = "evidence", pieces = ev.pieces.len(), elapsed_ms = t0.elapsed().as_millis() as u64, "key evidence read from the disc");
        let t1 = std::time::Instant::now();
        let r = Self::acquire(&ev, &mut Sampler::new(reader), sources, opts, ctx);
        tracing::info!(target: "freemkv::keys", phase = "acquire", ok = r.is_ok(), elapsed_ms = t1.elapsed().as_millis() as u64, "key acquisition finished");
        r
    }

    /// A set holding no keys: for a raw copy (`raw_whole_disc_reader`), or a disc with no AACS.
    /// Over an AACS disc's known content a title stops with E7022 at the first encrypted unit, and
    /// a whole-disc copy of a BD blanks and counts each one. An HD DVD read fails with E7013; but
    /// a title of one whose title-key file was not read blanks and counts lone ciphertext packs,
    /// and ends with E7022 when a read is full of them.
    pub fn none() -> KeyRing {
        KeyRing(Arc::new(Inner::empty()))
    }

    /// Whether this set keys AACS content: `false` for [`none`](Self::none), which a caller
    /// must not take as covering an AACS disc's titles ([`covers`](Self::covers) has no disc).
    pub fn is_aacs(&self) -> bool {
        self.0.aacs
    }

    /// Whether this ring was acquired for `media`: the same disc hash, capacity and format,
    /// and the same VID fingerprint when both are known. [`none`](Self::none) holds nothing
    /// and fits any medium.
    pub fn is_for(&self, media: &MediaId) -> bool {
        let i = &self.0;
        if !i.aacs {
            return true;
        }
        if norm_hash(&media.disc_hash) != norm_hash(&i.disc_hash)
            || media.format != i.format
            || (media.capacity != 0 && i.capacity != 0 && media.capacity != i.capacity)
        {
            return false;
        }
        match (self.vid_fingerprint(), media.vid_fingerprint) {
            (Some(held), Some(fp)) => held == fp,
            _ => true,
        }
    }

    /// Whether the set was resolved over `scope`: structural coverage only. It says nothing
    /// about whether an AACS title is keyed: a set with no AACS key ([`none`](Self::none))
    /// covers every scope. Use the engine's disc-aware check, or [`is_aacs`](Self::is_aacs).
    pub fn covers(&self, scope: &KeyScope) -> bool {
        if !self.0.aacs {
            return true;
        }
        match (&self.0.scope, scope) {
            (_, KeyScope::None) => true,
            (KeyScope::WholeDisc, _) => true,
            (KeyScope::Titles(have), KeyScope::Titles(want)) => {
                want.iter().all(|t| have.contains(t))
            }
            _ => false,
        }
    }

    /// Counts and states for the front end (KU §7.6). No key bytes.
    pub fn status(&self) -> KeySetStatus {
        let i = &self.0;
        KeySetStatus {
            proven: i.proven.len(),
            declared: i.n_decl,
            keyed: i.keyed,
            clear: i.clear,
            lazy: i.lazy_pieces(),
            forensic: i.forensic,
            origin: i.origin,
            best_effort: i.best_effort,
            requests: i.requests,
        }
    }

    /// `SHA-256("freemkv-vid-fp-v1" ‖ VID)`: the only form of the VID that may be written
    /// (KU §4.1). `None` when the set holds no VID.
    pub fn vid_fingerprint(&self) -> Option<[u8; 32]> {
        self.0.vid.as_ref().map(vid_fp)
    }

    /// `SHA-256("freemkv-key-fp-v1" ‖ key)[..8]` of each proven base key: the legacy
    /// mapfile identity (KU §4.4). Empty when no base key was proven.
    pub fn proven_key_fingerprints(&self) -> Vec<[u8; 8]> {
        self.0
            .proven
            .iter()
            .filter_map(|&s| self.0.pool.get(s))
            .map(|k| {
                let d = sha256(b"freemkv-key-fp-v1", k);
                let mut fp = [0u8; 8];
                fp.copy_from_slice(&d[..8]);
                fp
            })
            .collect()
    }

    /// `[start, end)` sector ranges left to the on-arrival proof (KU §2.4).
    pub fn lazy(&self) -> &[(u32, u32)] {
        &self.0.lazy
    }

    /// No index-1 forensic anchor could be read (KU §5.4): a decrypting single-pass rip
    /// or disc→ISO copy must refuse (E7026); a raw capture asks once from its image later.
    pub fn forensic_pending(&self) -> bool {
        self.0.forensic == ForensicState::Pending
    }

    /// Key-source requests [`acquire`](Self::acquire) made.
    pub fn source_requests(&self) -> u32 {
        self.0.requests
    }

    /// The rip's on-arrival proof record, shared by every clone of this set (J16).
    pub fn proof_cache(&self) -> &ProofCache {
        &self.0.proofs
    }

    // The decrypt keys the readers use: base keys (slot = index) then forensic index keys.
    pub(crate) fn decrypt_keys(&self) -> DecryptKeys {
        let i = &self.0;
        let mut unit_keys: Vec<(u32, [u8; 16])> = i
            .pool
            .iter()
            .enumerate()
            .map(|(s, k)| (i.key_nums.get(s).copied().unwrap_or(s as u32 + 1), *k))
            .collect();
        for (j, k) in i.fmts_keys.iter().enumerate() {
            let tag = crate::keys::fmts::FMTS_POOL_TAG_BASE.saturating_add(j as u32);
            unit_keys.push((tag, *k));
        }
        DecryptKeys::Aacs {
            unit_keys,
            format: i.content_format,
        }
    }

    pub(crate) fn key_map(&self) -> Arc<AacsKeyMap> {
        self.0.map.clone()
    }

    // Whether every sector of `extents` lies in a piece this set resolved.
    pub(crate) fn covers_extents(&self, extents: &[crate::disc::Extent]) -> bool {
        let mut spans: Vec<(u64, u64)> = self
            .0
            .spans
            .iter()
            .map(|&(s, n, _)| (s as u64, s as u64 + n as u64))
            .collect();
        spans.sort_unstable();
        // Touching or overlapping spans become one.
        spans.dedup_by(|next, held| {
            let joined = next.0 <= held.1;
            if joined {
                held.1 = held.1.max(next.1);
            }
            joined
        });
        extents.iter().all(|e| {
            let at = u64::from(e.start_lba);
            let end = at + u64::from(e.sector_count);
            let i = spans.partition_point(|s| {
                step();
                s.0 <= at
            });
            at == end || i.checked_sub(1).is_some_and(|i| end <= spans[i].1)
        })
    }

    // The E7013 caller-bug refusal (KU §6): a set used on the wrong disc, outside its scope,
    // or over a source that cannot seek.
    fn caller_bug(what: &'static str) -> Error {
        tracing::error!(target: "freemkv::keys", what, "key set used incorrectly (caller bug)");
        Error::DecryptFailed
    }

    // The reader checks (KU §2.4, §5.4): refuse a non-random-access inner source and, unless
    // `allow_pending`, content touching a forensic clip whose keys are Pending (E7026).
    pub(crate) fn gate(
        &self,
        random_access: bool,
        extents: Option<&[(u32, u32)]>,
        allow_pending: bool,
    ) -> Result<()> {
        if !random_access {
            // KU §2.4: side reads need random access; `Prefetched(Decrypting(..))`, never
            // the other way round (SG27).
            return Err(Self::caller_bug("decrypting reader over a prefetcher"));
        }
        if self.forensic_pending() && self.touches_clip(extents) && !allow_pending {
            tracing::error!(
                target: "freemkv::keys",
                code = crate::error::E_FMTS_KEY_MISSING,
                "forensic keys pending: a decrypting single pass \
                 cannot key the forensic segments; copy raw, then convert"
            );
            return Err(Error::FmtsKeyMissing);
        }
        Ok(())
    }

    fn touches_clip(&self, extents: Option<&[(u32, u32)]>) -> bool {
        let clip = &self.0.forensic_clip;
        match extents {
            None => !clip.is_empty(),
            Some(ex) => ex.iter().any(|&(s, e)| overlaps(clip, s, e)),
        }
    }

    // The on-arrival proof for this set's readers, if any piece needs one (KU §2.4).
    pub(crate) fn arrival(&self, stop: StopKind) -> Option<Arrival> {
        (!self.0.arrival.is_empty() && !self.0.best_effort).then(|| Arrival::new(self, stop))
    }

    // The E7022 stop for a title read of this set's disc.
    pub(crate) fn title_stop(&self) -> StopKind {
        StopKind::Title {
            disc_hash: crate::hex::strip_hex_prefix(&self.0.disc_hash).to_string(),
        }
    }

    pub(crate) fn capacity(&self) -> u32 {
        self.0.capacity
    }

    pub(crate) fn content_format(&self) -> ContentFormat {
        self.0.content_format
    }

    // The decrypting view over `inner` for content touching `extents` (`None`: the whole
    // disc), after [`gate`](Self::gate).
    pub(crate) fn decrypting<S: SectorSource>(
        &self,
        inner: S,
        extents: Option<&[(u32, u32)]>,
        stop: StopKind,
        allow_pending: bool,
    ) -> Result<WholeDiscReader<S>> {
        let image = matches!(stop, StopKind::Image);
        let i = &self.0;
        self.gate(inner.random_access(), extents, allow_pending)?;
        let keying =
            crate::sector::Keying::ring(self.decrypt_keys(), self.key_map(), self.arrival(stop));
        let spans: Vec<(u32, u32)> = i.spans.iter().map(|&(s, n, _)| (s, n)).collect();
        let content = if self.forensic_pending() && self.touches_clip(extents) {
            crate::whole_disc::subtract_ranges(&spans, &i.segments)
                .into_iter()
                .map(|(s, e)| (s, e - s))
                .collect()
        } else {
            spans
        };
        let dec = DecryptingSectorSource::new(inner, keying)
            .with_content_ranges(Arc::from(crate::whole_disc::merge_ranges(content)))
            .with_hd_extents(i.hd_extents.clone());
        let unit = if self.content_format() == crate::disc::ContentFormat::BdTs {
            crate::whole_disc::UNIT
        } else {
            1
        };
        let cut = (image && unit != 1).then(|| dec.tally());
        Ok(crate::whole_disc::UnitAligned::new(dec, i.spans.clone())
            .with_unit_size(unit)
            .with_judged_heads(unit != 1)
            .with_clear_straddles(i.pool.is_empty())
            .with_cut_units(cut))
    }

    // A set holding no key over `title` (KU §3.1: "`keys` must be `Some` for AACS"): every
    // extent is left to the on-arrival proof, which has no key to try, so the first
    // AACS-flagged unit stops with E7022 and clear units pass. For a mux given no AACS set.
    pub(crate) fn keyless_for(title: &crate::disc::DiscTitle, format: ContentFormat) -> Self {
        Self(Arc::new(Self::keyless_inner(title, format)))
    }

    fn keyless_inner(title: &crate::disc::DiscTitle, format: ContentFormat) -> Inner {
        let mut i = Inner::empty();
        i.aacs = true;
        i.content_format = format;
        i.scope = KeyScope::WholeDisc;
        // Arrival spans must be disjoint: overlapping extents (a clip played twice, or one
        // inside another) merge into one span. Adjacent clips keep their own unit grids.
        let mut ranges: Vec<(u32, u32)> = title
            .extents
            .iter()
            .filter(|e| e.sector_count > 0)
            .map(|e| (e.start_lba, e.start_lba.saturating_add(e.sector_count)))
            .collect();
        ranges.sort_unstable();
        let mut merged: Vec<(u32, u32)> = Vec::with_capacity(ranges.len());
        for (s, e) in ranges {
            match merged.last_mut() {
                Some(last) if s < last.1 => last.1 = last.1.max(e),
                _ => merged.push((s, e)),
            }
        }
        for (s, e) in merged {
            i.add_unproven(evidence::Piece {
                spans: vec![(s, e - s, s as u64)],
                titles: Vec::new(),
                rank: 0,
            });
        }
        i
    }

    // `keyless_for` title `idx` of `disc`, carrying the disc's identity: its E7022 names the
    // disc, and it passes `is_for` on that disc (a Session mux given no set, over no key).
    pub(crate) fn keyless_for_disc(disc: &Disc, idx: usize) -> Option<Self> {
        let title = disc.titles.get(idx)?;
        let mut i = Self::keyless_inner(title, disc.content_format);
        // The same identity `is_for` compares: a capture without a hash is named by its
        // title-key file.
        i.disc_hash = disc.media_id().disc_hash;
        i.format = disc.format;
        i.capacity = disc.capacity_sectors;
        Some(Self(Arc::new(i)))
    }

    // This keyless set of one title, anchored on the grid of each file `title` plays (KS-1).
    // With no file list, for damage, its extents give the grid; a Stop or a lost drive is an
    // `Err`.
    pub(crate) fn on_file_grid(
        self,
        title: &crate::disc::DiscTitle,
        reader: &mut dyn SectorSource,
        halt: &Halt,
    ) -> Result<Self> {
        if self.0.content_format != ContentFormat::BdTs || !reader.random_access() {
            return Ok(self);
        }
        halt.check()?;
        let (files, _) =
            Self::content_file_list(reader, Some(halt), self.0.capacity, false, false)?;
        halt.check()?;
        let mut i = Inner::empty();
        i.aacs = true;
        i.scope = KeyScope::WholeDisc;
        i.disc_hash = self.0.disc_hash.clone();
        i.format = self.0.format;
        i.capacity = self.0.capacity;
        i.content_format = self.0.content_format;
        let titles = std::slice::from_ref(title);
        for p in evidence::pieces_of(titles, &files, &[0], false, Some(halt))? {
            i.add_unproven(p);
        }
        i.spans.sort_unstable_by_key(|s| s.0);
        Ok(Self(Arc::new(i)))
    }

    // The content files' extents. An unreadable list fails a whole-disc copy (`whole`), as
    // `KeyEvidence` does; else it gives none. With them, for `whole`, the sector of a cut content
    // folder, or with `skip_unread` that of a file that cannot be located, which is left out.
    fn content_file_list(
        reader: &mut dyn SectorSource,
        halt: Option<&Halt>,
        capacity: u32,
        whole: bool,
        skip_unread: bool,
    ) -> Result<ContentFiles> {
        // A set or disc that knows no capacity: the source's own then.
        let capacity = match capacity {
            0 => reader.capacity_sectors(),
            n => n,
        };
        // A sector that only hangs the drive is damage here, as it is to the scan.
        let mut reads = crate::disc::ScanReads::new(&mut *reader).with_halt(halt);
        let mut buffered =
            crate::udf::BufferedSectorReader::new(&mut reads, evidence::FS_BATCH_SECTORS);
        let files = evidence::buffered_filesystem(&mut buffered, capacity).and_then(|fs| {
            let mut unread = None;
            let noted = skip_unread.then_some(&mut unread);
            let files = crate::whole_disc::content_files_noting(&fs, &mut buffered, noted)?;
            let hidden = crate::whole_disc::hidden_streams(&fs).filter(|_| whole);
            let hidden = hidden.or(unread);
            Ok((files, hidden))
        });
        let files = reads.verdict(files);
        match files {
            Ok(f) => Ok(f),
            Err(e) if whole || evidence::fatal_read_of(&*reader, &e) => Err(e),
            Err(e) => {
                tracing::warn!(target: "freemkv::keys", error_code = e.code(), "no file list: only the titles' extents are checked for ciphertext");
                Ok((Vec::new(), None))
            }
        }
    }

    // `keyless_for_disc` over every content file: an image copy blanks and counts each flagged
    // BD unit and passes clear ones. An HD DVD has no arrival proof: its pack decrypt refuses
    // ciphertext outside the (empty) key map, E7013.
    fn keyless_for_image(
        disc: &Disc,
        reader: &mut dyn SectorSource,
        halt: Option<&Halt>,
        whole: bool,
    ) -> Result<Self> {
        // With no AACS state one lost File Entry costs a folder copy that file, not the whole
        // copy. An ISO copy is still refused: the file cannot be blanked there.
        let skip = whole && lost_aacs_state(disc);
        let (files, hidden) =
            Self::content_file_list(reader, halt, disc.capacity_sectors, whole, skip)?;
        let all: Vec<usize> = (0..disc.titles.len()).collect();
        let mut i = Inner::empty();
        i.aacs = true;
        i.scope = KeyScope::WholeDisc;
        i.disc_hash = disc.media_id().disc_hash;
        i.format = disc.format;
        i.capacity = disc.capacity_sectors;
        i.content_format = disc.content_format;
        i.hidden_streams = hidden;
        for p in evidence::pieces(disc, &files, &all, true, halt)? {
            i.add_unproven(p);
        }
        i.spans.sort_unstable_by_key(|s| s.0);
        if disc.content_format == ContentFormat::MpegPs {
            i.hd_extents = Arc::from(crate::sector::decrypting::HdExtent::of_split_files(&files));
        }
        Ok(Self(Arc::new(i)))
    }

    // A set keying `ranges` (`[start, end)`) with `key` as proven pieces: the mux tests'
    // stand-in for a set `resolve` built over a disc they do not lay out.
    #[cfg(test)]
    pub(crate) fn keyed_for_test(disc: &Disc, key: [u8; 16], ranges: &[(u32, u32)]) -> Self {
        let mut i = Inner::empty();
        i.aacs = true;
        i.disc_hash = disc
            .aacs
            .as_ref()
            .map(|a| a.disc_hash.clone())
            .unwrap_or_default();
        i.capacity = disc.capacity_sectors;
        i.format = disc.format;
        i.content_format = disc.content_format;
        i.scope = KeyScope::WholeDisc;
        i.pool = vec![key];
        i.proven = vec![0];
        i.keyed = ranges.len();
        i.spans = ranges.iter().map(|&(s, e)| (s, e - s, s as u64)).collect();
        i.map = Arc::new(AacsKeyMap::from_ranges(
            ranges.iter().map(|&(s, e)| (s, e, 0)).collect(),
        ));
        KeyRing(Arc::new(i))
    }

    // A loose clip file's set (no CPS-unit map): `held`'s base keys, proven on arrival over the
    // file's one piece. Title scope, so a unit no held key opens stops E7022 (KU §2.4).
    pub(crate) fn loose_file(held: Option<&KeyRing>, capacity: u32) -> Self {
        let mut i = Inner::empty();
        i.aacs = true;
        i.scope = KeyScope::Titles(vec![0]);
        i.capacity = capacity;
        if let Some(h) = held.filter(|h| h.is_aacs()) {
            i.pool = h.0.pool.clone();
            i.key_nums = h.0.key_nums.clone();
            i.disc_hash = h.0.disc_hash.clone();
        }
        let piece = resolve::loose_file_piece(capacity);
        i.spans = piece.spans.clone();
        i.lazy = piece
            .spans
            .iter()
            .map(|&(s, n, _)| (s, s.saturating_add(n)))
            .collect();
        i.arrival.push(piece);
        Self(Arc::new(i))
    }

    // A set holding `keys` as base keys and no disc: a loose file's key set in tests.
    #[cfg(test)]
    pub(crate) fn held_for_test(keys: &[[u8; 16]]) -> Self {
        let mut i = Inner::empty();
        i.aacs = true;
        i.scope = KeyScope::WholeDisc;
        i.pool = keys.to_vec();
        i.proven = (0..keys.len()).collect();
        KeyRing(Arc::new(i))
    }

    /// The decrypting reader for title `idx` of `disc` over the raw, random-access `inner`:
    /// keyed pieces through the set's map, the rest proven on arrival. A unit no held key opens
    /// is blanked and counted as damage when a held key opens a unit beside it, or it is the
    /// first with none readable; else the title stops, E7022. An HD DVD pack no key covers fails
    /// with E7013 (with no AACS state at all: see [`none`](Self::none)). E7013 too if the set is
    /// not for `disc` or the title, or `inner` cannot seek; E7026 if forensic keys are Pending.
    pub fn title_reader<S: SectorSource>(
        &self,
        disc: &Disc,
        idx: usize,
        mut inner: S,
    ) -> Result<WholeDiscReader<S>> {
        if !self.is_for(&disc.media_id()) {
            return Err(Self::caller_bug("key set is not for this disc"));
        }
        let title = disc.titles.get(idx).ok_or(Error::DiscTitleRange {
            index: idx,
            count: disc.titles.len(),
        })?;
        if !self.0.aacs {
            if !inner.random_access() {
                return Err(Self::caller_bug("decrypting reader over a prefetcher"));
            }
            if title_needs_keyless(disc) {
                // A BD file's unit grid runs across its extents (KS-1), which only the
                // file list gives.
                let keyless = if disc.content_format == ContentFormat::BdTs {
                    Some(Self::keyless_for_image(disc, &mut inner, None, false)?)
                } else {
                    Self::keyless_for_disc(disc, idx)
                };
                if let Some(keyless) = keyless {
                    return keyless.decrypting(inner, None, keyless.title_stop(), false);
                }
            }
            return crate::whole_disc::prepare_title(
                inner,
                &title.extents,
                disc.decrypt_keys(),
                crate::sector::read_stage::ReadPolicy::Image {
                    batch: crate::sector::read_stage::READ_BATCH_SECTORS as u16,
                },
                disc.content_format,
                false,
                &crate::ctx::Ctx::default(),
            );
        }
        if !self.covers(&KeyScope::Titles(vec![idx])) {
            return Err(Self::caller_bug("title outside the key set's scope"));
        }
        let extents: Vec<(u32, u32)> = title
            .extents
            .iter()
            .map(|e| (e.start_lba, e.start_lba.saturating_add(e.sector_count)))
            .collect();
        self.decrypting(inner, Some(&extents), self.title_stop(), false)
    }

    /// The whole-disc decrypting reader for a decrypted image or folder copy over the raw,
    /// random-access `inner`, on each stream file's own unit grid. A readable unit no held
    /// key opens is blanked and counted. E7013 if the set is not for `disc`, does not cover the
    /// whole disc, or `inner` cannot seek; E7026 if forensic keys are Pending. When damage to
    /// a content folder hides stream files, or one cannot be located, reads outside the listed
    /// files fail as a read error.
    pub fn whole_disc_reader<S: SectorSource>(
        &self,
        disc: &Disc,
        inner: S,
        halt: Option<&Halt>,
    ) -> Result<WholeDiscReader<S>> {
        let mut reader = self.whole_disc_reader_raw_names(disc, inner, halt)?;
        // The rename reads the filesystem, which lies outside the listed files.
        let hidden = reader.hidden_streams.take();
        let mut reader = crate::whole_disc::prepare_decrypted_names(
            reader,
            self.0.aacs,
            disc.capacity_sectors,
            halt,
        )?;
        reader.hidden_streams = hidden;
        Ok(reader)
    }

    /// [`whole_disc_reader`](Self::whole_disc_reader) without the decrypted-name rename, for
    /// an ISO renamed once after its copy ([`plan_image_names`](crate::whole_disc::plan_image_names)).
    /// A disc with a stream file that damage hides, or that cannot be located, is refused with
    /// a read error.
    pub fn whole_disc_reader_keeping_names<S: SectorSource>(
        &self,
        disc: &Disc,
        inner: S,
        halt: Option<&Halt>,
    ) -> Result<WholeDiscReader<S>> {
        let reader = self.whole_disc_reader_raw_names(disc, inner, halt)?;
        if let Some(sector) = reader.hidden_streams {
            tracing::warn!(target: "freemkv::keys", sector, "damage hides a stream file, or it cannot be located; a decrypted image would leave it encrypted");
            return Err(Error::DiscRead {
                sector: sector.into(),
                status: None,
                sense: None,
            });
        }
        Ok(reader)
    }

    // The decrypting reader under either name policy, carrying the set's `hidden_streams`.
    fn whole_disc_reader_raw_names<S: SectorSource>(
        &self,
        disc: &Disc,
        mut inner: S,
        halt: Option<&Halt>,
    ) -> Result<WholeDiscReader<S>> {
        if halt.is_some_and(|h| h.is_cancelled()) {
            return Err(Error::Halted);
        }
        if !self.is_for(&disc.media_id()) {
            return Err(Self::caller_bug("key set is not for this disc"));
        }
        Ok(if !self.0.aacs {
            if !inner.random_access() {
                return Err(Self::caller_bug("decrypting reader over a prefetcher"));
            }
            if disc.needs_key_lookup() || lost_aacs_state(disc) {
                let keyless = Self::keyless_for_image(disc, &mut inner, halt, true)?;
                let mut reader = keyless.decrypting(inner, None, StopKind::Image, false)?;
                reader.hidden_streams = keyless.0.hidden_streams;
                return Ok(reader);
            }
            // The DVD content map is every VOB's extents (menus too), set by `with_disc_css`:
            // the title-only `encrypted_content_ranges` would leave menu VOBs out.
            let dec = DecryptingSectorSource::new(inner, disc.decrypt_keys())
                .with_disc_css(disc, halt)?;
            crate::whole_disc::UnitAligned::new(dec, Vec::new())
        } else {
            let content = disc.encrypted_content_ranges();
            if !self.covers(&KeyScope::WholeDisc) {
                return Err(Self::caller_bug("whole disc outside the key set's scope"));
            }
            if self.0.no_stream_files && !content.is_empty() {
                // Titles but no stream file: sweeping would key bare title extents (freemkv#55).
                tracing::warn!(target: "freemkv::scan", "titles but no AACS content files");
                let path = match disc.format {
                    DiscFormat::HdDvd => "/HVDVD_TS",
                    _ => "/BDMV/STREAM",
                };
                return Err(Error::UdfNotFound { path: path.into() });
            }
            let mut reader = self.decrypting(inner, None, StopKind::Image, false)?;
            reader.hidden_streams = self.0.hidden_streams;
            reader
        })
    }
}

// AACS content whose title-key file was not read: encrypted, with neither AACS nor CSS state.
fn lost_aacs_state(disc: &Disc) -> bool {
    disc.encrypted
        && disc.aacs.is_none()
        && disc.css.is_none()
        && disc.css_error.is_none()
        && disc.format != DiscFormat::Dvd
        && disc.content_format != ContentFormat::DvdPs
}

// Whether a title of `disc` read with no key set goes through a keyless one. An HD DVD title
// with no AACS state does not: `prepare_title` refuses its scrambled packs.
pub(crate) fn title_needs_keyless(disc: &Disc) -> bool {
    disc.needs_key_lookup() || (lost_aacs_state(disc) && disc.content_format == ContentFormat::BdTs)
}

/// Whether `disc` can be decrypted with `keys` (KU §3.5). CSS is read from `disc.css` /
/// `css_error`; an AACS disc needs a set for it, so `keys == None` is `AacsKeysMissing`.
/// A read error in `css_error` is no verdict: the title's own crack decides.
pub fn decrypt_status(disc: &Disc, keys: Option<&KeyRing>) -> DecryptStatus {
    if disc.css_uncracked() {
        return DecryptStatus::CssNotCracked(Error::CssNoDiscKey);
    }
    if disc.css.is_some() {
        return DecryptStatus::Ready;
    }
    if disc.aacs.is_none() && !disc.encrypted {
        return DecryptStatus::NotEncrypted;
    }
    match keys {
        Some(set) if set.is_aacs() => {
            if !set.is_for(&disc.media_id()) {
                DecryptStatus::AacsKeysMissing(Error::DecryptFailed)
            } else if set.forensic_pending() {
                DecryptStatus::ForensicPending
            } else {
                DecryptStatus::Ready
            }
        }
        _ => match disc_gate(disc, false) {
            Ok(()) => DecryptStatus::Ready,
            Err(e) => DecryptStatus::AacsKeysMissing(e),
        },
    }
}

/// The pre-flight decrypt gate over a set (KU §3.5): `Ok` when `scope` can be decrypted
/// from `keys`, else the typed refusal, before any output. `raw` always passes. CSS is read
/// from `disc.css` / `css_error`; an AACS disc with no AACS set refuses.
/// A read error in `css_error` is no verdict: the title's own crack decides.
pub fn check_decryptable(
    disc: &Disc,
    raw: bool,
    keys: Option<&KeyRing>,
    scope: &KeyScope,
) -> Result<()> {
    if raw || matches!(scope, KeyScope::None) {
        return Ok(());
    }
    match keys {
        Some(set) if set.is_aacs() && disc.css.is_none() && !disc.css_uncracked() => {
            if !set.is_for(&disc.media_id()) {
                return Err(KeyRing::caller_bug("key set is not for this disc"));
            }
            if !set.covers(scope) {
                return Err(KeyRing::caller_bug("scope outside the key set"));
            }
            // As the readers' gate: only content in the forensic clip needs the pending keys.
            let ranges: Option<Vec<(u32, u32)>> = match scope {
                KeyScope::Titles(v) => Some(
                    v.iter()
                        .filter_map(|&t| disc.titles.get(t))
                        .flat_map(|t| &t.extents)
                        .map(|e| (e.start_lba, e.start_lba.saturating_add(e.sector_count)))
                        .collect(),
                ),
                _ => None,
            };
            if set.forensic_pending() && set.touches_clip(ranges.as_deref()) {
                return Err(Error::FmtsKeyMissing);
            }
            Ok(())
        }
        _ => disc_gate(disc, false),
    }
}

/// The disc-wide gate with no AACS set: `Ok` for a clear disc, a cracked CSS disc or any
/// other DVD, else the typed refusal. `raw` always passes. An AACS disc (`aacs` set) refuses
/// with the scan's handshake or key-service failure when it recorded one, else `NoDiscKey`.
/// An encrypted disc with neither AACS nor CSS state (`aacs` unset) refuses with the
/// recorded key-service failure, else `AacsKeyFileUnreadable` (E7031) when any other error
/// was recorded, else an empty-hash `NoDiscKey`; per-title-key discs (DVD CSS) pass.
pub(crate) fn disc_gate(disc: &Disc, raw: bool) -> Result<()> {
    if raw {
        return Ok(());
    }
    // Scrambled-but-uncracked CSS is a WHOLE-DISC verdict (`CssNoDiscKey`), never the
    // per-title `CssKeyMissing`, which would log "empty stub" per title and exit 0.
    if disc.css_uncracked() {
        return Err(Error::CssNoDiscKey);
    }
    // A DVD's content is CSS, keyed per title, whatever AACS folder it carries.
    if disc.content_format == ContentFormat::DvdPs {
        return Ok(());
    }
    if !matches!(disc.decrypt_keys(), DecryptKeys::None) {
        return Ok(());
    }
    if disc.aacs.is_some() {
        // E7017 vs E7022: a handshake or key-service failure surfaces as itself, else
        // operators hunt a VUK during an outage.
        if let Some(e) = disc
            .aacs_error
            .as_ref()
            .and_then(crate::disc::handshake_class_error)
        {
            return Err(e);
        }
        return Err(key_service_or_no_key(disc));
    }
    // Encrypted with neither state (the title-key file unread): refuse, a key-service failure
    // keeping its own verdict. A scanned DVD returned above; `keys_per_title` passes a `Disc`
    // built by hand that is a DVD by its format only.
    if disc.encrypted && !disc.keys_per_title() {
        return Err(recorded_key_service_error(disc).unwrap_or_else(|| {
            if disc.aacs_error.is_some() {
                Error::AacsKeyFileUnreadable
            } else {
                Error::NoDiscKey {
                    disc_hash: String::new(),
                }
            }
        }));
    }
    Ok(())
}

// A key-service failure the scan recorded, else `NoDiscKey` for the disc's hash.
fn key_service_or_no_key(disc: &Disc) -> Error {
    recorded_key_service_error(disc).unwrap_or_else(|| Error::NoDiscKey {
        disc_hash: disc.aacs_disc_hash(),
    })
}

/// The key-service failure the scan recorded on the disc, if any.
fn recorded_key_service_error(disc: &Disc) -> Option<Error> {
    disc.aacs_error.as_ref()?.key_service_failure()
}
